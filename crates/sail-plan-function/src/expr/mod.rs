// SPDX-License-Identifier: Apache-2.0

//! Unified expression recipe IR for Spark function contracts.
//!
//! All function contracts in `sail-plan-function` construct [`FunctionExpr`] trees
//! directly from Arrow types, `ScalarValue`s, `ScalarUDF`s, `AggregateUDF`s, and
//! `WindowUDF`s without bridging through DataFusion `LogicalPlan`, `datafusion_expr::Expr`,
//! `DFSchema`, `TypeCoercionRewriter`, or `ExprSimplifier`.

pub mod udf_fn;

use std::collections::HashMap;
use std::ops::{Add, BitAnd, BitOr, BitXor, Div, Mul, Neg, Rem, Shl, Shr, Sub};
use std::sync::Arc;

use arrow_schema::{DataType as ArrowDataType, Field, FieldRef, Schema as ArrowSchema};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, InListExpr, IsNotNullExpr, IsNullExpr, LambdaVariable,
    LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr, lambda as physical_lambda,
};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::ScalarValue;
use datafusion_expr::type_coercion::functions::{
    fields_with_udf, value_fields_with_higher_order_udf,
};
use datafusion_expr::{
    AggregateUDF, HigherOrderReturnFieldArgs, HigherOrderUDF, LambdaParametersProgress, Operator,
    ReturnFieldArgs, ScalarUDF, ValueOrLambda, Volatility, WindowFunctionDefinition,
};
use datafusion_expr_common::type_coercion::binary::{
    BinaryTypeCoercer, comparison_coercion_with_session_timezone, like_coercion,
};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};

use crate::catalog::error::{PlanError, PlanResult};

/// Type-checking context available during function binding (analysis phase).
#[derive(Clone)]
pub struct TypeEvalContext<'a> {
    pub arg_fields: &'a [FieldRef],
    pub arg_constants: &'a [Option<ScalarValue>],
    pub arg_aliases: &'a [Option<String>],
    pub session_timezone: &'a str,
    pub lambda_vars: Vec<(String, FieldRef)>,
}

impl<'a> TypeEvalContext<'a> {
    pub fn new(
        arg_fields: &'a [FieldRef],
        arg_constants: &'a [Option<ScalarValue>],
        arg_aliases: &'a [Option<String>],
        session_timezone: &'a str,
    ) -> Self {
        Self {
            arg_fields,
            arg_constants,
            arg_aliases,
            session_timezone,
            lambda_vars: Vec::new(),
        }
    }

    pub fn with_lambda_vars(&self, extra: impl IntoIterator<Item = (String, FieldRef)>) -> Self {
        let mut next = self.clone();
        next.lambda_vars.extend(extra);
        next
    }

    pub fn lookup_lambda_var(&self, name: &str) -> Option<&FieldRef> {
        self.lambda_vars
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, f)| f)
    }
}

/// Physical expression construction context available during backend lowering.
#[derive(Clone)]
pub struct PhysicalEvalContext<'a> {
    pub arg_exprs: &'a [Arc<dyn PhysicalExpr>],
    pub arg_fields: &'a [FieldRef],
    pub arg_constants: &'a [Option<ScalarValue>],
    pub arg_aliases: &'a [Option<String>],
    pub input_schema: &'a ArrowSchema,
    pub session_timezone: &'a str,
    pub config_options: Arc<ConfigOptions>,
    pub lambda_vars: Vec<(String, usize, FieldRef)>,
    pub operation_timestamp_microseconds: i64,
}

impl<'a> PhysicalEvalContext<'a> {
    pub fn new(
        arg_exprs: &'a [Arc<dyn PhysicalExpr>],
        arg_fields: &'a [FieldRef],
        arg_constants: &'a [Option<ScalarValue>],
        arg_aliases: &'a [Option<String>],
        input_schema: &'a ArrowSchema,
        session_timezone: &'a str,
        config_options: Arc<ConfigOptions>,
    ) -> Self {
        Self {
            arg_exprs,
            arg_fields,
            arg_constants,
            arg_aliases,
            input_schema,
            session_timezone,
            config_options,
            lambda_vars: Vec::new(),
            operation_timestamp_microseconds: 0,
        }
    }

    pub fn with_operation_timestamp_microseconds(mut self, micros: i64) -> Self {
        self.operation_timestamp_microseconds = micros;
        self
    }

    pub fn type_ctx(&self) -> TypeEvalContext<'a> {
        TypeEvalContext {
            arg_fields: self.arg_fields,
            arg_constants: self.arg_constants,
            arg_aliases: self.arg_aliases,
            session_timezone: self.session_timezone,
            lambda_vars: self
                .lambda_vars
                .iter()
                .map(|(n, _, f)| (n.clone(), Arc::clone(f)))
                .collect(),
        }
    }

    pub fn with_lambda_vars(&self, extra: impl IntoIterator<Item = (String, FieldRef)>) -> Self {
        let mut next = self.clone();
        let start = self.input_schema.fields().len() + self.lambda_vars.len();
        for (offset, (name, field)) in extra.into_iter().enumerate() {
            next.lambda_vars.push((name, start + offset, field));
        }
        next
    }

    pub fn lookup_lambda_var(&self, name: &str) -> Option<(usize, FieldRef)> {
        self.lambda_vars
            .iter()
            .rev()
            .find(|(n, _, _)| n == name)
            .map(|(_, idx, f)| (*idx, Arc::clone(f)))
    }
}

/// Native unified expression tree produced by Spark function contracts.
#[derive(Debug, Clone)]
pub enum FunctionExpr {
    /// Reference to the `i`-th input argument of the function call.
    Arg(usize),
    /// Constant Arrow scalar literal.
    Literal(ScalarValue),
    /// Binary operator expression (`+`, `-`, `*`, `/`, `%`, `=`, `<`, `&`, `|`, `&&`, `||`, ...).
    Binary {
        left: Box<FunctionExpr>,
        op: Operator,
        right: Box<FunctionExpr>,
    },
    /// Arithmetic negation (`-expr`).
    Negative(Box<FunctionExpr>),
    /// Boolean negation (`NOT expr`).
    Not(Box<FunctionExpr>),
    /// `expr IS NULL`.
    IsNull(Box<FunctionExpr>),
    /// `expr IS NOT NULL`.
    IsNotNull(Box<FunctionExpr>),
    /// `expr IS TRUE`.
    IsTrue(Box<FunctionExpr>),
    /// `expr IS NOT TRUE`.
    IsNotTrue(Box<FunctionExpr>),
    /// `expr IS FALSE`.
    IsFalse(Box<FunctionExpr>),
    /// `expr IS NOT FALSE`.
    IsNotFalse(Box<FunctionExpr>),
    /// Type cast (`CAST` when `safe == false`, `TRY_CAST` when `safe == true`).
    Cast {
        expr: Box<FunctionExpr>,
        data_type: ArrowDataType,
        safe: bool,
    },
    /// `CASE [expr] WHEN ... THEN ... [ELSE ...] END`.
    Case {
        expr: Option<Box<FunctionExpr>>,
        when_then: Vec<(FunctionExpr, FunctionExpr)>,
        else_expr: Option<Box<FunctionExpr>>,
    },
    /// `expr [NOT] IN (list...)`.
    InList {
        expr: Box<FunctionExpr>,
        list: Vec<FunctionExpr>,
        negated: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        expr: Box<FunctionExpr>,
        low: Box<FunctionExpr>,
        high: Box<FunctionExpr>,
        negated: bool,
    },
    /// `expr [NOT] LIKE / ILIKE pattern [ESCAPE escape_char]`.
    Like {
        negated: bool,
        expr: Box<FunctionExpr>,
        pattern: Box<FunctionExpr>,
        escape_char: Option<char>,
        case_insensitive: bool,
    },
    /// Direct invocation of a DataFusion or Sail `ScalarUDF`.
    ScalarUdf {
        udf: Arc<ScalarUDF>,
        args: Vec<FunctionExpr>,
    },
    /// Direct invocation of a DataFusion or Sail `HigherOrderUDF`.
    HigherOrderUdf {
        udf: Arc<HigherOrderUDF>,
        args: Vec<FunctionExpr>,
    },
    /// Lambda expression `(params...) -> body` passed to a `HigherOrderUdf`.
    Lambda {
        params: Vec<String>,
        body: Box<FunctionExpr>,
    },
    /// Lambda parameter reference inside a `Lambda` body.
    LambdaVar {
        name: String,
        field: Option<FieldRef>,
    },
    /// Named expression wrapper (preserves alias metadata for struct field naming).
    Alias {
        expr: Box<FunctionExpr>,
        name: String,
    },
    /// Attaches Arrow field metadata (such as Spark interval qualifiers) during type inference
    /// without introducing an extra physical UDF.
    WithMetadata {
        expr: Box<FunctionExpr>,
        metadata: HashMap<String, String>,
    },
    /// Direct invocation of a DataFusion or Sail `AggregateUDF`.
    AggregateUdf {
        udf: Arc<AggregateUDF>,
        args: Vec<FunctionExpr>,
        distinct: bool,
        ignore_nulls: bool,
        extra_filter: Option<Box<FunctionExpr>>,
    },
    /// Direct invocation of a DataFusion or Sail window function (`WindowUDF` or `AggregateUDF`).
    WindowUdf {
        fun: WindowFunctionDefinition,
        args: Vec<FunctionExpr>,
        distinct: bool,
        ignore_nulls: bool,
    },
}

/// Fluent builder for `CASE WHEN ... THEN ... ELSE ... END` expressions.
#[derive(Debug, Clone)]
pub struct CaseBuilder {
    expr: Option<Box<FunctionExpr>>,
    when_then: Vec<(FunctionExpr, FunctionExpr)>,
}

impl CaseBuilder {
    pub fn when(mut self, when: FunctionExpr, then: FunctionExpr) -> Self {
        self.when_then.push((when, then));
        self
    }

    pub fn otherwise(self, else_expr: FunctionExpr) -> PlanResult<FunctionExpr> {
        Ok(FunctionExpr::Case {
            expr: self.expr,
            when_then: self.when_then,
            else_expr: Some(Box::new(else_expr)),
        })
    }

    pub fn end(self) -> PlanResult<FunctionExpr> {
        Ok(FunctionExpr::Case {
            expr: self.expr,
            when_then: self.when_then,
            else_expr: None,
        })
    }
}

pub fn lit<T: Into<ScalarValue>>(value: T) -> FunctionExpr {
    FunctionExpr::Literal(value.into())
}

pub fn cast(expr: FunctionExpr, data_type: ArrowDataType) -> FunctionExpr {
    FunctionExpr::Cast {
        expr: Box::new(expr),
        data_type,
        safe: false,
    }
}

pub fn try_cast(expr: FunctionExpr, data_type: ArrowDataType) -> FunctionExpr {
    FunctionExpr::Cast {
        expr: Box::new(expr),
        data_type,
        safe: true,
    }
}

pub fn when(when_expr: FunctionExpr, then_expr: FunctionExpr) -> CaseBuilder {
    CaseBuilder {
        expr: None,
        when_then: vec![(when_expr, then_expr)],
    }
}

pub fn case(expr: FunctionExpr) -> CaseBuilder {
    CaseBuilder {
        expr: Some(Box::new(expr)),
        when_then: Vec::new(),
    }
}

pub fn not(expr: FunctionExpr) -> FunctionExpr {
    FunctionExpr::Not(Box::new(expr))
}

pub fn is_null(expr: FunctionExpr) -> FunctionExpr {
    FunctionExpr::IsNull(Box::new(expr))
}

pub fn or(left: FunctionExpr, right: FunctionExpr) -> FunctionExpr {
    left.or(right)
}

pub fn call_udf(udf: impl Into<Arc<ScalarUDF>>, args: Vec<FunctionExpr>) -> FunctionExpr {
    FunctionExpr::ScalarUdf {
        udf: udf.into(),
        args,
    }
}

pub fn call_higher_order(
    udf: impl Into<Arc<HigherOrderUDF>>,
    args: Vec<FunctionExpr>,
) -> FunctionExpr {
    FunctionExpr::HigherOrderUdf {
        udf: udf.into(),
        args,
    }
}

pub fn lambda(params: Vec<String>, body: FunctionExpr) -> FunctionExpr {
    FunctionExpr::Lambda {
        params,
        body: Box::new(body),
    }
}

pub fn lambda_var(name: impl Into<String>, field: Option<FieldRef>) -> FunctionExpr {
    FunctionExpr::LambdaVar {
        name: name.into(),
        field,
    }
}

impl FunctionExpr {
    pub fn scalar_udf(udf: Arc<ScalarUDF>, args: Vec<FunctionExpr>) -> Self {
        Self::ScalarUdf { udf, args }
    }

    pub fn aggregate_udf(
        udf: Arc<AggregateUDF>,
        args: Vec<FunctionExpr>,
        distinct: bool,
        ignore_nulls: bool,
    ) -> Self {
        Self::AggregateUdf {
            udf,
            args,
            distinct,
            ignore_nulls,
            extra_filter: None,
        }
    }

    pub fn aggregate_udf_with_filter(
        udf: Arc<AggregateUDF>,
        args: Vec<FunctionExpr>,
        distinct: bool,
        ignore_nulls: bool,
        extra_filter: Option<FunctionExpr>,
    ) -> Self {
        Self::AggregateUdf {
            udf,
            args,
            distinct,
            ignore_nulls,
            extra_filter: extra_filter.map(Box::new),
        }
    }

    pub fn window_udf(
        fun: WindowFunctionDefinition,
        args: Vec<FunctionExpr>,
        distinct: bool,
        ignore_nulls: bool,
    ) -> Self {
        Self::WindowUdf {
            fun,
            args,
            distinct,
            ignore_nulls,
        }
    }

    pub fn alias(self, name: impl Into<String>) -> Self {
        Self::Alias {
            expr: Box::new(self),
            name: name.into(),
        }
    }

    pub fn unalias(self) -> Self {
        match self {
            Self::Alias { expr, .. } | Self::WithMetadata { expr, .. } => expr.unalias(),
            other => other,
        }
    }

    pub fn unalias_ref(&self) -> &Self {
        match self {
            Self::Alias { expr, .. } | Self::WithMetadata { expr, .. } => expr.unalias_ref(),
            other => other,
        }
    }

    pub fn alias_name(&self, ctx: &TypeEvalContext<'_>) -> Option<String> {
        match self {
            Self::Alias { name, .. } => Some(name.clone()),
            Self::WithMetadata { expr, .. } => expr.alias_name(ctx),
            Self::Arg(i) => ctx.arg_aliases.get(*i).and_then(|a| a.clone()),
            _ => None,
        }
    }

    pub fn as_literal<'a>(&'a self, ctx: &'a TypeEvalContext<'a>) -> Option<&'a ScalarValue> {
        match self {
            Self::Literal(v) => Some(v),
            Self::Arg(i) => ctx.arg_constants.get(*i).and_then(|c| c.as_ref()),
            Self::Alias { expr, .. } | Self::WithMetadata { expr, .. } => expr.as_literal(ctx),
            _ => None,
        }
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_null(self) -> Self {
        Self::IsNull(Box::new(self))
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_not_null(self) -> Self {
        Self::IsNotNull(Box::new(self))
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_true(self) -> Self {
        Self::IsTrue(Box::new(self))
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_not_true(self) -> Self {
        Self::IsNotTrue(Box::new(self))
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_false(self) -> Self {
        Self::IsFalse(Box::new(self))
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_not_false(self) -> Self {
        Self::IsNotFalse(Box::new(self))
    }

    pub fn eq(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Eq,
            right: Box::new(other),
        }
    }

    pub fn not_eq(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::NotEq,
            right: Box::new(other),
        }
    }

    pub fn lt(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Lt,
            right: Box::new(other),
        }
    }

    pub fn lt_eq(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::LtEq,
            right: Box::new(other),
        }
    }

    pub fn gt(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Gt,
            right: Box::new(other),
        }
    }

    pub fn gt_eq(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::GtEq,
            right: Box::new(other),
        }
    }

    pub fn and(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::And,
            right: Box::new(other),
        }
    }

    pub fn or(self, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Or,
            right: Box::new(other),
        }
    }

    pub fn in_list(self, list: Vec<Self>, negated: bool) -> Self {
        Self::InList {
            expr: Box::new(self),
            list,
            negated,
        }
    }

    pub fn between(self, low: Self, high: Self) -> Self {
        Self::Between {
            expr: Box::new(self),
            low: Box::new(low),
            high: Box::new(high),
            negated: false,
        }
    }

    pub fn not_between(self, low: Self, high: Self) -> Self {
        Self::Between {
            expr: Box::new(self),
            low: Box::new(low),
            high: Box::new(high),
            negated: true,
        }
    }

    pub fn like(self, pattern: Self) -> Self {
        Self::Like {
            negated: false,
            expr: Box::new(self),
            pattern: Box::new(pattern),
            escape_char: None,
            case_insensitive: false,
        }
    }

    pub fn ilike(self, pattern: Self) -> Self {
        Self::Like {
            negated: false,
            expr: Box::new(self),
            pattern: Box::new(pattern),
            escape_char: None,
            case_insensitive: true,
        }
    }

    pub fn data_type(&self, ctx: &TypeEvalContext<'_>) -> PlanResult<ArrowDataType> {
        Ok(self.infer_field(ctx)?.data_type().clone())
    }

    pub fn nullable(&self, ctx: &TypeEvalContext<'_>) -> PlanResult<bool> {
        Ok(self.infer_field(ctx)?.is_nullable())
    }

    pub fn field(self, name: &str) -> Self {
        udf_fn::get_field(self, lit(name))
    }

    pub fn is_null_literal(&self, ctx: &TypeEvalContext<'_>) -> bool {
        self.as_literal(ctx).is_some_and(ScalarValue::is_null)
    }

    pub fn as_str_literal<'a>(&'a self, ctx: &'a TypeEvalContext<'a>) -> Option<&'a str> {
        self.as_literal(ctx).and_then(|v| v.try_as_str().flatten())
    }

    pub fn uses_lambda_param(&self, param: &str) -> bool {
        match self {
            Self::Lambda { params, body } => {
                if params.iter().any(|p| p == param) {
                    false
                } else {
                    body.uses_lambda_param(param)
                }
            }
            Self::LambdaVar { name, .. } => name == param,
            Self::Arg(_) | Self::Literal(_) => false,
            Self::Binary { left, right, .. } => {
                left.uses_lambda_param(param) || right.uses_lambda_param(param)
            }
            Self::Negative(e)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::IsNotNull(e)
            | Self::IsTrue(e)
            | Self::IsNotTrue(e)
            | Self::IsFalse(e)
            | Self::IsNotFalse(e)
            | Self::Cast { expr: e, .. }
            | Self::Alias { expr: e, .. }
            | Self::WithMetadata { expr: e, .. } => e.uses_lambda_param(param),
            Self::Case {
                expr,
                when_then,
                else_expr,
            } => {
                expr.as_ref().is_some_and(|e| e.uses_lambda_param(param))
                    || when_then
                        .iter()
                        .any(|(w, t)| w.uses_lambda_param(param) || t.uses_lambda_param(param))
                    || else_expr
                        .as_ref()
                        .is_some_and(|e| e.uses_lambda_param(param))
            }
            Self::InList { expr, list, .. } => {
                expr.uses_lambda_param(param) || list.iter().any(|e| e.uses_lambda_param(param))
            }
            Self::Between {
                expr, low, high, ..
            } => {
                expr.uses_lambda_param(param)
                    || low.uses_lambda_param(param)
                    || high.uses_lambda_param(param)
            }
            Self::Like { expr, pattern, .. } => {
                expr.uses_lambda_param(param) || pattern.uses_lambda_param(param)
            }
            Self::ScalarUdf { args, .. }
            | Self::HigherOrderUdf { args, .. }
            | Self::WindowUdf { args, .. } => args.iter().any(|a| a.uses_lambda_param(param)),
            Self::AggregateUdf {
                args, extra_filter, ..
            } => {
                args.iter().any(|a| a.uses_lambda_param(param))
                    || extra_filter
                        .as_ref()
                        .is_some_and(|f| f.uses_lambda_param(param))
            }
        }
    }

    pub fn is_volatile(&self) -> bool {
        match self {
            Self::ScalarUdf { udf, args } => {
                udf.signature().volatility == Volatility::Volatile
                    || args.iter().any(Self::is_volatile)
            }
            Self::HigherOrderUdf { udf, args } => {
                udf.signature().volatility == Volatility::Volatile
                    || args.iter().any(Self::is_volatile)
            }
            Self::Arg(_) | Self::Literal(_) | Self::LambdaVar { .. } => false,
            Self::Lambda { body, .. } => body.is_volatile(),
            Self::Binary { left, right, .. } => left.is_volatile() || right.is_volatile(),
            Self::Negative(e)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::IsNotNull(e)
            | Self::IsTrue(e)
            | Self::IsNotTrue(e)
            | Self::IsFalse(e)
            | Self::IsNotFalse(e)
            | Self::Cast { expr: e, .. }
            | Self::Alias { expr: e, .. }
            | Self::WithMetadata { expr: e, .. } => e.is_volatile(),
            Self::Case {
                expr,
                when_then,
                else_expr,
            } => {
                expr.as_ref().is_some_and(|e| e.is_volatile())
                    || when_then
                        .iter()
                        .any(|(w, t)| w.is_volatile() || t.is_volatile())
                    || else_expr.as_ref().is_some_and(|e| e.is_volatile())
            }
            Self::InList { expr, list, .. } => {
                expr.is_volatile() || list.iter().any(Self::is_volatile)
            }
            Self::Between {
                expr, low, high, ..
            } => expr.is_volatile() || low.is_volatile() || high.is_volatile(),
            Self::Like { expr, pattern, .. } => expr.is_volatile() || pattern.is_volatile(),
            Self::AggregateUdf {
                args, extra_filter, ..
            } => {
                args.iter().any(Self::is_volatile)
                    || extra_filter.as_ref().is_some_and(|f| f.is_volatile())
            }
            Self::WindowUdf { args, .. } => args.iter().any(Self::is_volatile),
        }
    }

    pub fn has_non_constant_arg(&self, ctx: &TypeEvalContext<'_>) -> bool {
        match self {
            Self::Arg(i) => ctx.arg_constants.get(*i).and_then(|c| c.as_ref()).is_none(),
            Self::Literal(_) | Self::LambdaVar { .. } => false,
            Self::Lambda { body, .. } => body.has_non_constant_arg(ctx),
            Self::Binary { left, right, .. } => {
                left.has_non_constant_arg(ctx) || right.has_non_constant_arg(ctx)
            }
            Self::Negative(e)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::IsNotNull(e)
            | Self::IsTrue(e)
            | Self::IsNotTrue(e)
            | Self::IsFalse(e)
            | Self::IsNotFalse(e)
            | Self::Cast { expr: e, .. }
            | Self::Alias { expr: e, .. }
            | Self::WithMetadata { expr: e, .. } => e.has_non_constant_arg(ctx),
            Self::Case {
                expr,
                when_then,
                else_expr,
            } => {
                expr.as_ref().is_some_and(|e| e.has_non_constant_arg(ctx))
                    || when_then
                        .iter()
                        .any(|(w, t)| w.has_non_constant_arg(ctx) || t.has_non_constant_arg(ctx))
                    || else_expr
                        .as_ref()
                        .is_some_and(|e| e.has_non_constant_arg(ctx))
            }
            Self::InList { expr, list, .. } => {
                expr.has_non_constant_arg(ctx) || list.iter().any(|e| e.has_non_constant_arg(ctx))
            }
            Self::Between {
                expr, low, high, ..
            } => {
                expr.has_non_constant_arg(ctx)
                    || low.has_non_constant_arg(ctx)
                    || high.has_non_constant_arg(ctx)
            }
            Self::Like { expr, pattern, .. } => {
                expr.has_non_constant_arg(ctx) || pattern.has_non_constant_arg(ctx)
            }
            Self::ScalarUdf { args, .. }
            | Self::HigherOrderUdf { args, .. }
            | Self::WindowUdf { args, .. } => args.iter().any(|a| a.has_non_constant_arg(ctx)),
            Self::AggregateUdf {
                args, extra_filter, ..
            } => {
                args.iter().any(|a| a.has_non_constant_arg(ctx))
                    || extra_filter
                        .as_ref()
                        .is_some_and(|f| f.has_non_constant_arg(ctx))
            }
        }
    }

    pub fn contains_udf_named(&self, target_name: &str) -> bool {
        match self {
            Self::ScalarUdf { udf, args } => {
                udf.name() == target_name || args.iter().any(|a| a.contains_udf_named(target_name))
            }
            Self::HigherOrderUdf { args, .. } | Self::WindowUdf { args, .. } => {
                args.iter().any(|a| a.contains_udf_named(target_name))
            }
            Self::AggregateUdf {
                args, extra_filter, ..
            } => {
                args.iter().any(|a| a.contains_udf_named(target_name))
                    || extra_filter
                        .as_ref()
                        .is_some_and(|f| f.contains_udf_named(target_name))
            }
            Self::Arg(_) | Self::Literal(_) | Self::LambdaVar { .. } => false,
            Self::Lambda { body, .. } => body.contains_udf_named(target_name),
            Self::Binary { left, right, .. } => {
                left.contains_udf_named(target_name) || right.contains_udf_named(target_name)
            }
            Self::Negative(e)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::IsNotNull(e)
            | Self::IsTrue(e)
            | Self::IsNotTrue(e)
            | Self::IsFalse(e)
            | Self::IsNotFalse(e)
            | Self::Cast { expr: e, .. }
            | Self::Alias { expr: e, .. }
            | Self::WithMetadata { expr: e, .. } => e.contains_udf_named(target_name),
            Self::Case {
                expr,
                when_then,
                else_expr,
            } => {
                expr.as_ref()
                    .is_some_and(|e| e.contains_udf_named(target_name))
                    || when_then.iter().any(|(w, t)| {
                        w.contains_udf_named(target_name) || t.contains_udf_named(target_name)
                    })
                    || else_expr
                        .as_ref()
                        .is_some_and(|e| e.contains_udf_named(target_name))
            }
            Self::InList { expr, list, .. } => {
                expr.contains_udf_named(target_name)
                    || list.iter().any(|e| e.contains_udf_named(target_name))
            }
            Self::Between {
                expr, low, high, ..
            } => {
                expr.contains_udf_named(target_name)
                    || low.contains_udf_named(target_name)
                    || high.contains_udf_named(target_name)
            }
            Self::Like { expr, pattern, .. } => {
                expr.contains_udf_named(target_name) || pattern.contains_udf_named(target_name)
            }
        }
    }

    pub fn contains_python_udf(&self) -> bool {
        match self {
            Self::ScalarUdf { udf, args } => {
                udf.inner()
                    .downcast_ref::<sail_python_udf::udf::pyspark_udf::PySparkUDF>()
                    .is_some()
                    || args.iter().any(Self::contains_python_udf)
            }
            Self::HigherOrderUdf { args, .. } | Self::WindowUdf { args, .. } => {
                args.iter().any(Self::contains_python_udf)
            }
            Self::AggregateUdf {
                args, extra_filter, ..
            } => {
                args.iter().any(Self::contains_python_udf)
                    || extra_filter
                        .as_ref()
                        .is_some_and(|f| f.contains_python_udf())
            }
            Self::Arg(_) | Self::Literal(_) | Self::LambdaVar { .. } => false,
            Self::Lambda { body, .. } => body.contains_python_udf(),
            Self::Binary { left, right, .. } => {
                left.contains_python_udf() || right.contains_python_udf()
            }
            Self::Negative(e)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::IsNotNull(e)
            | Self::IsTrue(e)
            | Self::IsNotTrue(e)
            | Self::IsFalse(e)
            | Self::IsNotFalse(e)
            | Self::Cast { expr: e, .. }
            | Self::Alias { expr: e, .. }
            | Self::WithMetadata { expr: e, .. } => e.contains_python_udf(),
            Self::Case {
                expr,
                when_then,
                else_expr,
            } => {
                expr.as_ref().is_some_and(|e| e.contains_python_udf())
                    || when_then
                        .iter()
                        .any(|(w, t)| w.contains_python_udf() || t.contains_python_udf())
                    || else_expr.as_ref().is_some_and(|e| e.contains_python_udf())
            }
            Self::InList { expr, list, .. } => {
                expr.contains_python_udf() || list.iter().any(Self::contains_python_udf)
            }
            Self::Between {
                expr, low, high, ..
            } => {
                expr.contains_python_udf()
                    || low.contains_python_udf()
                    || high.contains_python_udf()
            }
            Self::Like { expr, pattern, .. } => {
                expr.contains_python_udf() || pattern.contains_python_udf()
            }
        }
    }

    /// Infers the Arrow `Field` produced by this expression directly on Arrow types,
    /// applying UDF/binary/CASE type coercion rules without `datafusion_expr::Expr` or `DFSchema`.
    pub fn infer_field(&self, ctx: &TypeEvalContext<'_>) -> PlanResult<FieldRef> {
        match self {
            Self::Arg(i) => ctx
                .arg_fields
                .get(*i)
                .cloned()
                .ok_or_else(|| PlanError::internal(format!("argument index {i} out of bounds"))),
            Self::Literal(v) => Ok(Arc::new(Field::new("", v.data_type(), v.is_null()))),
            Self::Alias { expr, name } => {
                let inner = expr.infer_field(ctx)?;
                Ok(Arc::new(inner.as_ref().clone().with_name(name.clone())))
            }
            Self::WithMetadata { expr, metadata } => {
                let inner = expr.infer_field(ctx)?;
                let mut merged = inner.metadata().clone();
                merged.extend(metadata.iter().map(|(k, v)| (k.clone(), v.clone())));
                Ok(Arc::new(inner.as_ref().clone().with_metadata(merged)))
            }
            Self::Binary { left, op, right } => {
                let lf = left.infer_field(ctx)?;
                let rf = right.infer_field(ctx)?;
                let dt =
                    binary_result_type(lf.data_type(), *op, rf.data_type(), ctx.session_timezone)?;
                let nullable = match op {
                    Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => false,
                    _ => lf.is_nullable() || rf.is_nullable(),
                };
                Ok(Arc::new(Field::new("", dt, nullable)))
            }
            Self::Negative(inner) => {
                let f = inner.infer_field(ctx)?;
                Ok(Arc::new(Field::new(
                    "",
                    f.data_type().clone(),
                    f.is_nullable(),
                )))
            }
            Self::Not(inner) => {
                let f = inner.infer_field(ctx)?;
                Ok(Arc::new(Field::new(
                    "",
                    ArrowDataType::Boolean,
                    f.is_nullable(),
                )))
            }
            Self::IsNull(_)
            | Self::IsNotNull(_)
            | Self::IsTrue(_)
            | Self::IsNotTrue(_)
            | Self::IsFalse(_)
            | Self::IsNotFalse(_) => Ok(Arc::new(Field::new("", ArrowDataType::Boolean, false))),
            Self::Cast {
                expr,
                data_type,
                safe,
            } => {
                let inner = expr.infer_field(ctx)?;
                let nullable = *safe || inner.is_nullable();
                Ok(Arc::new(Field::new("", data_type.clone(), nullable)))
            }
            Self::Case {
                when_then,
                else_expr,
                ..
            } => {
                let mut branch_fields = Vec::with_capacity(when_then.len() + 1);
                for (_, then_expr) in when_then {
                    branch_fields.push(then_expr.infer_field(ctx)?);
                }
                if let Some(el) = else_expr {
                    branch_fields.push(el.infer_field(ctx)?);
                }
                let common_dt = common_branch_type(&branch_fields, ctx.session_timezone)?;
                let nullable = else_expr.is_none() || branch_fields.iter().any(|f| f.is_nullable());
                Ok(Arc::new(Field::new("", common_dt, nullable)))
            }
            Self::InList { expr, list, .. } => {
                let ef = expr.infer_field(ctx)?;
                let mut nullable = ef.is_nullable();
                for item in list {
                    if item.infer_field(ctx)?.is_nullable() {
                        nullable = true;
                    }
                }
                Ok(Arc::new(Field::new("", ArrowDataType::Boolean, nullable)))
            }
            Self::Between {
                expr, low, high, ..
            } => {
                let nullable = expr.infer_field(ctx)?.is_nullable()
                    || low.infer_field(ctx)?.is_nullable()
                    || high.infer_field(ctx)?.is_nullable();
                Ok(Arc::new(Field::new("", ArrowDataType::Boolean, nullable)))
            }
            Self::Like { expr, pattern, .. } => {
                let nullable =
                    expr.infer_field(ctx)?.is_nullable() || pattern.infer_field(ctx)?.is_nullable();
                Ok(Arc::new(Field::new("", ArrowDataType::Boolean, nullable)))
            }
            Self::ScalarUdf { udf, args } => {
                let raw_fields: Vec<FieldRef> = args
                    .iter()
                    .map(|a| a.infer_field(ctx))
                    .collect::<PlanResult<Vec<_>>>()?;
                let coerced_fields = coerce_scalar_udf_fields(udf, &raw_fields)?;
                let scalar_opts: Vec<Option<ScalarValue>> = args
                    .iter()
                    .enumerate()
                    .map(|(idx, a)| {
                        a.as_literal(ctx).map(|sv| {
                            let target_dt = coerced_fields[idx].data_type();
                            if sv.data_type() == *target_dt {
                                sv.clone()
                            } else {
                                sv.cast_to(target_dt).unwrap_or_else(|_| sv.clone())
                            }
                        })
                    })
                    .collect();
                let scalar_refs: Vec<Option<&ScalarValue>> =
                    scalar_opts.iter().map(|s| s.as_ref()).collect();
                let ret = udf.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &coerced_fields,
                    scalar_arguments: &scalar_refs,
                })?;
                Ok(ret)
            }
            Self::HigherOrderUdf { udf, args } => {
                let (arg_fields, _) = resolve_higher_order_args(udf, args, ctx)?;
                let scalar_opts: Vec<Option<ScalarValue>> =
                    args.iter().map(|a| a.as_literal(ctx).cloned()).collect();
                let scalar_refs: Vec<Option<&ScalarValue>> =
                    scalar_opts.iter().map(|s| s.as_ref()).collect();
                let ret = udf.return_field_from_args(HigherOrderReturnFieldArgs {
                    arg_fields: &arg_fields,
                    scalar_arguments: &scalar_refs,
                })?;
                Ok(ret)
            }
            Self::Lambda { body, .. } => body.infer_field(ctx),
            Self::LambdaVar { name, field } => {
                if let Some(f) = ctx.lookup_lambda_var(name) {
                    Ok(Arc::clone(f))
                } else if let Some(f) = field {
                    Ok(Arc::clone(f))
                } else {
                    Err(PlanError::internal(format!(
                        "unresolved lambda variable: {name}"
                    )))
                }
            }
            Self::AggregateUdf { udf, args, .. } => {
                let raw_fields: Vec<FieldRef> = args
                    .iter()
                    .map(|a| a.infer_field(ctx))
                    .collect::<PlanResult<Vec<_>>>()?;
                let coerced_fields = coerce_aggregate_udf_fields(udf, &raw_fields)?;
                let ret = udf.return_field(&coerced_fields)?;
                Ok(ret)
            }
            Self::WindowUdf { fun, args, .. } => {
                let raw_fields: Vec<FieldRef> = args
                    .iter()
                    .map(|a| a.infer_field(ctx))
                    .collect::<PlanResult<Vec<_>>>()?;
                match fun {
                    WindowFunctionDefinition::WindowUDF(udwf) => {
                        let coerced_fields = coerce_window_udf_fields(udwf, &raw_fields)?;
                        let field =
                            udwf.field(datafusion_expr::function::WindowUDFFieldArgs::new(
                                &coerced_fields,
                                udwf.name(),
                            ))?;
                        Ok(field)
                    }
                    WindowFunctionDefinition::AggregateUDF(udaf) => {
                        let coerced_fields = coerce_aggregate_udf_fields(udaf, &raw_fields)?;
                        Ok(udaf.return_field(&coerced_fields)?)
                    }
                }
            }
        }
    }

    /// Lowers this expression tree directly to a DataFusion `PhysicalExpr`, inserting
    /// `CastExpr` where coercion is required, with zero `datafusion_expr::Expr` intermediates.
    pub fn to_physical_expr(
        &self,
        ctx: &PhysicalEvalContext<'_>,
    ) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
        let type_ctx = ctx.type_ctx();
        match self {
            Self::Arg(i) => ctx.arg_exprs.get(*i).cloned().ok_or_else(|| {
                PlanBackendError::Admission(format!("argument expression index {i} out of bounds"))
            }),
            Self::Literal(v) => Ok(Arc::new(Literal::new(v.clone()))),
            Self::Alias { expr, .. } | Self::WithMetadata { expr, .. } => {
                expr.to_physical_expr(ctx)
            }
            Self::Binary { left, op, right } => {
                let lf = left.infer_field(&type_ctx)?;
                let rf = right.infer_field(&type_ctx)?;
                let l_phys = left.to_physical_expr(ctx)?;
                let r_phys = right.to_physical_expr(ctx)?;
                let (l_coerced, r_coerced) = coerce_binary_physical(
                    l_phys,
                    lf.data_type(),
                    *op,
                    r_phys,
                    rf.data_type(),
                    ctx.session_timezone,
                )?;
                Ok(Arc::new(BinaryExpr::new(l_coerced, *op, r_coerced)))
            }
            Self::Negative(inner) => {
                let phys = inner.to_physical_expr(ctx)?;
                Ok(Arc::new(NegativeExpr::new(phys)))
            }
            Self::Not(inner) => {
                let f = inner.infer_field(&type_ctx)?;
                let phys = cast_physical_if_needed(
                    inner.to_physical_expr(ctx)?,
                    f.data_type(),
                    &ArrowDataType::Boolean,
                );
                Ok(Arc::new(NotExpr::new(phys)))
            }
            Self::IsNull(inner) => Ok(Arc::new(IsNullExpr::new(inner.to_physical_expr(ctx)?))),
            Self::IsNotNull(inner) => {
                Ok(Arc::new(IsNotNullExpr::new(inner.to_physical_expr(ctx)?)))
            }
            Self::IsTrue(inner) => {
                let phys = inner.to_physical_expr(ctx)?;
                let is_not_null: Arc<dyn PhysicalExpr> = Arc::new(IsNotNullExpr::new(Arc::clone(&phys)));
                let eq_true: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    phys,
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
                ));
                Ok(Arc::new(BinaryExpr::new(is_not_null, Operator::And, eq_true)))
            }
            Self::IsNotTrue(inner) => {
                let is_true = Self::IsTrue(inner.clone()).to_physical_expr(ctx)?;
                Ok(Arc::new(NotExpr::new(is_true)))
            }
            Self::IsFalse(inner) => {
                let phys = inner.to_physical_expr(ctx)?;
                let is_not_null: Arc<dyn PhysicalExpr> = Arc::new(IsNotNullExpr::new(Arc::clone(&phys)));
                let eq_false: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    phys,
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                ));
                Ok(Arc::new(BinaryExpr::new(is_not_null, Operator::And, eq_false)))
            }
            Self::IsNotFalse(inner) => {
                let is_false = Self::IsFalse(inner.clone()).to_physical_expr(ctx)?;
                Ok(Arc::new(NotExpr::new(is_false)))
            }
            Self::Cast {
                expr,
                data_type,
                safe,
            } => {
                let phys = expr.to_physical_expr(ctx)?;
                if *safe {
                    Ok(Arc::new(TryCastExpr::new(phys, data_type.clone())))
                } else {
                    Ok(Arc::new(CastExpr::new(phys, data_type.clone(), None)))
                }
            }
            Self::Case {
                expr,
                when_then,
                else_expr,
            } => {
                let base_field = expr
                    .as_ref()
                    .map(|e| e.infer_field(&type_ctx))
                    .transpose()?;
                let mut base_phys = expr
                    .as_ref()
                    .map(|e| e.to_physical_expr(ctx))
                    .transpose()?;

                let mut branch_fields = Vec::with_capacity(when_then.len() + 1);
                for (_, t) in when_then {
                    branch_fields.push(t.infer_field(&type_ctx)?);
                }
                if let Some(el) = else_expr {
                    branch_fields.push(el.infer_field(&type_ctx)?);
                }
                let target_then_dt = common_branch_type(&branch_fields, ctx.session_timezone)?;

                let when_target_dt = if let Some(bf) = &base_field {
                    let mut when_fields = vec![Arc::clone(bf)];
                    for (w, _) in when_then {
                        when_fields.push(w.infer_field(&type_ctx)?);
                    }
                    let common = common_branch_type(&when_fields, ctx.session_timezone)?;
                    if let Some(bp) = base_phys.take() {
                        base_phys = Some(cast_physical_if_needed(bp, bf.data_type(), &common));
                    }
                    Some(common)
                } else {
                    None
                };

                let mut phys_pairs = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    let wf = w.infer_field(&type_ctx)?;
                    let tf = t.infer_field(&type_ctx)?;
                    let wp = w.to_physical_expr(ctx)?;
                    let wp = match &when_target_dt {
                        Some(dt) => cast_physical_if_needed(wp, wf.data_type(), dt),
                        None => cast_physical_if_needed(wp, wf.data_type(), &ArrowDataType::Boolean),
                    };
                    let tp = cast_physical_if_needed(
                        t.to_physical_expr(ctx)?,
                        tf.data_type(),
                        &target_then_dt,
                    );
                    phys_pairs.push((wp, tp));
                }
                let phys_else = match else_expr {
                    Some(el) => {
                        let ef = el.infer_field(&type_ctx)?;
                        Some(cast_physical_if_needed(
                            el.to_physical_expr(ctx)?,
                            ef.data_type(),
                            &target_then_dt,
                        ))
                    }
                    None => None,
                };
                Ok(Arc::new(CaseExpr::try_new(
                    base_phys,
                    phys_pairs,
                    phys_else,
                )?))
            }
            Self::InList {
                expr,
                list,
                negated,
            } => {
                let ef = expr.infer_field(&type_ctx)?;
                let mut all_fields = vec![Arc::clone(&ef)];
                for item in list {
                    all_fields.push(item.infer_field(&type_ctx)?);
                }
                let target_dt = common_branch_type(&all_fields, ctx.session_timezone)?;
                let ep = cast_physical_if_needed(
                    expr.to_physical_expr(ctx)?,
                    ef.data_type(),
                    &target_dt,
                );
                let mut phys_list = Vec::with_capacity(list.len());
                for (idx, item) in list.iter().enumerate() {
                    let item_p = cast_physical_if_needed(
                        item.to_physical_expr(ctx)?,
                        all_fields[idx + 1].data_type(),
                        &target_dt,
                    );
                    phys_list.push(item_p);
                }
                Ok(Arc::new(InListExpr::try_new(
                    ep,
                    phys_list,
                    *negated,
                    ctx.input_schema,
                )?))
            }
            Self::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let ge = Self::Binary {
                    left: expr.clone(),
                    op: Operator::GtEq,
                    right: low.clone(),
                };
                let le = Self::Binary {
                    left: expr.clone(),
                    op: Operator::LtEq,
                    right: high.clone(),
                };
                let combined = Self::Binary {
                    left: Box::new(ge),
                    op: Operator::And,
                    right: Box::new(le),
                };
                if *negated {
                    Self::Not(Box::new(combined)).to_physical_expr(ctx)
                } else {
                    combined.to_physical_expr(ctx)
                }
            }
            Self::Like {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            } => {
                let ef = expr.infer_field(&type_ctx)?;
                let pf = pattern.infer_field(&type_ctx)?;
                let target_dt =
                    like_coercion(ef.data_type(), pf.data_type()).unwrap_or(ArrowDataType::Utf8);
                let ep = cast_physical_if_needed(
                    expr.to_physical_expr(ctx)?,
                    ef.data_type(),
                    &target_dt,
                );
                let pp = cast_physical_if_needed(
                    pattern.to_physical_expr(ctx)?,
                    pf.data_type(),
                    &target_dt,
                );
                let _ = escape_char;
                let like_expr = LikeExpr::new(*negated, *case_insensitive, ep, pp);
                Ok(Arc::new(like_expr))
            }
            Self::ScalarUdf { udf, args } => {
                if let Some(ts_now) = udf
                    .inner()
                    .downcast_ref::<sail_function::scalar::datetime::timestamp_now::TimestampNow>()
                {
                    let tz: Option<Arc<str>> = Some(Arc::from(ts_now.session_timezone()));
                    let scalar = if ctx.operation_timestamp_microseconds > 0 {
                        let micros = ctx.operation_timestamp_microseconds;
                        match ts_now.time_unit() {
                            arrow::datatypes::TimeUnit::Second => {
                                ScalarValue::TimestampSecond(Some(micros / 1_000_000), tz)
                            }
                            arrow::datatypes::TimeUnit::Millisecond => {
                                ScalarValue::TimestampMillisecond(Some(micros / 1_000), tz)
                            }
                            arrow::datatypes::TimeUnit::Microsecond => {
                                ScalarValue::TimestampMicrosecond(Some(micros), tz)
                            }
                            arrow::datatypes::TimeUnit::Nanosecond => {
                                ScalarValue::TimestampNanosecond(
                                    Some(micros.saturating_mul(1_000)),
                                    tz,
                                )
                            }
                        }
                    } else {
                        let elapsed = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default();
                        match ts_now.time_unit() {
                            arrow::datatypes::TimeUnit::Second => {
                                ScalarValue::TimestampSecond(Some(elapsed.as_secs() as i64), tz)
                            }
                            arrow::datatypes::TimeUnit::Millisecond => {
                                ScalarValue::TimestampMillisecond(
                                    Some(elapsed.as_millis() as i64),
                                    tz,
                                )
                            }
                            arrow::datatypes::TimeUnit::Microsecond => {
                                ScalarValue::TimestampMicrosecond(
                                    Some(elapsed.as_micros() as i64),
                                    tz,
                                )
                            }
                            arrow::datatypes::TimeUnit::Nanosecond => {
                                ScalarValue::TimestampNanosecond(
                                    Some(elapsed.as_nanos() as i64),
                                    tz,
                                )
                            }
                        }
                    };
                    return Ok(Arc::new(Literal::new(scalar)));
                }
                let raw_fields: Vec<FieldRef> = args
                    .iter()
                    .map(|a| a.infer_field(&type_ctx))
                    .collect::<PlanResult<Vec<_>>>()?;
                let coerced_fields = coerce_scalar_udf_fields(udf, &raw_fields)?;
                let mut phys_args = Vec::with_capacity(args.len());
                let mut scalar_opts = Vec::with_capacity(args.len());
                for (idx, arg) in args.iter().enumerate() {
                    let phys = arg.to_physical_expr(ctx)?;
                    let coerced = cast_physical_if_needed(
                        phys,
                        raw_fields[idx].data_type(),
                        coerced_fields[idx].data_type(),
                    );
                    phys_args.push(coerced);
                    scalar_opts.push(arg.as_literal(&type_ctx).map(|sv| {
                        let target_dt = coerced_fields[idx].data_type();
                        if sv.data_type() == *target_dt {
                            sv.clone()
                        } else {
                            sv.cast_to(target_dt).unwrap_or_else(|_| sv.clone())
                        }
                    }));
                }
                let scalar_refs: Vec<Option<&ScalarValue>> =
                    scalar_opts.iter().map(|s| s.as_ref()).collect();
                let return_field = udf.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &coerced_fields,
                    scalar_arguments: &scalar_refs,
                })?;
                Ok(Arc::new(ScalarFunctionExpr::new(
                    udf.name(),
                    Arc::clone(udf),
                    phys_args,
                    return_field,
                    Arc::clone(&ctx.config_options),
                )))
            }
            Self::HigherOrderUdf { udf, args } => {
                let (coerced_fields, lambda_param_lists) =
                    resolve_higher_order_args(udf, args, &type_ctx)?;
                let mut value_phys_args: Vec<Option<Arc<dyn PhysicalExpr>>> =
                    Vec::with_capacity(args.len());
                let mut actual_progress_fields: Vec<ValueOrLambda<FieldRef, Option<FieldRef>>> =
                    Vec::with_capacity(args.len());
                for (idx, arg) in args.iter().enumerate() {
                    match arg {
                        Self::Lambda { .. } => {
                            value_phys_args.push(None);
                            actual_progress_fields.push(ValueOrLambda::Lambda(None));
                        }
                        _ => {
                            let raw_field = arg.infer_field(&type_ctx)?;
                            let phys = arg.to_physical_expr(ctx)?;
                            let target_dt = match &coerced_fields[idx] {
                                ValueOrLambda::Value(f) => f.data_type(),
                                ValueOrLambda::Lambda(f) => f.data_type(),
                            };
                            let phys =
                                cast_physical_if_needed(phys, raw_field.data_type(), target_dt);
                            let actual_field = phys.return_field(ctx.input_schema)?;
                            actual_progress_fields.push(ValueOrLambda::Value(actual_field));
                            value_phys_args.push(Some(phys));
                        }
                    }
                }
                let actual_param_lists =
                    match udf.lambda_parameters(0, &actual_progress_fields) {
                        Ok(LambdaParametersProgress::Complete(lists)) => lists,
                        _ => lambda_param_lists,
                    };
                let mut lambda_iter = actual_param_lists.into_iter();
                let mut phys_args = Vec::with_capacity(args.len());
                for (idx, arg) in args.iter().enumerate() {
                    match arg {
                        Self::Lambda { params, body } => {
                            let param_fields = lambda_iter.next().ok_or_else(|| {
                                PlanBackendError::Admission(format!(
                                    "{} missing lambda parameter fields",
                                    udf.name()
                                ))
                            })?;
                            let effective_params: Vec<String> = params
                                .iter()
                                .map(|name| {
                                    if !body.uses_lambda_param(name)
                                        && (ctx.input_schema.index_of(name).is_ok()
                                            || ctx.lambda_vars.iter().any(|(n, _, _)| n == name))
                                    {
                                        let mut fresh = name.clone();
                                        while ctx.input_schema.index_of(&fresh).is_ok()
                                            || ctx.lambda_vars.iter().any(|(n, _, _)| n == &fresh)
                                        {
                                            fresh.push('_');
                                        }
                                        fresh
                                    } else {
                                        name.clone()
                                    }
                                })
                                .collect();
                            let bindings: Vec<(String, FieldRef)> = effective_params
                                .iter()
                                .zip(param_fields)
                                .map(|(name, f)| {
                                    (
                                        name.clone(),
                                        Arc::new(f.as_ref().clone().with_name(name.clone())),
                                    )
                                })
                                .collect();
                            let base_len = ctx.input_schema.fields().len() + ctx.lambda_vars.len();
                            let lambda_ctx = ctx.with_lambda_vars(bindings.clone());
                            let raw_body_phys = body.to_physical_expr(&lambda_ctx)?;
                            let body_phys = reconcile_lambda_variable_fields(
                                raw_body_phys,
                                base_len,
                                &bindings,
                            )?;
                            phys_args.push(physical_lambda(effective_params, body_phys)?);
                        }
                        _ => {
                            let phys = value_phys_args[idx].take().ok_or_else(|| {
                                PlanBackendError::Admission(format!(
                                    "{} missing physical argument at index {idx}",
                                    udf.name()
                                ))
                            })?;
                            phys_args.push(phys);
                        }
                    }
                }
                Ok(Arc::new(HigherOrderFunctionExpr::try_new_with_schema(
                    Arc::clone(udf),
                    phys_args,
                    ctx.input_schema,
                    Arc::clone(&ctx.config_options),
                )?))
            }
            Self::Lambda { params, body } => {
                let body_phys = body.to_physical_expr(ctx)?;
                Ok(physical_lambda(params.clone(), body_phys)?)
            }
            Self::LambdaVar { name, .. } => {
                let (index, field) = ctx.lookup_lambda_var(name).ok_or_else(|| {
                    PlanBackendError::Admission(format!("unresolved lambda variable: {name}"))
                })?;
                Ok(Arc::new(LambdaVariable::new(index, field)))
            }
            Self::AggregateUdf { .. } | Self::WindowUdf { .. } => {
                Err(PlanBackendError::Unsupported(
                    "aggregate or window expression cannot be lowered as a scalar physical expression"
                        .to_string(),
                ))
            }
        }
    }
}

type ResolvedHigherOrderArgs = (Vec<ValueOrLambda<FieldRef, FieldRef>>, Vec<Vec<FieldRef>>);

fn resolve_higher_order_args(
    udf: &HigherOrderUDF,
    args: &[FunctionExpr],
    ctx: &TypeEvalContext<'_>,
) -> PlanResult<ResolvedHigherOrderArgs> {
    let mut progress_fields: Vec<ValueOrLambda<FieldRef, Option<FieldRef>>> =
        Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            FunctionExpr::Lambda { .. } => progress_fields.push(ValueOrLambda::Lambda(None)),
            _ => progress_fields.push(ValueOrLambda::Value(arg.infer_field(ctx)?)),
        }
    }

    let mut step = 0usize;
    let resolved_params: Vec<Vec<FieldRef>>;
    let mut resolved_lambda_returns: Vec<Option<FieldRef>> = args
        .iter()
        .filter(|a| matches!(a, FunctionExpr::Lambda { .. }))
        .map(|_| None)
        .collect();

    loop {
        match udf.lambda_parameters(step, &progress_fields)? {
            LambdaParametersProgress::Complete(params) => {
                resolved_params = params;
                break;
            }
            LambdaParametersProgress::Partial(partial_params) => {
                let mut lambda_i = 0usize;
                for (arg_i, arg) in args.iter().enumerate() {
                    if let FunctionExpr::Lambda {
                        params: pnames,
                        body,
                    } = arg
                    {
                        if let Some(Some(param_fields)) = partial_params.get(lambda_i)
                            && resolved_lambda_returns[lambda_i].is_none()
                        {
                            let bindings: Vec<(String, FieldRef)> = pnames
                                .iter()
                                .zip(param_fields.iter())
                                .map(|(name, f)| {
                                    (
                                        name.clone(),
                                        Arc::new(f.as_ref().clone().with_name(name.clone())),
                                    )
                                })
                                .collect();
                            let lctx = ctx.with_lambda_vars(bindings);
                            let ret = body.infer_field(&lctx)?;
                            resolved_lambda_returns[lambda_i] = Some(Arc::clone(&ret));
                            progress_fields[arg_i] = ValueOrLambda::Lambda(Some(ret));
                        }
                        lambda_i += 1;
                    }
                }
                step += 1;
                if step > args.len() + 2 {
                    return Err(PlanError::internal(format!(
                        "{}: failed to resolve lambda parameters",
                        udf.name()
                    )));
                }
            }
        }
    }

    let mut raw_arg_fields: Vec<ValueOrLambda<FieldRef, FieldRef>> = Vec::with_capacity(args.len());
    let mut lambda_i = 0usize;
    for (arg_i, arg) in args.iter().enumerate() {
        match arg {
            FunctionExpr::Lambda {
                params: pnames,
                body,
            } => {
                let ret = if let Some(cached) = resolved_lambda_returns
                    .get(lambda_i)
                    .and_then(|r| r.as_ref())
                {
                    Arc::clone(cached)
                } else {
                    let param_fields = resolved_params.get(lambda_i).ok_or_else(|| {
                        PlanError::internal(format!(
                            "{}: missing lambda parameters at index {lambda_i}",
                            udf.name()
                        ))
                    })?;
                    let bindings: Vec<(String, FieldRef)> = pnames
                        .iter()
                        .zip(param_fields.iter())
                        .map(|(name, f)| {
                            (
                                name.clone(),
                                Arc::new(f.as_ref().clone().with_name(name.clone())),
                            )
                        })
                        .collect();
                    let lctx = ctx.with_lambda_vars(bindings);
                    body.infer_field(&lctx)?
                };
                raw_arg_fields.push(ValueOrLambda::Lambda(ret));
                lambda_i += 1;
            }
            _ => match &progress_fields[arg_i] {
                ValueOrLambda::Value(f) => raw_arg_fields.push(ValueOrLambda::Value(Arc::clone(f))),
                ValueOrLambda::Lambda(_) => unreachable!(),
            },
        }
    }

    let coerced_arg_fields =
        value_fields_with_higher_order_udf(&raw_arg_fields, udf).unwrap_or(raw_arg_fields);

    Ok((coerced_arg_fields, resolved_params))
}

pub fn coerce_scalar_udf_fields(
    udf: &ScalarUDF,
    raw_fields: &[FieldRef],
) -> PlanResult<Vec<FieldRef>> {
    match fields_with_udf(raw_fields, udf) {
        Ok(coerced) => Ok(coerced),
        Err(_) => Ok(raw_fields.to_vec()),
    }
}

fn restore_unchanged_field_metadata(
    raw_fields: &[FieldRef],
    coerced: Vec<FieldRef>,
) -> Vec<FieldRef> {
    raw_fields
        .iter()
        .zip(coerced)
        .map(|(raw, out)| {
            if out.data_type() == raw.data_type()
                && out.metadata().is_empty()
                && !raw.metadata().is_empty()
            {
                Arc::new(out.as_ref().clone().with_metadata(raw.metadata().clone()))
            } else {
                out
            }
        })
        .collect()
}

pub fn coerce_aggregate_udf_fields(
    udf: &AggregateUDF,
    raw_fields: &[FieldRef],
) -> PlanResult<Vec<FieldRef>> {
    match fields_with_udf(raw_fields, udf) {
        Ok(coerced) => Ok(restore_unchanged_field_metadata(raw_fields, coerced)),
        Err(_) => Ok(raw_fields.to_vec()),
    }
}

pub fn coerce_window_udf_fields(
    udf: &datafusion_expr::WindowUDF,
    raw_fields: &[FieldRef],
) -> PlanResult<Vec<FieldRef>> {
    match fields_with_udf(raw_fields, udf) {
        Ok(coerced) => Ok(restore_unchanged_field_metadata(raw_fields, coerced)),
        Err(_) => Ok(raw_fields.to_vec()),
    }
}

pub fn cast_physical_if_needed(
    expr: Arc<dyn PhysicalExpr>,
    from: &ArrowDataType,
    to: &ArrowDataType,
) -> Arc<dyn PhysicalExpr> {
    if from == to {
        expr
    } else {
        Arc::new(CastExpr::new(expr, to.clone(), None))
    }
}

fn binary_result_type(
    left: &ArrowDataType,
    op: Operator,
    right: &ArrowDataType,
    session_timezone: &str,
) -> PlanResult<ArrowDataType> {
    if matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
            | Operator::And
            | Operator::Or
            | Operator::RegexMatch
            | Operator::RegexIMatch
            | Operator::RegexNotMatch
            | Operator::RegexNotIMatch
    ) {
        return Ok(ArrowDataType::Boolean);
    }
    if op == Operator::StringConcat {
        return Ok(
            if matches!(left, ArrowDataType::LargeUtf8) || matches!(right, ArrowDataType::LargeUtf8)
            {
                ArrowDataType::LargeUtf8
            } else {
                ArrowDataType::Utf8
            },
        );
    }
    let mut coercer = BinaryTypeCoercer::new(left, &op, right);
    if !session_timezone.is_empty() {
        coercer = coercer.with_session_time_zone(Some(session_timezone));
    }
    match coercer.get_result_type() {
        Ok(dt) => Ok(dt),
        Err(_) => Ok(left.clone()),
    }
}

fn coerce_binary_physical(
    left: Arc<dyn PhysicalExpr>,
    left_dt: &ArrowDataType,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
    right_dt: &ArrowDataType,
    session_timezone: &str,
) -> PlanBackendResult<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> {
    if matches!(op, Operator::And | Operator::Or) {
        return Ok((
            cast_physical_if_needed(left, left_dt, &ArrowDataType::Boolean),
            cast_physical_if_needed(right, right_dt, &ArrowDataType::Boolean),
        ));
    }
    let mut coercer = BinaryTypeCoercer::new(left_dt, &op, right_dt);
    if !session_timezone.is_empty() {
        coercer = coercer.with_session_time_zone(Some(session_timezone));
    }
    if let Ok((target_l, target_r)) = coercer.get_input_types() {
        return Ok((
            cast_physical_if_needed(left, left_dt, &target_l),
            cast_physical_if_needed(right, right_dt, &target_r),
        ));
    }
    Ok((left, right))
}

pub fn common_branch_type(
    fields: &[FieldRef],
    session_timezone: &str,
) -> PlanResult<ArrowDataType> {
    let tz: Option<&str> = (!session_timezone.is_empty()).then_some(session_timezone);
    let mut acc: Option<ArrowDataType> = None;
    for f in fields {
        let dt = f.data_type();
        if matches!(dt, ArrowDataType::Null) {
            continue;
        }
        acc = Some(match acc {
            None => dt.clone(),
            Some(prev) if prev == *dt => prev,
            Some(prev) => comparison_coercion_with_session_timezone(&prev, dt, tz).unwrap_or(prev),
        });
    }
    Ok(acc.unwrap_or(ArrowDataType::Null))
}

// Arithmetic and bitwise operator overloads for ergonomic contract authoring.

impl Add for FunctionExpr {
    type Output = Self;
    fn add(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Plus,
            right: Box::new(rhs),
        }
    }
}

impl Sub for FunctionExpr {
    type Output = Self;
    fn sub(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Minus,
            right: Box::new(rhs),
        }
    }
}

impl Mul for FunctionExpr {
    type Output = Self;
    fn mul(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Multiply,
            right: Box::new(rhs),
        }
    }
}

impl Div for FunctionExpr {
    type Output = Self;
    fn div(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Divide,
            right: Box::new(rhs),
        }
    }
}

impl Rem for FunctionExpr {
    type Output = Self;
    fn rem(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::Modulo,
            right: Box::new(rhs),
        }
    }
}

impl Neg for FunctionExpr {
    type Output = Self;
    fn neg(self) -> Self {
        Self::Negative(Box::new(self))
    }
}

impl BitAnd for FunctionExpr {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::BitwiseAnd,
            right: Box::new(rhs),
        }
    }
}

impl BitOr for FunctionExpr {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::BitwiseOr,
            right: Box::new(rhs),
        }
    }
}

impl BitXor for FunctionExpr {
    type Output = Self;
    fn bitxor(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::BitwiseXor,
            right: Box::new(rhs),
        }
    }
}

impl Shl for FunctionExpr {
    type Output = Self;
    fn shl(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::BitwiseShiftLeft,
            right: Box::new(rhs),
        }
    }
}

impl Shr for FunctionExpr {
    type Output = Self;
    fn shr(self, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op: Operator::BitwiseShiftRight,
            right: Box::new(rhs),
        }
    }
}

fn reconcile_lambda_variable_fields(
    expr: Arc<dyn PhysicalExpr>,
    base_len: usize,
    bindings: &[(String, FieldRef)],
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    use datafusion_common::tree_node::{Transformed, TreeNode};
    let transformed = expr.transform_up(|node| {
        if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
            let idx = lv.index();
            if idx >= base_len && idx < base_len + bindings.len() {
                let target_field = &bindings[idx - base_len].1;
                if lv.field().as_ref() != target_field.as_ref() {
                    let old_dt = lv.field().data_type().clone();
                    let new_dt = target_field.data_type().clone();
                    let mut rebuilt: Arc<dyn PhysicalExpr> =
                        Arc::new(LambdaVariable::new(idx, Arc::clone(target_field)));
                    if old_dt != new_dt {
                        rebuilt = Arc::new(CastExpr::new(rebuilt, old_dt, None));
                    }
                    return Ok(Transformed::yes(rebuilt));
                }
            }
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}
