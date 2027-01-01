// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::ops::{Add, BitAnd, BitOr, BitXor, Div, Mul, Neg, Rem, Shl, Shr, Sub};
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef};
use datafusion::physical_expr::expressions::{
    CastExpr, Column, IsNotNullExpr, LambdaExpr, LambdaVariable, Literal, NegativeExpr, TryCastExpr,
};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::{Operator, Volatility};
use sail_python_udf::udf::pyspark_udf::PySparkUDF;

use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::scalar::builtin;
use crate::kernel::scalar::env::{KernelEnv, empty_arrow_schema, record_private_arg_use};
use crate::kernel::scalar::operator::{binary, case_expr, is_null, like, lit, not};

/// Eagerly constructed physical expression handle returned by direct kernel combinators.
/// Errors from infallible operator traits (`+`, `-`, `*`, `/`, etc.) are captured and returned
/// immediately by `into_value()` or `data_type()`.
#[derive(Debug, Clone)]
pub(crate) struct BoundExpr {
    inner: Result<BoundExprValue, Arc<PlanFunctionError>>,
}

/// Concrete DataFusion `PhysicalExpr` paired with its computed Arrow `FieldRef`, optional
/// compile-time constant value, alias, and lambda parameter list.
#[derive(Debug, Clone)]
pub(crate) struct BoundExprValue {
    pub(crate) expression: Arc<dyn PhysicalExpr>,
    pub(crate) field: FieldRef,
    pub(crate) constant: Option<ScalarValue>,
    pub(crate) alias: Option<String>,
    pub(crate) argument_index: Option<usize>,
    pub(crate) lambda_parameters: Option<Vec<String>>,
    pub(crate) env: Option<KernelEnv>,
}

/// Fluent builder for `CASE [expr] WHEN ... THEN ... [ELSE ...] END` physical expressions.
#[derive(Debug, Clone)]
pub(crate) struct CaseBuilder {
    pub(crate) expr: Option<BoundExpr>,
    pub(crate) when_then: Vec<(BoundExpr, BoundExpr)>,
}

impl BoundExpr {
    pub(crate) fn ok(value: BoundExprValue) -> Self {
        Self { inner: Ok(value) }
    }

    pub(crate) fn err(error: PlanFunctionError) -> Self {
        Self {
            inner: Err(Arc::new(error)),
        }
    }

    pub(crate) fn try_build(f: impl FnOnce() -> PlanFunctionResult<BoundExprValue>) -> Self {
        match f() {
            Ok(value) => Self::ok(value),
            Err(error) => Self::err(error),
        }
    }

    pub(crate) fn from_input_arg(
        index: usize,
        expression: Arc<dyn PhysicalExpr>,
        field: FieldRef,
        constant: Option<ScalarValue>,
        alias: Option<String>,
        lambda_parameters: Option<Vec<String>>,
        env: KernelEnv,
    ) -> Self {
        let expression: Arc<dyn PhysicalExpr> = if expression.downcast_ref::<Literal>().is_none()
            && let Some(ref scalar) = constant
            && scalar.data_type() == *field.data_type()
        {
            Arc::new(Literal::new(scalar.clone()))
        } else {
            expression
        };
        Self::ok(BoundExprValue {
            expression,
            field,
            constant,
            alias,
            argument_index: Some(index),
            lambda_parameters,
            env: Some(env),
        })
    }

    pub(crate) fn column_slot(name: &str, index: usize, field: FieldRef, env: KernelEnv) -> Self {
        let expression: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, index));
        Self::ok(BoundExprValue {
            expression,
            field,
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env: Some(env),
        })
    }

    pub(crate) fn into_value(self) -> PlanFunctionResult<BoundExprValue> {
        self.inner.map_err(|e| clone_plan_error(e.as_ref()))
    }

    pub(crate) fn value_ref(&self) -> PlanFunctionResult<&BoundExprValue> {
        self.inner
            .as_ref()
            .map_err(|e| clone_plan_error(e.as_ref()))
    }

    pub(crate) fn field_ref(&self) -> PlanFunctionResult<FieldRef> {
        Ok(Arc::clone(&self.value_ref()?.field))
    }

    pub(crate) fn data_type(&self) -> PlanFunctionResult<DataType> {
        Ok(self.value_ref()?.field.data_type().clone())
    }

    pub(crate) fn nullable(&self) -> PlanFunctionResult<bool> {
        Ok(self.value_ref()?.field.is_nullable())
    }

    pub(crate) fn alias_name(&self) -> Option<String> {
        self.inner.as_ref().ok().and_then(|v| v.alias.clone())
    }

    pub(crate) fn argument_index(&self) -> Option<usize> {
        self.inner.as_ref().ok().and_then(|v| v.argument_index)
    }

    pub(crate) fn as_literal(&self) -> Option<&ScalarValue> {
        self.inner.as_ref().ok().and_then(|v| v.constant.as_ref())
    }

    pub(crate) fn is_null_literal(&self) -> bool {
        self.as_literal().is_some_and(ScalarValue::is_null)
    }

    pub(crate) fn as_str_literal(&self) -> Option<&str> {
        self.as_literal()
            .and_then(ScalarValue::try_as_str)
            .flatten()
    }

    pub(crate) fn is_lambda(&self) -> bool {
        self.inner
            .as_ref()
            .ok()
            .is_some_and(|v| v.lambda_parameters.is_some())
    }

    pub(crate) fn lambda_parameters(&self) -> Option<&[String]> {
        self.inner
            .as_ref()
            .ok()
            .and_then(|v| v.lambda_parameters.as_deref())
    }

    pub(crate) fn unwrap_lambda(self) -> PlanFunctionResult<(Vec<String>, Self)> {
        let val = self.into_value()?;
        let params = val
            .lambda_parameters
            .ok_or_else(|| PlanFunctionError::invalid("expected lambda expression"))?;
        let body_expr = if let Some(le) = val.expression.downcast_ref::<LambdaExpr>() {
            Arc::clone(le.body())
        } else {
            val.expression
        };
        Ok((
            params,
            Self::ok(BoundExprValue {
                expression: body_expr,
                field: val.field,
                constant: None,
                alias: None,
                argument_index: None,
                lambda_parameters: None,
                env: val.env,
            }),
        ))
    }

    pub(crate) fn has_bare_lambda(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        if val.lambda_parameters.is_some() {
            return true;
        }
        fn check_node(expr: &Arc<dyn PhysicalExpr>) -> bool {
            if expr.downcast_ref::<LambdaExpr>().is_some() {
                return true;
            }
            if let Some(ho) = expr.downcast_ref::<HigherOrderFunctionExpr>() {
                return ho.args().iter().any(|arg| {
                    if let Some(le) = arg.downcast_ref::<LambdaExpr>() {
                        check_node(le.body())
                    } else {
                        check_node(arg)
                    }
                });
            }
            expr.children().into_iter().any(check_node)
        }
        check_node(&val.expression)
    }

    pub(crate) fn with_metadata(self, metadata: HashMap<String, String>) -> Self {
        Self::try_build(|| {
            let mut val = self.into_value()?;
            let mut merged = val.field.metadata().clone();
            merged.extend(metadata);
            val.field = Arc::new(val.field.as_ref().clone().with_metadata(merged));
            Ok(val)
        })
    }

    pub(crate) fn field(self, name: &str) -> Self {
        builtin::get_field(self, lit(name))
    }

    #[expect(clippy::wrong_self_convention)]
    pub(crate) fn is_null(self) -> Self {
        is_null(self)
    }

    #[expect(clippy::wrong_self_convention)]
    pub(crate) fn is_not_null(self) -> Self {
        Self::try_build(|| {
            let val = self.into_value()?;
            record_private_arg_use(&val.env, val.argument_index);
            let constant = val
                .constant
                .as_ref()
                .map(|sv| ScalarValue::Boolean(Some(!sv.is_null())));
            Ok(BoundExprValue {
                expression: Arc::new(IsNotNullExpr::new(val.expression)),
                field: Arc::new(Field::new("is_not_null", DataType::Boolean, false)),
                constant,
                alias: None,
                argument_index: None,
                lambda_parameters: None,
                env: val.env,
            })
        })
    }

    pub(crate) fn eq(self, other: Self) -> Self {
        binary(self, Operator::Eq, other)
    }

    pub(crate) fn lt(self, other: Self) -> Self {
        binary(self, Operator::Lt, other)
    }

    pub(crate) fn lt_eq(self, other: Self) -> Self {
        binary(self, Operator::LtEq, other)
    }

    pub(crate) fn gt(self, other: Self) -> Self {
        binary(self, Operator::Gt, other)
    }

    pub(crate) fn gt_eq(self, other: Self) -> Self {
        binary(self, Operator::GtEq, other)
    }

    pub(crate) fn and(self, other: Self) -> Self {
        binary(self, Operator::And, other)
    }

    pub(crate) fn or(self, other: Self) -> Self {
        binary(self, Operator::Or, other)
    }

    pub(crate) fn between(self, low: Self, high: Self) -> Self {
        self.clone().gt_eq(low).and(self.lt_eq(high))
    }

    pub(crate) fn not_between(self, low: Self, high: Self) -> Self {
        not(self.between(low, high))
    }

    pub(crate) fn like(self, pattern: Self) -> Self {
        like(false, self, pattern, None, false)
    }

    pub(crate) fn ilike(self, pattern: Self) -> Self {
        like(false, self, pattern, None, true)
    }

    /// Returns `true` if the underlying `PhysicalExpr` references `LambdaVariable(param)`.
    pub(crate) fn uses_lambda_param(&self, param: &str) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expression
            .exists(|node| {
                if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
                    return Ok(lv.field().name() == param);
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the underlying `PhysicalExpr` invokes any volatile `ScalarUDF`.
    pub(crate) fn is_volatile(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expression
            .exists(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
                    return Ok(sf.fun().signature().volatility == Volatility::Volatile);
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the expression is not known to be a compile-time constant.
    pub(crate) fn has_non_constant_arg(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return true;
        };
        val.constant.is_none()
            && val
                .expression
                .exists(|node| Ok(node.downcast_ref::<Column>().is_some()))
                .unwrap_or(true)
    }

    /// Returns `true` if the underlying `PhysicalExpr` invokes a `ScalarUDF` named `target_name`.
    pub(crate) fn contains_udf_named(&self, target_name: &str) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expression
            .exists(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
                    return Ok(sf.fun().name().eq_ignore_ascii_case(target_name));
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the underlying `PhysicalExpr` invokes a Python UDF (`PySparkUDF`).
    pub(crate) fn contains_python_udf(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expression
            .exists(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
                    return Ok(sf.fun().inner().downcast_ref::<PySparkUDF>().is_some());
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the underlying expression is a `CastExpr` or `TryCastExpr` wrapping a null
    /// literal or is itself a null literal.
    pub(crate) fn is_typed_null_literal(&self) -> bool {
        if self.is_null_literal() {
            return true;
        }
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        let mut cur: &Arc<dyn PhysicalExpr> = &val.expression;
        loop {
            if let Some(lit_expr) = cur.downcast_ref::<Literal>() {
                return lit_expr.value().is_null();
            }
            if let Some(c) = cur.downcast_ref::<CastExpr>() {
                cur = c.expr();
            } else if let Some(c) = cur.downcast_ref::<TryCastExpr>() {
                cur = c.expr();
            } else {
                return false;
            }
        }
    }

    /// Returns `Some(scalar)` if the underlying expression is a `NegativeExpr` wrapping a `Literal`.
    pub(crate) fn as_negated_literal(&self) -> Option<&ScalarValue> {
        let val = self.inner.as_ref().ok()?;
        let neg = val.expression.downcast_ref::<NegativeExpr>()?;
        let lit_expr = neg.arg().downcast_ref::<Literal>()?;
        Some(lit_expr.value())
    }

    /// Returns `Some(inner_literal)` if the underlying expression is a `CastExpr` wrapping a literal.
    pub(crate) fn as_cast_literal(&self) -> Option<&ScalarValue> {
        let val = self.inner.as_ref().ok()?;
        if let Some(c) = val.expression.downcast_ref::<CastExpr>()
            && let Some(l) = c.expr().downcast_ref::<Literal>()
        {
            return Some(l.value());
        }
        if let Some(c) = val.expression.downcast_ref::<TryCastExpr>()
            && let Some(l) = c.expr().downcast_ref::<Literal>()
        {
            return Some(l.value());
        }
        None
    }

    /// Checks whether any `CastExpr` or `TryCastExpr` inside this expression has an invalid
    /// Arrow cast target.
    pub(crate) fn validate_cast_chain(&self) -> PlanFunctionResult<()> {
        let val = self.value_ref()?;
        let schema = if let Some(env) = val.env.as_ref() {
            env.input_schema.as_ref()
        } else {
            empty_arrow_schema()
        };
        let mut invalid: Option<String> = None;
        let _ = val.expression.apply(|node| {
            if let Some(c) = node.downcast_ref::<CastExpr>() {
                if let Ok(from) = c.expr().data_type(schema)
                    && !datafusion_common::arrow::compute::can_cast_types(&from, c.cast_type())
                {
                    invalid = Some(format!("cannot cast {from} to {}", c.cast_type()));
                    return Ok(datafusion_common::tree_node::TreeNodeRecursion::Stop);
                }
            } else if let Some(c) = node.downcast_ref::<TryCastExpr>()
                && let Ok(from) = c.expr().data_type(schema)
                && !datafusion_common::arrow::compute::can_cast_types(&from, c.cast_type())
            {
                invalid = Some(format!("cannot cast {from} to {}", c.cast_type()));
                return Ok(datafusion_common::tree_node::TreeNodeRecursion::Stop);
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        });
        if let Some(msg) = invalid {
            return Err(PlanFunctionError::invalid(msg));
        }
        Ok(())
    }
}

impl CaseBuilder {
    pub(crate) fn when(mut self, when: BoundExpr, then: BoundExpr) -> Self {
        self.when_then.push((when, then));
        self
    }

    pub(crate) fn otherwise(self, else_expression: BoundExpr) -> PlanFunctionResult<BoundExpr> {
        let expr = case_expr(self.expr, self.when_then, Some(else_expression));
        expr.value_ref()?;
        Ok(expr)
    }

    pub(crate) fn end(self) -> PlanFunctionResult<BoundExpr> {
        let expr = case_expr(self.expr, self.when_then, None);
        expr.value_ref()?;
        Ok(expr)
    }
}

impl Add for BoundExpr {
    type Output = Self;

    fn add(self, right: Self) -> Self {
        binary(self, Operator::Plus, right)
    }
}

impl Sub for BoundExpr {
    type Output = Self;

    fn sub(self, right: Self) -> Self {
        binary(self, Operator::Minus, right)
    }
}

impl Mul for BoundExpr {
    type Output = Self;

    fn mul(self, right: Self) -> Self {
        binary(self, Operator::Multiply, right)
    }
}

impl Div for BoundExpr {
    type Output = Self;

    fn div(self, right: Self) -> Self {
        binary(self, Operator::Divide, right)
    }
}

impl Rem for BoundExpr {
    type Output = Self;

    fn rem(self, right: Self) -> Self {
        binary(self, Operator::Modulo, right)
    }
}

impl Neg for BoundExpr {
    type Output = Self;

    fn neg(self) -> Self {
        BoundExpr::try_build(|| {
            let val = self.into_value()?;
            record_private_arg_use(&val.env, val.argument_index);
            let constant = val.constant.as_ref().and_then(|sv| match sv {
                ScalarValue::Int8(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int8(Some(v))),
                ScalarValue::Int16(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int16(Some(v))),
                ScalarValue::Int32(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int32(Some(v))),
                ScalarValue::Int64(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int64(Some(v))),
                ScalarValue::Float32(Some(n)) => Some(ScalarValue::Float32(Some(-n))),
                ScalarValue::Float64(Some(n)) => Some(ScalarValue::Float64(Some(-n))),
                _ => None,
            });
            Ok(BoundExprValue {
                expression: Arc::new(NegativeExpr::new(val.expression)),
                field: val.field,
                constant,
                alias: None,
                argument_index: None,
                lambda_parameters: None,
                env: val.env,
            })
        })
    }
}

impl BitAnd for BoundExpr {
    type Output = Self;

    fn bitand(self, right: Self) -> Self {
        binary(self, Operator::BitwiseAnd, right)
    }
}

impl BitOr for BoundExpr {
    type Output = Self;

    fn bitor(self, right: Self) -> Self {
        binary(self, Operator::BitwiseOr, right)
    }
}

impl BitXor for BoundExpr {
    type Output = Self;

    fn bitxor(self, right: Self) -> Self {
        binary(self, Operator::BitwiseXor, right)
    }
}

impl Shl for BoundExpr {
    type Output = Self;

    fn shl(self, right: Self) -> Self {
        binary(self, Operator::BitwiseShiftLeft, right)
    }
}

impl Shr for BoundExpr {
    type Output = Self;

    fn shr(self, right: Self) -> Self {
        binary(self, Operator::BitwiseShiftRight, right)
    }
}

fn clone_plan_error(err: &PlanFunctionError) -> PlanFunctionError {
    match err {
        PlanFunctionError::DataFusionError(e) => PlanFunctionError::DataFusionError(
            datafusion_common::DataFusionError::Plan(e.to_string()),
        ),
        PlanFunctionError::ArrowError(e) => {
            PlanFunctionError::ArrowError(arrow_schema::ArrowError::ComputeError(e.to_string()))
        }
        PlanFunctionError::MissingArgument(m) => PlanFunctionError::MissingArgument(m.clone()),
        PlanFunctionError::InvalidArgument(m) => PlanFunctionError::InvalidArgument(m.clone()),
        PlanFunctionError::NotImplemented(m) => PlanFunctionError::NotImplemented(m.clone()),
        PlanFunctionError::NotSupported(m) => PlanFunctionError::NotSupported(m.clone()),
        PlanFunctionError::InternalError(m) => PlanFunctionError::InternalError(m.clone()),
        PlanFunctionError::AnalysisError(m) => PlanFunctionError::AnalysisError(m.clone()),
    }
}
