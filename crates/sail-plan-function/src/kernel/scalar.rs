// SPDX-License-Identifier: Apache-2.0

//! Direct DataFusion `PhysicalExpr` + Arrow `FieldRef` constructors for built-in scalar and
//! generator kernels. No intermediate expression AST or secondary evaluation IR is built.

use std::collections::HashMap;
use std::ops::{Add, BitAnd, BitOr, BitXor, Div, Mul, Neg, Rem, Shl, Shr, Sub};
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType as ArrowDataType, Field, FieldRef, Schema as ArrowSchema};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LambdaExpr,
    LambdaVariable, LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr,
    lambda as physical_lambda,
};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::type_coercion::functions::{
    fields_with_udf, value_fields_with_higher_order_udf,
};
use datafusion_expr::{
    AggregateUDF, HigherOrderReturnFieldArgs, HigherOrderUDF, LambdaParametersProgress, Operator,
    ReturnFieldArgs, ScalarUDF, ValueOrLambda, Volatility,
};
use datafusion_expr_common::type_coercion::binary::{
    BinaryTypeCoercer, comparison_coercion_with_session_timezone, like_coercion,
};
use sail_python_udf::udf::pyspark_udf::PySparkUDF;

use crate::error::{PlanError, PlanResult};

#[derive(Debug, Clone)]
enum RecordedCoercion {
    Unseen,
    Target(ArrowDataType),
    PrivateOrMixed,
}

/// Explicitly records semantic argument target types chosen during function binding, keeping
/// private kernel representation conversions separate without reverse-engineering physical trees.
#[derive(Debug)]
pub(crate) struct SemanticCoercionRecorder {
    targets: Vec<RecordedCoercion>,
}

impl SemanticCoercionRecorder {
    pub fn new(arg_count: usize) -> Self {
        Self {
            targets: vec![RecordedCoercion::Unseen; arg_count],
        }
    }

    pub fn record_semantic(&mut self, idx: usize, from: &ArrowDataType, to: &ArrowDataType) {
        let Some(slot) = self.targets.get_mut(idx) else {
            return;
        };
        if !is_portable_semantic_coercion(from, to) {
            *slot = RecordedCoercion::PrivateOrMixed;
            return;
        }
        *slot = match slot {
            RecordedCoercion::Unseen => RecordedCoercion::Target(to.clone()),
            RecordedCoercion::Target(prev) if prev == to => RecordedCoercion::Target(prev.clone()),
            RecordedCoercion::Target(_) | RecordedCoercion::PrivateOrMixed => {
                RecordedCoercion::PrivateOrMixed
            }
        };
    }

    pub fn record_private_or_uncast(&mut self, idx: usize) {
        if let Some(slot) = self.targets.get_mut(idx) {
            *slot = RecordedCoercion::PrivateOrMixed;
        }
    }

    pub fn finish(&self) -> Vec<Option<ArrowDataType>> {
        self.targets
            .iter()
            .map(|entry| match entry {
                RecordedCoercion::Target(dt) => Some(dt.clone()),
                RecordedCoercion::Unseen | RecordedCoercion::PrivateOrMixed => None,
            })
            .collect()
    }
}

/// Returns `true` when `a` and `b` represent the same semantic Arrow data type, differing only
/// in nested container field names or element nullability flags (such as DataFusion normalizing
/// `List(non-null T)` to `List(nullable T)` during UDF field coercion).
fn same_data_type_ignoring_inner_field_flags(a: &ArrowDataType, b: &ArrowDataType) -> bool {
    match (a, b) {
        (ArrowDataType::List(fa), ArrowDataType::List(fb))
        | (ArrowDataType::LargeList(fa), ArrowDataType::LargeList(fb))
        | (ArrowDataType::ListView(fa), ArrowDataType::ListView(fb))
        | (ArrowDataType::LargeListView(fa), ArrowDataType::LargeListView(fb)) => {
            same_data_type_ignoring_inner_field_flags(fa.data_type(), fb.data_type())
        }
        (ArrowDataType::FixedSizeList(fa, la), ArrowDataType::FixedSizeList(fb, lb)) => {
            la == lb && same_data_type_ignoring_inner_field_flags(fa.data_type(), fb.data_type())
        }
        (ArrowDataType::Map(fa, sa), ArrowDataType::Map(fb, sb)) => {
            sa == sb && same_data_type_ignoring_inner_field_flags(fa.data_type(), fb.data_type())
        }
        (ArrowDataType::Struct(fa), ArrowDataType::Struct(fb)) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb.iter()).all(|(a, b)| {
                    a.name() == b.name()
                        && same_data_type_ignoring_inner_field_flags(a.data_type(), b.data_type())
                })
        }
        _ => a == b,
    }
}

/// Returns `true` when coercing `from -> to` is a valid semantic coercion that round-trips
/// losslessly through the portable graph data type system.
pub(crate) fn is_portable_semantic_coercion(from: &ArrowDataType, to: &ArrowDataType) -> bool {
    if from == to
        || matches!(to, ArrowDataType::Null)
        || same_data_type_ignoring_inner_field_flags(from, to)
    {
        return false;
    }
    if matches!(
        from,
        ArrowDataType::Date32
            | ArrowDataType::Date64
            | ArrowDataType::Duration(_)
            | ArrowDataType::Interval(_)
            | ArrowDataType::Timestamp(_, _)
            | ArrowDataType::Time32(_)
            | ArrowDataType::Time64(_)
    ) && (to.is_numeric() || matches!(to, ArrowDataType::Boolean))
    {
        return false;
    }
    if from.is_numeric()
        && matches!(
            to,
            ArrowDataType::Time32(_)
                | ArrowDataType::Time64(_)
                | ArrowDataType::Timestamp(_, _)
                | ArrowDataType::Duration(_)
        )
    {
        return false;
    }
    let mut syms = sail_plan_core::graph::SymbolTable::new();
    let mut types = Vec::new();
    let Ok(dt_id) = sail_plan_backend::arrow::data_type_from_arrow(&mut syms, &mut types, to)
    else {
        return false;
    };
    sail_plan_backend::arrow::data_type_to_arrow(&syms, &types, dt_id).is_ok_and(|rt| rt == *to)
}

/// Verifies after kernel construction that no argument required a hoisted semantic coercion that
/// was missing from the analyzer-provided argument types.
pub(crate) fn verify_no_uncoerced_semantic_arguments(
    recorder: &SemanticCoercionRecorder,
    arg_fields: &[FieldRef],
) -> PlanResult<()> {
    for (idx, target) in recorder.finish().into_iter().enumerate() {
        if let Some(target_dt) = target {
            let actual_dt = arg_fields
                .get(idx)
                .map(|f| f.data_type().to_string())
                .unwrap_or_else(|| "<unknown>".to_string());
            return Err(PlanError::invalid(format!(
                "kernel received argument {idx} of type {actual_dt} instead of bound semantic type {target_dt}"
            )));
        }
    }
    Ok(())
}

/// Lightweight environment shared by `BoundExpr` values constructed during a single bind or build.
#[derive(Debug, Clone)]
pub(crate) struct KernelEnv {
    pub input_schema: Arc<ArrowSchema>,
    pub session_timezone: Arc<str>,
    pub operation_timestamp_microseconds: i64,
    pub config_options: Arc<ConfigOptions>,
    pub coercion_recorder: Option<Arc<Mutex<SemanticCoercionRecorder>>>,
}

impl KernelEnv {
    pub fn new(
        input_schema: Arc<ArrowSchema>,
        session_timezone: Arc<str>,
        operation_timestamp_microseconds: i64,
    ) -> Self {
        Self {
            input_schema,
            session_timezone,
            operation_timestamp_microseconds,
            config_options: Arc::new(ConfigOptions::default()),
            coercion_recorder: None,
        }
    }

    pub fn for_binding(
        input_schema: Arc<ArrowSchema>,
        session_timezone: Arc<str>,
        operation_timestamp_microseconds: i64,
        recorder: Arc<Mutex<SemanticCoercionRecorder>>,
    ) -> Self {
        Self {
            input_schema,
            session_timezone,
            operation_timestamp_microseconds,
            config_options: Arc::new(ConfigOptions::default()),
            coercion_recorder: Some(recorder),
        }
    }

    pub fn for_kernel_build(
        input_schema: Arc<ArrowSchema>,
        session_timezone: Arc<str>,
        operation_timestamp_microseconds: i64,
        recorder: Arc<Mutex<SemanticCoercionRecorder>>,
    ) -> Self {
        Self {
            input_schema,
            session_timezone,
            operation_timestamp_microseconds,
            config_options: Arc::new(ConfigOptions::default()),
            coercion_recorder: Some(recorder),
        }
    }

    pub fn default_env() -> Self {
        Self::new(Arc::new(ArrowSchema::empty()), Arc::from("UTC"), 0)
    }
}

pub(crate) fn record_semantic_arg_target(
    env: &Option<KernelEnv>,
    arg_index: Option<usize>,
    from: &ArrowDataType,
    to: &ArrowDataType,
) {
    if let (Some(idx), Some(e)) = (arg_index, env.as_ref())
        && let Some(rec) = &e.coercion_recorder
        && let Ok(mut guard) = rec.lock()
    {
        if from == to {
            guard.record_private_or_uncast(idx);
        } else {
            guard.record_semantic(idx, from, to);
        }
    }
}

pub(crate) fn record_private_arg_use(env: &Option<KernelEnv>, arg_index: Option<usize>) {
    if let (Some(idx), Some(e)) = (arg_index, env.as_ref())
        && let Some(rec) = &e.coercion_recorder
        && let Ok(mut guard) = rec.lock()
    {
        guard.record_private_or_uncast(idx);
    }
}

pub(crate) fn coerce_bound_value_expr(
    env: &Option<KernelEnv>,
    val: &BoundExprValue,
    target_dt: &ArrowDataType,
    _context_label: &str,
) -> PlanResult<Arc<dyn PhysicalExpr>> {
    let from = val.field.data_type();
    if from == target_dt {
        record_private_arg_use(env, val.arg_index);
        return Ok(Arc::clone(&val.expr));
    }
    if let Some(idx) = val.arg_index {
        record_semantic_arg_target(env, Some(idx), from, target_dt);
    }
    Ok(cast_physical_if_needed(
        Arc::clone(&val.expr),
        from,
        target_dt,
    ))
}

/// Concrete DataFusion `PhysicalExpr` paired with its computed Arrow `FieldRef`, optional
/// compile-time constant value, alias, and lambda parameter list.
#[derive(Debug, Clone)]
pub(crate) struct BoundExprValue {
    pub expr: Arc<dyn PhysicalExpr>,
    pub field: FieldRef,
    pub constant: Option<ScalarValue>,
    pub alias: Option<String>,
    pub arg_index: Option<usize>,
    pub lambda_params: Option<Vec<String>>,
    pub env: Option<KernelEnv>,
}

/// Eagerly constructed physical expression handle returned by direct kernel combinators.
/// Errors from infallible operator traits (`+`, `-`, `*`, `/`, etc.) are captured and returned
/// immediately by `into_value()` or `data_type()`.
#[derive(Debug, Clone)]
pub(crate) struct BoundExpr {
    inner: Result<BoundExprValue, Arc<PlanError>>,
}

impl BoundExpr {
    pub fn ok(value: BoundExprValue) -> Self {
        Self { inner: Ok(value) }
    }

    pub fn err(error: PlanError) -> Self {
        Self {
            inner: Err(Arc::new(error)),
        }
    }

    pub fn from_input_arg(
        index: usize,
        expr: Arc<dyn PhysicalExpr>,
        field: FieldRef,
        constant: Option<ScalarValue>,
        alias: Option<String>,
        lambda_params: Option<Vec<String>>,
        env: KernelEnv,
    ) -> Self {
        Self::ok(BoundExprValue {
            expr,
            field,
            constant,
            alias,
            arg_index: Some(index),
            lambda_params,
            env: Some(env),
        })
    }

    pub fn column_slot(name: &str, index: usize, field: FieldRef, env: KernelEnv) -> Self {
        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, index));
        Self::ok(BoundExprValue {
            expr,
            field,
            constant: None,
            alias: None,
            arg_index: None,
            lambda_params: None,
            env: Some(env),
        })
    }

    pub fn into_value(self) -> PlanResult<BoundExprValue> {
        self.inner.map_err(|e| clone_plan_error(e.as_ref()))
    }

    pub fn value_ref(&self) -> PlanResult<&BoundExprValue> {
        self.inner
            .as_ref()
            .map_err(|e| clone_plan_error(e.as_ref()))
    }

    pub fn field_ref(&self) -> PlanResult<FieldRef> {
        Ok(Arc::clone(&self.value_ref()?.field))
    }

    pub fn data_type(&self) -> PlanResult<ArrowDataType> {
        Ok(self.value_ref()?.field.data_type().clone())
    }

    pub fn nullable(&self) -> PlanResult<bool> {
        Ok(self.value_ref()?.field.is_nullable())
    }

    pub fn alias_name(&self) -> Option<String> {
        self.inner.as_ref().ok().and_then(|v| v.alias.clone())
    }

    pub fn arg_index(&self) -> Option<usize> {
        self.inner.as_ref().ok().and_then(|v| v.arg_index)
    }

    pub fn as_literal(&self) -> Option<&ScalarValue> {
        self.inner.as_ref().ok().and_then(|v| v.constant.as_ref())
    }

    pub fn is_null_literal(&self) -> bool {
        self.as_literal().is_some_and(ScalarValue::is_null)
    }

    pub fn as_str_literal(&self) -> Option<&str> {
        self.as_literal()
            .and_then(ScalarValue::try_as_str)
            .flatten()
    }

    pub fn is_lambda(&self) -> bool {
        self.inner
            .as_ref()
            .ok()
            .is_some_and(|v| v.lambda_params.is_some())
    }

    pub fn lambda_params(&self) -> Option<&[String]> {
        self.inner
            .as_ref()
            .ok()
            .and_then(|v| v.lambda_params.as_deref())
    }

    pub fn unwrap_lambda(self) -> PlanResult<(Vec<String>, Self)> {
        let val = self.into_value()?;
        let params = val
            .lambda_params
            .ok_or_else(|| PlanError::invalid("expected lambda expression"))?;
        let body_expr = if let Some(le) = val.expr.downcast_ref::<LambdaExpr>() {
            Arc::clone(le.body())
        } else {
            val.expr
        };
        Ok((
            params,
            Self::ok(BoundExprValue {
                expr: body_expr,
                field: val.field,
                constant: None,
                alias: None,
                arg_index: None,
                lambda_params: None,
                env: val.env,
            }),
        ))
    }

    pub fn has_bare_lambda(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        if val.lambda_params.is_some() {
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
        check_node(&val.expr)
    }

    pub fn with_metadata(self, metadata: HashMap<String, String>) -> Self {
        match self.into_value() {
            Ok(mut val) => {
                let mut merged = val.field.metadata().clone();
                merged.extend(metadata);
                val.field = Arc::new(val.field.as_ref().clone().with_metadata(merged));
                Self::ok(val)
            }
            Err(e) => Self::err(e),
        }
    }

    pub fn field(self, name: &str) -> Self {
        udf_fn::get_field(self, lit(name))
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_null(self) -> Self {
        is_null(self)
    }

    #[expect(clippy::wrong_self_convention)]
    pub fn is_not_null(self) -> Self {
        match self.into_value() {
            Ok(val) => {
                record_private_arg_use(&val.env, val.arg_index);
                let constant = val
                    .constant
                    .as_ref()
                    .map(|sv| ScalarValue::Boolean(Some(!sv.is_null())));
                Self::ok(BoundExprValue {
                    expr: Arc::new(IsNotNullExpr::new(val.expr)),
                    field: Arc::new(Field::new("is_not_null", ArrowDataType::Boolean, false)),
                    constant,
                    alias: None,
                    arg_index: None,
                    lambda_params: None,
                    env: val.env,
                })
            }
            Err(e) => Self::err(e),
        }
    }

    pub fn eq(self, other: Self) -> Self {
        binary(self, Operator::Eq, other)
    }

    pub fn lt(self, other: Self) -> Self {
        binary(self, Operator::Lt, other)
    }

    pub fn lt_eq(self, other: Self) -> Self {
        binary(self, Operator::LtEq, other)
    }

    pub fn gt(self, other: Self) -> Self {
        binary(self, Operator::Gt, other)
    }

    pub fn gt_eq(self, other: Self) -> Self {
        binary(self, Operator::GtEq, other)
    }

    pub fn and(self, other: Self) -> Self {
        binary(self, Operator::And, other)
    }

    pub fn or(self, other: Self) -> Self {
        binary(self, Operator::Or, other)
    }

    pub fn between(self, low: Self, high: Self) -> Self {
        self.clone().gt_eq(low).and(self.lt_eq(high))
    }

    pub fn not_between(self, low: Self, high: Self) -> Self {
        not(self.between(low, high))
    }

    pub fn like(self, pattern: Self) -> Self {
        like(false, self, pattern, None, false)
    }

    pub fn ilike(self, pattern: Self) -> Self {
        like(false, self, pattern, None, true)
    }

    /// Returns `true` if the underlying `PhysicalExpr` references `LambdaVariable(param)`.
    pub fn uses_lambda_param(&self, param: &str) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expr
            .exists(|node| {
                if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
                    return Ok(lv.field().name() == param);
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the underlying `PhysicalExpr` invokes any volatile `ScalarUDF`.
    pub fn is_volatile(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expr
            .exists(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
                    return Ok(sf.fun().signature().volatility == Volatility::Volatile);
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the expression is not known to be a compile-time constant.
    pub fn has_non_constant_arg(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return true;
        };
        val.constant.is_none()
            && val
                .expr
                .exists(|node| Ok(node.downcast_ref::<Column>().is_some()))
                .unwrap_or(true)
    }

    /// Returns `true` if the underlying `PhysicalExpr` invokes a `ScalarUDF` named `target_name`.
    pub fn contains_udf_named(&self, target_name: &str) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expr
            .exists(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
                    return Ok(sf.fun().name().eq_ignore_ascii_case(target_name));
                }
                Ok(false)
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the underlying `PhysicalExpr` invokes a Python UDF (`PySparkUDF`).
    pub fn contains_python_udf(&self) -> bool {
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        val.expr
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
    pub fn is_typed_null_literal(&self) -> bool {
        if self.is_null_literal() {
            return true;
        }
        let Ok(val) = self.inner.as_ref() else {
            return false;
        };
        let mut cur: &Arc<dyn PhysicalExpr> = &val.expr;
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
    pub fn as_negated_literal(&self) -> Option<&ScalarValue> {
        let val = self.inner.as_ref().ok()?;
        let neg = val.expr.downcast_ref::<NegativeExpr>()?;
        let lit_expr = neg.arg().downcast_ref::<Literal>()?;
        Some(lit_expr.value())
    }

    /// Returns `Some(inner_literal)` if the underlying expression is a `CastExpr` wrapping a literal.
    pub fn as_cast_literal(&self) -> Option<&ScalarValue> {
        let val = self.inner.as_ref().ok()?;
        if let Some(c) = val.expr.downcast_ref::<CastExpr>()
            && let Some(l) = c.expr().downcast_ref::<Literal>()
        {
            return Some(l.value());
        }
        if let Some(c) = val.expr.downcast_ref::<TryCastExpr>()
            && let Some(l) = c.expr().downcast_ref::<Literal>()
        {
            return Some(l.value());
        }
        None
    }

    /// Checks whether a `CastExpr` inside this expression has an invalid Arrow cast target.
    pub fn validate_cast_chain(&self) -> PlanResult<()> {
        let val = self.value_ref()?;
        let schema = val
            .env
            .as_ref()
            .map(|e| e.input_schema.as_ref())
            .unwrap_or_else(|| empty_arrow_schema());
        let mut cur: &Arc<dyn PhysicalExpr> = &val.expr;
        while let Some(c) = cur.downcast_ref::<CastExpr>() {
            let from = c.expr().data_type(schema)?;
            let to = c.cast_type();
            if !datafusion_common::arrow::compute::can_cast_types(&from, to) {
                return Err(PlanError::invalid(format!("cannot cast {from} to {to}")));
            }
            cur = c.expr();
        }
        Ok(())
    }
}

fn empty_arrow_schema() -> &'static ArrowSchema {
    use std::sync::OnceLock;
    static EMPTY: OnceLock<ArrowSchema> = OnceLock::new();
    EMPTY.get_or_init(ArrowSchema::empty)
}

fn clone_plan_error(err: &PlanError) -> PlanError {
    match err {
        PlanError::DataFusionError(e) => {
            PlanError::DataFusionError(datafusion_common::DataFusionError::Plan(e.to_string()))
        }
        PlanError::ArrowError(e) => {
            PlanError::ArrowError(arrow_schema::ArrowError::ComputeError(e.to_string()))
        }
        PlanError::MissingArgument(m) => PlanError::MissingArgument(m.clone()),
        PlanError::InvalidArgument(m) => PlanError::InvalidArgument(m.clone()),
        PlanError::NotImplemented(m) => PlanError::NotImplemented(m.clone()),
        PlanError::NotSupported(m) => PlanError::NotSupported(m.clone()),
        PlanError::InternalError(m) => PlanError::InternalError(m.clone()),
        PlanError::AnalysisError(m) => PlanError::AnalysisError(m.clone()),
    }
}

fn merge_env(a: Option<KernelEnv>, b: Option<KernelEnv>) -> Option<KernelEnv> {
    a.or(b)
}

fn env_timezone(env: &Option<KernelEnv>) -> &str {
    env.as_ref()
        .map(|e| e.session_timezone.as_ref())
        .unwrap_or("UTC")
}

/// Fluent builder for `CASE [expr] WHEN ... THEN ... [ELSE ...] END` physical expressions.
#[derive(Debug, Clone)]
pub(crate) struct CaseBuilder {
    expr: Option<BoundExpr>,
    when_then: Vec<(BoundExpr, BoundExpr)>,
}

impl CaseBuilder {
    pub fn when(mut self, when: BoundExpr, then: BoundExpr) -> Self {
        self.when_then.push((when, then));
        self
    }

    pub fn otherwise(self, else_expr: BoundExpr) -> PlanResult<BoundExpr> {
        let expr = case_expr(self.expr, self.when_then, Some(else_expr));
        expr.value_ref()?;
        Ok(expr)
    }

    pub fn end(self) -> PlanResult<BoundExpr> {
        let expr = case_expr(self.expr, self.when_then, None);
        expr.value_ref()?;
        Ok(expr)
    }
}

pub(crate) fn lit<T: Into<ScalarValue>>(value: T) -> BoundExpr {
    let sv: ScalarValue = value.into();
    let field = Arc::new(Field::new("literal", sv.data_type(), sv.is_null()));
    BoundExpr::ok(BoundExprValue {
        expr: Arc::new(Literal::new(sv.clone())),
        field,
        constant: Some(sv),
        alias: None,
        arg_index: None,
        lambda_params: None,
        env: None,
    })
}

pub(crate) fn cast(expr: BoundExpr, data_type: ArrowDataType) -> BoundExpr {
    build_cast(expr, data_type, false, false)
}

/// Private kernel-internal representation conversion (for example `Date32` to `Int32` inside date
/// arithmetic) that must not be hoisted into the semantic analyzer graph.
pub(crate) fn private_cast(expr: BoundExpr, data_type: ArrowDataType) -> BoundExpr {
    build_cast(expr, data_type, false, true)
}

pub(crate) fn try_cast(expr: BoundExpr, data_type: ArrowDataType) -> BoundExpr {
    build_cast(expr, data_type, true, true)
}

fn can_semantic_cast(from: &ArrowDataType, to: &ArrowDataType) -> bool {
    if from == to
        || matches!(from, ArrowDataType::Null)
        || matches!(
            to,
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
        )
    {
        return true;
    }
    if datafusion_common::arrow::compute::can_cast_types(from, to) {
        return true;
    }
    let is_nested = |dt: &ArrowDataType| {
        matches!(
            dt,
            ArrowDataType::Struct(_)
                | ArrowDataType::List(_)
                | ArrowDataType::LargeList(_)
                | ArrowDataType::FixedSizeList(_, _)
                | ArrowDataType::Map(_, _)
                | ArrowDataType::Union(_, _)
        )
    };
    !(is_nested(from) && !is_nested(to))
}

fn build_cast(expr: BoundExpr, data_type: ArrowDataType, safe: bool, private: bool) -> BoundExpr {
    let val = match expr.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let from = val.field.data_type();
    if from == &data_type && !safe {
        record_private_arg_use(&val.env, val.arg_index);
        return BoundExpr::ok(val);
    }
    if !safe && !private && !can_semantic_cast(from, &data_type) {
        return BoundExpr::err(PlanError::invalid(format!(
            "cannot cast {from} to {data_type}"
        )));
    }
    if private || safe {
        record_private_arg_use(&val.env, val.arg_index);
    } else if let Some(idx) = val.arg_index {
        record_semantic_arg_target(&val.env, Some(idx), from, &data_type);
    }
    let nullable = safe || val.field.is_nullable();
    let constant = val.constant.as_ref().and_then(|sv| {
        if sv.is_null() {
            ScalarValue::try_from(&data_type).ok()
        } else {
            sv.cast_to(&data_type).ok()
        }
    });
    let phys: Arc<dyn PhysicalExpr> = if safe {
        Arc::new(TryCastExpr::new(val.expr, data_type.clone()))
    } else {
        Arc::new(CastExpr::new(val.expr, data_type.clone(), None))
    };
    let field = Arc::new(Field::new(val.field.name(), data_type, nullable));
    BoundExpr::ok(BoundExprValue {
        expr: phys,
        field,
        constant,
        alias: val.alias,
        arg_index: None,
        lambda_params: None,
        env: val.env,
    })
}

pub(crate) fn when(when_expr: BoundExpr, then_expr: BoundExpr) -> CaseBuilder {
    CaseBuilder {
        expr: None,
        when_then: vec![(when_expr, then_expr)],
    }
}

pub(crate) fn case_expr(
    base: Option<BoundExpr>,
    when_then: Vec<(BoundExpr, BoundExpr)>,
    else_expr: Option<BoundExpr>,
) -> BoundExpr {
    let mut env: Option<KernelEnv> = None;
    let base_val = match base {
        Some(b) => match b.into_value() {
            Ok(v) => {
                env = merge_env(env, v.env.clone());
                Some(v)
            }
            Err(e) => return BoundExpr::err(e),
        },
        None => None,
    };
    let mut wt_vals = Vec::with_capacity(when_then.len());
    for (w, t) in when_then {
        let wv = match w.into_value() {
            Ok(v) => v,
            Err(e) => return BoundExpr::err(e),
        };
        let tv = match t.into_value() {
            Ok(v) => v,
            Err(e) => return BoundExpr::err(e),
        };
        env = merge_env(env, wv.env.clone());
        env = merge_env(env, tv.env.clone());
        wt_vals.push((wv, tv));
    }
    let else_val = match else_expr {
        Some(e) => match e.into_value() {
            Ok(v) => {
                env = merge_env(env, v.env.clone());
                Some(v)
            }
            Err(e) => return BoundExpr::err(e),
        },
        None => None,
    };

    let tz = env_timezone(&env).to_string();
    let mut branch_fields = Vec::with_capacity(wt_vals.len() + 1);
    for (_, tv) in &wt_vals {
        branch_fields.push(Arc::clone(&tv.field));
    }
    if let Some(ev) = &else_val {
        branch_fields.push(Arc::clone(&ev.field));
    }
    let target_then_dt = match common_branch_type(&branch_fields, &tz) {
        Ok(dt) => dt,
        Err(e) => return BoundExpr::err(e),
    };
    let nullable = else_val.is_none() || branch_fields.iter().any(|f| f.is_nullable());

    let (base_phys, when_target_dt) = if let Some(bv) = base_val {
        let mut when_fields = vec![Arc::clone(&bv.field)];
        for (wv, _) in &wt_vals {
            when_fields.push(Arc::clone(&wv.field));
        }
        let common = match common_branch_type(&when_fields, &tz) {
            Ok(dt) => dt,
            Err(e) => return BoundExpr::err(e),
        };
        let bp = match coerce_bound_value_expr(&env, &bv, &common, "case") {
            Ok(expr) => expr,
            Err(e) => return BoundExpr::err(e),
        };
        (Some(bp), Some(common))
    } else {
        (None, None)
    };

    let mut phys_pairs = Vec::with_capacity(wt_vals.len());
    for (wv, tv) in wt_vals {
        let wp = match &when_target_dt {
            Some(dt) => match coerce_bound_value_expr(&env, &wv, dt, "case") {
                Ok(expr) => expr,
                Err(e) => return BoundExpr::err(e),
            },
            None => match coerce_bound_value_expr(&env, &wv, &ArrowDataType::Boolean, "case") {
                Ok(expr) => expr,
                Err(e) => return BoundExpr::err(e),
            },
        };
        let tp = match coerce_bound_value_expr(&env, &tv, &target_then_dt, "case") {
            Ok(expr) => expr,
            Err(e) => return BoundExpr::err(e),
        };
        phys_pairs.push((wp, tp));
    }
    let phys_else = match else_val {
        Some(ev) => match coerce_bound_value_expr(&env, &ev, &target_then_dt, "case") {
            Ok(expr) => Some(expr),
            Err(e) => return BoundExpr::err(e),
        },
        None => None,
    };
    let phys = match CaseExpr::try_new(base_phys, phys_pairs, phys_else) {
        Ok(c) => Arc::new(c),
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };
    let field = Arc::new(Field::new("case", target_then_dt, nullable));
    BoundExpr::ok(BoundExprValue {
        expr: phys,
        field,
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env,
    })
}

pub(crate) fn binary(left: BoundExpr, op: Operator, right: BoundExpr) -> BoundExpr {
    let lv = match left.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let rv = match right.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let env = merge_env(lv.env.clone(), rv.env.clone());
    let tz = env_timezone(&env);
    let result_dt = match binary_result_type(lv.field.data_type(), op, rv.field.data_type(), tz) {
        Ok(dt) => dt,
        Err(e) => return BoundExpr::err(e),
    };
    let (l_target, r_target) =
        match binary_coercion_targets(lv.field.data_type(), op, rv.field.data_type(), tz) {
            Ok(targets) => targets,
            Err(e) => return BoundExpr::err(e),
        };
    let l_coerced = match coerce_bound_value_expr(&env, &lv, &l_target, "binary") {
        Ok(expr) => expr,
        Err(e) => return BoundExpr::err(e),
    };
    let r_coerced = match coerce_bound_value_expr(&env, &rv, &r_target, "binary") {
        Ok(expr) => expr,
        Err(e) => return BoundExpr::err(e),
    };
    let nullable = if matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) {
        false
    } else if matches!(op, Operator::Divide | Operator::Modulo) {
        true
    } else {
        lv.field.is_nullable() || rv.field.is_nullable()
    };
    let field = Arc::new(Field::new("binary", result_dt, nullable));
    BoundExpr::ok(BoundExprValue {
        expr: Arc::new(BinaryExpr::new(l_coerced, op, r_coerced)),
        field,
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env,
    })
}

pub(crate) fn not(expr: BoundExpr) -> BoundExpr {
    let val = match expr.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    record_private_arg_use(&val.env, val.arg_index);
    let phys = cast_physical_if_needed(val.expr, val.field.data_type(), &ArrowDataType::Boolean);
    let constant = match val.constant {
        Some(ScalarValue::Boolean(b)) => Some(ScalarValue::Boolean(b.map(|v| !v))),
        _ => None,
    };
    BoundExpr::ok(BoundExprValue {
        expr: Arc::new(NotExpr::new(phys)),
        field: Arc::new(Field::new(
            "not",
            ArrowDataType::Boolean,
            val.field.is_nullable(),
        )),
        constant,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env: val.env,
    })
}

pub(crate) fn is_null(expr: BoundExpr) -> BoundExpr {
    let val = match expr.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    record_private_arg_use(&val.env, val.arg_index);
    let constant = val
        .constant
        .as_ref()
        .map(|sv| ScalarValue::Boolean(Some(sv.is_null())));
    BoundExpr::ok(BoundExprValue {
        expr: Arc::new(IsNullExpr::new(val.expr)),
        field: Arc::new(Field::new("is_null", ArrowDataType::Boolean, false)),
        constant,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env: val.env,
    })
}

pub(crate) fn or(left: BoundExpr, right: BoundExpr) -> BoundExpr {
    left.or(right)
}

pub(crate) fn in_list(expr: BoundExpr, list: Vec<BoundExpr>, negated: bool) -> BoundExpr {
    let ev = match expr.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let mut env = ev.env;
    let mut list_vals = Vec::with_capacity(list.len());
    for item in list {
        let iv = match item.into_value() {
            Ok(v) => v,
            Err(e) => return BoundExpr::err(e),
        };
        env = merge_env(env, iv.env.clone());
        list_vals.push(iv);
    }
    let tz = env_timezone(&env);
    let mut all_fields = vec![Arc::clone(&ev.field)];
    for iv in &list_vals {
        all_fields.push(Arc::clone(&iv.field));
    }
    let target_dt = match common_branch_type(&all_fields, tz) {
        Ok(dt) => dt,
        Err(e) => return BoundExpr::err(e),
    };
    let nullable = ev.field.is_nullable() || list_vals.iter().any(|iv| iv.field.is_nullable());
    record_private_arg_use(&env, ev.arg_index);
    for iv in &list_vals {
        record_private_arg_use(&env, iv.arg_index);
    }
    let ep = cast_physical_if_needed(ev.expr, ev.field.data_type(), &target_dt);
    let phys_list: Vec<Arc<dyn PhysicalExpr>> = list_vals
        .into_iter()
        .map(|iv| cast_physical_if_needed(iv.expr, iv.field.data_type(), &target_dt))
        .collect();
    let schema = env
        .as_ref()
        .map(|e| e.input_schema.as_ref())
        .unwrap_or_else(|| empty_arrow_schema());
    let phys = match InListExpr::try_new(ep, phys_list, negated, schema) {
        Ok(p) => Arc::new(p) as Arc<dyn PhysicalExpr>,
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };
    BoundExpr::ok(BoundExprValue {
        expr: phys,
        field: Arc::new(Field::new("in_list", ArrowDataType::Boolean, nullable)),
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env,
    })
}

pub(crate) fn like(
    negated: bool,
    expr: BoundExpr,
    pattern: BoundExpr,
    _escape_char: Option<char>,
    case_insensitive: bool,
) -> BoundExpr {
    let ev = match expr.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let pv = match pattern.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let env = merge_env(ev.env, pv.env);
    record_private_arg_use(&env, ev.arg_index);
    record_private_arg_use(&env, pv.arg_index);
    let target_dt =
        like_coercion(ev.field.data_type(), pv.field.data_type()).unwrap_or(ArrowDataType::Utf8);
    let ep = cast_physical_if_needed(ev.expr, ev.field.data_type(), &target_dt);
    let pp = cast_physical_if_needed(pv.expr, pv.field.data_type(), &target_dt);
    let nullable = ev.field.is_nullable() || pv.field.is_nullable();
    BoundExpr::ok(BoundExprValue {
        expr: Arc::new(LikeExpr::new(negated, case_insensitive, ep, pp)),
        field: Arc::new(Field::new("like", ArrowDataType::Boolean, nullable)),
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env,
    })
}

pub(crate) fn call_udf(udf: impl Into<Arc<ScalarUDF>>, args: Vec<BoundExpr>) -> BoundExpr {
    let udf: Arc<ScalarUDF> = udf.into();
    let mut vals = Vec::with_capacity(args.len());
    let mut env: Option<KernelEnv> = None;
    for arg in args {
        let v = match arg.into_value() {
            Ok(v) => v,
            Err(e) => return BoundExpr::err(e),
        };
        env = merge_env(env, v.env.clone());
        vals.push(v);
    }

    let raw_fields: Vec<FieldRef> = vals.iter().map(|v| Arc::clone(&v.field)).collect();
    let coerced_fields = match coerce_scalar_udf_fields(&udf, &raw_fields) {
        Ok(f) => f,
        Err(e) => return BoundExpr::err(e),
    };
    let mut phys_args = Vec::with_capacity(vals.len());
    let mut scalar_opts = Vec::with_capacity(vals.len());
    for (idx, val) in vals.into_iter().enumerate() {
        let target_dt = coerced_fields[idx].data_type();
        let coerced = match coerce_bound_value_expr(&env, &val, target_dt, udf.name()) {
            Ok(expr) => expr,
            Err(e) => return BoundExpr::err(e),
        };
        phys_args.push(coerced);
        scalar_opts.push(val.constant.and_then(|sv| {
            if sv.data_type() == *target_dt {
                Some(sv)
            } else if sv.is_null() {
                ScalarValue::try_from(target_dt).ok()
            } else {
                sv.cast_to(target_dt).ok()
            }
        }));
    }
    let scalar_refs: Vec<Option<&ScalarValue>> = scalar_opts.iter().map(|s| s.as_ref()).collect();
    let return_field = match udf.return_field_from_args(ReturnFieldArgs {
        arg_fields: &coerced_fields,
        scalar_arguments: &scalar_refs,
    }) {
        Ok(f) => f,
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };
    let config_options = env
        .as_ref()
        .map(|e| Arc::clone(&e.config_options))
        .unwrap_or_else(|| Arc::new(ConfigOptions::default()));
    let phys: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        udf.name(),
        Arc::clone(&udf),
        phys_args,
        Arc::clone(&return_field),
        config_options,
    ));
    BoundExpr::ok(BoundExprValue {
        expr: phys,
        field: return_field,
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env,
    })
}

pub(crate) fn lambda(params: Vec<String>, body: BoundExpr) -> BoundExpr {
    let val = match body.into_value() {
        Ok(v) => v,
        Err(e) => return BoundExpr::err(e),
    };
    let phys = match physical_lambda(params.clone(), val.expr) {
        Ok(p) => p,
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };
    BoundExpr::ok(BoundExprValue {
        expr: phys,
        field: val.field,
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: Some(params),
        env: val.env,
    })
}

pub(crate) fn lambda_var(name: impl Into<String>, field: Option<FieldRef>) -> BoundExpr {
    let name = name.into();
    let named_field = match field {
        Some(f) => Arc::new(f.as_ref().clone().with_name(name)),
        None => Arc::new(Field::new(name, ArrowDataType::Null, true)),
    };
    BoundExpr::ok(BoundExprValue {
        expr: Arc::new(LambdaVariable::new(usize::MAX, Arc::clone(&named_field))),
        field: named_field,
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env: None,
    })
}

pub(crate) fn call_higher_order(
    udf: impl Into<Arc<HigherOrderUDF>>,
    args: Vec<BoundExpr>,
) -> BoundExpr {
    let udf: Arc<HigherOrderUDF> = udf.into();
    let mut vals = Vec::with_capacity(args.len());
    let mut env: Option<KernelEnv> = None;
    for arg in args {
        let v = match arg.into_value() {
            Ok(v) => v,
            Err(e) => return BoundExpr::err(e),
        };
        env = merge_env(env, v.env.clone());
        vals.push(v);
    }
    let resolved_env = env.clone().unwrap_or_else(KernelEnv::default_env);
    let raw_arg_fields: Vec<ValueOrLambda<FieldRef, FieldRef>> = vals
        .iter()
        .map(|v| {
            if v.lambda_params.is_some() {
                ValueOrLambda::Lambda(Arc::clone(&v.field))
            } else {
                ValueOrLambda::Value(Arc::clone(&v.field))
            }
        })
        .collect();
    let coerced_fields = match value_fields_with_higher_order_udf(&raw_arg_fields, &udf) {
        Ok(fields) => fields,
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };

    let mut progress_fields: Vec<ValueOrLambda<FieldRef, Option<FieldRef>>> =
        Vec::with_capacity(vals.len());
    let mut value_phys: Vec<Option<Arc<dyn PhysicalExpr>>> = Vec::with_capacity(vals.len());
    for (idx, val) in vals.iter().enumerate() {
        if val.lambda_params.is_some() {
            progress_fields.push(ValueOrLambda::Lambda(Some(Arc::clone(&val.field))));
            value_phys.push(None);
        } else {
            let target_dt = match &coerced_fields[idx] {
                ValueOrLambda::Value(f) | ValueOrLambda::Lambda(f) => f.data_type(),
            };
            let phys = match coerce_bound_value_expr(&env, val, target_dt, udf.name()) {
                Ok(expr) => expr,
                Err(e) => return BoundExpr::err(e),
            };
            let actual_field = match phys.return_field(resolved_env.input_schema.as_ref()) {
                Ok(field) => field,
                Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
            };
            progress_fields.push(ValueOrLambda::Value(actual_field));
            value_phys.push(Some(phys));
        }
    }

    let param_lists = match udf.lambda_parameters(0, &progress_fields) {
        Ok(LambdaParametersProgress::Complete(lists)) => lists,
        Ok(LambdaParametersProgress::Partial(partial)) => partial.into_iter().flatten().collect(),
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };

    let mut has_placeholder_lambda = false;
    let mut lambda_iter = param_lists.into_iter();
    let mut phys_args = Vec::with_capacity(vals.len());
    for (idx, val) in vals.into_iter().enumerate() {
        if let Some(params) = val.lambda_params {
            let param_fields = lambda_iter.next().unwrap_or_default();
            // Extract inner body if `val.expr` is already a `LambdaExpr`; otherwise treat `val.expr`
            // directly as the lambda body expression.
            let body_expr = if let Some(le) = val.expr.downcast_ref::<LambdaExpr>() {
                Arc::clone(le.body())
            } else {
                has_placeholder_lambda = true;
                val.expr
            };
            let base_len = resolved_env.input_schema.fields().len();
            let effective_params: Vec<String> = params
                .iter()
                .map(|name| {
                    let used = body_expr
                        .exists(|node| {
                            if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
                                return Ok(lv.field().name() == name);
                            }
                            Ok(false)
                        })
                        .unwrap_or(false);
                    if !used && resolved_env.input_schema.index_of(name).is_ok() {
                        let mut fresh = name.clone();
                        while resolved_env.input_schema.index_of(&fresh).is_ok() {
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
            let reconciled = match reconcile_lambda_variable_fields(body_expr, base_len, &bindings)
            {
                Ok(r) => r,
                Err(e) => return BoundExpr::err(e),
            };
            let built_lambda = match physical_lambda(effective_params, reconciled) {
                Ok(l) => l,
                Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
            };
            phys_args.push(built_lambda);
        } else if let Some(phys) = value_phys[idx].take() {
            phys_args.push(phys);
        }
    }

    let return_field = match udf.return_field_from_args(HigherOrderReturnFieldArgs {
        arg_fields: &coerced_fields,
        scalar_arguments: &vec![None; coerced_fields.len()],
    }) {
        Ok(f) => f,
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };
    let phys: Arc<dyn PhysicalExpr> = match HigherOrderFunctionExpr::try_new_with_schema(
        Arc::clone(&udf),
        phys_args,
        resolved_env.input_schema.as_ref(),
        Arc::clone(&resolved_env.config_options),
    ) {
        Ok(ho) => Arc::new(ho),
        Err(_) if has_placeholder_lambda => {
            // During bind-time placeholder schema construction, lambda body placeholders reference
            // synthetic column slots; return a typed placeholder carrying the exact inferred field.
            let null_sv =
                ScalarValue::try_new_null(return_field.data_type()).unwrap_or(ScalarValue::Null);
            Arc::new(Literal::new(null_sv))
        }
        Err(e) => return BoundExpr::err(PlanError::DataFusionError(e)),
    };
    BoundExpr::ok(BoundExprValue {
        expr: phys,
        field: return_field,
        constant: None,
        alias: None,
        arg_index: None,
        lambda_params: None,
        env,
    })
}

fn reconcile_lambda_variable_fields(
    expr: Arc<dyn PhysicalExpr>,
    base_len: usize,
    bindings: &[(String, FieldRef)],
) -> PlanResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
            let idx = lv.index();
            if idx == usize::MAX
                && let Some(pos) = bindings
                    .iter()
                    .position(|(name, _)| name == lv.field().name())
            {
                let target_field = &bindings[pos].1;
                let old_dt = lv.field().data_type().clone();
                let new_dt = target_field.data_type().clone();
                let mut rebuilt: Arc<dyn PhysicalExpr> = Arc::new(LambdaVariable::new(
                    base_len + pos,
                    Arc::clone(target_field),
                ));
                if old_dt != ArrowDataType::Null && old_dt != new_dt {
                    rebuilt = Arc::new(CastExpr::new(rebuilt, old_dt, None));
                }
                return Ok(Transformed::yes(rebuilt));
            }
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

pub(crate) fn coerce_scalar_udf_fields(
    udf: &ScalarUDF,
    raw_fields: &[FieldRef],
) -> PlanResult<Vec<FieldRef>> {
    fields_with_udf(raw_fields, udf)
        .map(|coerced| restore_unchanged_field_metadata(raw_fields, coerced))
        .map_err(PlanError::DataFusionError)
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

pub(crate) fn coerce_aggregate_udf_fields(
    udf: &AggregateUDF,
    raw_fields: &[FieldRef],
) -> PlanResult<Vec<FieldRef>> {
    fields_with_udf(raw_fields, udf)
        .map(|coerced| restore_unchanged_field_metadata(raw_fields, coerced))
        .map_err(PlanError::DataFusionError)
}

pub(crate) fn coerce_window_udf_fields(
    udf: &datafusion_expr::WindowUDF,
    raw_fields: &[FieldRef],
) -> PlanResult<Vec<FieldRef>> {
    fields_with_udf(raw_fields, udf)
        .map(|coerced| restore_unchanged_field_metadata(raw_fields, coerced))
        .map_err(PlanError::DataFusionError)
}

pub(crate) fn cast_physical_if_needed(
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
    coercer
        .get_result_type()
        .map_err(PlanError::DataFusionError)
}

fn binary_coercion_targets(
    left_dt: &ArrowDataType,
    op: Operator,
    right_dt: &ArrowDataType,
    session_timezone: &str,
) -> PlanResult<(ArrowDataType, ArrowDataType)> {
    if matches!(op, Operator::And | Operator::Or) {
        return Ok((ArrowDataType::Boolean, ArrowDataType::Boolean));
    }
    let mut coercer = BinaryTypeCoercer::new(left_dt, &op, right_dt);
    if !session_timezone.is_empty() {
        coercer = coercer.with_session_time_zone(Some(session_timezone));
    }
    coercer
        .get_input_types()
        .map_err(PlanError::DataFusionError)
}

pub(crate) fn common_branch_type(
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
            Some(prev) => match comparison_coercion_with_session_timezone(&prev, dt, tz) {
                Some(common) => common,
                None if same_data_type_ignoring_inner_field_flags(&prev, dt) => prev,
                None => {
                    return Err(PlanError::invalid(format!(
                        "cannot coerce branch types {prev} and {dt} to a common type"
                    )));
                }
            },
        });
    }
    Ok(acc.unwrap_or(ArrowDataType::Null))
}

impl Add for BoundExpr {
    type Output = Self;
    fn add(self, rhs: Self) -> Self {
        binary(self, Operator::Plus, rhs)
    }
}

impl Sub for BoundExpr {
    type Output = Self;
    fn sub(self, rhs: Self) -> Self {
        binary(self, Operator::Minus, rhs)
    }
}

impl Mul for BoundExpr {
    type Output = Self;
    fn mul(self, rhs: Self) -> Self {
        binary(self, Operator::Multiply, rhs)
    }
}

impl Div for BoundExpr {
    type Output = Self;
    fn div(self, rhs: Self) -> Self {
        binary(self, Operator::Divide, rhs)
    }
}

impl Rem for BoundExpr {
    type Output = Self;
    fn rem(self, rhs: Self) -> Self {
        binary(self, Operator::Modulo, rhs)
    }
}

impl Neg for BoundExpr {
    type Output = Self;
    fn neg(self) -> Self {
        let val = match self.into_value() {
            Ok(v) => v,
            Err(e) => return BoundExpr::err(e),
        };
        record_private_arg_use(&val.env, val.arg_index);
        let constant = val.constant.as_ref().and_then(|sv| match sv {
            ScalarValue::Int8(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int8(Some(v))),
            ScalarValue::Int16(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int16(Some(v))),
            ScalarValue::Int32(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int32(Some(v))),
            ScalarValue::Int64(Some(n)) => n.checked_neg().map(|v| ScalarValue::Int64(Some(v))),
            ScalarValue::Float32(Some(n)) => Some(ScalarValue::Float32(Some(-n))),
            ScalarValue::Float64(Some(n)) => Some(ScalarValue::Float64(Some(-n))),
            _ => None,
        });
        BoundExpr::ok(BoundExprValue {
            expr: Arc::new(NegativeExpr::new(val.expr)),
            field: val.field,
            constant,
            alias: None,
            arg_index: None,
            lambda_params: None,
            env: val.env,
        })
    }
}

impl BitAnd for BoundExpr {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        binary(self, Operator::BitwiseAnd, rhs)
    }
}

impl BitOr for BoundExpr {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        binary(self, Operator::BitwiseOr, rhs)
    }
}

impl BitXor for BoundExpr {
    type Output = Self;
    fn bitxor(self, rhs: Self) -> Self {
        binary(self, Operator::BitwiseXor, rhs)
    }
}

impl Shl for BoundExpr {
    type Output = Self;
    fn shl(self, rhs: Self) -> Self {
        binary(self, Operator::BitwiseShiftLeft, rhs)
    }
}

impl Shr for BoundExpr {
    type Output = Self;
    fn shr(self, rhs: Self) -> Self {
        binary(self, Operator::BitwiseShiftRight, rhs)
    }
}

/// Direct `ScalarUDF` physical constructor helpers returning [`BoundExpr`].
#[expect(dead_code)]
pub(crate) mod udf_fn {
    use datafusion::config::ConfigOptions;
    use datafusion::functions::{core, crypto, datetime, encoding, math, regex, string, unicode};
    use datafusion::functions_nested as nested;
    use datafusion_spark::function as spark;

    use crate::kernel::scalar::{BoundExpr, call_udf};

    pub fn coalesce(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(core::coalesce(), args)
    }
    pub fn nvl(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(core::nvl(), vec![a, b])
    }
    pub fn nvl2(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(core::nvl2(), vec![a, b, c])
    }
    pub fn nullif(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(core::nullif(), vec![a, b])
    }
    pub fn named_struct(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(core::named_struct(), args)
    }
    pub fn r#struct(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(core::r#struct(), args)
    }
    pub fn get_field(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(core::get_field(), vec![a, b])
    }
    pub fn greatest(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(core::greatest(), args)
    }
    pub fn least(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(core::least(), args)
    }
    pub fn arrow_typeof(a: BoundExpr) -> BoundExpr {
        call_udf(core::arrow_typeof(), vec![a])
    }
    pub fn version() -> BoundExpr {
        call_udf(core::version(), vec![])
    }
    pub fn abs(a: BoundExpr) -> BoundExpr {
        call_udf(math::abs(), vec![a])
    }
    pub fn acos(a: BoundExpr) -> BoundExpr {
        call_udf(math::acos(), vec![a])
    }
    pub fn acosh(a: BoundExpr) -> BoundExpr {
        call_udf(math::acosh(), vec![a])
    }
    pub fn asin(a: BoundExpr) -> BoundExpr {
        call_udf(math::asin(), vec![a])
    }
    pub fn asinh(a: BoundExpr) -> BoundExpr {
        call_udf(math::asinh(), vec![a])
    }
    pub fn atan(a: BoundExpr) -> BoundExpr {
        call_udf(math::atan(), vec![a])
    }
    pub fn atan2(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(math::atan2(), vec![a, b])
    }
    pub fn atanh(a: BoundExpr) -> BoundExpr {
        call_udf(math::atanh(), vec![a])
    }
    pub fn cbrt(a: BoundExpr) -> BoundExpr {
        call_udf(math::cbrt(), vec![a])
    }
    pub fn ceil(a: BoundExpr) -> BoundExpr {
        call_udf(math::ceil(), vec![a])
    }
    pub fn cos(a: BoundExpr) -> BoundExpr {
        call_udf(math::cos(), vec![a])
    }
    pub fn cosh(a: BoundExpr) -> BoundExpr {
        call_udf(math::cosh(), vec![a])
    }
    pub fn cot(a: BoundExpr) -> BoundExpr {
        call_udf(math::cot(), vec![a])
    }
    pub fn degrees(a: BoundExpr) -> BoundExpr {
        call_udf(math::degrees(), vec![a])
    }
    pub fn exp(a: BoundExpr) -> BoundExpr {
        call_udf(math::exp(), vec![a])
    }
    pub fn factorial(a: BoundExpr) -> BoundExpr {
        call_udf(math::factorial(), vec![a])
    }
    pub fn floor(a: BoundExpr) -> BoundExpr {
        call_udf(math::floor(), vec![a])
    }
    pub fn gcd(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(math::gcd(), vec![a, b])
    }
    pub fn isnan(a: BoundExpr) -> BoundExpr {
        call_udf(math::isnan(), vec![a])
    }
    pub fn iszero(a: BoundExpr) -> BoundExpr {
        call_udf(math::iszero(), vec![a])
    }
    pub fn lcm(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(math::lcm(), vec![a, b])
    }
    pub fn ln(a: BoundExpr) -> BoundExpr {
        call_udf(math::ln(), vec![a])
    }
    pub fn log(base: BoundExpr, x: BoundExpr) -> BoundExpr {
        call_udf(math::log(), vec![base, x])
    }
    pub fn log2(a: BoundExpr) -> BoundExpr {
        call_udf(math::log2(), vec![a])
    }
    pub fn log10(a: BoundExpr) -> BoundExpr {
        call_udf(math::log10(), vec![a])
    }
    pub fn nanvl(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(math::nanvl(), vec![a, b])
    }
    pub fn pi() -> BoundExpr {
        call_udf(math::pi(), vec![])
    }
    pub fn power(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(math::power(), vec![a, b])
    }
    pub fn radians(a: BoundExpr) -> BoundExpr {
        call_udf(math::radians(), vec![a])
    }
    pub fn round(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(math::round(), args)
    }
    pub fn signum(a: BoundExpr) -> BoundExpr {
        call_udf(math::signum(), vec![a])
    }
    pub fn sin(a: BoundExpr) -> BoundExpr {
        call_udf(math::sin(), vec![a])
    }
    pub fn sinh(a: BoundExpr) -> BoundExpr {
        call_udf(math::sinh(), vec![a])
    }
    pub fn sqrt(a: BoundExpr) -> BoundExpr {
        call_udf(math::sqrt(), vec![a])
    }
    pub fn tan(a: BoundExpr) -> BoundExpr {
        call_udf(math::tan(), vec![a])
    }
    pub fn tanh(a: BoundExpr) -> BoundExpr {
        call_udf(math::tanh(), vec![a])
    }
    pub fn trunc(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(math::trunc(), args)
    }
    pub fn ascii(a: BoundExpr) -> BoundExpr {
        call_udf(string::ascii(), vec![a])
    }
    pub fn bit_length(a: BoundExpr) -> BoundExpr {
        call_udf(string::bit_length(), vec![a])
    }
    pub fn btrim(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(string::btrim(), args)
    }
    pub fn character_length(a: BoundExpr) -> BoundExpr {
        call_udf(unicode::character_length(), vec![a])
    }
    pub fn chr(a: BoundExpr) -> BoundExpr {
        call_udf(string::chr(), vec![a])
    }
    pub fn concat(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(string::concat(), args)
    }
    pub fn concat_ws(sep: BoundExpr, args: Vec<BoundExpr>) -> BoundExpr {
        let mut all = Vec::with_capacity(args.len() + 1);
        all.push(sep);
        all.extend(args);
        call_udf(string::concat_ws(), all)
    }
    pub fn contains(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(string::contains(), vec![a, b])
    }
    pub fn ends_with(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(string::ends_with(), vec![a, b])
    }
    pub fn find_in_set(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(unicode::find_in_set(), vec![a, b])
    }
    pub fn initcap(a: BoundExpr) -> BoundExpr {
        call_udf(unicode::initcap(), vec![a])
    }
    pub fn instr(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(unicode::strpos(), vec![a, b])
    }
    pub fn left(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(unicode::left(), vec![a, b])
    }
    pub fn levenshtein(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(string::levenshtein(), vec![a, b])
    }
    pub fn lower(a: BoundExpr) -> BoundExpr {
        call_udf(string::lower(), vec![a])
    }
    pub fn lpad(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(unicode::lpad(), args)
    }
    pub fn ltrim(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(string::ltrim(), args)
    }
    pub fn octet_length(a: BoundExpr) -> BoundExpr {
        call_udf(string::octet_length(), vec![a])
    }
    pub fn overlay(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(core::overlay(), args)
    }
    pub fn repeat(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(string::repeat(), vec![a, b])
    }
    pub fn replace(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(string::replace(), vec![a, b, c])
    }
    pub fn reverse(a: BoundExpr) -> BoundExpr {
        call_udf(unicode::reverse(), vec![a])
    }
    pub fn right(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(unicode::right(), vec![a, b])
    }
    pub fn rpad(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(unicode::rpad(), args)
    }
    pub fn rtrim(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(string::rtrim(), args)
    }
    pub fn split_part(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(string::split_part(), vec![a, b, c])
    }
    pub fn starts_with(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(string::starts_with(), vec![a, b])
    }
    pub fn strpos(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(unicode::strpos(), vec![a, b])
    }
    pub fn substr(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(unicode::substr(), vec![a, b])
    }
    pub fn substring(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(unicode::substr(), vec![a, b, c])
    }
    pub fn substr_index(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(unicode::substr_index(), vec![a, b, c])
    }
    pub fn to_hex(a: BoundExpr) -> BoundExpr {
        call_udf(string::to_hex(), vec![a])
    }
    pub fn translate(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(unicode::translate(), vec![a, b, c])
    }
    pub fn upper(a: BoundExpr) -> BoundExpr {
        call_udf(string::upper(), vec![a])
    }
    pub fn uuid() -> BoundExpr {
        call_udf(string::uuid(), vec![])
    }
    pub fn md5(a: BoundExpr) -> BoundExpr {
        call_udf(crypto::md5(), vec![a])
    }
    pub fn sha224(a: BoundExpr) -> BoundExpr {
        call_udf(crypto::sha224(), vec![a])
    }
    pub fn sha256(a: BoundExpr) -> BoundExpr {
        call_udf(crypto::sha256(), vec![a])
    }
    pub fn sha384(a: BoundExpr) -> BoundExpr {
        call_udf(crypto::sha384(), vec![a])
    }
    pub fn sha512(a: BoundExpr) -> BoundExpr {
        call_udf(crypto::sha512(), vec![a])
    }
    pub fn digest(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(crypto::digest(), vec![a, b])
    }
    pub fn encode(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(encoding::encode(), vec![a, b])
    }
    pub fn decode(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(encoding::decode(), vec![a, b])
    }
    pub fn regexp_count(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(regex::regexp_count(), args)
    }
    pub fn regexp_instr(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(regex::regexp_instr(), args)
    }
    pub fn regexp_like(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(regex::regexp_like(), args)
    }
    pub fn regexp_match(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(regex::regexp_match(), args)
    }
    pub fn regexp_replace(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(regex::regexp_replace(), args)
    }
    pub fn current_date() -> BoundExpr {
        call_udf(datetime::current_date(), vec![])
    }
    pub fn current_time() -> BoundExpr {
        call_udf(datetime::current_time(), vec![])
    }
    pub fn date_bin(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(datetime::date_bin(), args)
    }
    pub fn date_part(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(datetime::date_part(), vec![a, b])
    }
    pub fn date_trunc(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(datetime::date_trunc(), vec![a, b])
    }
    pub fn from_unixtime(a: BoundExpr) -> BoundExpr {
        call_udf(datetime::from_unixtime(&ConfigOptions::default()), vec![a])
    }
    pub fn make_date(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(datetime::make_date(), vec![a, b, c])
    }
    pub fn now() -> BoundExpr {
        call_udf(datetime::now(&ConfigOptions::default()), vec![])
    }
    pub fn to_char(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(datetime::to_char(), vec![a, b])
    }
    pub fn to_date(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(datetime::to_date(), args)
    }
    pub fn to_local_time(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(datetime::to_local_time(), args)
    }
    pub fn to_timestamp(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(datetime::to_timestamp(&ConfigOptions::default()), args)
    }
    pub fn to_timestamp_micros(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(
            datetime::to_timestamp_micros(&ConfigOptions::default()),
            args,
        )
    }
    pub fn to_timestamp_millis(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(
            datetime::to_timestamp_millis(&ConfigOptions::default()),
            args,
        )
    }
    pub fn to_timestamp_nanos(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(
            datetime::to_timestamp_nanos(&ConfigOptions::default()),
            args,
        )
    }
    pub fn to_timestamp_seconds(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(
            datetime::to_timestamp_seconds(&ConfigOptions::default()),
            args,
        )
    }
    pub fn to_unixtime(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(datetime::to_unixtime(), args)
    }
    pub fn array_append(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::concat::array_append_udf(), vec![a, b])
    }
    pub fn array_concat(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(nested::concat::array_concat_udf(), args)
    }
    pub fn array_distinct(a: BoundExpr) -> BoundExpr {
        call_udf(nested::set_ops::array_distinct_udf(), vec![a])
    }
    pub fn array_element(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::extract::array_element_udf(), vec![a, b])
    }
    pub fn array_empty(a: BoundExpr) -> BoundExpr {
        call_udf(nested::empty::array_empty_udf(), vec![a])
    }
    pub fn array_except(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::except::array_except_udf(), vec![a, b])
    }
    pub fn array_has(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::array_has::array_has_udf(), vec![a, b])
    }
    pub fn array_has_all(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::array_has::array_has_all_udf(), vec![a, b])
    }
    pub fn array_has_any(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::array_has::array_has_any_udf(), vec![a, b])
    }
    pub fn array_intersect(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::set_ops::array_intersect_udf(), vec![a, b])
    }
    pub fn array_length(a: BoundExpr) -> BoundExpr {
        call_udf(nested::length::array_length_udf(), vec![a])
    }
    pub fn array_position(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::position::array_position_udf(), vec![a, b])
    }
    pub fn array_positions(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::position::array_positions_udf(), vec![a, b])
    }
    pub fn array_prepend(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::concat::array_prepend_udf(), vec![a, b])
    }
    pub fn array_remove(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::remove::array_remove_udf(), vec![a, b])
    }
    pub fn array_remove_all(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::remove::array_remove_all_udf(), vec![a, b])
    }
    pub fn array_repeat(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::repeat::array_repeat_udf(), vec![a, b])
    }
    pub fn array_replace_all(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(nested::replace::array_replace_all_udf(), vec![a, b, c])
    }
    pub fn array_reverse(a: BoundExpr) -> BoundExpr {
        call_udf(nested::reverse::array_reverse_udf(), vec![a])
    }
    pub fn array_slice(
        a: BoundExpr,
        b: BoundExpr,
        c: BoundExpr,
        d: Option<BoundExpr>,
    ) -> BoundExpr {
        let mut args = vec![a, b, c];
        if let Some(step) = d {
            args.push(step);
        }
        call_udf(nested::extract::array_slice_udf(), args)
    }
    pub fn array_sort(a: BoundExpr, b: Option<BoundExpr>, c: Option<BoundExpr>) -> BoundExpr {
        let mut args = vec![a];
        if let Some(order) = b {
            args.push(order);
        }
        if let Some(nulls) = c {
            args.push(nulls);
        }
        call_udf(nested::sort::array_sort_udf(), args)
    }
    pub fn array_to_string(a: BoundExpr, b: BoundExpr, c: Option<BoundExpr>) -> BoundExpr {
        let mut args = vec![a, b];
        if let Some(null_str) = c {
            args.push(null_str);
        }
        call_udf(nested::string::array_to_string_udf(), args)
    }
    pub fn array_union(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::set_ops::array_union_udf(), vec![a, b])
    }
    pub fn cardinality(a: BoundExpr) -> BoundExpr {
        call_udf(nested::cardinality::cardinality_udf(), vec![a])
    }
    pub fn flatten(a: BoundExpr) -> BoundExpr {
        call_udf(nested::flatten::flatten_udf(), vec![a])
    }
    pub fn make_array(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(nested::make_array::make_array_udf(), args)
    }
    pub fn map(keys: Vec<BoundExpr>, values: Vec<BoundExpr>) -> BoundExpr {
        call_udf(
            nested::map::map_udf(),
            vec![make_array(keys), make_array(values)],
        )
    }
    pub fn map_extract(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(nested::map_extract::map_extract_udf(), vec![a, b])
    }
    pub fn map_keys(a: BoundExpr) -> BoundExpr {
        call_udf(nested::map_keys::map_keys_udf(), vec![a])
    }
    pub fn map_values(a: BoundExpr) -> BoundExpr {
        call_udf(nested::map_values::map_values_udf(), vec![a])
    }
    pub fn map_entries(a: BoundExpr) -> BoundExpr {
        call_udf(nested::map_entries::map_entries_udf(), vec![a])
    }
    pub fn range(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(nested::range::range_udf(), vec![a, b, c])
    }
    pub fn gen_series(a: BoundExpr, b: BoundExpr, c: BoundExpr) -> BoundExpr {
        call_udf(nested::range::gen_series_udf(), vec![a, b, c])
    }
    pub fn string_to_array(a: BoundExpr, b: BoundExpr, c: Option<BoundExpr>) -> BoundExpr {
        let mut args = vec![a, b];
        if let Some(null_str) = c {
            args.push(null_str);
        }
        call_udf(nested::string::string_to_array_udf(), args)
    }
    pub fn spark_bit_count(a: BoundExpr) -> BoundExpr {
        call_udf(spark::bitwise::bit_count(), vec![a])
    }
    pub fn spark_bitwise_not(a: BoundExpr) -> BoundExpr {
        call_udf(spark::bitwise::bitwise_not(), vec![a])
    }
    pub fn spark_bit_get(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(spark::bitwise::bit_get(), vec![a, b])
    }
    pub fn spark_bitmap_bit_position(a: BoundExpr) -> BoundExpr {
        call_udf(spark::bitmap::bitmap_bit_position(), vec![a])
    }
    pub fn spark_bitmap_bucket_number(a: BoundExpr) -> BoundExpr {
        call_udf(spark::bitmap::bitmap_bucket_number(), vec![a])
    }
    pub fn spark_bitmap_count(a: BoundExpr) -> BoundExpr {
        call_udf(spark::bitmap::bitmap_count(), vec![a])
    }
    pub fn spark_crc32(a: BoundExpr) -> BoundExpr {
        call_udf(spark::hash::crc32(), vec![a])
    }
    pub fn spark_sha1(a: BoundExpr) -> BoundExpr {
        call_udf(spark::hash::sha1(), vec![a])
    }
    pub fn spark_sha2(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(spark::hash::sha2(), vec![a, b])
    }
    pub fn spark_expm1(a: BoundExpr) -> BoundExpr {
        call_udf(spark::math::expm1(), vec![a])
    }
    pub fn spark_factorial(a: BoundExpr) -> BoundExpr {
        call_udf(spark::math::factorial(), vec![a])
    }
    pub fn spark_hex(a: BoundExpr) -> BoundExpr {
        call_udf(spark::math::hex(), vec![a])
    }
    pub fn spark_hypot(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(spark::math::hypot(), vec![a, b])
    }
    pub fn spark_rint(a: BoundExpr) -> BoundExpr {
        call_udf(spark::math::rint(), vec![a])
    }
    pub fn spark_width_bucket(a: BoundExpr, b: BoundExpr, c: BoundExpr, d: BoundExpr) -> BoundExpr {
        call_udf(spark::math::width_bucket(), vec![a, b, c, d])
    }
    pub fn spark_char(a: BoundExpr) -> BoundExpr {
        call_udf(spark::string::char(), vec![a])
    }
    pub fn spark_ilike(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(spark::string::ilike(), vec![a, b])
    }
    pub fn spark_like(a: BoundExpr, b: BoundExpr) -> BoundExpr {
        call_udf(spark::string::like(), vec![a, b])
    }
    pub fn spark_luhn_check(a: BoundExpr) -> BoundExpr {
        call_udf(spark::string::luhn_check(), vec![a])
    }
    pub fn spark_space(a: BoundExpr) -> BoundExpr {
        call_udf(spark::string::space(), vec![a])
    }
    pub fn spark_substring(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(spark::string::substring(), args)
    }
    pub fn spark_json_tuple(args: Vec<BoundExpr>) -> BoundExpr {
        call_udf(spark::json::json_tuple(), args)
    }
}
