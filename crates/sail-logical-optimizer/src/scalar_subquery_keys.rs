// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::functions::expr_fn::nanvl;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::optimizer::decorrelate::PullUpCorrelatedExpr;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue, TableReference};
use datafusion_expr::expr::{Alias, BinaryExpr, Cast, GroupingSet, ScalarFunction, TryCast};
use datafusion_expr::expr_rewriter::{NamePreserver, strip_outer_reference};
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, Extension, Filter, Join, Projection, Subquery, SubqueryAlias,
};
use datafusion_expr::utils::{
    can_hash, collect_subquery_cols, conjunction, enumerate_grouping_sets,
    find_out_reference_exprs, grouping_set_to_exprlist, split_conjunction, split_conjunction_owned,
};
use datafusion_expr::{
    Expr, ExprSchemable, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, ScalarUDF,
    bitwise_and, lit,
};
use projection::project_with_keys;
use sail_common_datafusion::OPTIMIZER_CORRELATION_KEY_PREFIX;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, TYPE_METADATA_KEYS, field_has_type_metadata,
    field_with_type_metadata, fields_have_same_logical_type,
};
use sail_common_datafusion::time_truncate::TimeTruncate;
use sail_common_datafusion::uuid::UuidCast;
use sail_function::aggregate::first_last::first_value;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzMode};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::TimestampToTime;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_logical_plan::monotonic_id::MonotonicIdNode;

mod projection;

/// Normalize grouping keys for correlated lateral join subqueries prior to lateral decorrelation.
/// Correlated scalar subquery keys are normalized top-down during `ScalarSubqueryToJoin`.
#[derive(Debug)]
pub struct NormalizeScalarSubqueryKeys;

impl OptimizerRule for NormalizeScalarSubqueryKeys {
    fn name(&self) -> &str {
        "normalize_scalar_subquery_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if matches!(plan, LogicalPlan::Join(_)) {
            return normalize_lateral_subquery(plan, config);
        }
        Ok(Transformed::no(plan))
    }
}

/// Normalize grouping keys for native correlated `IN` and `EXISTS` aggregates,
/// which DataFusion decorrelates before scalar subqueries.
#[derive(Debug)]
pub struct NormalizePredicateSubqueryKeys;

impl OptimizerRule for NormalizePredicateSubqueryKeys {
    fn name(&self) -> &str {
        "normalize_predicate_subquery_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        normalize_predicate_subqueries(plan, config)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum SubqueryKind {
    Scalar,
    Predicate,
    Lateral,
}

fn predicate_subquery(expression: &Expr) -> Option<&Subquery> {
    match expression {
        Expr::Exists(exists) => Some(&exists.subquery),
        Expr::InSubquery(query) => Some(&query.subquery),
        _ => None,
    }
}

fn predicate_subquery_mut(expression: &mut Expr) -> Option<&mut Subquery> {
    match expression {
        Expr::Exists(exists) => Some(&mut exists.subquery),
        Expr::InSubquery(query) => Some(&mut query.subquery),
        _ => None,
    }
}

fn normalize_predicate_subqueries(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    if !matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::Filter(_)) {
        return Ok(Transformed::no(plan));
    }
    if !expressions_exist(&plan, |expression| {
        predicate_subquery(expression).is_some_and(|query| !query.outer_ref_columns.is_empty())
    })? {
        return Ok(Transformed::no(plan));
    }
    let names = NamePreserver::new(&plan);
    let mut reserved = BTreeSet::new();
    reserve_key_names(&mut reserved, plan.schema());
    plan.map_expressions(|expression| {
        let name = names.save(&expression);
        expression
            .transform_up(|mut expression| {
                let Some(query) = predicate_subquery_mut(&mut expression) else {
                    return Ok(Transformed::no(expression));
                };
                if query.outer_ref_columns.is_empty() {
                    return Ok(Transformed::no(expression));
                }
                let result = normalize_keys(
                    &query.subquery,
                    config.alias_generator(),
                    &mut reserved,
                    SubqueryKind::Predicate,
                )?
                .plan;
                if result.transformed {
                    query.subquery = Arc::new(result.data);
                }
                Ok(Transformed::new_transformed(expression, result.transformed))
            })
            .map(|result| result.update_data(|expression| name.restore(expression)))
    })
}

pub(crate) fn extract_lateral_subquery_ref(plan: &LogicalPlan) -> Option<&Subquery> {
    match plan {
        LogicalPlan::Subquery(sq) => Some(sq),
        LogicalPlan::SubqueryAlias(sa) => match sa.input.as_ref() {
            LogicalPlan::Subquery(sq) => Some(sq),
            _ => None,
        },
        _ => None,
    }
}

pub(crate) fn normalize_lateral_subquery(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(mut join) = plan else {
        return Ok(Transformed::no(plan));
    };
    if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    let is_correlated_lateral =
        extract_lateral_subquery_ref(join.right.as_ref()).is_some_and(|sq| {
            !sq.outer_ref_columns.is_empty() || holds_scope_outer_reference(&sq.subquery)
        });
    if !is_correlated_lateral {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    let mut reserved = BTreeSet::new();
    reserve_key_names(&mut reserved, join.left.schema());
    reserve_key_names(&mut reserved, join.right.schema());
    let mut transformed = false;
    let mut rewrite_sq = |mut sq: Subquery| -> Result<LogicalPlan> {
        let result = normalize_keys(
            &sq.subquery,
            config.alias_generator(),
            &mut reserved,
            SubqueryKind::Lateral,
        )?
        .plan;
        if result.transformed {
            sq.subquery = Arc::new(result.data);
            transformed = true;
        }
        Ok(LogicalPlan::Subquery(sq))
    };
    let right = match Arc::unwrap_or_clone(join.right) {
        LogicalPlan::Subquery(sq) => rewrite_sq(sq)?,
        LogicalPlan::SubqueryAlias(mut sa) => {
            sa.input = Arc::new(match Arc::unwrap_or_clone(sa.input) {
                LogicalPlan::Subquery(sq) => rewrite_sq(sq)?,
                other => other,
            });
            LogicalPlan::SubqueryAlias(sa)
        }
        other => other,
    };
    join.right = Arc::new(right);
    Ok(Transformed::new_transformed(
        LogicalPlan::Join(join),
        transformed,
    ))
}

/// Returns `(child_arg_index, step_is_try)` when `function` is one of Sail's deterministic
/// cast-lowering scalar UDFs whose non-child arguments (if any) are constants.
fn cast_chain_udf_step(function: &ScalarFunction) -> Option<(usize, bool)> {
    let inner = function.func.inner();
    if inner.is::<TimeTruncate>() || inner.is::<StructRename>() {
        return (function.args.len() == 1).then_some((0, false));
    }
    if let Some(d) = inner.downcast_ref::<FloatToDecimal>() {
        return (function.args.len() == 1).then_some((0, d.null_on_overflow()));
    }
    if let Some(d) = inner.downcast_ref::<Date>() {
        return matches!(function.args.as_slice(), [_] | [_, Expr::Literal(..)])
            .then_some((0, d.is_try()));
    }
    if let Some(c) = inner.downcast_ref::<ConvertTz>() {
        return (matches!(c.mode(), ConvertTzMode::Cast | ConvertTzMode::TryCast)
            && matches!(
                function.args.as_slice(),
                [Expr::Literal(..), Expr::Literal(..), _]
            ))
        .then_some((2, c.mode() == ConvertTzMode::TryCast));
    }
    if let Some(t) = inner.downcast_ref::<Timestamp>() {
        return (function.args.len() == 1).then_some((0, t.is_try() || !t.ansi_mode()));
    }
    if let Some(t) = inner.downcast_ref::<TimestampToTime>() {
        return matches!(function.args.as_slice(), [_, Expr::Literal(..)])
            .then_some((0, t.is_try()));
    }
    if inner.is::<ToUtf8>() || inner.is::<ToLargeUtf8>() || inner.is::<ToUtf8View>() {
        return matches!(function.args.as_slice(), [_] | [_, Expr::Literal(..)])
            .then_some((0, false));
    }
    if let Some(u) = inner.downcast_ref::<UuidCast>() {
        return (function.args.len() == 1).then_some((0, u.safe()));
    }
    None
}

fn cast_chain_step(expression: &Expr) -> Option<(&Expr, bool)> {
    match expression {
        Expr::Cast(cast) => Some((cast.expr.as_ref(), false)),
        Expr::TryCast(try_cast) => Some((try_cast.expr.as_ref(), true)),
        Expr::ScalarFunction(function) => {
            let (child_idx, is_try) = cast_chain_udf_step(function)?;
            Some((function.args.get(child_idx)?, is_try))
        }
        _ => None,
    }
}

/// Walks a deterministic cast/cast-lowering UDF chain (`depth >= 1`) down to a leaf `Column`,
/// returning `(column, any_step_is_try)`.
pub(crate) fn cast_chain_column(expression: &Expr) -> Option<(&Column, bool)> {
    let mut current = expression;
    let mut depth = 0usize;
    let mut any_try = false;
    loop {
        if let Some((next, step_is_try)) = cast_chain_step(current) {
            current = next;
            depth += 1;
            any_try |= step_is_try;
        } else if let Expr::Column(column) = current
            && depth > 0
        {
            return Some((column, any_try));
        } else {
            return None;
        }
    }
}

/// Returns the leaf `Column` of a strict (non-try) cast/cast-lowering UDF chain.
fn strict_cast_chain_column(expression: &Expr) -> Option<&Column> {
    cast_chain_column(expression).and_then(|(column, any_try)| (!any_try).then_some(column))
}

pub(crate) fn expr_contains_any_subquery(expression: &Expr) -> bool {
    expression
        .exists(|expr| {
            Ok(matches!(
                expr,
                Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
            ))
        })
        .unwrap_or(true)
}

fn expr_contains_scalar_subquery(expression: &Expr) -> bool {
    expression
        .exists(|expr| Ok(matches!(expr, Expr::ScalarSubquery(_))))
        .unwrap_or(false)
}

pub(crate) fn expr_contains_correlated_subquery(expression: &Expr) -> bool {
    expression
        .exists(|expr| {
            let sq = match expr {
                Expr::ScalarSubquery(sq) => Some(sq),
                Expr::Exists(ex) => Some(&ex.subquery),
                Expr::InSubquery(insq) => Some(&insq.subquery),
                Expr::SetComparison(sc) => Some(&sc.subquery),
                _ => None,
            };
            Ok(sq.is_some_and(|s| {
                !s.outer_ref_columns.is_empty() || holds_scope_outer_reference(&s.subquery)
            }))
        })
        .unwrap_or(true)
}

pub(crate) fn plan_has_scope_aggregate(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        Ok(match node {
            LogicalPlan::Subquery(_) => TreeNodeRecursion::Jump,
            LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(_) | LogicalPlan::Window(_) => {
                found = true;
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    });
    found
}

pub(crate) fn plan_has_volatile_expr(plan: &LogicalPlan) -> bool {
    plan.exists(|node| expressions_exist(node, |e| e.is_volatile_node()))
        .unwrap_or(true)
}

fn expr_contains_correlated_or_predicate_subquery(expression: &Expr) -> bool {
    expression
        .exists(|expr| match expr {
            Expr::ScalarSubquery(query) => Ok(!query.outer_ref_columns.is_empty()),
            Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) => Ok(true),
            _ => Ok(false),
        })
        .unwrap_or(true)
}

fn is_outer_only_expr(expression: &Expr) -> bool {
    !expression.any_column_refs()
        && expression.contains_outer()
        && !expr_contains_correlated_or_predicate_subquery(expression)
}

fn is_liftable_outer_expr(expression: &Expr) -> bool {
    is_outer_only_expr(expression) && !expression.is_volatile()
}

fn time_unit_rank(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn time_field_precision(field: &Field) -> Option<u8> {
    if let Some(raw) = field.metadata().get(SPARK_TIME_PRECISION_METADATA_KEY)
        && let Ok(p) = raw.parse::<u8>()
    {
        return Some(p);
    }
    match unwrap_dictionary_and_ree(field.data_type()) {
        DataType::Time32(TimeUnit::Second) => Some(0),
        DataType::Time32(TimeUnit::Millisecond) => Some(3),
        DataType::Time64(TimeUnit::Microsecond) => Some(6),
        DataType::Time64(TimeUnit::Nanosecond) => Some(9),
        _ => None,
    }
}

fn is_time_upcast_field(from: &Field, to: &Field) -> bool {
    let from_dt = unwrap_dictionary_and_ree(from.data_type());
    let to_dt = to.data_type();
    match (from_dt, to_dt) {
        (
            DataType::Time32(u1) | DataType::Time64(u1),
            DataType::Time32(u2) | DataType::Time64(u2),
        ) => {
            time_unit_rank(u1) <= time_unit_rank(u2)
                && time_field_precision(from)
                    .zip(time_field_precision(to))
                    .is_some_and(|(p1, p2)| p1 <= p2)
        }
        _ => false,
    }
}

/// Returns `true` when `expr` is a correlated equality comparing a single-column cast chain
/// against a deterministic outer-reference-only expression.
pub(crate) fn is_cast_chain_equality_key(expr: &Expr) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    if binary.op != Operator::Eq {
        return false;
    }
    let is_cast_chain = |e: &Expr| cast_chain_column(e).is_some();
    (is_cast_chain(&binary.left) && is_liftable_outer_expr(&binary.right))
        || (is_cast_chain(&binary.right) && is_liftable_outer_expr(&binary.left))
}

/// Returns `true` when `expr` is a correlated equality whose inner side is a strict (non-try)
/// cast/cast-lowering UDF chain that [`NormalizeScalarSubqueryKeys`] accepts against the outer side.
pub(crate) fn is_strict_cast_chain_equality_key(expr: &Expr, schema: &DFSchema) -> bool {
    native_equality(expr, schema, true)
        .is_some_and(|(inner, _)| strict_cast_chain_column(inner).is_some())
}

/// Returns `true` when [`NormalizeScalarSubqueryKeys`] can lift correlation keys for `plan`.
pub(crate) fn can_lift_scalar_subquery_keys(plan: &LogicalPlan) -> Result<bool> {
    let normalized = normalize_user_window_keys(plan.clone())?.data;
    let mut reserved = BTreeSet::new();
    Ok(lift_keys(
        &normalized,
        &AliasGenerator::new(),
        &mut reserved,
        SubqueryKind::Scalar,
    )?
    .plan
    .transformed)
}

fn replace_cast_chain_column(chain: Expr, replacement: Expr) -> Expr {
    match chain {
        Expr::Column(_) => replacement,
        Expr::Cast(Cast { expr, field }) => Expr::Cast(Cast::new_from_field(
            Box::new(replace_cast_chain_column(*expr, replacement)),
            field,
        )),
        Expr::TryCast(TryCast { expr, field }) => Expr::TryCast(TryCast::new_from_field(
            Box::new(replace_cast_chain_column(*expr, replacement)),
            field,
        )),
        Expr::ScalarFunction(mut function) => {
            if let Some((child_idx, _)) = cast_chain_udf_step(&function)
                && let Some(arg) = function.args.get_mut(child_idx)
            {
                let inner = std::mem::replace(arg, Expr::Literal(ScalarValue::Null, None));
                *arg = replace_cast_chain_column(inner, replacement);
            }
            Expr::ScalarFunction(function)
        }
        other => other,
    }
}

fn native_equality<'a>(
    expression: &'a Expr,
    schema: &DFSchema,
    allow_volatile_outer: bool,
) -> Option<(&'a Expr, &'a Expr)> {
    let Expr::BinaryExpr(binary) = expression else {
        return None;
    };
    if binary.op != Operator::Eq {
        return None;
    }
    let matches_pair = |inner: &'a Expr, outer: &'a Expr| -> bool {
        is_outer_only_expr(outer)
            && (!outer.is_volatile() || allow_volatile_outer)
            && (matches!(inner, Expr::Column(_)) || cast_chain_column(inner).is_some())
    };
    let (left, right) = (
        strip_identity_cast(&binary.left, schema),
        strip_identity_cast(&binary.right, schema),
    );
    if matches_pair(left, &binary.right) {
        Some((left, &binary.right))
    } else if matches_pair(right, &binary.left) {
        Some((right, &binary.left))
    } else {
        None
    }
}

/// See through the same-logical-type cast that compares a lifted key, which filter
/// pushdown inlines as `CAST(CAST(column AS t) AS t)` or `CAST(<udf>(...) AS t)` in a later
/// optimizer pass, without stripping casts that change logical type metadata.
fn strip_identity_cast<'a>(expression: &'a Expr, schema: &DFSchema) -> &'a Expr {
    let Expr::Cast(cast) = expression else {
        return expression;
    };
    let inner = cast.expr.as_ref();
    let is_cast_or_chain_udf = match inner {
        Expr::Cast(_) | Expr::TryCast(_) => true,
        Expr::ScalarFunction(func) => cast_chain_udf_step(func).is_some(),
        _ => false,
    };
    if is_cast_or_chain_udf
        && let Ok((_, inner_field)) = inner.to_field(schema)
        && fields_have_same_logical_type(inner_field.as_ref(), cast.field.as_ref())
    {
        inner
    } else {
        expression
    }
}

/// Whether any expression of the node, at any depth, matches, without cloning them.
fn expressions_exist(plan: &LogicalPlan, mut matches: impl FnMut(&Expr) -> bool) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expression| {
        found = expression.exists(|expression| Ok(matches(expression)))?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// Reserve the field names that a generated key name could collide with.
pub(crate) fn reserve_key_names(reserved: &mut BTreeSet<String>, schema: &DFSchema) {
    reserved.extend(
        schema
            .fields()
            .iter()
            .map(|field| field.name())
            .filter(|name| name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX))
            .cloned(),
    );
}

/// Families selected for grouping the input instead of the cast result.
/// Successful values must remain one-to-one; measured costly families keep computed keys.
/// INT->FLOAT and BIGINT->FLOAT/DOUBLE round distinct keys together. Floating
/// string casts need private NaN handling; floating widening remains computed.
fn injective_cast(from: &DataType, to: &DataType) -> bool {
    // Decimal digits needed by every value of each signed integer type.
    let digits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    };
    let width = |precision: u8, scale: i8| i16::from(precision) - i16::from(scale);
    let field_cast = |from: &Field, to: &Field| {
        (!from.is_nullable() || to.is_nullable())
            && injective_cast(from.data_type(), to.data_type())
    };
    let array_cast = |from: &Field, to: &Field| {
        // Late integer-array conversion regresses even low-NDV grouping.
        !(from.data_type().is_integer()
            && to.data_type().is_integer()
            && from.data_type() != to.data_type())
            && field_cast(from, to)
    };
    match (from, to) {
        _ if from == to => true,
        (DataType::Null, _) => true,
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            digits(from).is_some()
                || from.is_decimal()
                || matches!(
                    from,
                    DataType::Boolean
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Time32(_)
                        | DataType::Timestamp(_, _)
                        | DataType::Interval(_)
                        | DataType::Duration(TimeUnit::Microsecond | TimeUnit::Nanosecond)
                )
        }
        (DataType::Boolean, _) => digits(to).is_some(),
        (
            DataType::Decimal32(p1, s1)
            | DataType::Decimal64(p1, s1)
            | DataType::Decimal128(p1, s1)
            | DataType::Decimal256(p1, s1),
            DataType::Decimal32(p2, s2)
            | DataType::Decimal64(p2, s2)
            | DataType::Decimal128(p2, s2)
            | DataType::Decimal256(p2, s2),
        ) => width(*p2, *s2) >= width(*p1, *s1) && s2 >= s1,
        (
            DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)
            | DataType::Decimal256(precision, scale),
            _,
        ) => {
            *scale == 0
                && match to {
                    DataType::Int8 => *precision <= 2,
                    DataType::Int16 => *precision <= 4,
                    DataType::Int32 => *precision <= 9,
                    // A 19-digit raw decimal key doubles storage versus the cast Int64.
                    DataType::Int64 => *precision <= 18,
                    _ => false,
                }
        }
        (
            _,
            DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)
            | DataType::Decimal256(precision, scale),
        ) => digits(from).is_some_and(|needed| *scale >= 0 && width(*precision, *scale) >= needed),
        (DataType::Int8 | DataType::Int16, DataType::Float32)
        | (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Float64) => true,
        // Date32->Timestamp remains computed: late conversion regressed distributed cases.
        (DataType::Date32, DataType::Date64) => true,
        (
            DataType::Time32(from_unit) | DataType::Time64(from_unit),
            DataType::Time32(to_unit) | DataType::Time64(to_unit),
        ) => time_unit_rank(from_unit) <= time_unit_rank(to_unit),
        (DataType::Timestamp(from_unit, _), DataType::Timestamp(to_unit, _)) => {
            from_unit == to_unit
                || matches!(
                    (from_unit, to_unit),
                    (
                        TimeUnit::Second,
                        TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond
                    ) | (
                        TimeUnit::Millisecond,
                        TimeUnit::Microsecond | TimeUnit::Nanosecond
                    ) | (TimeUnit::Microsecond, TimeUnit::Nanosecond)
                )
        }
        (DataType::List(from), DataType::List(to))
        | (DataType::LargeList(from), DataType::LargeList(to)) => array_cast(from, to),
        (DataType::FixedSizeList(from, n), DataType::FixedSizeList(to, m)) => {
            n == m && array_cast(from, to)
        }
        (DataType::Map(from, a), DataType::Map(to, b)) => a == b && field_cast(from, to),
        (DataType::Struct(from), DataType::Struct(to)) => {
            from.len() == to.len()
                && from
                    .iter()
                    .zip(to)
                    .all(|(from, to)| from.name() == to.name() && field_cast(from, to))
        }
        _ => digits(from)
            .zip(digits(to))
            .is_some_and(|(needed, wider)| wider > needed),
    }
}

pub(crate) struct LiftOutcome {
    pub(crate) plan: Transformed<LogicalPlan>,
    pub(crate) needs_cardinality_guard: bool,
}

impl LiftOutcome {
    fn unchanged(plan: &LogicalPlan) -> Self {
        Self {
            plan: Transformed::no(plan.clone()),
            needs_cardinality_guard: false,
        }
    }
}

pub(crate) fn collect_schema_names(used: &mut HashSet<String>, schema: &DFSchema) {
    for (qualifier, field) in schema.iter() {
        used.insert(field.name().clone());
        if let Some(q) = qualifier {
            used.insert(q.table().to_string());
        }
    }
}

pub(crate) fn collect_plan_schema_names(used: &mut HashSet<String>, plan: &LogicalPlan) {
    let _ = plan.apply(|node| {
        collect_schema_names(used, node.schema());
        Ok(match node {
            LogicalPlan::Subquery(_) => TreeNodeRecursion::Jump,
            _ => TreeNodeRecursion::Continue,
        })
    });
}

pub(crate) fn next_unique_name(
    aliases: &AliasGenerator,
    used: &mut HashSet<String>,
    prefix: &str,
) -> String {
    loop {
        let candidate = aliases.next(prefix);
        if used.insert(candidate.clone()) {
            return candidate;
        }
    }
}

pub(crate) struct PreparedRowGuardedSubquery {
    aliased_subquery: LogicalPlan,
    join_filter: Option<Expr>,
    val_col: Column,
    match_col: Column,
    pub(crate) packed_name: String,
}

enum OuterCarry {
    Grouped(Column),
    Aggregated {
        carry_name: String,
        qualifier: Option<TableReference>,
        field: FieldRef,
    },
}

pub(crate) fn prepare_row_guarded_scalar_subquery<F>(
    subquery_plan: LogicalPlan,
    outer_schema: &DFSchema,
    aliases: &AliasGenerator,
    used_names: &mut HashSet<String>,
    restrict_nested_domain: F,
) -> Result<Option<PreparedRowGuardedSubquery>>
where
    F: FnOnce(LogicalPlan, &[Expr], &AliasGenerator, &mut HashSet<String>) -> Result<LogicalPlan>,
{
    if subquery_plan.schema().fields().len() != 1 {
        return Ok(None);
    }
    let mut pull_up = PullUpCorrelatedExpr::new();
    let Ok(decorrelated_tnr) = subquery_plan.rewrite(&mut pull_up) else {
        return Ok(None);
    };
    if !pull_up.can_pull_up {
        return Ok(None);
    }
    let decorrelated = restrict_nested_domain(
        decorrelated_tnr.data,
        &pull_up.join_filters,
        aliases,
        used_names,
    )?;
    let decorrelated_schema = Arc::clone(decorrelated.schema());
    if decorrelated_schema.fields().is_empty() {
        return Ok(None);
    }

    let subqry_alias = next_unique_name(aliases, used_names, "__scalar_sq");
    let mut fresh_names = Vec::with_capacity(decorrelated_schema.fields().len());
    let mut proj_exprs = Vec::with_capacity(decorrelated_schema.fields().len() + 1);
    for (qualifier, field) in decorrelated_schema.iter() {
        let fresh = next_unique_name(aliases, used_names, "__sail_sq_col");
        let col = Column::new(qualifier.cloned(), field.name().clone());
        proj_exprs.push(Expr::Column(col).alias(&fresh));
        fresh_names.push(fresh);
    }
    let Some(val_fresh_name) = fresh_names.first().cloned() else {
        return Ok(None);
    };
    let match_fresh_name = next_unique_name(aliases, used_names, "__sail_sq_match");
    proj_exprs.push(lit(true).alias(&match_fresh_name));
    let aliased_subquery = LogicalPlanBuilder::from(decorrelated)
        .project(proj_exprs)?
        .alias(subqry_alias.clone())?
        .build()?;

    let mut resolved_all = true;
    let join_filter = match conjunction(pull_up.join_filters) {
        Some(filter_expr) => {
            let rewritten = filter_expr
                .transform_up(|expr| match expr {
                    Expr::Column(col) => {
                        let idx = match decorrelated_schema.index_of_column(&col) {
                            Ok(idx) => Some(idx),
                            Err(_) => decorrelated_schema.index_of_column_by_name(None, &col.name),
                        };
                        match idx.and_then(|idx| fresh_names.get(idx)) {
                            Some(fresh_name) => Ok(Transformed::yes(Expr::Column(Column::new(
                                Some(subqry_alias.clone()),
                                fresh_name.clone(),
                            )))),
                            None => {
                                resolved_all = false;
                                Ok(Transformed::no(Expr::Column(col)))
                            }
                        }
                    }
                    Expr::OuterReferenceColumn(_, outer_col) => {
                        if !outer_schema.has_column(&outer_col) {
                            resolved_all = false;
                            Ok(Transformed::no(Expr::Column(outer_col)))
                        } else {
                            Ok(Transformed::yes(Expr::Column(outer_col)))
                        }
                    }
                    other => Ok(Transformed::no(other)),
                })?
                .data;
            Some(rewritten)
        }
        None => None,
    };
    if !resolved_all {
        return Ok(None);
    }

    let packed_name = next_unique_name(aliases, used_names, "__sail_scalar_packed");
    Ok(Some(PreparedRowGuardedSubquery {
        aliased_subquery,
        join_filter,
        val_col: Column::new(Some(subqry_alias.clone()), val_fresh_name),
        match_col: Column::new(Some(subqry_alias), match_fresh_name),
        packed_name,
    }))
}

pub(crate) fn apply_row_guarded_scalar_subquery(
    cur_input: LogicalPlan,
    prepared: PreparedRowGuardedSubquery,
    aliases: &AliasGenerator,
    used_names: &mut HashSet<String>,
) -> Result<LogicalPlan> {
    let outer_schema = Arc::clone(cur_input.schema());
    let row_id_name = next_unique_name(aliases, used_names, "__sail_scalar_row_id");
    let with_id = LogicalPlan::Extension(Extension {
        node: Arc::new(MonotonicIdNode::try_new_ephemeral_row_id(
            Arc::new(cur_input),
            row_id_name.clone(),
        )?),
    });
    let join_filter = prepared.join_filter.or_else(|| Some(lit(true)));
    let joined = LogicalPlanBuilder::from(with_id)
        .join_on(prepared.aliased_subquery, JoinType::Left, join_filter)?
        .build()?;

    let mut group_expr = Vec::with_capacity(outer_schema.fields().len() + 1);
    group_expr.push(Expr::Column(Column::new_unqualified(row_id_name)));
    let mut aggr_expr = Vec::new();
    let mut carries = Vec::with_capacity(outer_schema.fields().len());
    for (qualifier, field) in outer_schema.iter() {
        let col = Column::new(qualifier.cloned(), field.name().clone());
        if can_hash(field.data_type()) && !NormalizeFloatKeys::has_float(field.data_type()) {
            group_expr.push(Expr::Column(col.clone()));
            carries.push(OuterCarry::Grouped(col));
        } else {
            let carry_name = next_unique_name(aliases, used_names, "__sail_outer_col");
            aggr_expr.push(first_value(Expr::Column(col), Vec::new())?.alias(&carry_name));
            carries.push(OuterCarry::Aggregated {
                carry_name,
                qualifier: qualifier.cloned(),
                field: Arc::clone(field),
            });
        }
    }
    let val_aggr_name = next_unique_name(aliases, used_names, "__sail_scalar_val");
    let cnt_aggr_name = next_unique_name(aliases, used_names, "__sail_scalar_cnt");
    aggr_expr.push(first_value(Expr::Column(prepared.val_col), Vec::new())?.alias(&val_aggr_name));
    aggr_expr.push(count(Expr::Column(prepared.match_col)).alias(&cnt_aggr_name));

    let aggregated = LogicalPlanBuilder::from(joined)
        .aggregate(group_expr, aggr_expr)?
        .build()?;

    let mut post_proj = Vec::with_capacity(carries.len() + 1);
    for carry in carries {
        match carry {
            OuterCarry::Grouped(col) => post_proj.push(Expr::Column(col)),
            OuterCarry::Aggregated {
                carry_name,
                qualifier,
                field,
            } => {
                let mut alias = Alias::new(
                    Expr::Column(Column::new_unqualified(carry_name)),
                    qualifier,
                    field.name().clone(),
                );
                if !field.metadata().is_empty() {
                    alias = alias.with_metadata(Some(FieldMetadata::from(field.metadata())));
                }
                post_proj.push(Expr::Alias(alias));
            }
        }
    }
    let packed = ScalarUDF::from(StructFromFields::new(vec![
        "value".to_string(),
        "count".to_string(),
    ]))
    .call(vec![
        Expr::Column(Column::new_unqualified(val_aggr_name)),
        Expr::Column(Column::new_unqualified(cnt_aggr_name)),
    ])
    .alias(&prepared.packed_name);
    post_proj.push(packed);

    LogicalPlanBuilder::from(aggregated)
        .project(post_proj)?
        .build()
}

pub(crate) fn normalize_keys(
    plan: &LogicalPlan,
    aliases: &AliasGenerator,
    reserved: &mut BTreeSet<String>,
    kind: SubqueryKind,
) -> Result<LiftOutcome> {
    let normalized = normalize_user_window_keys(plan.clone())?
        .transform_data(push_local_filters_below_scalar_subquery_projections)?;
    let outcome = lift_keys(&normalized.data, aliases, reserved, kind)?;
    if outcome.plan.transformed {
        Ok(LiftOutcome {
            plan: Transformed::yes(outcome.plan.data),
            needs_cardinality_guard: outcome.needs_cardinality_guard,
        })
    } else {
        let exposed =
            normalized.transform_data(|plan| expose_join_correlated_columns(&plan, kind))?;
        Ok(LiftOutcome {
            plan: exposed,
            needs_cardinality_guard: false,
        })
    }
}

pub(crate) fn holds_scope_outer_reference(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        Ok(match node {
            LogicalPlan::Subquery(_) => TreeNodeRecursion::Jump,
            _ if node.contains_outer_reference() => {
                found = true;
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    });
    found
}

fn join_preserves_correlated_inputs(
    join_type: JoinType,
    left_corr: bool,
    right_corr: bool,
) -> bool {
    (!left_corr
        || matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
        ))
        && (!right_corr
            || matches!(
                join_type,
                JoinType::Inner
                    | JoinType::Right
                    | JoinType::RightSemi
                    | JoinType::RightAnti
                    | JoinType::RightMark
            ))
}

fn has_join_over_outer_reference(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        Ok(match node {
            LogicalPlan::Subquery(_) => TreeNodeRecursion::Jump,
            LogicalPlan::Join(join) => {
                let l = holds_scope_outer_reference(&join.left);
                let r = holds_scope_outer_reference(&join.right);
                if (l || r) && join_preserves_correlated_inputs(join.join_type, l, r) {
                    found = true;
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Jump
                }
            }
            LogicalPlan::AsOfJoin(join) => {
                if holds_scope_outer_reference(&join.left)
                    && !holds_scope_outer_reference(&join.right)
                {
                    found = true;
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Jump
                }
            }
            _ => TreeNodeRecursion::Continue,
        })
    });
    found
}

fn can_append_column_to_schema(
    schema: &DFSchema,
    qualifier: Option<&TableReference>,
    name: &str,
) -> bool {
    match qualifier {
        Some(q) => {
            !schema.has_column(&Column::new(Some(q.clone()), name))
                && !schema
                    .iter()
                    .any(|(existing_q, f)| existing_q.is_none() && f.name() == name)
        }
        None => !schema.has_column_with_unqualified_name(name),
    }
}

/// Carries correlated filter columns up to any preserved `Join` / `AsOfJoin` above them and
/// refreshes `Join`'s cached schema when `lift_keys` declines a subquery, preventing DataFusion's
/// `PullUpCorrelatedExpr` from hitting stale `Join` schemas after `PushDownFilter` pushes a
/// correlated filter below a renaming or pruning `Projection`.
fn expose_join_correlated_columns(
    plan: &LogicalPlan,
    kind: SubqueryKind,
) -> Result<Transformed<LogicalPlan>> {
    if !has_join_over_outer_reference(plan) {
        return Ok(Transformed::no(plan.clone()));
    }

    fn try_expose(
        plan: LogicalPlan,
        below_join: bool,
        kind: SubqueryKind,
    ) -> Result<(LogicalPlan, BTreeSet<Column>, bool)> {
        match &plan {
            LogicalPlan::Subquery(_) => return Ok((plan, BTreeSet::new(), false)),
            LogicalPlan::Join(join) => {
                let l = holds_scope_outer_reference(&join.left);
                let r = holds_scope_outer_reference(&join.right);
                if (!l && !r)
                    || !join_preserves_correlated_inputs(join.join_type, l, r)
                    || plan.contains_outer_reference()
                {
                    return Ok((plan, BTreeSet::new(), false));
                }
            }
            LogicalPlan::AsOfJoin(join) => {
                if !holds_scope_outer_reference(&join.left)
                    || holds_scope_outer_reference(&join.right)
                    || plan.contains_outer_reference()
                {
                    return Ok((plan, BTreeSet::new(), false));
                }
            }
            LogicalPlan::Union(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Extension(_)
            | LogicalPlan::Distinct(Distinct::On(_))
            | LogicalPlan::RecursiveQuery(_) => {
                return Ok((plan, BTreeSet::new(), false));
            }
            LogicalPlan::Limit(_) => {
                if !matches!(kind, SubqueryKind::Predicate) || !holds_scope_outer_reference(&plan) {
                    return Ok((plan, BTreeSet::new(), false));
                }
            }
            _ if !matches!(plan, LogicalPlan::Filter(_)) && plan.contains_outer_reference() => {
                return Ok((plan, BTreeSet::new(), false));
            }
            _ => {}
        }

        let is_join = matches!(plan, LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_));
        let next_below_join = below_join || is_join;
        let mut cols = BTreeSet::new();
        let mut child_schema_changed = false;
        let mut any_changed = false;
        let mut plan = plan
            .map_children(|input| {
                let old_schema = Arc::clone(input.schema());
                let (child_plan, child_cols, child_changed) =
                    try_expose(input, next_below_join, kind)?;
                child_schema_changed |= &old_schema != child_plan.schema();
                any_changed |= child_changed;
                cols.extend(child_cols);
                Ok(Transformed::new_transformed(child_plan, child_changed))
            })?
            .data;

        let mut local_changed = false;
        plan = match plan {
            LogicalPlan::Filter(filter) => {
                if below_join {
                    let correlations: Vec<Expr> = split_conjunction(&filter.predicate)
                        .into_iter()
                        .filter(|e| e.contains_outer())
                        .filter(|e| {
                            !matches!(
                                e,
                                Expr::BinaryExpr(BinaryExpr {
                                    left,
                                    op: Operator::Eq,
                                    right,
                                }) if left == right
                            )
                        })
                        .map(|e| strip_outer_reference(e.clone()))
                        .collect();
                    if !correlations.is_empty() {
                        cols.extend(collect_subquery_cols(&correlations, filter.input.schema())?);
                    }
                }
                LogicalPlan::Filter(filter)
            }
            LogicalPlan::Projection(mut projection) => {
                if below_join && !cols.is_empty() {
                    for col in &cols {
                        if !projection.schema.has_column(col)
                            && let Ok((in_q, in_f)) =
                                projection.input.schema().qualified_field_from_column(col)
                            && can_append_column_to_schema(&projection.schema, in_q, in_f.name())
                        {
                            projection.expr.push(Expr::Column(col.clone()));
                            local_changed = true;
                        }
                    }
                }
                LogicalPlan::Projection(projection)
            }
            LogicalPlan::SubqueryAlias(alias) => {
                if below_join && !cols.is_empty() {
                    cols = cols
                        .into_iter()
                        .map(|c| Column::new(Some(alias.alias.clone()), c.name))
                        .collect();
                }
                LogicalPlan::SubqueryAlias(alias)
            }
            LogicalPlan::Aggregate(aggregate) => {
                cols.retain(|c| aggregate.schema.has_column(c));
                LogicalPlan::Aggregate(aggregate)
            }
            other => other,
        };

        if local_changed || child_schema_changed {
            plan = plan.recompute_schema()?;
        }
        if is_join && !below_join {
            cols.clear();
        }
        Ok((plan, cols, any_changed || local_changed))
    }

    match try_expose(plan.clone(), false, kind) {
        Ok((rewritten, _, true)) => {
            let orig_schema = Arc::clone(plan.schema());
            let rewritten = if rewritten.schema() == &orig_schema {
                rewritten
            } else {
                LogicalPlan::Projection(Projection::new_from_schema(
                    Arc::new(rewritten),
                    orig_schema,
                ))
            };
            Ok(Transformed::yes(rewritten))
        }
        _ => Ok(Transformed::no(plan.clone())),
    }
}

#[derive(Default)]
struct LiftPreScan {
    has_aggregate: bool,
    has_window: bool,
    has_grouping_sets: bool,
    has_column_below_agg: bool,
    has_cast_below_agg: bool,
    has_cast_below_win: bool,
}

impl LiftPreScan {
    fn visit(
        &mut self,
        node: &LogicalPlan,
        below_agg: bool,
        below_win: bool,
        reserved: &mut BTreeSet<String>,
    ) {
        reserve_key_names(reserved, node.schema());
        if matches!(node, LogicalPlan::Subquery(_)) {
            return;
        }
        let is_agg = matches!(node, LogicalPlan::Aggregate(_));
        let is_win = matches!(node, LogicalPlan::Window(_));
        self.has_aggregate |= is_agg;
        self.has_window |= is_win;
        if let LogicalPlan::Aggregate(aggregate) = node {
            self.has_grouping_sets |= has_grouping_set(&aggregate.group_expr);
        }
        if (below_agg || below_win)
            && let LogicalPlan::Filter(filter) = node
        {
            let input_schema = filter.input.schema();
            for expression in split_conjunction(&filter.predicate) {
                match native_equality(expression, input_schema, !below_win)
                    .filter(|_| expression.contains_outer())
                {
                    Some((Expr::Column(_), _)) => {
                        if below_agg {
                            self.has_column_below_agg = true;
                        }
                    }
                    Some(_) => {
                        if below_agg {
                            self.has_cast_below_agg = true;
                        }
                        if below_win {
                            self.has_cast_below_win = true;
                        }
                    }
                    None => {}
                }
            }
        }
        let next_below_agg = below_agg || is_agg;
        let next_below_win = below_win || is_win;
        for input in node.inputs() {
            self.visit(input, next_below_agg, next_below_win, reserved);
        }
    }
}

/// Collects `OuterReferenceColumn` expressions belonging to `plan`'s own subquery scope,
/// stopping at nested `LogicalPlan::Subquery` boundaries (whose outer references belong to
/// their own inner lateral scope).
pub(crate) fn scope_out_ref_exprs(plan: &LogicalPlan) -> Vec<Expr> {
    let mut exprs = Vec::new();
    let _ = plan.apply(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        node.apply_expressions(|e| {
            for out_ref in find_out_reference_exprs(e) {
                if !exprs.contains(&out_ref) {
                    exprs.push(out_ref);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(TreeNodeRecursion::Continue)
    });
    exprs
}

fn node_has_non_local_expr_subquery(node: &LogicalPlan) -> bool {
    expressions_exist(node, |sub| match sub {
        Expr::ScalarSubquery(sq) => !is_locally_decorrelatable_subquery(sq, node, true),
        Expr::Exists(exists) => !is_locally_decorrelatable_subquery(&exists.subquery, node, false),
        Expr::InSubquery(in_sq) => {
            in_sq.expr.contains_outer()
                || !is_locally_decorrelatable_subquery(&in_sq.subquery, node, false)
        }
        Expr::SetComparison(_) => true,
        _ => false,
    })
    .unwrap_or(true)
}

fn subquery_body_has_no_escaping_subqueries(body: &LogicalPlan) -> bool {
    let mut ok = true;
    let _ = body.apply(|inner_node| {
        if let LogicalPlan::Join(inner_join) = inner_node
            && extract_lateral_subquery_ref(&inner_join.right).is_some()
        {
            if !is_locally_decorrelatable_lateral(inner_join)
                || node_has_non_local_expr_subquery(inner_node)
                || !subquery_body_has_no_escaping_subqueries(&inner_join.left)
            {
                ok = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            return Ok(TreeNodeRecursion::Jump);
        }
        if matches!(inner_node, LogicalPlan::Subquery(_))
            || node_has_non_local_expr_subquery(inner_node)
        {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

fn is_locally_decorrelatable_lateral(join: &Join) -> bool {
    if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
        return false;
    }
    let Some(sq) = extract_lateral_subquery_ref(&join.right) else {
        return false;
    };
    let left_schema = join.left.schema();
    let refs_local_to_left = scope_out_ref_exprs(&sq.subquery).iter().all(|expr| {
        matches!(
            expr,
            Expr::OuterReferenceColumn(_, col) if left_schema.has_column(col)
        )
    });
    refs_local_to_left && subquery_body_has_no_escaping_subqueries(&sq.subquery)
}

/// Returns `true` when an embedded `Subquery` (and any deeper subqueries nested inside its
/// body) has no `OuterReferenceColumn`s escaping its immediate host `LogicalPlan` node, so
/// Pass-1 decorrelation (`DecorrelatePredicateSubquery`, `ScalarSubqueryToJoin`,
/// `DecorrelateLateralJoin`, or physical `ScalarSubqueryExec`) can handle it in place after
/// `lift_keys` lifts the enclosing subquery's correlation keys.
fn is_locally_decorrelatable_subquery(
    subquery: &Subquery,
    host_node: &LogicalPlan,
    is_scalar: bool,
) -> bool {
    let body_outer_refs = scope_out_ref_exprs(&subquery.subquery);
    let uncorrelated_scalar =
        is_scalar && subquery.outer_ref_columns.is_empty() && body_outer_refs.is_empty();
    if !uncorrelated_scalar
        && !matches!(
            host_node,
            LogicalPlan::Filter(_) | LogicalPlan::Projection(_)
        )
    {
        return false;
    }
    let outer_refs_local_to_host = body_outer_refs.iter().all(|expr| {
        matches!(
            expr,
            Expr::OuterReferenceColumn(_, col)
                if host_node.inputs().iter().any(|inp| inp.schema().has_column(col))
        )
    });
    outer_refs_local_to_host && subquery_body_has_no_escaping_subqueries(&subquery.subquery)
}

fn reaches_ungrouped_aggregate_without_window(node: &LogicalPlan) -> bool {
    let mut reaches = false;
    for input in node.inputs() {
        let _ = input.apply(|inner| {
            Ok(match inner {
                LogicalPlan::Subquery(_) | LogicalPlan::Window(_) | LogicalPlan::Filter(_) => {
                    TreeNodeRecursion::Jump
                }
                LogicalPlan::Aggregate(agg) => {
                    if agg.group_expr.is_empty() {
                        reaches = true;
                        TreeNodeRecursion::Stop
                    } else {
                        TreeNodeRecursion::Jump
                    }
                }
                _ => TreeNodeRecursion::Continue,
            })
        });
        if reaches {
            break;
        }
    }
    reaches
}

struct LiftEligibility {
    kind: SubqueryKind,
    window_only: bool,
    eligible: bool,
    reads_grouping_id: bool,
    /// An inner column compared to an outer value already selects one group per
    /// outer row, so casts of that column need no separate key.
    pinned: HashSet<String>,
    compared: HashSet<Column>,
    always_grouped: Option<HashSet<Column>>,
}

impl LiftEligibility {
    fn new(kind: SubqueryKind, window_only: bool) -> Self {
        Self {
            kind,
            window_only,
            eligible: true,
            reads_grouping_id: false,
            pinned: HashSet::new(),
            compared: HashSet::new(),
            always_grouped: None,
        }
    }

    fn visit(&mut self, node: &LogicalPlan, below_agg: bool, below_win: bool) -> Result<()> {
        let below_consumer = if self.window_only {
            below_win
        } else {
            below_agg
        };
        self.reads_grouping_id |= expressions_exist(node, is_grouping_id)?;
        if let LogicalPlan::Aggregate(aggregate) = node
            && has_grouping_set(&aggregate.group_expr)
        {
            // Native pull-up adds no grouping for a column that every set of every
            // grouping-set aggregate already groups.
            let (_, always) = grouping_set_columns(&aggregate.group_expr)?;
            self.always_grouped = Some(match self.always_grouped.take() {
                Some(previous) => previous.intersection(&always).cloned().collect(),
                None => always,
            });
        }
        if matches!(node, LogicalPlan::Subquery(_))
            || (!matches!(node, LogicalPlan::Filter(_)) && node.contains_outer_reference())
            || (matches!(
                node,
                LogicalPlan::Union(_)
                    | LogicalPlan::Sort(_)
                    | LogicalPlan::Limit(_)
                    | LogicalPlan::Extension(_)
                    | LogicalPlan::Distinct(Distinct::On(_))
            ) && node.inputs().into_iter().any(holds_scope_outer_reference))
        {
            self.eligible = false;
        }
        let is_lateral_join = matches!(
            node,
            LogicalPlan::Join(join) if extract_lateral_subquery_ref(&join.right).is_some()
        );
        if let LogicalPlan::Join(join) = node {
            if is_lateral_join {
                self.eligible &= is_locally_decorrelatable_lateral(join);
            }
            // Pulling a filter from an outer/semi/anti/mark join's non-preserved side
            // changes unmatched rows; native decorrelation cannot carry that key.
            self.eligible &= join_preserves_correlated_inputs(
                join.join_type,
                holds_scope_outer_reference(&join.left),
                holds_scope_outer_reference(&join.right),
            );
        }
        if let LogicalPlan::AsOfJoin(join) = node {
            self.eligible &= !holds_scope_outer_reference(&join.right);
        }
        self.eligible &= !expressions_exist(node, |part| match part {
            Expr::ScalarSubquery(query) => {
                (!below_consumer
                    && !query.outer_ref_columns.is_empty()
                    && matches!(self.kind, SubqueryKind::Scalar | SubqueryKind::Lateral)
                    && (reaches_ungrouped_aggregate_without_window(node)
                        || query
                            .subquery
                            .exists(|n| expressions_exist(n, |e| e.is_volatile_node()))
                            .unwrap_or(true)))
                    || !is_locally_decorrelatable_subquery(query, node, true)
            }
            Expr::Exists(exists) => {
                !below_consumer
                    || !is_locally_decorrelatable_subquery(&exists.subquery, node, false)
            }
            Expr::InSubquery(in_sq) => {
                !below_consumer
                    || in_sq.expr.contains_outer()
                    || !is_locally_decorrelatable_subquery(&in_sq.subquery, node, false)
            }
            Expr::SetComparison(_) => true,
            _ => false,
        })?;
        if below_consumer && let LogicalPlan::Filter(filter) = node {
            for expression in split_conjunction(&filter.predicate)
                .into_iter()
                .filter(|expression| expression.contains_outer())
            {
                match native_equality(expression, filter.input.schema(), !below_win) {
                    Some((Expr::Column(column), outer)) => {
                        self.compared.insert(column.clone());
                        // Floating equality merges values whose casts differ, including
                        // floating leaves of arrays and structs.
                        let floating = filter
                            .input
                            .schema()
                            .qualified_field_from_column(column)
                            .is_ok_and(|(_, field)| {
                                NormalizeFloatKeys::has_float(field.data_type())
                            });
                        if !floating && !outer.is_volatile() {
                            self.pinned.insert(column.name.clone());
                        }
                    }
                    Some(_) => {}
                    None => self.eligible = false,
                }
            }
        }
        if !self.eligible {
            return Ok(());
        }
        let next_below_agg = below_agg || matches!(node, LogicalPlan::Aggregate(_));
        let next_below_win = below_win || matches!(node, LogicalPlan::Window(_));
        if let LogicalPlan::Join(join) = node
            && is_lateral_join
        {
            self.visit(&join.left, next_below_agg, next_below_win)?;
            return Ok(());
        }
        for input in node.inputs() {
            self.visit(input, next_below_agg, next_below_win)?;
            if !self.eligible {
                return Ok(());
            }
        }
        Ok(())
    }
}

fn lift_keys(
    plan: &LogicalPlan,
    aliases: &AliasGenerator,
    reserved: &mut BTreeSet<String>,
    kind: SubqueryKind,
) -> Result<LiftOutcome> {
    // Most correlated subqueries need no key; find out before the full scan below.
    let mut pre = LiftPreScan::default();
    pre.visit(plan, false, false, reserved);
    let window_only = !pre.has_aggregate
        && matches!(kind, SubqueryKind::Predicate | SubqueryKind::Lateral)
        && pre.has_window
        && pre.has_cast_below_win;
    if !(pre.has_aggregate
        && (pre.has_cast_below_agg
            || pre.has_window
            || (pre.has_grouping_sets && pre.has_column_below_agg)))
        && !window_only
    {
        return Ok(LiftOutcome::unchanged(plan));
    }
    let has_cast = if window_only {
        pre.has_cast_below_win
    } else {
        pre.has_cast_below_agg
    };
    let has_grouping_sets = pre.has_grouping_sets;
    let mut scan = LiftEligibility::new(kind, window_only);
    scan.visit(plan, false, false)?;
    let LiftEligibility {
        eligible,
        reads_grouping_id,
        mut pinned,
        compared,
        always_grouped,
        ..
    } = scan;
    if !eligible {
        return Ok(LiftOutcome::unchanged(plan));
    }
    // Use private keys for grouping sets that omit correlated columns. This keeps
    // subtotal columns and grouping bits intact when the optimizer adds the keys.
    let regrouped = if has_grouping_sets {
        compared
            .iter()
            .filter(|column| {
                !always_grouped
                    .as_ref()
                    .is_some_and(|always| always.contains(*column))
            })
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![]
    };
    for column in &regrouped {
        pinned.remove(&column.name);
    }

    let mut domains = BTreeSet::new();
    // Discover the complete set before validating scope: a deeper window may
    // require lifting the same column from an earlier filter too.
    let windowed_correlation =
        collect_window_domains(plan, false, false, window_only, &mut domains);
    domains.extend(regrouped.iter().cloned());
    if !lifted_scope(plan, &mut Vec::new(), &pinned, &domains, window_only) {
        return Ok(LiftOutcome::unchanged(plan));
    }
    if !has_cast && regrouped.is_empty() && !windowed_correlation {
        return Ok(LiftOutcome::unchanged(plan));
    }

    let mut lift = Lift {
        aliases,
        reserved,
        pinned: &pinned,
        domains: &domains,
        hidden: HashSet::new(),
        reads_grouping_id,
        grouping_ids_fit: true,
        open_mask: None,
        masked: false,
        grouping_set_ancestors: 0,
        window_only,
        kind,
        cast_covered_outermost_group_cols: HashSet::new(),
    };
    // Even without a lifted key, carrying the correlated columns partitions windows
    // and refreshes cached schemas for native pull-up.
    let CarryResult {
        plan: carried,
        pending,
        ..
    } = lift.carry(plan.clone(), false, false, false)?;
    // Every lifted equality has an aggregate or window above it, which consumes its key.
    debug_assert!(pending.is_empty());
    // Native pull-up cannot decorrelate a masked grouping ID compared with the outer query,
    // and scalar subqueries require all outermost grouping columns to remain correlated
    // (preserving grouped producers like DataFusion's `check_aggregation_in_scalar_subquery`).
    let (group_cols_valid, needs_cardinality_guard) = if matches!(kind, SubqueryKind::Scalar) {
        scalar_subquery_group_columns_valid(&carried, &lift.cast_covered_outermost_group_cols)?
    } else {
        (true, false)
    };
    if &carried == plan
        || !lift.grouping_ids_fit
        || (lift.masked && has_scope_outer_grouping_id(&carried)?)
        || !group_cols_valid
    {
        return Ok(LiftOutcome::unchanged(plan));
    }
    let schema = Arc::clone(plan.schema());
    let output_plan = if carried.schema() == &schema {
        carried
    } else {
        // The subquery output keeps its columns until native decorrelation consumes
        // its correlation keys as join inputs.
        LogicalPlan::Projection(Projection::new_from_schema(Arc::new(carried), schema))
    };
    Ok(LiftOutcome {
        plan: Transformed::yes(output_plan),
        needs_cardinality_guard,
    })
}

/// A conversion and its original failure behavior.
#[derive(Clone)]
enum KeyCast {
    Cast(FieldRef),
    TryCast(FieldRef),
    /// A FLOAT or DOUBLE to DECIMAL cast that Sail plans as a function rounding like Spark.
    FloatToDecimal(FieldRef, Arc<ScalarUDF>),
    /// Any multi-stage cast chain or cast-lowering scalar UDF over a single column.
    Chain {
        field: FieldRef,
        expr: Expr,
    },
}

impl KeyCast {
    fn field(&self) -> &FieldRef {
        match self {
            Self::Cast(field)
            | Self::TryCast(field)
            | Self::FloatToDecimal(field, _)
            | Self::Chain { field, .. } => field,
        }
    }

    fn apply(self, expression: Expr) -> Expr {
        match self {
            Self::Cast(field) => Expr::Cast(Cast::new_from_field(Box::new(expression), field)),
            Self::TryCast(field) => {
                Expr::TryCast(TryCast::new_from_field(Box::new(expression), field))
            }
            Self::FloatToDecimal(_, function) => {
                Expr::ScalarFunction(ScalarFunction::new_udf(function, vec![expression]))
            }
            Self::Chain { expr, .. } => replace_cast_chain_column(expr, expression),
        }
    }
}

/// The optional cast, inner column and outer comparison value.
type KeyEquality<'a> = (Option<KeyCast>, &'a Column, &'a Expr);

/// Return the cast equality that a filter below an aggregate or window hands to that operator.
fn lifted_key<'a>(
    expression: &'a Expr,
    schema: &DFSchema,
    allow_volatile_outer: bool,
    pinned: &HashSet<String>,
    domains: &BTreeSet<Column>,
) -> Option<KeyEquality<'a>> {
    let (inner, outer) = native_equality(expression, schema, allow_volatile_outer)?;
    match inner {
        Expr::Column(column) if domains.contains(column) => Some((None, column, outer)),
        Expr::Cast(cast) if matches!(cast.expr.as_ref(), Expr::Column(_)) => {
            let Expr::Column(column) = cast.expr.as_ref() else {
                return None;
            };
            (!pinned.contains(&column.name))
                .then(|| (Some(KeyCast::Cast(Arc::clone(&cast.field))), column, outer))
        }
        Expr::TryCast(cast) if matches!(cast.expr.as_ref(), Expr::Column(_)) => {
            let Expr::Column(column) = cast.expr.as_ref() else {
                return None;
            };
            Some((
                Some(KeyCast::TryCast(Arc::clone(&cast.field))),
                column,
                outer,
            ))
        }
        Expr::ScalarFunction(function)
            if function.func.inner().is::<FloatToDecimal>()
                && matches!(function.args.as_slice(), [Expr::Column(_)]) =>
        {
            let decimal = function.func.inner().downcast_ref::<FloatToDecimal>()?;
            let [Expr::Column(column)] = function.args.as_slice() else {
                return None;
            };
            let field = Arc::new(Field::new(
                "",
                DataType::Decimal128(decimal.precision(), decimal.scale()),
                true,
            ));
            // The null-on-overflow form is a key like TRY_CAST, the strict form like CAST.
            (decimal.null_on_overflow() || !pinned.contains(&column.name)).then(|| {
                (
                    Some(KeyCast::FloatToDecimal(field, Arc::clone(&function.func))),
                    column,
                    outer,
                )
            })
        }
        _ => {
            let (column, _) = cast_chain_column(inner)?;
            let (_, field) = inner.to_field(schema).ok()?;
            // Always lift `ScalarFunction` or multi-step cast chains even when `column` is
            // pinned, because DataFusion's native pull-up only pulls bare `Column` or depth-1
            // `Cast(Column)` across `Aggregate` and `Window`.
            Some((
                Some(KeyCast::Chain {
                    field,
                    expr: inner.clone(),
                }),
                column,
                outer,
            ))
        }
    }
}

/// Split a filter's conjuncts into the cast equalities lifted to an aggregate or window above
/// it and the conjuncts it keeps, along with the outer correlations it keeps.
fn split_lifted<'a>(
    predicate: &'a Expr,
    schema: &DFSchema,
    below_consumer: bool,
    allow_volatile_outer: bool,
    pinned: &HashSet<String>,
    domains: &BTreeSet<Column>,
) -> (Vec<KeyEquality<'a>>, Vec<&'a Expr>, Vec<Expr>) {
    let (mut lifted, mut retained) = (Vec::new(), Vec::new());
    for expression in split_conjunction(predicate) {
        match lifted_key(expression, schema, allow_volatile_outer, pinned, domains)
            .filter(|_| below_consumer)
        {
            Some(equality) => lifted.push(equality),
            None => retained.push(expression),
        }
    }
    let correlations = retained
        .iter()
        .filter(|expression| expression.contains_outer())
        .map(|expression| strip_outer_reference((*expression).clone()))
        .collect();
    (lifted, retained, correlations)
}

/// Merge -0.0 and 0.0 in a floating window key, including floating leaves of arrays and structs.
fn normalize_window_key(key: &mut Expr, schema: &DFSchema) -> Result<bool> {
    if NormalizeFloatKeys::has_float(&key.get_type(schema)?)
        && !matches!(key, Expr::ScalarFunction(function) if function.func.inner().is::<NormalizeFloatKeys>())
    {
        *key = ScalarUDF::from(NormalizeFloatKeys::new()).call(vec![key.clone()]);
        return Ok(true);
    }
    Ok(false)
}

/// Find the floating domains whose filters reach a window before an aggregate.
fn collect_window_domains(
    plan: &LogicalPlan,
    aggregated: bool,
    windowed: bool,
    window_only: bool,
    domains: &mut BTreeSet<Column>,
) -> bool {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return false;
    }
    let (aggregated, windowed) = match plan {
        LogicalPlan::Aggregate(_) => (true, false),
        LogicalPlan::Window(_) => (aggregated, aggregated || windowed || window_only),
        _ => (aggregated, windowed),
    };
    let mut found = false;
    if windowed && let LogicalPlan::Filter(filter) = plan {
        found = filter.predicate.contains_outer();
        for expression in split_conjunction(&filter.predicate) {
            if let Some((Expr::Column(column), _)) =
                native_equality(expression, filter.input.schema(), false)
                && filter
                    .input
                    .schema()
                    .qualified_field_from_column(column)
                    .is_ok_and(|(_, field)| NormalizeFloatKeys::has_float(field.data_type()))
            {
                domains.insert(column.clone());
            }
        }
    }
    for input in plan.inputs() {
        found |= collect_window_domains(input, aggregated, windowed, window_only, domains);
    }
    found
}

/// Normalize user keys without moving volatile or nested expressions across operators.
pub(super) fn normalize_user_window_keys(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    fn visit(plan: LogicalPlan, aggregated: bool) -> Result<(Transformed<LogicalPlan>, bool)> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            return Ok((Transformed::no(plan), false));
        }
        let aggregate = matches!(plan, LogicalPlan::Aggregate(_));
        let mut correlated = false;
        let result = plan.map_children(|input| {
            let (result, input_correlated) = visit(input, aggregated || aggregate)?;
            correlated |= input_correlated;
            Ok(result)
        })?;
        let result = result.transform_data(|plan| {
            let LogicalPlan::Window(window) = &plan else {
                return Ok(Transformed::no(plan));
            };
            if !aggregated || !correlated {
                return Ok(Transformed::no(plan));
            }
            let schema = Arc::clone(window.input.schema());
            let names = NamePreserver::new(&plan);
            let result = plan.map_expressions(|expression| {
                let name = names.save(&expression);
                expression
                    .transform_up(|expression| {
                        let Expr::WindowFunction(mut function) = expression else {
                            return Ok(Transformed::no(expression));
                        };
                        let mut changed = false;
                        for key in function.params.partition_by.iter_mut().chain(
                            function
                                .params
                                .order_by
                                .iter_mut()
                                .map(|sort| &mut sort.expr),
                        ) {
                            changed |= normalize_window_key(key, &schema)?;
                        }
                        Ok(Transformed::new_transformed(
                            Expr::WindowFunction(function),
                            changed,
                        ))
                    })
                    .map(|result| result.update_data(|expression| name.restore(expression)))
            })?;
            if result.transformed {
                result.map_data(LogicalPlan::recompute_schema)
            } else {
                Ok(result)
            }
        })?;
        correlated |= matches!(&result.data, LogicalPlan::Filter(filter) if filter.predicate.contains_outer());
        Ok((result, correlated && !aggregate))
    }

    visit(plan, false).map(|(result, _)| result)
}

/// Return false if native pull-up could not carry every lifted key from its filter
/// to the subquery's consuming aggregate or window and out to the subquery root.
fn lifted_scope<'a>(
    plan: &'a LogicalPlan,
    ancestors: &mut Vec<&'a LogicalPlan>,
    pinned: &HashSet<String>,
    domains: &BTreeSet<Column>,
    window_only: bool,
) -> bool {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return true;
    }
    let mut supported = true;
    if let LogicalPlan::Filter(filter) = plan {
        let nearest = ancestors.iter().rposition(|node| {
            if window_only {
                matches!(node, LogicalPlan::Window(_))
            } else {
                matches!(node, LogicalPlan::Aggregate(_))
            }
        });
        let below_win = ancestors
            .iter()
            .any(|node| matches!(node, LogicalPlan::Window(_)));
        let has_lifted = nearest.is_some()
            && split_conjunction(&filter.predicate)
                .into_iter()
                .any(|expr| {
                    lifted_key(expr, filter.input.schema(), !below_win, pinned, domains).is_some()
                });
        if let Some(nearest) = nearest.filter(|_| has_lifted) {
            if window_only {
                supported &= ancestors.get(..=nearest).is_some_and(|slice| {
                    slice.iter().all(|node| {
                        matches!(
                            node,
                            LogicalPlan::Projection(_)
                                | LogicalPlan::Filter(_)
                                | LogicalPlan::Window(_)
                                | LogicalPlan::SubqueryAlias(_)
                        )
                    })
                });
            } else {
                // Native pull-up adds the key to the nearest aggregate, but above
                // it rebuilds only projections, filters and aggregates; any other
                // node would keep a cached schema without the key.
                // A grouping set there is given the carried key first, as below, so native
                // pull-up need not append it and shift its grouping-ID bits. An ungrouped
                // aggregate between them leaves the key for native pull-up to append.
                let mut plain = matches!(
                    ancestors.get(nearest),
                    Some(LogicalPlan::Aggregate(aggregate)) if aggregate.group_expr.is_empty()
                );
                supported &= ancestors.get(..nearest).is_some_and(|slice| {
                    slice.iter().rev().all(|node| match node {
                        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) => true,
                        LogicalPlan::Unnest(_) => !plain,
                        LogicalPlan::Aggregate(aggregate) => {
                            let grouping = has_grouping_set(&aggregate.group_expr);
                            let carried = !(grouping && plain);
                            plain |= aggregate.group_expr.is_empty();
                            carried
                        }
                        _ => false,
                    })
                });
            }
        }
    }
    ancestors.push(plan);
    for input in plan.inputs() {
        supported &= lifted_scope(input, ancestors, pinned, domains, window_only);
    }
    ancestors.pop();
    supported
}

/// A cast equality lifted from its filter to the first window or aggregate above it.
struct Pending {
    cast: Option<KeyCast>,
    column: Column,
    orig_target: (Option<TableReference>, String),
    root_target: Option<(Option<TableReference>, String)>,
    outer: Expr,
}

/// Mapping from a lifted cast expression to its materialized correlation key column so
/// `GROUP BY` on the consuming aggregate references the correlation key.
#[derive(Clone)]
struct LiftedGroupKey {
    orig_target: (Option<TableReference>, String),
    current_target: (Option<TableReference>, String),
    root_target: Option<(Option<TableReference>, String)>,
    cast: KeyCast,
    key_column: Column,
    key_is_cast_output: bool,
}

fn has_only_time_precision_type_metadata(field: &Field) -> bool {
    TYPE_METADATA_KEYS
        .iter()
        .all(|&key| key == SPARK_TIME_PRECISION_METADATA_KEY || !field.metadata().contains_key(key))
}

fn is_injective_time_cast_only_chain(
    mut expr: &Expr,
    source_field: &Field,
    target_field: &Field,
) -> bool {
    let is_time_meta_ok = |f: &Field| {
        matches!(f.data_type(), DataType::Time32(_) | DataType::Time64(_))
            && has_only_time_precision_type_metadata(f)
    };
    if !is_time_meta_ok(source_field) || !is_time_meta_ok(target_field) {
        return false;
    }
    let mut steps = Vec::new();
    while let Expr::Cast(cast) = expr {
        if !is_time_meta_ok(cast.field.as_ref()) {
            return false;
        }
        steps.push(cast.field.as_ref());
        expr = cast.expr.as_ref();
    }
    if !matches!(expr, Expr::Column(_)) || steps.is_empty() {
        return false;
    }
    let mut prev = source_field;
    for next in steps.into_iter().rev() {
        if !is_time_upcast_field(prev, next) {
            return false;
        }
        prev = next;
    }
    is_time_upcast_field(prev, target_field)
}

fn can_take_injective_shortcut(
    cast: &Option<KeyCast>,
    source_field: &Field,
    data_type: &DataType,
) -> bool {
    match cast {
        Some(KeyCast::Cast(target_field)) => {
            if !field_has_type_metadata(source_field) && !field_has_type_metadata(target_field) {
                injective_cast(source_field.data_type(), data_type)
            } else {
                matches!(
                    source_field.data_type(),
                    DataType::Time32(_) | DataType::Time64(_)
                ) && matches!(
                    target_field.data_type(),
                    DataType::Time32(_) | DataType::Time64(_)
                ) && has_only_time_precision_type_metadata(source_field)
                    && has_only_time_precision_type_metadata(target_field)
                    && is_time_upcast_field(source_field, target_field)
            }
        }
        Some(KeyCast::Chain { field, expr }) => {
            is_injective_time_cast_only_chain(expr, source_field, field.as_ref())
        }
        _ => false,
    }
}

fn strip_identity_casts<'a>(mut expr: &'a Expr, schema: &DFSchema) -> &'a Expr {
    while let Expr::Cast(cast) = expr {
        let inner = cast.expr.as_ref();
        let Ok((_, inner_field)) = inner.to_field(schema) else {
            break;
        };
        if fields_have_same_logical_type(inner_field.as_ref(), cast.field.as_ref()) {
            expr = inner;
        } else {
            break;
        }
    }
    expr
}

fn is_reversible_strict_cast_step(from: &Field, to: &Field) -> bool {
    let from_dt = unwrap_dictionary_and_ree(from.data_type());
    let to_dt = to.data_type();
    if matches!(from_dt, DataType::Time32(_) | DataType::Time64(_))
        && matches!(to_dt, DataType::Time32(_) | DataType::Time64(_))
    {
        return has_only_time_precision_type_metadata(from)
            && has_only_time_precision_type_metadata(to)
            && is_time_upcast_field(from, to);
    }
    if field_has_type_metadata(from) || field_has_type_metadata(to) {
        return false;
    }
    match (from_dt, to_dt) {
        _ if from_dt == to_dt => true,
        (DataType::Date32, DataType::Date64) => true,
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            tz1 == tz2 && time_unit_rank(u1) <= time_unit_rank(u2)
        }
        (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::Int16, DataType::Int32 | DataType::Int64)
        | (DataType::Int32, DataType::Int64)
        | (
            DataType::UInt8,
            DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
        )
        | (
            DataType::UInt16,
            DataType::UInt32 | DataType::UInt64 | DataType::Int32 | DataType::Int64,
        )
        | (DataType::UInt32, DataType::UInt64 | DataType::Int64) => true,
        (
            DataType::Decimal32(p1, s1)
            | DataType::Decimal64(p1, s1)
            | DataType::Decimal128(p1, s1)
            | DataType::Decimal256(p1, s1),
            DataType::Decimal32(p2, s2)
            | DataType::Decimal64(p2, s2)
            | DataType::Decimal128(p2, s2)
            | DataType::Decimal256(p2, s2),
        ) => s2 >= s1 && (i16::from(*p2) - i16::from(*s2)) >= (i16::from(*p1) - i16::from(*s1)),
        _ => false,
    }
}

fn strip_aliases(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    expr
}

fn invert_reversible_upcast_tail(
    current_where: &Expr,
    target_group: &Expr,
    schema: &DFSchema,
    acc_inv: Expr,
) -> Option<Expr> {
    let current_where = strip_identity_casts(current_where, schema);
    if current_where == target_group {
        return Some(acc_inv);
    }
    match current_where {
        Expr::Cast(cast) => {
            let inner = strip_identity_casts(cast.expr.as_ref(), schema);
            let (_, inner_field) = inner.to_field(schema).ok()?;
            if !is_reversible_strict_cast_step(inner_field.as_ref(), cast.field.as_ref()) {
                return None;
            }
            let next_inv = Expr::Cast(Cast::new_from_field(Box::new(acc_inv), inner_field));
            invert_reversible_upcast_tail(inner, target_group, schema, next_inv)
        }
        _ => None,
    }
}

fn is_cast_chain_tail(current_where: &Expr, target_group: &Expr, schema: &DFSchema) -> bool {
    let current_where = strip_identity_casts(current_where, schema);
    if current_where == target_group {
        return true;
    }
    let Some((child, _)) = cast_chain_step(current_where) else {
        return false;
    };
    is_cast_chain_tail(child, target_group, schema)
}

impl LiftedGroupKey {
    fn resolve_matching_leaf<'a>(
        &self,
        expr: &'a Expr,
        mut plan: &'a LogicalPlan,
    ) -> Option<(Cow<'a, Expr>, &'a LogicalPlan, Column)> {
        let mut current = Cow::Borrowed(strip_aliases(expr));
        loop {
            let resolved = strip_aliases(current.as_ref());
            let leaf_col = match resolved {
                Expr::Column(col) => Some(col.clone()),
                _ => cast_chain_column(resolved).map(|(col, _)| col.clone()),
            };
            if let Some(leaf_col) = &leaf_col
                && let Ok((q, f)) = plan.schema().qualified_field_from_column(leaf_col)
            {
                let target = (q.cloned(), f.name().clone());
                if target == self.current_target || target == self.orig_target {
                    return Some((current, plan, leaf_col.clone()));
                }
            }
            match plan {
                LogicalPlan::Filter(filter) => {
                    plan = filter.input.as_ref();
                }
                LogicalPlan::SubqueryAlias(alias) => {
                    if let Expr::Column(col) = resolved
                        && let Ok(idx) = alias.schema.index_of_column(col)
                        && let Some(in_col) = alias.input.schema().columns().get(idx).cloned()
                    {
                        current = Cow::Owned(Expr::Column(in_col));
                        plan = alias.input.as_ref();
                        continue;
                    }
                    break;
                }
                LogicalPlan::Projection(proj) => {
                    if let Expr::Column(col) = resolved
                        && let Ok(idx) = proj.schema.index_of_column(col)
                        && let Some(proj_expr) = proj.expr.get(idx)
                    {
                        current = Cow::Borrowed(strip_aliases(proj_expr));
                        plan = proj.input.as_ref();
                        continue;
                    }
                    break;
                }
                _ => break,
            }
        }
        let resolved = strip_aliases(current.as_ref());
        let leaf_col = match resolved {
            Expr::Column(col) => col.clone(),
            _ => cast_chain_column(resolved)?.0.clone(),
        };
        let (q, f) = plan.schema().qualified_field_from_column(&leaf_col).ok()?;
        let target = (q.cloned(), f.name().clone());
        let root = resolve_root_column_target(&leaf_col, plan);
        let same_column = target == self.current_target
            || target == self.orig_target
            || (root.is_some() && root == self.root_target);
        same_column.then_some((current, plan, leaf_col))
    }

    fn match_and_replace(&self, expr: &Expr, plan: &LogicalPlan) -> Option<Expr> {
        let (resolved_cow, sub_plan, leaf_col) = self.resolve_matching_leaf(expr, plan)?;
        let resolved = resolved_cow.as_ref();
        let schema = sub_plan.schema().as_ref();
        if !self.key_is_cast_output {
            return Some(replace_cast_chain_column(
                resolved.clone(),
                Expr::Column(self.key_column.clone()),
            ));
        }
        let (_, group_field) = resolved.to_field(schema).ok()?;
        let where_expr = self.cast.clone().apply(Expr::Column(leaf_col));
        let group_norm = strip_identity_casts(resolved, schema);
        let where_norm = strip_identity_casts(&where_expr, schema);
        let inv = invert_reversible_upcast_tail(
            where_norm,
            group_norm,
            schema,
            Expr::Column(self.key_column.clone()),
        )?;
        let (_, inv_field) = inv.to_field(plan.schema().as_ref()).ok()?;
        if fields_have_same_logical_type(inv_field.as_ref(), group_field.as_ref()) {
            Some(inv)
        } else {
            Some(Expr::Cast(Cast::new_from_field(Box::new(inv), group_field)))
        }
    }

    fn matches_cast_chain_source(&self, expr: &Expr, plan: &LogicalPlan) -> bool {
        let Some((resolved_cow, sub_plan, leaf_col)) = self.resolve_matching_leaf(expr, plan)
        else {
            return false;
        };
        let schema = sub_plan.schema().as_ref();
        let where_expr = self.cast.clone().apply(Expr::Column(leaf_col));
        let group_norm = strip_identity_casts(resolved_cow.as_ref(), schema);
        let where_norm = strip_identity_casts(&where_expr, schema);
        is_cast_chain_tail(where_norm, group_norm, schema)
    }
}

fn resolve_projected_expr<'a>(
    expr: &'a Expr,
    mut plan: &'a LogicalPlan,
) -> (Cow<'a, Expr>, &'a LogicalPlan) {
    let mut current = Cow::Borrowed(strip_aliases(expr));
    loop {
        match plan {
            LogicalPlan::Filter(filter) => plan = filter.input.as_ref(),
            LogicalPlan::SubqueryAlias(alias) => {
                if let Expr::Column(col) = strip_aliases(current.as_ref())
                    && let Ok(idx) = alias.schema.index_of_column(col)
                    && let Some(in_col) = alias.input.schema().columns().get(idx).cloned()
                {
                    current = Cow::Owned(Expr::Column(in_col));
                    plan = alias.input.as_ref();
                    continue;
                }
                return (current, plan);
            }
            LogicalPlan::Projection(proj) => {
                if let Expr::Column(col) = strip_aliases(current.as_ref())
                    && let Ok(idx) = proj.schema.index_of_column(col)
                    && let Some(proj_expr) = proj.expr.get(idx)
                {
                    current = Cow::Borrowed(strip_aliases(proj_expr));
                    plan = proj.input.as_ref();
                    continue;
                }
                return (current, plan);
            }
            _ => return (current, plan),
        }
    }
}

fn resolve_root_column_target(
    col: &Column,
    plan: &LogicalPlan,
) -> Option<(Option<TableReference>, String)> {
    let col_expr = Expr::Column(col.clone());
    let (resolved, sub_plan) = resolve_projected_expr(&col_expr, plan);
    let Expr::Column(root_col) = resolved.as_ref() else {
        return None;
    };
    let (q, f) = sub_plan
        .schema()
        .qualified_field_from_column(root_col)
        .ok()?;
    Some((q.cloned(), f.name().clone()))
}

/// Push non-correlated local guard filters above derived tables, views, or `DISTINCT`
/// below any `Projection` hosting a `ScalarSubquery` before key lifting or row-guarded
/// decorrelation wraps float/unhashable columns in `first_value` aggregates.
pub(crate) fn push_local_filters_below_scalar_subquery_projections(
    plan: LogicalPlan,
) -> Result<Transformed<LogicalPlan>> {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return Ok(Transformed::no(plan));
    }
    plan.map_children(push_local_filters_below_scalar_subquery_projections)?
        .transform_data(|plan| match plan {
            LogicalPlan::Filter(filter) => try_push_filter_below_scalar_subquery_projection(filter),
            other => Ok(Transformed::no(other)),
        })
}

enum PushStep<'a> {
    SubqueryAlias(&'a SubqueryAlias),
    DistinctAll,
    DistinctAggregate(&'a Aggregate),
    Filter(&'a Filter),
    Projection(&'a Projection),
}

fn is_pushable_filter_expr(expr: &Expr) -> bool {
    !expr.contains_outer() && !expr.is_volatile() && !expr_contains_any_subquery(expr)
}

fn remap_conjunct_columns(expr: Expr, schema: &DFSchema, targets: &[Expr]) -> Result<Option<Expr>> {
    if schema.fields().len() != targets.len() {
        return Ok(None);
    }
    let mut ok = true;
    let mapped = expr
        .transform_down(|sub| {
            if !ok {
                return Ok(Transformed::new(sub, false, TreeNodeRecursion::Stop));
            }
            match sub {
                Expr::Column(col) => {
                    let Some(target) = schema
                        .index_of_column(&col)
                        .ok()
                        .and_then(|idx| targets.get(idx))
                        .map(strip_aliases)
                        .filter(|t| is_pushable_filter_expr(t))
                    else {
                        ok = false;
                        return Ok(Transformed::new(
                            Expr::Column(col),
                            false,
                            TreeNodeRecursion::Stop,
                        ));
                    };
                    Ok(Transformed::new(
                        target.clone(),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                }
                other => Ok(Transformed::no(other)),
            }
        })?
        .data;
    Ok(ok.then_some(mapped))
}

fn try_remap_conjunct_below_step(expr: Expr, step: &PushStep<'_>) -> Result<Option<Expr>> {
    match step {
        PushStep::DistinctAll | PushStep::Filter(_) => Ok(Some(expr)),
        PushStep::SubqueryAlias(sa) => {
            if sa.schema.fields().len() != sa.input.schema().fields().len() {
                return Ok(None);
            }
            let mut ok = true;
            let mapped = expr
                .transform_down(|sub| {
                    if !ok {
                        return Ok(Transformed::new(sub, false, TreeNodeRecursion::Stop));
                    }
                    match sub {
                        Expr::Column(col) => {
                            let Ok(idx) = sa.schema.index_of_column(&col) else {
                                ok = false;
                                return Ok(Transformed::new(
                                    Expr::Column(col),
                                    false,
                                    TreeNodeRecursion::Stop,
                                ));
                            };
                            let (in_q, in_f) = sa.input.schema().qualified_field(idx);
                            Ok(Transformed::new(
                                Expr::Column(Column::new(in_q.cloned(), in_f.name().clone())),
                                true,
                                TreeNodeRecursion::Jump,
                            ))
                        }
                        other => Ok(Transformed::no(other)),
                    }
                })?
                .data;
            Ok(ok.then_some(mapped))
        }
        PushStep::DistinctAggregate(agg) => {
            remap_conjunct_columns(expr, &agg.schema, &agg.group_expr)
        }
        PushStep::Projection(proj) => remap_conjunct_columns(expr, &proj.schema, &proj.expr),
    }
}

fn try_push_filter_below_scalar_subquery_projection(
    filter: Filter,
) -> Result<Transformed<LogicalPlan>> {
    let mut steps = Vec::new();
    let mut cur = filter.input.as_ref();
    let target_proj = loop {
        match cur {
            LogicalPlan::SubqueryAlias(sa) => {
                steps.push(PushStep::SubqueryAlias(sa));
                cur = sa.input.as_ref();
            }
            LogicalPlan::Distinct(Distinct::All(inner)) => {
                steps.push(PushStep::DistinctAll);
                cur = inner.as_ref();
            }
            LogicalPlan::Aggregate(agg)
                if !agg.group_expr.is_empty()
                    && agg.aggr_expr.is_empty()
                    && !has_grouping_set(&agg.group_expr) =>
            {
                steps.push(PushStep::DistinctAggregate(agg));
                cur = agg.input.as_ref();
            }
            LogicalPlan::Filter(inner_filter) => {
                steps.push(PushStep::Filter(inner_filter));
                cur = inner_filter.input.as_ref();
            }
            LogicalPlan::Projection(proj) => {
                if proj.expr.iter().any(expr_contains_scalar_subquery) {
                    break proj;
                }
                steps.push(PushStep::Projection(proj));
                cur = proj.input.as_ref();
            }
            _ => return Ok(Transformed::no(LogicalPlan::Filter(filter))),
        }
    };

    let mut pushed = Vec::new();
    let mut kept = Vec::new();
    for conj in split_conjunction_owned(filter.predicate.clone()) {
        if !is_pushable_filter_expr(&conj) {
            kept.push(conj);
            continue;
        }
        let mut cur_expr = Some(conj.clone());
        for step in steps
            .iter()
            .chain(std::iter::once(&PushStep::Projection(target_proj)))
        {
            let Some(expr) = cur_expr else {
                break;
            };
            cur_expr = try_remap_conjunct_below_step(expr, step)?;
        }
        match cur_expr {
            Some(remapped) => pushed.push(remapped),
            None => kept.push(conj),
        }
    }

    let Some(pushed_pred) = conjunction(pushed) else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };

    let new_proj_input = try_push_filter_below_scalar_subquery_projection(Filter::try_new(
        pushed_pred,
        Arc::clone(&target_proj.input),
    )?)?
    .data;
    let mut rebuilt = LogicalPlan::Projection(Projection::try_new_with_schema(
        target_proj.expr.clone(),
        Arc::new(new_proj_input),
        Arc::clone(&target_proj.schema),
    )?);
    for step in steps.into_iter().rev() {
        rebuilt = match step {
            PushStep::SubqueryAlias(sa) => LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(rebuilt),
                sa.alias.clone(),
            )?),
            PushStep::DistinctAll => LogicalPlan::Distinct(Distinct::All(Arc::new(rebuilt))),
            PushStep::DistinctAggregate(agg) => {
                LogicalPlan::Aggregate(Aggregate::try_new_with_schema(
                    Arc::new(rebuilt),
                    agg.group_expr.clone(),
                    Vec::new(),
                    Arc::clone(&agg.schema),
                )?)
            }
            PushStep::Filter(inner_filter) => LogicalPlan::Filter(Filter::try_new(
                inner_filter.predicate.clone(),
                Arc::new(rebuilt),
            )?),
            PushStep::Projection(mid_proj) => {
                LogicalPlan::Projection(Projection::try_new_with_schema(
                    mid_proj.expr.clone(),
                    Arc::new(rebuilt),
                    Arc::clone(&mid_proj.schema),
                )?)
            }
        };
    }
    let out = match conjunction(kept) {
        Some(kept_pred) => LogicalPlan::Filter(Filter::try_new(kept_pred, Arc::new(rebuilt))?),
        None => rebuilt,
    };
    Ok(Transformed::yes(out))
}

fn rewrite_aggregate_group_exprs(
    group_exprs: &mut [Expr],
    input: &LogicalPlan,
    group_keys: &[LiftedGroupKey],
) -> Result<bool> {
    if group_keys.is_empty() || group_exprs.is_empty() {
        return Ok(false);
    }
    let target_exprs: &mut [Expr] = if !has_grouping_set(group_exprs) {
        group_exprs
    } else if let Some(set) = single_non_empty_grouping_set_mut(group_exprs) {
        set
    } else {
        return Ok(false);
    };
    let rewrite_tree = |expr: Expr| -> Result<Transformed<Expr>> {
        expr.transform_down(|sub| {
            if let Some(replacement) = group_keys
                .iter()
                .find_map(|k| k.match_and_replace(&sub, input))
            {
                Ok(Transformed::new(replacement, true, TreeNodeRecursion::Jump))
            } else {
                Ok(Transformed::no(sub))
            }
        })
    };
    let mut changed = false;
    for group_expr in target_exprs.iter_mut() {
        let old_name = group_expr.schema_name().to_string();
        let current = std::mem::replace(group_expr, Expr::Literal(ScalarValue::Null, None));
        let (rewritten, item_changed) = match current {
            Expr::Alias(alias) => {
                let rewritten = rewrite_tree(*alias.expr)?;
                let rebuilt = Expr::Alias(
                    Alias::new(rewritten.data, alias.relation, alias.name)
                        .with_metadata(alias.metadata),
                );
                (rebuilt, rewritten.transformed)
            }
            Expr::Column(col) => {
                let col_expr = Expr::Column(col.clone());
                let rewritten = rewrite_tree(col_expr)?;
                if rewritten.transformed {
                    (rewritten.data.alias_qualified(col.relation, col.name), true)
                } else {
                    (rewritten.data, false)
                }
            }
            other => {
                let rewritten = rewrite_tree(other)?;
                if rewritten.transformed {
                    (rewritten.data.alias_if_changed(old_name)?, true)
                } else {
                    (rewritten.data, false)
                }
            }
        };
        *group_expr = rewritten;
        changed |= item_changed;
    }
    Ok(changed)
}

fn strip_scalar_outer_nodes(mut plan: &LogicalPlan) -> &LogicalPlan {
    loop {
        match plan {
            LogicalPlan::Projection(projection) => plan = projection.input.as_ref(),
            LogicalPlan::SubqueryAlias(alias) => plan = alias.input.as_ref(),
            LogicalPlan::Filter(filter) => plan = filter.input.as_ref(),
            other => return other,
        }
    }
}

fn scalar_subquery_group_columns_valid(
    plan: &LogicalPlan,
    cast_covered_outermost_group_cols: &HashSet<Column>,
) -> Result<(bool, bool)> {
    let LogicalPlan::Aggregate(agg) = strip_scalar_outer_nodes(plan) else {
        return Ok((true, false));
    };
    if agg.group_expr.is_empty() {
        return Ok((true, false));
    }
    let mut correlated_exprs = Vec::new();
    agg.input.apply(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let LogicalPlan::Filter(filter) = node {
            for expr in split_conjunction(&filter.predicate) {
                if expr.contains_outer() {
                    correlated_exprs.push(strip_outer_reference(expr.clone()));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let inner_subquery_cols = collect_subquery_cols(&correlated_exprs, agg.input.schema())?;
    let all_direct = agg
        .group_expr
        .iter()
        .flat_map(Expr::column_refs)
        .all(|col| inner_subquery_cols.contains(col));
    if all_direct {
        return Ok((true, false));
    }
    if effective_single_set_group_exprs(&agg.group_expr).is_none()
        || agg.group_expr.iter().any(Expr::is_volatile)
    {
        return Ok((false, false));
    }
    let mut with_subquery_exprs = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Filter(filter) = node {
            for expr in split_conjunction(&filter.predicate) {
                if expr.contains_outer() {
                    with_subquery_exprs.push(strip_outer_reference(expr.clone()));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let with_subquery_cols = collect_subquery_cols(&with_subquery_exprs, agg.input.schema())?;
    let all_covered = agg
        .group_expr
        .iter()
        .flat_map(Expr::column_refs)
        .all(|col| {
            inner_subquery_cols.contains(col)
                || cast_covered_outermost_group_cols.contains(col)
                || with_subquery_cols.contains(col)
        });
    Ok((all_covered, all_covered))
}

fn canonical_col_in_schema(schema: &DFSchema, col: &Column) -> Option<Column> {
    schema
        .qualified_field_from_column(col)
        .ok()
        .map(|(q, f)| Column::new(q.cloned(), f.name().clone()))
}

fn has_multi_row_grouping_set(group_expr: &[Expr]) -> bool {
    group_expr.iter().any(|expr| match expr {
        Expr::GroupingSet(GroupingSet::GroupingSets(sets)) => sets.len() > 1,
        Expr::GroupingSet(_) => true,
        _ => false,
    })
}

fn single_non_empty_grouping_set(group_expr: &[Expr]) -> Option<&[Expr]> {
    match group_expr {
        [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => match sets.as_slice() {
            [set] if !set.is_empty() => Some(set.as_slice()),
            _ => None,
        },
        _ => None,
    }
}

fn single_non_empty_grouping_set_mut(group_expr: &mut [Expr]) -> Option<&mut [Expr]> {
    match group_expr {
        [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => match sets.as_mut_slice() {
            [set] if !set.is_empty() => Some(set.as_mut_slice()),
            _ => None,
        },
        _ => None,
    }
}

fn effective_single_set_group_exprs(group_expr: &[Expr]) -> Option<&[Expr]> {
    if !has_grouping_set(group_expr) {
        Some(group_expr)
    } else {
        single_non_empty_grouping_set(group_expr)
    }
}

fn filter_conjunct_pinned_column<'a>(
    expr: &'a Expr,
    schema: &DFSchema,
    allow_is_not_distinct_from: bool,
) -> Option<&'a Column> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    let is_eq = *op == Operator::Eq;
    if !is_eq && !(*op == Operator::IsNotDistinctFrom && allow_is_not_distinct_from) {
        return None;
    }
    for (inner_side, outer_side) in [
        (left.as_ref(), right.as_ref()),
        (right.as_ref(), left.as_ref()),
    ] {
        if !is_liftable_outer_expr(outer_side) {
            continue;
        }
        let inner_stripped = strip_identity_casts(inner_side, schema);
        match inner_stripped {
            Expr::Column(col) => return Some(col),
            Expr::Cast(cast) if is_eq => {
                if let Expr::Column(col) = cast.expr.as_ref()
                    && let Ok((_, field)) = schema.qualified_field_from_column(col)
                    && can_take_injective_shortcut(
                        &Some(KeyCast::Cast(Arc::clone(&cast.field))),
                        field,
                        cast.field.data_type(),
                    )
                {
                    return Some(col);
                }
            }
            _ => {}
        }
    }
    None
}

fn pinned_cols_in_plan(node: &LogicalPlan) -> HashSet<Column> {
    match node {
        LogicalPlan::Filter(filter) => {
            let mut pinned = pinned_cols_in_plan(&filter.input);
            for expr in split_conjunction(&filter.predicate) {
                if expr.contains_outer()
                    && let Some(col) =
                        filter_conjunct_pinned_column(expr, filter.input.schema(), false)
                    && let Some(canon) = canonical_col_in_schema(filter.input.schema(), col)
                {
                    pinned.insert(canon);
                }
            }
            pinned
        }
        LogicalPlan::Projection(proj) => {
            let in_pinned = pinned_cols_in_plan(&proj.input);
            if in_pinned.is_empty() {
                return HashSet::new();
            }
            let mut out = HashSet::new();
            for (expr, (out_q, out_f)) in proj.expr.iter().zip(proj.schema.iter()) {
                if !expr.is_volatile()
                    && !expr_contains_any_subquery(expr)
                    && expr.column_refs().into_iter().all(|c| {
                        canonical_col_in_schema(proj.input.schema(), c)
                            .is_some_and(|canon| in_pinned.contains(&canon))
                    })
                {
                    out.insert(Column::new(out_q.cloned(), out_f.name().clone()));
                }
            }
            out
        }
        LogicalPlan::SubqueryAlias(sa) => {
            let in_pinned = pinned_cols_in_plan(&sa.input);
            let mut out = HashSet::new();
            for (in_q, in_f) in sa.input.schema().iter() {
                if in_pinned.contains(&Column::new(in_q.cloned(), in_f.name().clone())) {
                    out.insert(Column::new(Some(sa.alias.clone()), in_f.name().clone()));
                }
            }
            out
        }
        LogicalPlan::Aggregate(inner_agg) => {
            let in_pinned = pinned_cols_in_plan(&inner_agg.input);
            let single_row = !inner_agg.aggr_expr.is_empty()
                && (inner_agg.group_expr.is_empty()
                    || (!has_multi_row_grouping_set(&inner_agg.group_expr)
                        && inner_agg.group_expr.iter().all(|e| {
                            !e.is_volatile()
                                && !expr_contains_any_subquery(e)
                                && e.column_refs().into_iter().all(|c| {
                                    canonical_col_in_schema(inner_agg.input.schema(), c)
                                        .is_some_and(|canon| in_pinned.contains(&canon))
                                })
                        })));
            if single_row {
                return inner_agg
                    .schema
                    .iter()
                    .map(|(q, f)| Column::new(q.cloned(), f.name().clone()))
                    .collect();
            }
            let mut out = HashSet::new();
            if let Some(group_exprs) = effective_single_set_group_exprs(&inner_agg.group_expr) {
                for (g_expr, (out_q, out_f)) in group_exprs.iter().zip(inner_agg.schema.iter()) {
                    if !g_expr.is_volatile()
                        && !expr_contains_any_subquery(g_expr)
                        && g_expr.column_refs().into_iter().all(|c| {
                            canonical_col_in_schema(inner_agg.input.schema(), c)
                                .is_some_and(|canon| in_pinned.contains(&canon))
                        })
                    {
                        out.insert(Column::new(out_q.cloned(), out_f.name().clone()));
                    }
                }
            }
            out
        }
        LogicalPlan::Window(w) => {
            let in_pinned = pinned_cols_in_plan(&w.input);
            w.input
                .schema()
                .iter()
                .map(|(q, f)| Column::new(q.cloned(), f.name().clone()))
                .filter(|c| in_pinned.contains(c))
                .collect()
        }
        LogicalPlan::Sort(s) => pinned_cols_in_plan(&s.input),
        LogicalPlan::Join(join) => {
            let mut out = HashSet::new();
            if matches!(
                join.join_type,
                JoinType::Inner
                    | JoinType::Left
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::LeftMark
            ) {
                out.extend(pinned_cols_in_plan(&join.left));
            }
            if matches!(
                join.join_type,
                JoinType::Inner
                    | JoinType::Right
                    | JoinType::RightSemi
                    | JoinType::RightAnti
                    | JoinType::RightMark
            ) {
                out.extend(pinned_cols_in_plan(&join.right));
            }
            if join.join_type == JoinType::Inner && !out.is_empty() {
                let mut eq_pairs = Vec::new();
                for (l_expr, r_expr) in &join.on {
                    if let (Expr::Column(lc), Expr::Column(rc)) = (l_expr, r_expr)
                        && let (Some(l_canon), Some(r_canon)) = (
                            canonical_col_in_schema(join.left.schema(), lc),
                            canonical_col_in_schema(join.right.schema(), rc),
                        )
                    {
                        eq_pairs.push((l_canon, r_canon));
                    }
                }
                if let Some(ref filter) = join.filter {
                    for expr in split_conjunction(filter) {
                        if let Expr::BinaryExpr(BinaryExpr {
                            left,
                            op: Operator::Eq,
                            right,
                        }) = expr
                            && let (Expr::Column(c1), Expr::Column(c2)) =
                                (left.as_ref(), right.as_ref())
                        {
                            let pair = canonical_col_in_schema(join.left.schema(), c1)
                                .zip(canonical_col_in_schema(join.right.schema(), c2))
                                .or_else(|| {
                                    canonical_col_in_schema(join.left.schema(), c2)
                                        .zip(canonical_col_in_schema(join.right.schema(), c1))
                                });
                            if let Some(p) = pair {
                                eq_pairs.push(p);
                            }
                        }
                    }
                }
                loop {
                    let mut progress = false;
                    for (lc, rc) in &eq_pairs {
                        if out.contains(lc) && out.insert(rc.clone()) {
                            progress = true;
                        }
                        if out.contains(rc) && out.insert(lc.clone()) {
                            progress = true;
                        }
                    }
                    if !progress {
                        break;
                    }
                }
            }
            out
        }
        LogicalPlan::AsOfJoin(join) => pinned_cols_in_plan(&join.left),
        _ => HashSet::new(),
    }
}

fn no_projection_above_agg(mut node: &LogicalPlan) -> bool {
    loop {
        match node {
            LogicalPlan::Filter(f) => node = f.input.as_ref(),
            LogicalPlan::SubqueryAlias(sa) => node = sa.input.as_ref(),
            LogicalPlan::Aggregate(_) => return true,
            _ => return false,
        }
    }
}

/// Returns `true` when `plan` is guaranteed to return at most one row per outer binding
/// in its own scope (ignoring outer references inside nested subqueries).
pub(crate) fn scalar_subquery_guarantees_single_row(plan: &LogicalPlan) -> Result<bool> {
    let stripped = strip_scalar_outer_nodes(plan);
    if let LogicalPlan::Aggregate(agg) = stripped
        && has_multi_row_grouping_set(&agg.group_expr)
    {
        return Ok(false);
    }
    if plan.max_rows().is_some_and(|max_row| max_row <= 1) {
        return Ok(true);
    }
    let LogicalPlan::Aggregate(agg) = stripped else {
        return Ok(false);
    };
    if agg.aggr_expr.is_empty() {
        return Ok(false);
    }
    if agg.group_expr.is_empty() {
        return Ok(true);
    }
    if has_multi_row_grouping_set(&agg.group_expr)
        || agg
            .group_expr
            .iter()
            .any(|e| e.is_volatile() || expr_contains_any_subquery(e))
    {
        return Ok(false);
    }
    let mut in_pinned = pinned_cols_in_plan(&agg.input);
    if let Some(group_exprs) = effective_single_set_group_exprs(&agg.group_expr) {
        let mut cur = plan;
        loop {
            match cur {
                LogicalPlan::Projection(p) => cur = p.input.as_ref(),
                LogicalPlan::SubqueryAlias(sa) => cur = sa.input.as_ref(),
                LogicalPlan::Filter(filter) => {
                    if no_projection_above_agg(filter.input.as_ref()) {
                        for expr in split_conjunction(&filter.predicate) {
                            if expr.contains_outer()
                                && let Some(col) =
                                    filter_conjunct_pinned_column(expr, filter.input.schema(), true)
                                && let Ok(idx) = filter.input.schema().index_of_column(col)
                                && let Some(g_expr) = group_exprs.get(idx)
                                && let Expr::Column(g_col) = strip_aliases(g_expr)
                                && let Some(canon) =
                                    canonical_col_in_schema(agg.input.schema(), g_col)
                            {
                                in_pinned.insert(canon);
                            }
                        }
                    }
                    cur = filter.input.as_ref();
                }
                _ => break,
            }
        }
    }
    let all_pinned = agg
        .group_expr
        .iter()
        .flat_map(Expr::column_refs)
        .all(|col| {
            canonical_col_in_schema(agg.input.schema(), col)
                .is_some_and(|canon| in_pinned.contains(&canon))
        });
    Ok(all_pinned)
}

struct GroupingIdMask {
    bits: usize,
    original_type: DataType,
    physical_type: DataType,
}

/// Keep correlation inputs available until native pull-up adds them to aggregation.
struct Lift<'a> {
    aliases: &'a AliasGenerator,
    reserved: &'a mut BTreeSet<String>,
    pinned: &'a HashSet<String>,
    domains: &'a BTreeSet<Column>,
    /// Names of the keys computed for lifted cast equalities.
    hidden: HashSet<String>,
    /// Whether GROUPING or GROUPING_ID reads a grouping ID in the subquery.
    reads_grouping_id: bool,
    /// Whether the grouping ID of every grouping set given a key still fits.
    grouping_ids_fit: bool,
    /// The user's grouping-bit count and grouping-ID type of the aggregate below the
    /// current node whose duplicate sets were given a key, until another aggregate.
    open_mask: Option<GroupingIdMask>,
    /// Whether any grouping-ID read was masked.
    masked: bool,
    /// How many grouping-set aggregates are above the current node.
    grouping_set_ancestors: usize,
    /// Predicate or lateral subquery with `Window` and cast/UDF equalities but no `Aggregate`.
    window_only: bool,
    kind: SubqueryKind,
    /// Outermost plain `GROUP BY` columns functionally covered by a non-reversible lifted cast or
    /// cast-lowering UDF equality key (e.g. `GROUP BY i.ts` with `WHERE CAST(i.ts AS DATE) = o.d`),
    /// which remain in `GROUP BY` alongside the lifted key and require a cardinality guard.
    cast_covered_outermost_group_cols: HashSet<Column>,
}

struct CarryResult {
    plan: LogicalPlan,
    pending: Vec<Pending>,
    keys: BTreeSet<Column>,
    group_keys: Vec<LiftedGroupKey>,
}

impl Lift<'_> {
    fn carry(
        &mut self,
        plan: LogicalPlan,
        below_agg: bool,
        below_win: bool,
        nearest_consumer_is_window: bool,
    ) -> Result<CarryResult> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            return Ok(CarryResult {
                plan,
                pending: Vec::new(),
                keys: BTreeSet::new(),
                group_keys: Vec::new(),
            });
        }
        let mut pending = Vec::new();
        let mut keys = BTreeSet::new();
        let mut group_keys = Vec::new();
        // Rebuilding a schema looks up every expression's field, so only rebuild
        // the nodes whose inputs or expressions change.
        let mut changed = false;
        let below_consumer = if self.window_only {
            below_win
        } else {
            below_agg
        };
        let next_below_agg = below_agg || matches!(plan, LogicalPlan::Aggregate(_));
        let next_below_win = below_win || matches!(plan, LogicalPlan::Window(_));
        let next_nearest_consumer_is_window = match &plan {
            LogicalPlan::Aggregate(_) => false,
            LogicalPlan::Window(_) => true,
            _ => nearest_consumer_is_window,
        };
        let grouping = matches!(&plan, LogicalPlan::Aggregate(aggregate) if has_grouping_set(&aggregate.group_expr));
        self.grouping_set_ancestors += usize::from(grouping);
        let mut masks = Vec::new();
        let plan = plan
            .map_children(|input| {
                let schema = Arc::clone(input.schema());
                let child = self.carry(
                    input,
                    next_below_agg,
                    next_below_win,
                    next_nearest_consumer_is_window,
                )?;
                changed |= &schema != child.plan.schema();
                pending.extend(child.pending);
                keys.extend(child.keys);
                group_keys.extend(child.group_keys);
                masks.extend(self.open_mask.take());
                Ok(Transformed::yes(child.plan))
            })?
            .data;
        self.grouping_set_ancestors -= usize::from(grouping);
        // Spark's GROUPING_ID holds only the user's grouping bits. A read above the
        // aggregate that was given keys, up to the next aggregate, sees its grouping ID.
        let open = match masks.len() {
            0 => None,
            1 => masks.pop(),
            _ => {
                self.grouping_ids_fit = false;
                None
            }
        };
        let plan = match &open {
            Some(mask) => mask_grouping_id(plan, mask)?,
            None => plan,
        };
        let mut opened = None;
        let names = NamePreserver::new(&plan);
        let plan = match plan {
            LogicalPlan::Filter(filter) => {
                // Only an aggregate or window above can consume a lifted equality; filters
                // above every aggregate/window keep their predicates for native pull-up.
                let input_schema = filter.input.schema();
                let (lifted, retained, correlations) = split_lifted(
                    &filter.predicate,
                    input_schema,
                    below_consumer,
                    !below_win,
                    self.pinned,
                    self.domains,
                );
                keys.extend(collect_subquery_cols(&correlations, input_schema)?);
                if lifted.is_empty()
                    && (pending.is_empty() || !expr_contains_scalar_subquery(&filter.predicate))
                {
                    LogicalPlan::Filter(filter)
                } else {
                    for (cast, column, outer) in lifted {
                        let (q, f) = input_schema.qualified_field_from_column(column)?;
                        let root_target = resolve_root_column_target(column, filter.input.as_ref());
                        pending.push(Pending {
                            cast,
                            column: column.clone(),
                            orig_target: (q.cloned(), f.name().clone()),
                            root_target,
                            outer: outer.clone(),
                        });
                    }
                    let (subquery_retained, local_retained): (Vec<Expr>, Vec<Expr>) = retained
                        .into_iter()
                        .cloned()
                        .partition(expr_contains_scalar_subquery);
                    let local_input = match conjunction(local_retained) {
                        Some(predicate) => Arc::new(LogicalPlan::Filter(Filter::try_new(
                            predicate,
                            filter.input,
                        )?)),
                        None => filter.input,
                    };
                    if subquery_retained.is_empty() {
                        Arc::unwrap_or_clone(local_input)
                    } else {
                        let mat_input = self.materialize(
                            local_input,
                            &mut pending,
                            &mut keys,
                            &mut group_keys,
                            nearest_consumer_is_window,
                        )?;
                        changed = true;
                        match conjunction(subquery_retained) {
                            Some(predicate) => {
                                LogicalPlan::Filter(Filter::try_new(predicate, mat_input)?)
                            }
                            None => Arc::unwrap_or_clone(mat_input),
                        }
                    }
                }
            }
            LogicalPlan::Projection(mut projection) => {
                if !pending.is_empty() && projection.expr.iter().any(expr_contains_scalar_subquery)
                {
                    projection.input = self.materialize(
                        projection.input,
                        &mut pending,
                        &mut keys,
                        &mut group_keys,
                        nearest_consumer_is_window,
                    )?;
                    changed = true;
                }
                let carried = keys
                    .iter()
                    .chain(pending.iter().map(|pending| &pending.column))
                    .cloned()
                    .collect::<BTreeSet<_>>();
                for key in carried {
                    if !projection.schema.has_column(&key) {
                        projection.expr.push(Expr::Column(key));
                        changed = true;
                    }
                }
                LogicalPlan::Projection(projection)
            }
            LogicalPlan::Window(mut window) => {
                if !pending.is_empty() {
                    window.input = self.materialize(
                        window.input,
                        &mut pending,
                        &mut keys,
                        &mut group_keys,
                        true,
                    )?;
                }
                changed |= !keys.is_empty();
                let schema = Arc::clone(window.input.schema());
                // Removing the filter makes the window see all correlation groups.
                // Add their compared keys without replacing the user's partitions.
                window.window_expr = window
                    .window_expr
                    .into_iter()
                    .map(|expression| {
                        let name = names.save(&expression);
                        expression
                            .transform_up(|expression| {
                                let Expr::WindowFunction(mut function) = expression else {
                                    return Ok(Transformed::no(expression));
                                };
                                // Like the appended keys, the user's floating partitions and
                                // ordering peers merge -0.0 and 0.0.
                                if !keys.is_empty() {
                                    for key in function.params.partition_by.iter_mut().chain(
                                        function
                                            .params
                                            .order_by
                                            .iter_mut()
                                            .map(|sort| &mut sort.expr),
                                    ) {
                                        normalize_window_key(key, &schema)?;
                                    }
                                }
                                for key in &keys {
                                    let key = Expr::Column(key.clone());
                                    if !function.params.partition_by.contains(&key) {
                                        function.params.partition_by.push(key);
                                    }
                                }
                                Ok(Transformed::yes(Expr::WindowFunction(function)))
                            })
                            .map(|expression| name.restore(expression.data))
                    })
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Window(window)
            }
            LogicalPlan::SubqueryAlias(alias) => {
                keys = keys
                    .into_iter()
                    .map(|key| Column::new(Some(alias.alias.clone()), key.name))
                    .collect();
                for pending in &mut pending {
                    pending.column =
                        Column::new(Some(alias.alias.clone()), pending.column.name.clone());
                }
                for entry in &mut group_keys {
                    entry.current_target.0 = Some(alias.alias.clone());
                    entry.key_column =
                        Column::new(Some(alias.alias.clone()), entry.key_column.name.clone());
                }
                LogicalPlan::SubqueryAlias(alias)
            }
            LogicalPlan::Aggregate(mut aggregate) => {
                if !pending.is_empty() {
                    aggregate.input = self.materialize(
                        aggregate.input,
                        &mut pending,
                        &mut keys,
                        &mut group_keys,
                        false,
                    )?;
                    changed = true;
                }
                changed |= rewrite_aggregate_group_exprs(
                    &mut aggregate.group_expr,
                    aggregate.input.as_ref(),
                    &group_keys,
                )?;
                if !below_agg
                    && matches!(self.kind, SubqueryKind::Scalar)
                    && let Some(group_exprs) =
                        effective_single_set_group_exprs(&aggregate.group_expr)
                    && !group_exprs.is_empty()
                {
                    for group_expr in group_exprs {
                        let unaliased = strip_aliases(group_expr);
                        if group_keys.iter().any(|k| {
                            k.matches_cast_chain_source(unaliased, aggregate.input.as_ref())
                        }) {
                            self.cast_covered_outermost_group_cols
                                .extend(unaliased.column_refs().into_iter().cloned());
                        }
                    }
                }
                group_keys.clear();
                if has_grouping_set(&aggregate.group_expr) {
                    // A grouping set has no empty-input COUNT to compensate. Native
                    // pull-up appends each key to every set, after the first set's
                    // columns, shifting the grouping-ID bits that GROUPING reads for
                    // those columns. Prefixed keys leave every bit in place.
                    let grouped = grouping_set_to_exprlist(&aggregate.group_expr)?;
                    let mut group_expr = keys
                        .iter()
                        .filter(|key| self.hidden.contains(&key.name))
                        .map(|key| Expr::Column(key.clone()))
                        .filter(|key| !grouped.contains(&key))
                        .collect::<Vec<_>>();
                    let bits = grouped.len();
                    if !group_expr.is_empty() {
                        // Native pull-up also groups by correlated columns from below an
                        // inner aggregate, which `keys` no longer holds there.
                        let carried = keys
                            .iter()
                            .filter(|key| self.hidden.contains(&key.name))
                            .map(|key| key.name.as_str())
                            .collect::<HashSet<_>>();
                        let layout = if correlated_below_aggregate(&aggregate.input, &carried)? {
                            None
                        } else {
                            grouping_id_layout(&aggregate, &keys, self.reads_grouping_id)
                        };
                        self.grouping_ids_fit &= layout.is_some();
                        // Keys add grouping bits below the ordinal of the user's duplicate
                        // sets, which a whole grouping-ID read would then see. Native pull-up
                        // also regroups by raw correlated columns, so those keep its layout.
                        if self.reads_grouping_id
                            && let Some((_, physical_type)) = layout
                            && keys.iter().all(|key| self.hidden.contains(&key.name))
                            && let Ok(field) = aggregate
                                .schema
                                .field_with_unqualified_name(Aggregate::INTERNAL_GROUPING_ID)
                            && (physical_type != *field.data_type()
                                || grouping_id_layout(&aggregate, &BTreeSet::new(), false)
                                    .is_some_and(|(ordinal, _)| ordinal > 0))
                        {
                            opened = Some(GroupingIdMask {
                                bits,
                                original_type: field.data_type().clone(),
                                physical_type,
                            });
                            self.masked = true;
                        }
                        group_expr.append(&mut aggregate.group_expr);
                        aggregate.group_expr = group_expr;
                        changed = true;
                    }
                }
                // Leave the original grouping intact: native pull-up must still see
                // an ungrouped aggregate to compensate COUNT on an empty input. Below
                // a grouping set, a grouped aggregate keeps its keys for that one to
                // prefix; a plain one groups by them too, as native pull-up would.
                let carries = self.grouping_set_ancestors > 0
                    && (grouping || !aggregate.group_expr.is_empty());
                if carries && !grouping {
                    let missing = keys
                        .iter()
                        .filter(|key| self.hidden.contains(&key.name))
                        .map(|key| Expr::Column(key.clone()))
                        .filter(|key| !aggregate.group_expr.contains(key))
                        .collect::<Vec<_>>();
                    if !missing.is_empty() {
                        aggregate.group_expr.splice(0..0, missing);
                        changed = true;
                    }
                }
                if carries {
                    keys.retain(|key| self.hidden.contains(&key.name));
                } else {
                    keys.clear();
                }
                LogicalPlan::Aggregate(aggregate)
            }
            plan => plan,
        };
        self.open_mask = if matches!(plan, LogicalPlan::Aggregate(_)) {
            opened
        } else {
            open
        };
        // Window, Unnest, joins and aliases cache their output schema. Native
        // pull-up otherwise retains the old schema after adding a hidden key below.
        let plan = if changed {
            plan.recompute_schema()?
        } else {
            plan
        };
        Ok(CarryResult {
            plan,
            pending,
            keys,
            group_keys,
        })
    }

    /// Compute lifted cast keys just below the first window or aggregate above their
    /// filter, after joins and generators below it have removed their rows. Spark may
    /// cast rows an inner join removes, depending on which filters its optimizer
    /// infers; casting only the rows that reach the producer keeps errors consistent.
    fn materialize(
        &mut self,
        input: Arc<LogicalPlan>,
        pending: &mut Vec<Pending>,
        keys: &mut BTreeSet<Column>,
        group_keys: &mut Vec<LiftedGroupKey>,
        windowed: bool,
    ) -> Result<Arc<LogicalPlan>> {
        let mut expressions = Vec::new();
        let mut computed: Vec<(Expr, Column)> = Vec::new();
        let mut predicates = Vec::new();
        for Pending {
            cast,
            column,
            orig_target,
            root_target,
            outer,
        } in pending.drain(..)
        {
            let cast_field = cast.as_ref().map(|c| Arc::clone(c.field()));
            let data_type = match &cast_field {
                Some(field) => field.data_type().clone(),
                None => input
                    .schema()
                    .qualified_field_from_column(&column)?
                    .1
                    .data_type()
                    .clone(),
            };
            let current_target = input
                .schema()
                .qualified_field_from_column(&column)
                .map(|(q, f)| (q.cloned(), f.name().clone()))
                .unwrap_or_else(|_| orig_target.clone());
            // Window partitions, aggregate groups and the outer join must use the
            // same floating equality classes; keep raw payloads in their own fields.
            let canonical =
                (cast.is_none() || windowed) && NormalizeFloatKeys::has_float(&data_type);
            let merge_nans = cast.is_none() && windowed;
            let outer = if canonical {
                normalize_private_float_key(outer, &data_type, merge_nans)
            } else {
                outer
            };
            let is_plain_cast = matches!(
                &cast,
                Some(KeyCast::Cast(field)) if !field_has_type_metadata(field)
            );
            let float_string_nan = if is_plain_cast && data_type.is_string() {
                input
                    .schema()
                    .qualified_field_from_column(&column)
                    .ok()
                    .and_then(|(_, field)| match field.data_type() {
                        DataType::Float32 => {
                            Some(ScalarValue::Float32(Some(f32::from_bits(0x7fc0_0000))))
                        }
                        DataType::Float64 => Some(ScalarValue::Float64(Some(f64::from_bits(
                            0x7ff8_0000_0000_0000,
                        )))),
                        _ => None,
                    })
            } else {
                None
            };
            let has_float_string_nan = float_string_nan.is_some();
            let took_injective_shortcut = !has_float_string_nan
                && !canonical
                && !windowed
                && input
                    .schema()
                    .qualified_field_from_column(&column)
                    .is_ok_and(|(_, field)| can_take_injective_shortcut(&cast, field, &data_type));
            let saved_cast = cast.clone();
            // Match Spark's float-to-string shortcut, including its signed-zero
            // collapse. Only this private key merges NaN payloads; raw values stay intact.
            let key = if let Some(nan) = float_string_nan {
                ScalarUDF::from(NormalizeFloatKeys::new())
                    .call(vec![nanvl(Expr::Column(column), lit(nan))])
            } else if took_injective_shortcut {
                // Group injective casts by their input; the comparison casts each group.
                Expr::Column(column)
            } else {
                let value = match cast {
                    Some(cast) => cast.apply(Expr::Column(column)),
                    None => Expr::Column(column),
                };
                if canonical {
                    normalize_private_float_key(value, &data_type, merge_nans)
                } else {
                    value
                }
            };
            let key_column =
                if let Some((_, existing)) = computed.iter().find(|(expr, _)| expr == &key) {
                    existing.clone()
                } else {
                    let name = loop {
                        let name = self.aliases.next(OPTIMIZER_CORRELATION_KEY_PREFIX);
                        if self.reserved.insert(name.clone()) {
                            break name;
                        }
                    };
                    let created = Column::from_name(name);
                    expressions.push(key.clone().alias(created.name.clone()));
                    computed.push((key, created.clone()));
                    self.hidden.insert(created.name.clone());
                    created
                };
            if !canonical
                && !has_float_string_nan
                && let Some(saved_cast) = saved_cast
            {
                group_keys.push(LiftedGroupKey {
                    orig_target,
                    current_target,
                    root_target,
                    cast: saved_cast,
                    key_column: key_column.clone(),
                    key_is_cast_output: !took_injective_shortcut,
                });
            }
            // Keep bare keys as columns so native EXISTS decorrelation can preserve
            // empty aggregates, and use bare keys under Window when the materialized key
            // already holds the target type so DataFusion's `is_partitionable_equality`
            // allows pulling the filter across Window.
            let compared = match cast_field {
                _ if windowed && !has_float_string_nan => Expr::Column(key_column.clone()),
                Some(cast_field) if field_has_type_metadata(&cast_field) => {
                    Expr::Cast(Cast::new_from_field(
                        Box::new(Expr::Column(key_column.clone())),
                        Arc::new(field_with_type_metadata("cast", &cast_field, true)),
                    ))
                }
                Some(_) => Expr::Cast(Cast::new(
                    Box::new(Expr::Column(key_column.clone())),
                    data_type,
                )),
                None => Expr::Column(key_column.clone()),
            };
            predicates.push(compared.eq(outer));
            keys.insert(key_column);
        }
        // Native pull-up retains local filters below aggregation. Evaluate casts
        // after those filters so excluded rows cannot introduce cast failures.
        let input = LogicalPlan::Projection(project_with_keys(input, expressions)?);
        Ok(Arc::new(match conjunction(predicates) {
            Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?),
            None => input,
        }))
    }
}

fn normalize_private_float_key(expr: Expr, data_type: &DataType, merge_nans: bool) -> Expr {
    let nan = if merge_nans {
        match data_type {
            DataType::Float32 => Some(ScalarValue::Float32(Some(f32::NAN))),
            DataType::Float64 => Some(ScalarValue::Float64(Some(f64::NAN))),
            _ => None,
        }
    } else {
        None
    };
    let expr = if let Some(nan) = nan {
        nanvl(expr, lit(nan))
    } else {
        expr
    };
    ScalarUDF::from(NormalizeFloatKeys::new()).call(vec![expr])
}

/// The columns that grouping expressions read, and the grouping columns of every set.
fn grouping_set_columns(group_expr: &[Expr]) -> Result<(Vec<Column>, HashSet<Column>)> {
    let expanded = enumerate_grouping_sets(group_expr.to_vec())?;
    let groups = grouping_set_to_exprlist(&expanded)?;
    let columns = groups
        .iter()
        .flat_map(|group| group.column_refs())
        .cloned()
        .collect();
    // Some rollup or cube set omits every expression.
    let always = match expanded.as_slice() {
        [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => groups
            .iter()
            .filter(|group| sets.iter().all(|set| set.contains(group)))
            .filter_map(|group| match group {
                Expr::Column(column) => Some(column.clone()),
                _ => None,
            })
            .collect(),
        _ => HashSet::new(),
    };
    Ok((columns, always))
}

fn has_grouping_set(group_expr: &[Expr]) -> bool {
    group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
}

fn has_scope_outer_grouping_id(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if node.contains_outer_reference() && expressions_exist(node, is_grouping_id)? {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// Whether native pull-up would group by a correlated column from below an inner
/// aggregate other than the carried keys, which the aggregate already groups by.
fn correlated_below_aggregate(plan: &LogicalPlan, carried: &HashSet<&str>) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let LogicalPlan::Aggregate(aggregate) = node {
            aggregate.input.apply(|inner| {
                if matches!(inner, LogicalPlan::Subquery(_)) {
                    return Ok(TreeNodeRecursion::Jump);
                }
                let has_uncarried = match inner {
                    LogicalPlan::Filter(filter) => split_conjunction(&filter.predicate)
                        .into_iter()
                        .filter(|expression| expression.contains_outer())
                        .flat_map(Expr::column_refs)
                        .any(|column| !carried.contains(column.name.as_str())),
                    other => other.contains_outer_reference(),
                };
                if has_uncarried {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            if found {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// Whether native pull-up can also group a grouping set by the correlation keys
/// within the 64 bits DataFusion supports for its grouping ID. An ID that GROUPING
/// or GROUPING_ID reads must also keep its type, which GROUPING literals were
/// resolved with, and a clear top bit, since GROUPING_ID casts it to BIGINT.
/// Returns the largest duplicate-set ordinal if it fits.
fn grouping_id_layout(
    aggregate: &Aggregate,
    keys: &BTreeSet<Column>,
    read: bool,
) -> Option<(usize, DataType)> {
    let mut prospective = aggregate.group_expr.clone();
    prospective.extend(keys.iter().cloned().map(Expr::Column));
    let Ok(expanded) = enumerate_grouping_sets(prospective) else {
        return None;
    };
    let (Ok(groups), [Expr::GroupingSet(GroupingSet::GroupingSets(sets))]) =
        (grouping_set_to_exprlist(&expanded), expanded.as_slice())
    else {
        return None;
    };
    // The physical plan numbers duplicate sets by which expressions they group,
    // regardless of order, and packs that ordinal above the grouping bits.
    let mut duplicates = HashMap::new();
    for set in sets {
        let mask = groups
            .iter()
            .map(|expr| set.contains(expr))
            .collect::<Vec<_>>();
        *duplicates.entry(mask).or_insert(0_usize) += 1;
    }
    let ordinal = duplicates.into_values().max().unwrap_or(1) - 1;
    let bits = groups.len() + (usize::BITS - ordinal.leading_zeros()) as usize;
    // DataFusion shifts the ordinal past the grouping bits, which overflows in
    // debug builds when there are exactly 64 of them.
    (groups.len() < 64 && bits <= 64 && (!read || bits < 64))
        .then(|| (ordinal, Aggregate::grouping_id_type(groups.len(), ordinal)))
}

pub(crate) fn is_grouping_id(expression: &Expr) -> bool {
    matches!(expression, Expr::Column(column) if column.name == Aggregate::INTERNAL_GROUPING_ID)
}

/// Keep only the user's grouping bits of every whole grouping-ID read in a node, dropping
/// the key bits and the duplicate-set ordinal above them. GROUPING already reads one bit.
fn mask_grouping_id(plan: LogicalPlan, layout: &GroupingIdMask) -> Result<LogicalPlan> {
    let mask = Expr::Literal(
        ScalarValue::UInt64(Some((1_u64 << layout.bits) - 1)).cast_to(&layout.physical_type)?,
        None,
    );
    let widened = layout.physical_type != layout.original_type;
    let names = NamePreserver::new(&plan);
    Ok(plan
        .map_expressions(|expression| {
            let name = names.save(&expression);
            Ok(expression
                .transform_down(|expression| {
                    Ok(match expression {
                        Expr::BinaryExpr(BinaryExpr {
                            ref left,
                            op: Operator::BitwiseAnd,
                            ref right,
                        }) if !widened
                            && is_grouping_id(left)
                            && matches!(right.as_ref(), Expr::Literal(..)) =>
                        {
                            Transformed::new(expression, false, TreeNodeRecursion::Jump)
                        }
                        expression if is_grouping_id(&expression) => {
                            let bits = bitwise_and(expression, mask.clone());
                            let bits = if widened {
                                datafusion_expr::cast(bits, layout.original_type.clone())
                            } else {
                                bits
                            };
                            Transformed::new(bits, true, TreeNodeRecursion::Jump)
                        }
                        expression => Transformed::no(expression),
                    })
                })?
                .update_data(|expression| name.restore(expression)))
        })?
        .data)
}

#[cfg(test)]
#[expect(clippy::panic)]
mod tests {
    use arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array};
    use arrow::datatypes::{Field, Float32Type, Float64Type, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::logical_plan::EmptyRelation;
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;

    use super::*;

    #[test]
    fn float_string_shortcut_uses_private_numeric_keys_and_keeps_string_comparison() -> Result<()> {
        for from in [DataType::Float32, DataType::Float64] {
            for to in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
                for windowed in [false, true] {
                    let raw: ArrayRef = match from {
                        DataType::Float32 => Arc::new(Float32Array::from(vec![
                            Some(-0.0),
                            Some(0.0),
                            Some(f32::from_bits(0x7f80_0001)),
                            Some(f32::from_bits(0xffc0_0042)),
                            Some(1.25),
                            None,
                        ])),
                        _ => Arc::new(Float64Array::from(vec![
                            Some(-0.0),
                            Some(0.0),
                            Some(f64::from_bits(0x7ff0_0000_0000_0001)),
                            Some(f64::from_bits(0xfff8_0000_0000_0042)),
                            Some(1.25),
                            None,
                        ])),
                    };
                    let schema = Arc::new(Schema::new(vec![Field::new("raw", from.clone(), true)]));
                    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&raw)])?;
                    let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::new(DFSchema::try_from(schema.as_ref().clone())?),
                    }));
                    let column = Column::from_name("raw");
                    let outer = Expr::OuterReferenceColumn(
                        Arc::new(Field::new("outer", to.clone(), true)),
                        Column::from_name("outer"),
                    );
                    let mut pending = vec![Pending {
                        cast: Some(KeyCast::Cast(Arc::new(Field::new("", to.clone(), true)))),
                        column: column.clone(),
                        orig_target: (None, "raw".to_string()),
                        root_target: Some((None, "raw".to_string())),
                        outer: outer.clone(),
                    }];
                    let aliases = AliasGenerator::new();
                    let mut reserved = BTreeSet::new();
                    let pinned = HashSet::new();
                    let domains = BTreeSet::new();
                    let mut lift = Lift {
                        aliases: &aliases,
                        reserved: &mut reserved,
                        pinned: &pinned,
                        domains: &domains,
                        hidden: HashSet::new(),
                        reads_grouping_id: false,
                        grouping_ids_fit: true,
                        open_mask: None,
                        masked: false,
                        grouping_set_ancestors: 0,
                        window_only: false,
                        kind: SubqueryKind::Scalar,
                        cast_covered_outermost_group_cols: HashSet::new(),
                    };
                    let mut keys = BTreeSet::new();
                    let mut group_keys = Vec::new();
                    let plan = lift.materialize(
                        Arc::clone(&input),
                        &mut pending,
                        &mut keys,
                        &mut group_keys,
                        windowed,
                    )?;
                    assert!(pending.is_empty());
                    assert_eq!(keys.len(), 1);
                    let LogicalPlan::Filter(filter) = plan.as_ref() else {
                        panic!("expected correlation filter")
                    };
                    let Expr::BinaryExpr(predicate) = &filter.predicate else {
                        panic!("expected equality")
                    };
                    let Expr::Cast(compared) = predicate.left.as_ref() else {
                        panic!("expected final string cast")
                    };
                    assert_eq!(compared.field.data_type(), &to);
                    assert_eq!(predicate.right.as_ref(), &outer);
                    let LogicalPlan::Projection(projection) = filter.input.as_ref() else {
                        panic!("expected private projection")
                    };
                    assert_eq!(projection.expr.len(), 2);
                    assert_eq!(projection.expr[0], Expr::Column(column));
                    let Expr::Alias(key) = &projection.expr[1] else {
                        panic!("expected private key")
                    };
                    assert!(key.name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX));
                    assert_eq!(key.expr.get_type(input.schema())?, from);
                    assert!(!injective_cast(&from, &to));
                    let physical = create_physical_expr(
                        &key.expr,
                        input.schema(),
                        &ExecutionProps::new(),
                        &PhysicalPlanningContext::default(),
                    )?;
                    let normalized = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
                    assert_eq!(normalized.data_type(), &from);
                    assert!(normalized.is_null(5));
                    match from {
                        DataType::Float32 => {
                            let values = normalized.as_primitive::<Float32Type>();
                            assert_eq!(
                                (values.value(0).to_bits(), values.value(1).to_bits()),
                                (0, 0)
                            );
                            assert_eq!(
                                (values.value(2).to_bits(), values.value(3).to_bits()),
                                (0x7fc0_0000, 0x7fc0_0000)
                            );
                            assert_eq!(values.value(4).to_bits(), 1.25_f32.to_bits());
                            assert_eq!(
                                raw.as_primitive::<Float32Type>().value(0).to_bits(),
                                (-0.0_f32).to_bits()
                            );
                            assert_eq!(
                                raw.as_primitive::<Float32Type>().value(2).to_bits(),
                                0x7f80_0001
                            );
                        }
                        _ => {
                            let values = normalized.as_primitive::<Float64Type>();
                            assert_eq!(
                                (values.value(0).to_bits(), values.value(1).to_bits()),
                                (0, 0)
                            );
                            assert_eq!(
                                (values.value(2).to_bits(), values.value(3).to_bits()),
                                (0x7ff8_0000_0000_0000, 0x7ff8_0000_0000_0000)
                            );
                            assert_eq!(values.value(4).to_bits(), 1.25_f64.to_bits());
                            assert_eq!(
                                raw.as_primitive::<Float64Type>().value(0).to_bits(),
                                (-0.0_f64).to_bits()
                            );
                            assert_eq!(
                                raw.as_primitive::<Float64Type>().value(2).to_bits(),
                                0x7ff0_0000_0000_0001
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }
    #[test]
    fn grouping_before_cast_selects_scalar_and_nested_conversions() {
        let positives = [
            (DataType::Boolean, DataType::Int64),
            (DataType::Int64, DataType::Decimal128(19, 0)),
            (DataType::Decimal128(18, 0), DataType::Int64),
            (DataType::Decimal64(9, 2), DataType::Decimal128(14, 4)),
            (DataType::Date32, DataType::Date64),
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                DataType::Timestamp(TimeUnit::Millisecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (DataType::Date32, DataType::Utf8),
            (DataType::Date64, DataType::Utf8),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into())),
                DataType::Utf8,
            ),
            (DataType::Duration(TimeUnit::Microsecond), DataType::Utf8),
            (
                DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano),
                DataType::Utf8,
            ),
            (DataType::Int8, DataType::Int16),
            (DataType::Int16, DataType::Int64),
            (DataType::Int32, DataType::Int64),
        ];
        for (from, to) in positives {
            assert!(injective_cast(&from, &to), "{from:?} -> {to:?}");
            let integer_width_change = from.is_integer() && to.is_integer() && from != to;
            let from_field = Arc::new(Field::new("item", from.clone(), true));
            let to_field = Arc::new(Field::new("item", to.clone(), true));
            for (from, to) in [
                (
                    DataType::List(Arc::clone(&from_field)),
                    DataType::List(Arc::clone(&to_field)),
                ),
                (
                    DataType::LargeList(Arc::clone(&from_field)),
                    DataType::LargeList(Arc::clone(&to_field)),
                ),
                (
                    DataType::FixedSizeList(Arc::clone(&from_field), 2),
                    DataType::FixedSizeList(Arc::clone(&to_field), 2),
                ),
                (
                    DataType::Struct(vec![from_field].into()),
                    DataType::Struct(vec![to_field].into()),
                ),
            ] {
                let array = matches!(
                    from,
                    DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
                );
                assert_eq!(
                    injective_cast(&from, &to),
                    !(array && integer_width_change),
                    "{from:?} -> {to:?}"
                );
            }
        }
        let map = |value| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Int32, false),
                            Field::new("value", value, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            )
        };
        assert!(injective_cast(&map(DataType::Int32), &map(DataType::Int64)));
    }

    #[test]
    fn grouping_before_cast_keeps_measured_costly_families_computed() {
        for (from, to) in [
            (DataType::Binary, DataType::Utf8),
            (DataType::LargeBinary, DataType::LargeUtf8),
            (DataType::BinaryView, DataType::Utf8View),
            (DataType::Decimal128(19, 0), DataType::Int64),
            (
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            ),
        ] {
            assert!(!injective_cast(&from, &to), "{from:?} -> {to:?}");
            assert!(!injective_cast(
                &DataType::List(Arc::new(Field::new("item", from, true))),
                &DataType::List(Arc::new(Field::new("item", to, true))),
            ));
        }
    }

    #[test]
    fn grouping_before_cast_declines_actual_collisions_and_shape_changes() {
        let negatives = [
            (DataType::Int32, DataType::Float32),
            (DataType::Int64, DataType::Float32),
            (DataType::Int64, DataType::Float64),
            // Floating widening stays computed; string keys have separate top-level handling.
            (DataType::Float32, DataType::Float64),
            (DataType::Float32, DataType::Utf8),
            (DataType::Float64, DataType::Utf8),
            (DataType::Decimal128(10, 2), DataType::Decimal128(10, 1)),
            (DataType::Decimal128(20, 0), DataType::Int64),
            (DataType::Decimal128(10, 1), DataType::Int64),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            // Arrow formats distinct out-of-range durations with the same "<invalid>" spelling.
            (DataType::Time64(TimeUnit::Microsecond), DataType::Utf8),
            (DataType::Time64(TimeUnit::Nanosecond), DataType::Utf8),
            (DataType::Duration(TimeUnit::Second), DataType::Utf8),
            (DataType::Duration(TimeUnit::Millisecond), DataType::Utf8),
        ];
        for (from, to) in negatives {
            assert!(!injective_cast(&from, &to), "{from:?} -> {to:?}");
            assert!(!injective_cast(
                &DataType::List(Arc::new(Field::new("item", from, true))),
                &DataType::List(Arc::new(Field::new("item", to, true))),
            ));
        }
        let field = |name, nullable| Arc::new(Field::new(name, DataType::Int32, nullable));
        assert!(!injective_cast(
            &DataType::List(field("item", true)),
            &DataType::List(field("item", false)),
        ));
        assert!(!injective_cast(
            &DataType::FixedSizeList(field("item", true), 2),
            &DataType::FixedSizeList(field("item", true), 3),
        ));
        assert!(!injective_cast(
            &DataType::Struct(vec![field("a", true)].into()),
            &DataType::Struct(vec![field("b", true)].into()),
        ));
    }
    #[test]
    fn time64_string_formatter_rejects_invalid_times() -> Result<()> {
        for (zero, wrapped) in [
            (
                ScalarValue::Time64Microsecond(Some(0)),
                ScalarValue::Time64Microsecond(Some(4_294_967_296_000_000)),
            ),
            (
                ScalarValue::Time64Nanosecond(Some(0)),
                ScalarValue::Time64Nanosecond(Some(4_294_967_296_000_000_000)),
            ),
        ] {
            assert_eq!(
                zero.cast_to(&DataType::Utf8)?,
                ScalarValue::Utf8(Some("00:00:00".into()))
            );
            assert!(wrapped.cast_to(&DataType::Utf8).is_err());
            assert!(!injective_cast(&zero.data_type(), &DataType::Utf8));
        }
        Ok(())
    }
}
