// SPDX-License-Identifier: Apache-2.0

//! Two-stage Spark cast lowering (`lower_class_b_casts_in_plan` at the end of `TypeCoercion` and
//! post-decorrelation [`LowerSparkCasts`] `OptimizerRule`) plus shared [`expr_can_fail`] used by
//! `EliminateCrossJoin` and `PushDownFilter`.
//!
//! - **Zero-copy metadata-only casts** (`src_dt == dst_dt` without `TIME(p)` or `INTERVAL`
//!   truncation) stay native O(1) Arrow `Expr::Cast` (nullability synced by `SyncExplicitCastFields`).
//! - **Class A casts** (bare `Expr::Column(_)`, non-`TryCast`, unencoded, strictly injective,
//!   100% TZ- and ANSI-independent: `Date32 -> String`, `Timestamp(_, None) -> String`, and
//!   `List`/`Struct` containers thereof) stay `Expr::Cast` across DataFusion's decorrelators so
//!   correlation key shortcuts remain active, then lower in post-decorrelation [`LowerSparkCasts`].
//! - **Class B casts** (every other Spark-semantic cast, including all TZ/ANSI-dependent casts,
//!   `Time -> String`, all structural containers and `Duration`/`Interval` `-> String`,
//!   `Time -> Timestamp`, `TIME(p)` / `INTERVAL` truncations, `Map` key casts, any cast unpacking
//!   `RunEndEncoded` or `Dictionary`, any cast targeting `REE`/`Dictionary`, and all Spark
//!   `TryCast`s) lower to [`SparkCast`] at the end of `TypeCoercion`.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue, internal_err};
use datafusion_expr::expr::{BinaryExpr, Case, Cast, ScalarFunction, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Distinct, Extension};
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::utils::split_conjunction_owned;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, and, lit};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{
    data_type_contains_map, is_fallible_udf_name, is_infallible_arrow_cast, is_safe_divisor_scalar,
};
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::session::time_zone::{SparkSessionTimeZone, session_ansi_mode};
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_function::scalar::datetime::timestamp_cast::{
    SparkCast, needs_interval_field_truncation, needs_time_precision_truncation,
    spark_cast_preimage,
};
use sail_logical_plan::row_level::RowLevelWriteNode;

use crate::simplify_expressions::plan_expr_schema;

/// Post-decorrelation optimizer rule lowering all remaining Spark-semantic `Expr::Cast` /
/// `Expr::TryCast` nodes (including Class A bare-column casts and `RowLevelWriteNode` commit
/// predicates) into unified [`SparkCast`].
#[derive(Debug, Default)]
pub struct LowerSparkCasts;

impl LowerSparkCasts {
    pub fn lower_plan(plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        lower_casts_in_plan(plan, config, LowerMode::All).data()
    }
}

impl OptimizerRule for LowerSparkCasts {
    fn name(&self) -> &str {
        "lower_spark_casts"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        lower_casts_in_plan(plan, &config.options(), LowerMode::All)
    }
}

/// Lowers all Class B Spark-semantic casts in `plan` (including inside subqueries and
/// `RowLevelWriteNode` commit predicates) at the end of `TypeCoercion`, leaving Class A
/// bare-column casts as `Expr::Cast` until post-decorrelation [`LowerSparkCasts`].
pub fn lower_class_b_casts_in_plan(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    lower_casts_in_plan(plan, config, LowerMode::ClassBOnly).data()
}

/// Lowers all Class B Spark-semantic casts in a standalone `expr` against `schema`.
pub fn lower_class_b_casts_in_expr(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Expr> {
    let mut tz_cache: Option<(Arc<str>, SparkTimeZone)> = None;
    let ansi_mode = session_ansi_mode(config);
    lower_casts_in_expr(
        expr,
        schema,
        config,
        &mut tz_cache,
        ansi_mode,
        LowerMode::ClassBOnly,
    )
    .data()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LowerMode {
    ClassBOnly,
    All,
}

fn is_temporal_or_interval(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_)
    )
}

pub(crate) fn contains_temporal_or_interval_type(dt: &DataType) -> bool {
    match dt {
        d if is_temporal_or_interval(d) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _)
        | DataType::RunEndEncoded(_, f) => contains_temporal_or_interval_type(f.data_type()),
        DataType::Dictionary(_, v) => contains_temporal_or_interval_type(v),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| contains_temporal_or_interval_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_temporal_or_interval_type(f.data_type())),
        _ => false,
    }
}

fn is_encoded(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    )
}

fn is_structural_container(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
    )
}

fn list_child(dt: &DataType) -> Option<&FieldRef> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f),
        _ => None,
    }
}

/// Returns `true` iff `(src_field, dst_field, is_try)` requires [`SparkCast`] rather than raw
/// Arrow `CastExpr`.
pub fn needs_spark_cast(src_field: &Field, dst_field: &Field, is_try: bool) -> bool {
    let src_dt = src_field.data_type();
    let dst_dt = dst_field.data_type();

    // Zero-copy metadata-only or exact-identity casts stay native O(1) Arrow CastExpr.
    if !is_try
        && src_dt == dst_dt
        && !needs_time_precision_truncation(src_field, dst_field)
        && !needs_interval_field_truncation(src_field, dst_field)
    {
        return false;
    }

    // Same-unit LTZ-to-LTZ timezone-label relabeling (`Timestamp(u, Some(tz1)) -> Timestamp(u, Some(tz2))`)
    // is a zero-copy metadata relabel with identical UTC epoch ticks.
    if !is_try
        && matches!(
            (src_dt, dst_dt),
            (
                DataType::Timestamp(u1, Some(_)),
                DataType::Timestamp(u2, Some(_)),
            ) if u1 == u2
        )
    {
        return false;
    }

    // Lossless native-Arrow integer <-> Date32 reinterpretations have identical semantics to
    // Spark (pure days-since-epoch, zero timezone, zero overflow), and keeping them as native
    // `Expr::Cast` preserves DataFusion's `AggregateStatistics` and `cast_preimage` pruning.
    if !is_try
        && matches!(
            (src_dt, dst_dt),
            (DataType::Int32, DataType::Date32)
                | (DataType::Date32, DataType::Int32 | DataType::Int64)
        )
    {
        return false;
    }

    // Any cast unpacking or targeting Dictionary / RunEndEncoded routes through SparkCast.
    if is_encoded(src_dt) || is_encoded(dst_dt) {
        return true;
    }

    // Variant storage conversions.
    if is_variant_storage_field(src_field)
        || is_marked_variant_storage_type(src_dt)
        || is_variant_storage_field(dst_field)
        || is_marked_variant_storage_type(dst_dt)
    {
        return true;
    }

    // Any temporal or interval cast (identity without truncation already returned false above).
    if is_temporal_or_interval(src_dt) || is_temporal_or_interval(dst_dt) {
        return true;
    }

    // Any structural container formatted to String (replaces ToUtf8/ToLargeUtf8/ToUtf8View).
    if dst_dt.is_string() && is_structural_container(src_dt) {
        return true;
    }

    // Union casts are not supported natively by Arrow cast.
    if matches!(src_dt, DataType::Union(_, _)) || matches!(dst_dt, DataType::Union(_, _)) {
        return true;
    }

    match (src_dt, dst_dt) {
        (DataType::Map(se, _), DataType::Map(de, _)) => {
            if let (DataType::Struct(sf), DataType::Struct(df)) = (se.data_type(), de.data_type())
                && let ([sk, sv], [dk, dv]) = (sf.as_ref(), df.as_ref())
            {
                // Map key casts must always go through SparkCast to enforce NULL-key rejection
                // even in legacy / TRY_CAST mode.
                return sk.data_type() != dk.data_type()
                    || needs_spark_cast(sk, dk, is_try)
                    || needs_spark_cast(sv, dv, is_try);
            }
            true
        }
        (DataType::Struct(sf), DataType::Struct(df)) => {
            sf.len() != df.len()
                || sf
                    .iter()
                    .zip(df.iter())
                    .any(|(a, b)| needs_spark_cast(a, b, is_try))
        }
        _ if list_child(src_dt).is_some() && list_child(dst_dt).is_some() => {
            match (list_child(src_dt), list_child(dst_dt)) {
                (Some(s), Some(d)) => needs_spark_cast(s, d, is_try),
                _ => true,
            }
        }
        _ => false,
    }
}

fn is_class_a_type_pair(src: &Field, dst: &Field) -> bool {
    let (s, d) = (src.data_type(), dst.data_type());
    if is_encoded(s) || is_encoded(d) {
        return false;
    }
    match (s, d) {
        (DataType::Date32 | DataType::Timestamp(_, None), dt) if dt.is_string() => true,
        (DataType::List(sf), DataType::List(df))
        | (DataType::LargeList(sf), DataType::LargeList(df)) => {
            (!sf.is_nullable() || df.is_nullable()) && is_class_a_type_pair(sf, df)
        }
        (DataType::FixedSizeList(sf, sn), DataType::FixedSizeList(df, dn)) => {
            sn == dn && (!sf.is_nullable() || df.is_nullable()) && is_class_a_type_pair(sf, df)
        }
        (DataType::Struct(sf), DataType::Struct(df)) => {
            sf.len() == df.len()
                && sf.iter().zip(df.iter()).all(|(a, b)| {
                    a.name() == b.name()
                        && (!a.is_nullable() || b.is_nullable())
                        && (is_class_a_type_pair(a, b)
                            || (a.data_type() == b.data_type()
                                && !is_encoded(a.data_type())
                                && !needs_time_precision_truncation(a, b)
                                && !needs_interval_field_truncation(a, b)))
                })
        }
        _ => false,
    }
}

fn is_class_a_cast(inner: &Expr, src_field: &Field, dst_field: &Field, is_try: bool) -> bool {
    !is_try && matches!(inner, Expr::Column(_)) && is_class_a_type_pair(src_field, dst_field)
}

fn resolve_tz_pair<'a>(
    cache: &'a mut Option<(Arc<str>, SparkTimeZone)>,
    config: &ConfigOptions,
) -> Result<&'a (Arc<str>, SparkTimeZone)> {
    if cache.is_none() {
        let (tz_str, spark_tz, _) = SparkSessionTimeZone::resolve(config)?;
        *cache = Some((Arc::from(tz_str), spark_tz));
    }
    cache
        .as_ref()
        .ok_or_else(|| datafusion_common::internal_datafusion_err!("timezone cache missing"))
}

fn unwrap_same_unit_ltz_literal(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Literal(_, _) => Some(expr),
        Expr::Cast(cast) if matches!(cast.field.data_type(), DataType::Timestamp(_, Some(_))) => {
            match cast.expr.as_ref() {
                lit_expr @ Expr::Literal(
                    ScalarValue::TimestampSecond(_, Some(_))
                    | ScalarValue::TimestampMillisecond(_, Some(_))
                    | ScalarValue::TimestampMicrosecond(_, Some(_))
                    | ScalarValue::TimestampNanosecond(_, Some(_)),
                    _,
                ) => Some(lit_expr),
                _ => None,
            }
        }
        _ => None,
    }
}

fn is_single_tick_interval(lo: &ScalarValue, hi: &ScalarValue) -> bool {
    match (lo, hi) {
        (ScalarValue::TimestampSecond(Some(a), _), ScalarValue::TimestampSecond(Some(b), _))
        | (
            ScalarValue::TimestampMillisecond(Some(a), _),
            ScalarValue::TimestampMillisecond(Some(b), _),
        )
        | (
            ScalarValue::TimestampMicrosecond(Some(a), _),
            ScalarValue::TimestampMicrosecond(Some(b), _),
        )
        | (
            ScalarValue::TimestampNanosecond(Some(a), _),
            ScalarValue::TimestampNanosecond(Some(b), _),
        ) => a.checked_add(1) == Some(*b),
        _ => false,
    }
}

fn try_rewrite_preimage_eq(
    left: &Expr,
    right: &Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
    tz_cache: &mut Option<(Arc<str>, SparkTimeZone)>,
) -> Result<Option<Expr>> {
    let try_pair = |cast_side: &Expr,
                    lit_side: &Expr,
                    tz_cache: &mut Option<(Arc<str>, SparkTimeZone)>|
     -> Result<Option<Expr>> {
        let Expr::ScalarFunction(ScalarFunction { func, args }) = cast_side else {
            return Ok(None);
        };
        let Some(spark_cast) = func.inner().downcast_ref::<SparkCast>() else {
            return Ok(None);
        };
        let [inner] = args.as_slice() else {
            return Ok(None);
        };
        let Some(lit_expr) = unwrap_same_unit_ltz_literal(lit_side) else {
            return Ok(None);
        };
        let Ok(inner_dt) = inner.get_type(schema) else {
            return Ok(None);
        };
        let target_dt = spark_cast.target_field().data_type();
        let spark_tz = match spark_cast.timezone() {
            Some(tz_str) => SparkTimeZone::parse(tz_str).ok(),
            None => Some(resolve_tz_pair(tz_cache, config)?.1),
        };
        let preimage = spark_cast_preimage(
            inner,
            &inner_dt,
            target_dt,
            lit_expr,
            spark_tz,
            spark_cast.is_try(),
        )?;
        let PreimageResult::Range { expr, interval } = preimage else {
            return Ok(None);
        };
        let (lo, hi) = interval.into_bounds();
        if is_single_tick_interval(&lo, &hi) {
            Ok(Some(expr.eq(lit(lo))))
        } else if matches!(inner, Expr::Column(_)) {
            Ok(Some(and(expr.clone().gt_eq(lit(lo)), expr.lt(lit(hi)))))
        } else {
            Ok(None)
        }
    };

    if let Some(rewritten) = try_pair(left, right, tz_cache)? {
        return Ok(Some(rewritten));
    }
    try_pair(right, left, tz_cache)
}

fn lower_casts_in_expr(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
    tz_cache: &mut Option<(Arc<str>, SparkTimeZone)>,
    ansi_mode: bool,
    mode: LowerMode,
) -> Result<Transformed<Expr>> {
    expr.transform_up(|node| match node {
        Expr::Cast(Cast { expr: inner, field }) => {
            let Ok((_, src_field)) = inner.to_field(schema) else {
                return Ok(Transformed::no(Expr::Cast(Cast::new_from_field(
                    inner, field,
                ))));
            };
            if !needs_spark_cast(&src_field, &field, false) {
                return Ok(Transformed::no(Expr::Cast(Cast::new_from_field(
                    inner, field,
                ))));
            }
            if mode == LowerMode::ClassBOnly && is_class_a_cast(&inner, &src_field, &field, false) {
                return Ok(Transformed::no(Expr::Cast(Cast::new_from_field(
                    inner, field,
                ))));
            }
            let tz = Arc::clone(&resolve_tz_pair(tz_cache, config)?.0);
            let target_field = Arc::new(field_with_type_metadata(
                "spark_cast",
                &field,
                field.is_nullable(),
            ));
            let udf = SparkCast::for_cast(
                &src_field,
                target_field,
                Some(inner.as_ref()),
                Some(tz),
                ansi_mode,
                false,
            );
            Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![*inner])))
        }
        Expr::TryCast(TryCast { expr: inner, field }) => {
            let Ok((_, src_field)) = inner.to_field(schema) else {
                return Ok(Transformed::no(Expr::TryCast(TryCast::new_from_field(
                    inner, field,
                ))));
            };
            if !needs_spark_cast(&src_field, &field, true) {
                return Ok(Transformed::no(Expr::TryCast(TryCast::new_from_field(
                    inner, field,
                ))));
            }
            let tz = Arc::clone(&resolve_tz_pair(tz_cache, config)?.0);
            let target_field = Arc::new(field_with_type_metadata("spark_cast", &field, true));
            let udf = SparkCast::for_cast(
                &src_field,
                target_field,
                Some(inner.as_ref()),
                Some(tz),
                ansi_mode,
                true,
            );
            Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![*inner])))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            if let Some(rewritten) =
                try_rewrite_preimage_eq(&left, &right, schema, config, tz_cache)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
                left,
                Operator::Eq,
                right,
            ))))
        }
        other => Ok(Transformed::no(other)),
    })
}

fn lower_casts_in_plan(
    plan: LogicalPlan,
    config: &ConfigOptions,
    mode: LowerMode,
) -> Result<Transformed<LogicalPlan>> {
    let mut tz_cache: Option<(Arc<str>, SparkTimeZone)> = None;
    let ansi_mode = session_ansi_mode(config);
    let mut schema_changed = false;

    plan.transform_up_with_subqueries(|node| {
        if let LogicalPlan::Extension(ref ext) = node
            && let Some(rlw) = ext.node.as_any().downcast_ref::<RowLevelWriteNode>()
        {
            let res = rlw.map_commit_predicates(|pred, pred_schema| {
                lower_casts_in_expr(pred, pred_schema, config, &mut tz_cache, ansi_mode, mode)
                    .data()
            })?;
            return if res.transformed {
                Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                    node: Arc::new(res.data),
                })))
            } else {
                Ok(Transformed::no(node))
            };
        }

        if let LogicalPlan::Union(mut union) = node {
            let mut widened = false;
            let mut updated_fields = Vec::with_capacity(union.schema.fields().len());
            for (col_idx, (qualifier, field)) in union.schema.iter().enumerate() {
                let mut col_nullable = field.is_nullable();
                if !col_nullable {
                    for branch in &union.inputs {
                        if let Some(bf) = branch.schema().fields().get(col_idx)
                            && bf.is_nullable()
                        {
                            col_nullable = true;
                            break;
                        }
                    }
                }
                if col_nullable != field.is_nullable() {
                    widened = true;
                    updated_fields.push((
                        qualifier.cloned(),
                        Arc::new(field.as_ref().clone().with_nullable(col_nullable)),
                    ));
                } else {
                    updated_fields.push((qualifier.cloned(), Arc::clone(field)));
                }
            }
            if widened {
                schema_changed = true;
                union.schema = Arc::new(DFSchema::new_with_metadata(
                    updated_fields,
                    union.schema.metadata().clone(),
                )?);
                return Ok(Transformed::yes(LogicalPlan::Union(union)));
            }
            return Ok(Transformed::no(LogicalPlan::Union(union)));
        }

        if let LogicalPlan::Values(mut values) = node {
            let empty_schema = DFSchema::empty();
            let mut changed = false;
            for row in &mut values.values {
                for cell in row {
                    let prev = std::mem::replace(cell, Expr::Literal(ScalarValue::Null, None));
                    let res = lower_casts_in_expr(
                        prev,
                        &empty_schema,
                        config,
                        &mut tz_cache,
                        ansi_mode,
                        mode,
                    )?;
                    changed |= res.transformed;
                    *cell = res.data;
                }
            }
            if !changed {
                return Ok(Transformed::no(LogicalPlan::Values(values)));
            }
            let mut updated_fields = Vec::with_capacity(values.schema.fields().len());
            let mut widened = false;
            for (col_idx, (qualifier, field)) in values.schema.iter().enumerate() {
                let mut col_nullable = field.is_nullable();
                if !col_nullable {
                    for row in &values.values {
                        if let Some(cell) = row.get(col_idx)
                            && cell.nullable(&empty_schema).unwrap_or(true)
                        {
                            col_nullable = true;
                            break;
                        }
                    }
                }
                let updated = if col_nullable != field.is_nullable() {
                    widened = true;
                    Arc::new(field.as_ref().clone().with_nullable(col_nullable))
                } else {
                    Arc::clone(field)
                };
                updated_fields.push((qualifier.cloned(), updated));
            }
            if widened {
                schema_changed = true;
            }
            values.schema = Arc::new(DFSchema::new_with_metadata(
                updated_fields,
                values.schema.metadata().clone(),
            )?);
            return Ok(Transformed::yes(LogicalPlan::Values(values)));
        }

        let old_schema = Arc::clone(node.schema());
        let schema = plan_expr_schema(&node)?;
        let names = NamePreserver::new(&node);
        let mut lower_expr = |expr: Expr| -> Result<Transformed<Expr>> {
            let saved = names.save(&expr);
            lower_casts_in_expr(expr, &schema, config, &mut tz_cache, ansi_mode, mode)
                .map(|res| res.update_data(|e| saved.restore(e)))
        };
        let transformed = node.map_expressions(|expr| {
            if matches!(expr, Expr::GroupingSet(_)) {
                expr.map_children(&mut lower_expr)
            } else {
                lower_expr(expr)
            }
        })?;
        if transformed.transformed {
            let recomputed = transformed.map_data(LogicalPlan::recompute_schema)?;
            if recomputed.data.schema() != &old_schema {
                schema_changed = true;
            }
            Ok(recomputed)
        } else {
            let needs_schema_sync = match &transformed.data {
                LogicalPlan::SubqueryAlias(subquery_alias) => {
                    subquery_alias.schema.inner() != subquery_alias.input.schema().inner()
                }
                LogicalPlan::Projection(_)
                | LogicalPlan::Aggregate(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::AsOfJoin(_)
                | LogicalPlan::Distinct(Distinct::On(_))
                | LogicalPlan::RecursiveQuery(_) => schema_changed,
                _ => false,
            };
            if needs_schema_sync {
                let recomputed = transformed.data.recompute_schema()?;
                let changed = recomputed.schema() != &old_schema;
                if changed {
                    schema_changed = true;
                }
                Ok(Transformed::new_transformed(recomputed, changed))
            } else {
                Ok(transformed)
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Shared fallibility predicate for `EliminateCrossJoin` and `PushDownFilter`
// ---------------------------------------------------------------------------

/// Returns `true` when evaluating `expr` can raise a runtime error (for example a fallible
/// `SparkCast`, a native fallible `Expr::Cast` such as `Utf8 -> Int` or narrowing/decimal/binary
/// cast, a `Map` key cast even inside `TryCast`, division/modulo, or a fallible Spark UDF).
///
/// When `schema` is provided, exact input types are inspected so provably total Arrow widenings
/// (such as `Int32 -> Int64` emitted by `TypeCoercion`) and infallible `SparkCast`s are not
/// over-conservatively blocked.
pub(crate) fn expr_can_fail(expr: &Expr, schema: Option<&DFSchema>) -> bool {
    expr.exists(|node| {
        let can_fail = match node {
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                if let Some(spark_cast) = func.inner().downcast_ref::<SparkCast>() {
                    if let (Some(schema), [arg]) = (schema, args.as_slice())
                        && let Ok(arg_dt) = arg.get_type(schema)
                    {
                        spark_cast.can_fail(&arg_dt)
                    } else {
                        data_type_contains_map(spark_cast.target_field().data_type())
                            || (!spark_cast.is_try()
                                && !spark_cast.target_field().data_type().is_string())
                    }
                } else {
                    is_fallible_udf_name(func.name())
                }
            }
            Expr::Cast(cast) => {
                if data_type_contains_map(cast.field.data_type()) {
                    true
                } else if let Some(schema) = schema
                    && let Ok(src_dt) = cast.expr.get_type(schema)
                {
                    !is_infallible_arrow_cast(&src_dt, cast.field.data_type())
                } else {
                    true
                }
            }
            Expr::TryCast(try_cast) => data_type_contains_map(try_cast.field.data_type()),
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Divide | Operator::Modulo,
                right,
                ..
            }) => !matches!(right.as_ref(), Expr::Literal(sv, _) if is_safe_divisor_scalar(sv)),
            _ => false,
        };
        Ok(can_fail)
    })
    .unwrap_or(true)
}

// ---------------------------------------------------------------------------
// Strict left-to-right short-circuit lowering for fallible `AND` / `OR`
// ---------------------------------------------------------------------------

/// Lowers `AND` / `OR` expressions whose right-hand side can fail into strictly
/// short-circuiting `CASE` expressions.
///
/// Upstream DataFusion's `BinaryExpr::evaluate_conjunction` / `evaluate_disjunction`
/// only pre-filters rows before evaluating the RHS when the undecided fraction is at
/// most `PRE_SELECTION_THRESHOLD` (20%), so batches with >20% surviving rows evaluate
/// the RHS eagerly on all rows and can trigger spurious ANSI errors (e.g. `x = 1 AND
/// CAST(s AS INT) = 2` on rows where `x != 1`). DataFusion's `CaseExpr` always filters
/// rows strictly per branch, matching Spark's `And.eval` / `Or.eval` and
/// `FilterExec::splitConjunctivePredicates` semantics.
#[derive(Debug, Default)]
pub struct LowerShortCircuitPredicates;

impl OptimizerRule for LowerShortCircuitPredicates {
    fn name(&self) -> &str {
        "lower_short_circuit_predicates"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        lower_short_circuit_predicates_in_plan(plan)
    }
}

fn expr_has_fallible_bool_rhs(expr: &Expr, schema: Option<&DFSchema>) -> bool {
    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::And | Operator::Or,
                right,
                ..
            }) if expr_can_fail(right, schema)
        ))
    })
    .unwrap_or(false)
}

fn collect_bool_chain(expr: Expr, target_op: Operator, out: &mut Vec<Expr>) {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if op == target_op => {
            collect_bool_chain(*left, target_op, out);
            collect_bool_chain(*right, target_op, out);
        }
        other => out.push(other),
    }
}

fn wrap_short_circuit_and(left: Expr, right: Expr, schema: &DFSchema) -> Expr {
    if !left.nullable(schema).unwrap_or(true) {
        Expr::Case(Case::new(
            None,
            vec![(Box::new(left), Box::new(right))],
            Some(Box::new(lit(false))),
        ))
    } else {
        // Exact 3-valued Kleene AND matching Spark `And.eval`:
        //   false AND _ => false (without evaluating rhs)
        //   true  AND r => r
        //   null  AND r => if r == false { false } else { null }
        // `CASE left` evaluates `left` once (safe even if volatile) and `right` at most once.
        let null_branch = Expr::Case(Case::new(
            Some(Box::new(right.clone())),
            vec![(Box::new(lit(false)), Box::new(lit(false)))],
            None,
        ));
        Expr::Case(Case::new(
            Some(Box::new(left)),
            vec![
                (Box::new(lit(false)), Box::new(lit(false))),
                (Box::new(lit(true)), Box::new(right)),
            ],
            Some(Box::new(null_branch)),
        ))
    }
}

fn wrap_short_circuit_or(left: Expr, right: Expr, schema: &DFSchema) -> Expr {
    if !left.nullable(schema).unwrap_or(true) {
        Expr::Case(Case::new(
            None,
            vec![(Box::new(left), Box::new(lit(true)))],
            Some(Box::new(right)),
        ))
    } else {
        // Exact 3-valued Kleene OR matching Spark `Or.eval`:
        //   true  OR _ => true (without evaluating rhs)
        //   false OR r => r
        //   null  OR r => if r == true { true } else { null }
        // `CASE left` evaluates `left` once (safe even if volatile) and `right` at most once.
        let null_branch = Expr::Case(Case::new(
            Some(Box::new(right.clone())),
            vec![(Box::new(lit(true)), Box::new(lit(true)))],
            None,
        ));
        Expr::Case(Case::new(
            Some(Box::new(left)),
            vec![
                (Box::new(lit(true)), Box::new(lit(true))),
                (Box::new(lit(false)), Box::new(right)),
            ],
            Some(Box::new(null_branch)),
        ))
    }
}

fn rewrite_short_circuit_expr(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if !expr_has_fallible_bool_rhs(&expr, Some(schema)) {
        return Ok(Transformed::no(expr));
    }
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::And | Operator::Or),
            right,
        }) => {
            let mut items = Vec::new();
            collect_bool_chain(*left, op, &mut items);
            collect_bool_chain(*right, op, &mut items);

            let mut any_changed = false;
            let mut rewritten = Vec::with_capacity(items.len());
            for item in items {
                let res = rewrite_short_circuit_expr(item, schema)?;
                any_changed |= res.transformed;
                rewritten.push(res.data);
            }

            let needs_short_circuit = rewritten.len() > 1
                && rewritten
                    .iter()
                    .skip(1)
                    .any(|e| expr_can_fail(e, Some(schema)))
                && rewritten
                    .iter()
                    .all(|e| e.get_type(schema).ok() == Some(DataType::Boolean));

            if !needs_short_circuit {
                let Some(rebuilt) = rewritten.into_iter().reduce(|acc, next| {
                    Expr::BinaryExpr(BinaryExpr::new(Box::new(acc), op, Box::new(next)))
                }) else {
                    return internal_err!("empty boolean chain");
                };
                return Ok(Transformed::new_transformed(rebuilt, any_changed));
            }

            let mut iter = rewritten.into_iter();
            let Some(mut acc) = iter.next() else {
                return internal_err!("empty boolean chain");
            };
            for next in iter {
                if expr_can_fail(&next, Some(schema)) {
                    acc = match op {
                        Operator::And => wrap_short_circuit_and(acc, next, schema),
                        Operator::Or => wrap_short_circuit_or(acc, next, schema),
                        _ => Expr::BinaryExpr(BinaryExpr::new(Box::new(acc), op, Box::new(next))),
                    };
                } else {
                    acc = Expr::BinaryExpr(BinaryExpr::new(Box::new(acc), op, Box::new(next)));
                }
            }
            Ok(Transformed::yes(acc))
        }
        other => other.map_children(|child| rewrite_short_circuit_expr(child, schema)),
    }
}

/// Rewrites a top-level filter predicate (`LogicalPlan::Filter`, `Join.filter`, or row-level
/// commit predicate) where both `false` and `NULL` drop the row, matching Spark
/// `FilterExec::splitConjunctivePredicates`.
fn lower_short_circuit_filter_expr(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if !expr_has_fallible_bool_rhs(&expr, Some(schema)) {
        return Ok(Transformed::no(expr));
    }
    let conjuncts = split_conjunction_owned(expr);
    let mut any_changed = false;
    let mut rewritten = Vec::with_capacity(conjuncts.len());
    for conjunct in conjuncts {
        let res = rewrite_short_circuit_expr(conjunct, schema)?;
        any_changed |= res.transformed;
        rewritten.push(res.data);
    }

    let needs_barrier = rewritten.len() > 1
        && rewritten
            .iter()
            .skip(1)
            .any(|e| expr_can_fail(e, Some(schema)))
        && rewritten
            .iter()
            .all(|e| e.get_type(schema).ok() == Some(DataType::Boolean));

    if !needs_barrier {
        let Some(rebuilt) = rewritten.into_iter().reduce(and) else {
            return internal_err!("empty filter conjunction");
        };
        return Ok(Transformed::new_transformed(rebuilt, any_changed));
    }

    // Group into segments starting at index 0 and right before every fallible conjunct at i >= 1.
    // Within each segment, every conjunct after the first is provably infallible so `AND` cannot
    // fail eagerly; between segments, `CASE WHEN prefix THEN tail ELSE false END` skips `tail`
    // whenever `prefix` is false or NULL.
    let mut segments: Vec<Expr> = Vec::new();
    for (idx, conjunct) in rewritten.into_iter().enumerate() {
        if idx == 0 || expr_can_fail(&conjunct, Some(schema)) {
            segments.push(conjunct);
        } else if let Some(last) = segments.last_mut() {
            let prev = std::mem::replace(last, lit(true));
            *last = and(prev, conjunct);
        } else {
            segments.push(conjunct);
        }
    }

    let Some(mut acc) = segments.pop() else {
        return internal_err!("empty filter segments");
    };
    while let Some(prefix) = segments.pop() {
        acc = Expr::Case(Case::new(
            None,
            vec![(Box::new(prefix), Box::new(acc))],
            Some(Box::new(lit(false))),
        ));
    }
    Ok(Transformed::yes(acc))
}

fn lower_short_circuit_predicates_in_plan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    plan.transform_up_with_subqueries(|node| {
        if matches!(node, LogicalPlan::TableScan(_)) {
            return Ok(Transformed::no(node));
        }
        if let LogicalPlan::Extension(ref ext) = node
            && let Some(rlw) = ext.node.as_any().downcast_ref::<RowLevelWriteNode>()
        {
            let res = rlw.map_commit_predicates(|pred, pred_schema| {
                lower_short_circuit_filter_expr(pred, pred_schema).data()
            })?;
            return if res.transformed {
                Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                    node: Arc::new(res.data),
                })))
            } else {
                Ok(Transformed::no(node))
            };
        }
        if let LogicalPlan::Filter(mut filter) = node {
            let schema = Arc::clone(filter.input.schema());
            let res = lower_short_circuit_filter_expr(filter.predicate, schema.as_ref())?;
            filter.predicate = res.data;
            return Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                res.transformed,
            ));
        }
        if let LogicalPlan::Join(mut join) = node {
            let mut changed = false;
            if let Some(pred) = join.filter.take() {
                let res = lower_short_circuit_filter_expr(pred, join.schema.as_ref())?;
                changed |= res.transformed;
                join.filter = Some(res.data);
            }
            let left_schema = Arc::clone(join.left.schema());
            let right_schema = Arc::clone(join.right.schema());
            for (left_key, right_key) in &mut join.on {
                if expr_has_fallible_bool_rhs(left_key, Some(left_schema.as_ref())) {
                    let prev = std::mem::replace(left_key, lit(false));
                    let res = rewrite_short_circuit_expr(prev, left_schema.as_ref())?;
                    changed |= res.transformed;
                    *left_key = res.data;
                }
                if expr_has_fallible_bool_rhs(right_key, Some(right_schema.as_ref())) {
                    let prev = std::mem::replace(right_key, lit(false));
                    let res = rewrite_short_circuit_expr(prev, right_schema.as_ref())?;
                    changed |= res.transformed;
                    *right_key = res.data;
                }
            }
            return Ok(Transformed::new_transformed(
                LogicalPlan::Join(join),
                changed,
            ));
        }

        let mut candidate = false;
        node.apply_expressions(|expr| {
            if expr_has_fallible_bool_rhs(expr, None) {
                candidate = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        if !candidate {
            return Ok(Transformed::no(node));
        }

        let schema = plan_expr_schema(&node)?;
        let names = NamePreserver::new(&node);
        let mut rewrite = |expr: Expr| -> Result<Transformed<Expr>> {
            let saved = names.save(&expr);
            rewrite_short_circuit_expr(expr, &schema)
                .map(|res| res.update_data(|e| saved.restore(e)))
        };
        let transformed = node.map_expressions(|expr| {
            if matches!(expr, Expr::GroupingSet(_)) {
                expr.map_children(&mut rewrite)
            } else {
                rewrite(expr)
            }
        })?;
        if transformed.transformed {
            transformed.map_data(LogicalPlan::recompute_schema)
        } else {
            Ok(transformed)
        }
    })
}
