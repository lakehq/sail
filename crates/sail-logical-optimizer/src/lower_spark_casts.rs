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
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, Cast, ScalarFunction, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::Extension;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, and, lit};
use sail_common::datetime::timezone::SparkTimeZone;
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
                    Arc::new(field.as_ref().clone().with_nullable(col_nullable))
                } else {
                    Arc::clone(field)
                };
                updated_fields.push((qualifier.cloned(), updated));
            }
            values.schema = Arc::new(DFSchema::new_with_metadata(
                updated_fields,
                values.schema.metadata().clone(),
            )?);
            return Ok(Transformed::yes(LogicalPlan::Values(values)));
        }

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
            transformed.map_data(LogicalPlan::recompute_schema)
        } else {
            Ok(transformed)
        }
    })
}

// ---------------------------------------------------------------------------
// Shared fallibility predicate for `EliminateCrossJoin` and `PushDownFilter`
// ---------------------------------------------------------------------------

fn data_type_contains_map(dt: &DataType) -> bool {
    match dt {
        DataType::Map(_, _) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::RunEndEncoded(_, f) => data_type_contains_map(f.data_type()),
        DataType::Dictionary(_, v) => data_type_contains_map(v),
        DataType::Struct(fields) => fields.iter().any(|f| data_type_contains_map(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_contains_map(f.data_type())),
        _ => false,
    }
}

fn is_infallible_arrow_cast(src: &DataType, dst: &DataType) -> bool {
    if src == dst {
        return true;
    }
    let digits = |dt: &DataType| match dt {
        DataType::Int8 => Some(3_i16),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    };
    let width = |p: u8, s: i8| i16::from(p) - i16::from(s);
    match (src, dst) {
        (DataType::Null, _) => true,
        (
            DataType::Int8,
            DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64,
        )
        | (
            DataType::Int16,
            DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64,
        )
        | (DataType::Int32, DataType::Int64 | DataType::Float32 | DataType::Float64)
        | (DataType::Int64, DataType::Float32 | DataType::Float64)
        | (
            DataType::UInt8,
            DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64,
        )
        | (
            DataType::UInt16,
            DataType::UInt32
            | DataType::UInt64
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64,
        )
        | (
            DataType::UInt32,
            DataType::UInt64 | DataType::Int64 | DataType::Float32 | DataType::Float64,
        )
        | (DataType::UInt64, DataType::Float32 | DataType::Float64)
        | (DataType::Float16, DataType::Float32 | DataType::Float64)
        | (DataType::Float32, DataType::Float64)
        | (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View)
        | (DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8View | DataType::LargeUtf8)
        | (DataType::Binary, DataType::LargeBinary | DataType::BinaryView)
        | (
            DataType::LargeBinary | DataType::BinaryView,
            DataType::BinaryView | DataType::LargeBinary,
        ) => true,
        (
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        (
            DataType::Decimal32(p1, s1)
            | DataType::Decimal64(p1, s1)
            | DataType::Decimal128(p1, s1)
            | DataType::Decimal256(p1, s1),
            DataType::Decimal32(p2, s2)
            | DataType::Decimal64(p2, s2)
            | DataType::Decimal128(p2, s2)
            | DataType::Decimal256(p2, s2),
        ) => s2 >= s1 && width(*p2, *s2) >= width(*p1, *s1),
        (
            _,
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s),
        ) => digits(src).is_some_and(|needed| *s >= 0 && width(*p, *s) >= needed),
        _ => false,
    }
}

fn is_fallible_udf_name(name: &str) -> bool {
    matches!(
        name,
        "raise_error"
            | "assert_true"
            | "convert_tz"
            | "spark_date"
            | "to_date"
            | "to_timestamp"
            | "to_timestamp_ltz"
            | "to_timestamp_ntz"
            | "to_time"
            | "spark_timestamp_add_interval"
            | "spark_time_add_interval"
            | "spark_date_add_interval"
            | "make_timestamp"
            | "make_timestamp_ltz"
            | "make_timestamp_ntz"
            | "make_date"
            | "make_time"
            | "date_trunc"
            | "from_json"
            | "from_csv"
            | "from_xml"
            | "variant_get"
            | "spark_float_to_decimal"
            | "spark_cast_string_to_int32"
            | "spark_uuid_cast"
            | "element_at"
            | "spark_element_at"
            | "spark_divide"
    )
}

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
                ..
            }) => true,
            _ => false,
        };
        Ok(can_fail)
    })
    .unwrap_or(true)
}
