// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, internal_datafusion_err, internal_err};
use datafusion_expr::expr::{BinaryExpr, Cast, GroupingSet, ScalarFunction, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::{enumerate_grouping_sets, merge_schema};
use datafusion_expr::{Expr, ExprSchemable, JoinType, LogicalPlan, Operator};
use sail_common::datetime::calendar::unit_rank;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::OPTIMIZER_CORRELATION_KEY_PREFIX;
use sail_common_datafusion::array::transform::match_reordered_struct_fields;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::field_time_precision;
use sail_common_datafusion::uuid::is_uuid_field;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_function::scalar::datetime::lower_cast::cast_udf_info;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::ContainerTemporalCast;

use crate::scalar_subquery_keys::is_encoded_unpack_try_cast;
use crate::simplify_expressions::plan_expr_schema;
use crate::type_coercion::sync_explicit_cast_field;

const RESTORE_CAST_TAG_KEY: &str = "__sail_decorrelate_cast_tag";

#[derive(Clone, Copy, Debug)]
enum DecorrelateKind {
    Predicate,
    Scalar,
    Lateral,
}

/// Wraps a native DataFusion decorrelation rule so correlated equalities over Sail's cast
/// rewrites (lossless encoded-column `TryCast` unpacks from `widen_encoded_cast_nullability` and
/// 1-argument non-try Sail cast UDFs from `lower_cast`) are temporarily presented as tagged
/// `Expr::Cast(Column, ...)` for `PullUpCorrelatedExpr`, then atomically restored to the exact
/// original cast chain on the re-qualified join column immediately after decorrelation.
///
/// For `EXISTS` predicate subqueries with ungrouped aggregates, also temporarily strips identity
/// pushdown-shield casts (`CAST(__sail_correlation_key_N AS T)` where the column already has
/// type `T`) so DataFusion's `DecorrelatePredicateSubquery` preserves empty-input count-bug
/// compensation (`keys_are_bare == true`), then immediately restores those shields on the
/// resulting `Join` (or any surviving correlated `Filter`) before `PushDownFilter` runs.
///
/// Keeping the wrapped rule's exact `name()` preserves optimizer rule names and snapshot plans,
/// and returning the unmodified input plan whenever decorrelation makes no progress prevents
/// oscillation and leaked placeholders.
#[derive(Debug)]
pub(crate) struct DecorrelateWithCastRestore {
    inner: Arc<dyn OptimizerRule + Send + Sync>,
    kind: DecorrelateKind,
}

impl DecorrelateWithCastRestore {
    pub(crate) fn predicate(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        Self {
            inner,
            kind: DecorrelateKind::Predicate,
        }
    }

    pub(crate) fn scalar(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        Self {
            inner,
            kind: DecorrelateKind::Scalar,
        }
    }

    pub(crate) fn lateral(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        Self {
            inner,
            kind: DecorrelateKind::Lateral,
        }
    }
}

impl OptimizerRule for DecorrelateWithCastRestore {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.inner.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !has_restorable_subquery(&plan, self.kind)? {
            return self.inner.rewrite(plan, config);
        }
        let original = plan.clone();
        let mut saved = Vec::new();
        let mut shielded_keys = HashMap::new();
        let prepared = prepare_plan(plan, self.kind, &mut saved, &mut shielded_keys)?;
        if saved.is_empty() && shielded_keys.is_empty() {
            return self.inner.rewrite(original, config);
        }
        let result = self.inner.rewrite(prepared, config)?;
        if !result.transformed {
            return Ok(Transformed::no(original));
        }
        let restored = restore_plan(result.data, &saved, &shielded_keys)?;
        if restored == original {
            return Ok(Transformed::no(original));
        }
        Ok(Transformed::new(restored, true, result.tnr))
    }
}

fn canonical_column(col: &Column, schema: &DFSchema) -> Option<Column> {
    schema
        .qualified_field_from_column(col)
        .ok()
        .map(|(qualifier, field)| Column::from((qualifier, field)))
}

fn aggregate_bare_group_columns(group_expr: &[Expr], input_schema: &DFSchema) -> HashSet<Column> {
    let has_grouping_set = group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_)));
    if !has_grouping_set {
        return group_expr
            .iter()
            .filter_map(|e| match e {
                Expr::Column(col) => canonical_column(col, input_schema),
                _ => None,
            })
            .collect();
    }
    let Ok(expanded) = enumerate_grouping_sets(group_expr.to_vec()) else {
        return HashSet::new();
    };
    let [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] = expanded.as_slice() else {
        return HashSet::new();
    };
    let mut common: Option<HashSet<Column>> = None;
    for set in sets {
        let cols: HashSet<Column> = set
            .iter()
            .filter_map(|e| match e {
                Expr::Column(col) => canonical_column(col, input_schema),
                _ => None,
            })
            .collect();
        common = Some(match common {
            Some(prev) => prev.intersection(&cols).cloned().collect(),
            None => cols,
        });
    }
    common.unwrap_or_default()
}

fn child_enclosing_group_cols(
    plan: &LogicalPlan,
    child: &LogicalPlan,
    enclosing: Option<&HashSet<Column>>,
) -> Option<HashSet<Column>> {
    match plan {
        LogicalPlan::Aggregate(agg) if !agg.aggr_expr.is_empty() => {
            let bare = aggregate_bare_group_columns(&agg.group_expr, child.schema());
            Some(match enclosing {
                Some(outer) => bare
                    .into_iter()
                    .filter(|col| {
                        canonical_column(col, plan.schema())
                            .is_some_and(|out_col| outer.contains(&out_col))
                    })
                    .collect(),
                None => bare,
            })
        }
        _ => {
            let outer = enclosing?;
            if outer.is_empty() {
                return Some(HashSet::new());
            }
            let mapped = match plan {
                LogicalPlan::SubqueryAlias(alias) => outer
                    .iter()
                    .filter_map(|col| {
                        let idx = alias.schema.index_of_column(col).ok()?;
                        let (q, f) = child.schema().iter().nth(idx)?;
                        Some(Column::from((q, f)))
                    })
                    .collect(),
                LogicalPlan::Projection(proj) => outer
                    .iter()
                    .filter_map(|col| {
                        let idx = proj.schema.index_of_column(col).ok()?;
                        let mut expr = proj.expr.get(idx)?;
                        while let Expr::Alias(alias) = expr {
                            expr = &alias.expr;
                        }
                        match expr {
                            Expr::Column(inner) => canonical_column(inner, child.schema()),
                            _ => None,
                        }
                    })
                    .collect(),
                LogicalPlan::Filter(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Repartition(_)
                | LogicalPlan::Distinct(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::Unnest(_)
                | LogicalPlan::Join(_) => outer
                    .iter()
                    .filter_map(|col| canonical_column(col, child.schema()))
                    .collect(),
                _ => HashSet::new(),
            };
            Some(mapped)
        }
    }
}

fn is_column_grouped(col: &Column, schema: &DFSchema, grouped_columns: &HashSet<Column>) -> bool {
    !grouped_columns.is_empty()
        && canonical_column(col, schema).is_some_and(|c| grouped_columns.contains(&c))
}

fn signed_int_digits(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    }
}

fn unsigned_int_digits(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::UInt8 => Some(3),
        DataType::UInt16 => Some(5),
        DataType::UInt32 => Some(10),
        DataType::UInt64 => Some(20),
        _ => None,
    }
}

/// Scalar casts that are BOTH strictly 1-to-1 injective AND guaranteed infallible (no overflow,
/// offset narrowing, precision loss, or rounding). `Timestamp`/`Time` unit upscaling is excluded
/// here because upscaling can overflow `i64` ticks.
pub(crate) fn is_exact_widening_scalar_cast(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        _ if from == to => true,
        (DataType::Null, _) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        ) => signed_int_digits(from) < signed_int_digits(to),
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
        ) => unsigned_int_digits(from) < unsigned_int_digits(to),
        (DataType::UInt8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::UInt16, DataType::Int32 | DataType::Int64)
        | (DataType::UInt32, DataType::Int64)
        | (DataType::Date32, DataType::Date64)
        | (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View)
        | (DataType::Binary, DataType::LargeBinary | DataType::BinaryView) => true,
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            u1 == u2 && tz1.is_some() == tz2.is_some()
        }
        (
            DataType::Time32(u1) | DataType::Time64(u1),
            DataType::Time32(u2) | DataType::Time64(u2),
        ) => u1 == u2,
        (
            DataType::Decimal32(p1, s1)
            | DataType::Decimal64(p1, s1)
            | DataType::Decimal128(p1, s1)
            | DataType::Decimal256(p1, s1),
            DataType::Decimal32(p2, s2)
            | DataType::Decimal64(p2, s2)
            | DataType::Decimal128(p2, s2)
            | DataType::Decimal256(p2, s2),
        ) => i16::from(*p2) - i16::from(*s2) >= i16::from(*p1) - i16::from(*s1) && s2 >= s1,
        (
            _,
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s),
        ) => {
            let needed = signed_int_digits(from).or_else(|| unsigned_int_digits(from));
            needed.is_some_and(|n| *s >= 0 && i16::from(*p) - i16::from(*s) >= i16::from(n))
        }
        _ => false,
    }
}

/// Strictly 1-to-1 scalar casts where grouping by the uncast input column produces the exact
/// same equivalence classes as grouping by the cast result (no rounding, downscaling, DST
/// fall-back collisions, signed-zero/NaN splitting, or string parsing collisions).
pub(crate) fn is_injective_scalar_cast(from: &DataType, to: &DataType) -> bool {
    if is_exact_widening_scalar_cast(from, to) {
        return true;
    }
    match (from, to) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            tz1.is_some() == tz2.is_some() && unit_rank(*u1) <= unit_rank(*u2)
        }
        (
            DataType::Time32(u1) | DataType::Time64(u1),
            DataType::Time32(u2) | DataType::Time64(u2),
        ) => unit_rank(*u1) <= unit_rank(*u2),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        )
        | (
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
        ) => true,
        _ => false,
    }
}

/// Returns `true` when `func` is a strict non-try `Date32 -> Timestamp` cast UDF that is
/// guaranteed 1-to-1 injective (`TIMESTAMP_NTZ`, or `TIMESTAMP_LTZ` with a constant fixed-offset
/// timezone; full-day-skip IANA timezones such as `Pacific/Apia` can map two distinct dates to
/// the same UTC instant).
fn is_injective_date32_timestamp_udf(
    func: &ScalarFunction,
    col: &Column,
    schema: &DFSchema,
) -> bool {
    let Some(ts) = func.func.inner().downcast_ref::<Timestamp>() else {
        return false;
    };
    if ts.is_try() || ts.null_on_overflow() {
        return false;
    }
    if ts.is_ltz()
        && !ts
            .timezone()
            .and_then(|tz| SparkTimeZone::parse(tz).ok())
            .is_some_and(|tz| tz.fixed_offset_secs().is_some())
    {
        return false;
    }
    schema
        .qualified_field_from_column(col)
        .is_ok_and(|(_, field)| {
            matches!(
                unwrap_dictionary_and_ree(field.data_type()),
                DataType::Date32
            )
        })
}

fn unwrap_encoding_for_injective(field: &Field) -> (&DataType, Option<u8>) {
    let mut precision = field_time_precision(field);
    let mut dt = field.data_type();
    loop {
        match dt {
            DataType::Dictionary(_, v) => dt = v.as_ref(),
            DataType::RunEndEncoded(_, v) => {
                if precision.is_none() {
                    precision = field_time_precision(v);
                }
                dt = v.data_type();
            }
            _ => return (dt, precision),
        }
    }
}

fn effective_time_precision(dt: &DataType, meta_precision: Option<u8>) -> Option<u8> {
    match dt {
        DataType::Time32(TimeUnit::Second) => Some(meta_precision.unwrap_or(0)),
        DataType::Time32(TimeUnit::Millisecond) => Some(meta_precision.unwrap_or(3)),
        DataType::Time64(TimeUnit::Microsecond) => Some(meta_precision.unwrap_or(6)),
        DataType::Time64(TimeUnit::Nanosecond) => Some(meta_precision.unwrap_or(9)),
        _ => None,
    }
}

fn is_injective_container_field_cast(
    src_field: &Field,
    tgt_field: &Field,
    fixed_offset_tz: bool,
) -> bool {
    if is_variant_storage_field(src_field)
        || is_variant_storage_field(tgt_field)
        || is_uuid_field(tgt_field)
    {
        return false;
    }
    let (src_dt, src_time_prec) = unwrap_encoding_for_injective(src_field);
    let (tgt_dt, tgt_time_prec) = unwrap_encoding_for_injective(tgt_field);
    if is_marked_variant_storage_type(src_dt) || is_marked_variant_storage_type(tgt_dt) {
        return false;
    }
    match (src_dt, tgt_dt) {
        (DataType::Null, _) => true,
        (DataType::List(sf), DataType::List(tf))
        | (DataType::LargeList(sf), DataType::LargeList(tf))
        | (DataType::ListView(sf), DataType::ListView(tf))
        | (DataType::LargeListView(sf), DataType::LargeListView(tf)) => {
            is_injective_container_field_cast(sf, tf, fixed_offset_tz)
        }
        (DataType::FixedSizeList(sf, sn), DataType::FixedSizeList(tf, tn)) => {
            sn == tn && is_injective_container_field_cast(sf, tf, fixed_offset_tz)
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            match match_reordered_struct_fields(sf, tf) {
                Some(reorder) => tf.iter().enumerate().all(|(tgt_i, t)| {
                    reorder
                        .get(tgt_i)
                        .and_then(|&src_i| sf.get(src_i))
                        .is_some_and(|s| is_injective_container_field_cast(s, t, fixed_offset_tz))
                }),
                None => sf
                    .iter()
                    .zip(tf.iter())
                    .all(|(s, t)| is_injective_container_field_cast(s, t, fixed_offset_tz)),
            }
        }
        (DataType::Map(se, s_sorted), DataType::Map(te, t_sorted)) if s_sorted == t_sorted => {
            match (se.data_type(), te.data_type()) {
                // Map entries are always positional (key at 0, value at 1), never matched by name.
                (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == 2 && tf.len() == 2 => {
                    sf.iter()
                        .zip(tf.iter())
                        .all(|(s, t)| is_injective_container_field_cast(s, t, fixed_offset_tz))
                }
                _ => false,
            }
        }
        _ if src_dt.is_nested() || tgt_dt.is_nested() => false,
        (DataType::Time32(_) | DataType::Time64(_), DataType::Time32(_) | DataType::Time64(_)) => {
            let Some(sp) = effective_time_precision(src_dt, src_time_prec) else {
                return false;
            };
            let Some(tp) = effective_time_precision(tgt_dt, tgt_time_prec) else {
                return false;
            };
            sp <= tp && is_injective_scalar_cast(src_dt, tgt_dt)
        }
        (DataType::Date32, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => true,
        (DataType::Date32, DataType::Timestamp(_, tz)) => tz.is_none() || fixed_offset_tz,
        _ => is_injective_scalar_cast(src_dt, tgt_dt),
    }
}

/// Returns `true` when `func` is a non-try `ContainerTemporalCast` whose container structure
/// matches 1-to-1 and every leaf cast is strictly 1-to-1 injective.
fn is_injective_container_temporal_cast_udf(
    func: &ScalarFunction,
    col: &Column,
    schema: &DFSchema,
) -> bool {
    let Some(ctc) = func.func.inner().downcast_ref::<ContainerTemporalCast>() else {
        return false;
    };
    if ctc.is_try() {
        return false;
    }
    let fixed_offset_tz = ctc
        .timezone()
        .and_then(|tz| SparkTimeZone::parse(tz).ok())
        .is_some_and(|tz| tz.fixed_offset_secs().is_some());
    schema
        .qualified_field_from_column(col)
        .is_ok_and(|(_, src_field)| {
            is_injective_container_field_cast(src_field, ctc.target(), fixed_offset_tz)
        })
}

/// Returns `true` when `DecorrelateWithCastRestore` can safely prepare and restore `expr` below
/// an ungrouped aggregate (without relying on any enclosing `GROUP BY` columns).
pub(crate) fn is_injective_restorable_cast(expr: &Expr, schema: &DFSchema) -> bool {
    let empty = HashSet::new();
    restorable_cast_column(expr, schema, &empty).is_some()
}

/// Returns the single inner [`Column`] if `expr` is a single-stage Sail cast rewrite that is safe
/// for `PullUpCorrelatedExpr` to pull above enclosing non-distinct `Aggregate`s:
/// - Lossless non-`Union` encoded-column unpack (`TRY_CAST(col AS unwrapped)`),
/// - `CAST(TRY_CAST(col AS unwrapped) AS target)` when `unwrapped -> target` is strictly 1-to-1
///   injective OR every enclosing aggregate already groups by bare `col`,
/// - Single-arg non-try injective `Date32 -> Timestamp` (`TIMESTAMP_NTZ` or fixed-offset
///   `TIMESTAMP_LTZ` `Timestamp` UDF) or strictly 1-to-1 injective non-try
///   `ContainerTemporalCast` (e.g. `ARRAY<DATE> -> ARRAY<STRING>`) on `col` or an encoded unpack
///   of `col`,
/// - Any single-arg non-try Sail cast UDF (optionally wrapped in a precision-carrying `Cast`) when
///   every enclosing aggregate already groups by bare `col`.
///
/// Multi-stage cast chains and non-injective Sail cast UDFs (e.g. `ConvertTz` across DST
/// fall-back, `TimestampUnitDownscale`, `Date(ts)`) return `None` whenever any enclosing aggregate
/// does not already group by bare `col`, so `PullUpCorrelatedExpr` never splits groups by adding
/// raw `col` to `Aggregate::group_expr`.
fn restorable_cast_column<'a>(
    expr: &'a Expr,
    schema: &DFSchema,
    grouped_columns: &HashSet<Column>,
) -> Option<&'a Column> {
    if let Expr::TryCast(try_cast) = expr
        && is_encoded_unpack_try_cast(try_cast, schema)
        && let Expr::Column(col) = try_cast.expr.as_ref()
    {
        return Some(col);
    }
    if let Expr::Cast(cast) = expr
        && let Expr::TryCast(try_cast) = cast.expr.as_ref()
        && is_encoded_unpack_try_cast(try_cast, schema)
        && let Expr::Column(col) = try_cast.expr.as_ref()
    {
        let injective =
            is_injective_scalar_cast(try_cast.field.data_type(), cast.field.data_type());
        return (injective || is_column_grouped(col, schema, grouped_columns)).then_some(col);
    }
    let (outer_cast, inner_expr) = match expr {
        Expr::Cast(cast) => (true, cast.expr.as_ref()),
        other => (false, other),
    };
    if let Expr::ScalarFunction(func) = inner_expr
        && func.args.len() == 1
        && cast_udf_info(func.func.inner().as_ref()).is_some_and(|info| !info.is_try)
    {
        let col = match func.args.first()? {
            Expr::Column(col) => Some(col),
            Expr::TryCast(try_cast) if is_encoded_unpack_try_cast(try_cast, schema) => {
                match try_cast.expr.as_ref() {
                    Expr::Column(col) => Some(col),
                    _ => None,
                }
            }
            _ => None,
        }?;
        if !outer_cast
            && (is_injective_date32_timestamp_udf(func, col, schema)
                || is_injective_container_temporal_cast_udf(func, col, schema))
        {
            return Some(col);
        }
        if is_column_grouped(col, schema, grouped_columns) {
            return Some(col);
        }
    }
    None
}

fn is_outer_only(expr: &Expr) -> bool {
    expr.contains_outer() && !expr.any_column_refs()
}

fn has_restorable_conjunct(
    expr: &Expr,
    schema: &DFSchema,
    grouped_columns: &HashSet<Column>,
) -> bool {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            has_restorable_conjunct(left, schema, grouped_columns)
                || has_restorable_conjunct(right, schema, grouped_columns)
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            (is_outer_only(right)
                && restorable_cast_column(left, schema, grouped_columns).is_some())
                || (is_outer_only(left)
                    && restorable_cast_column(right, schema, grouped_columns).is_some())
        }
        _ => false,
    }
}

fn has_restorable_cast_below_aggregate(
    plan: &LogicalPlan,
    enclosing_group_cols: Option<&HashSet<Column>>,
) -> bool {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return false;
    }
    if let Some(grouped) = enclosing_group_cols
        && let LogicalPlan::Filter(filter) = plan
        && has_restorable_conjunct(&filter.predicate, filter.input.schema(), grouped)
    {
        return true;
    }
    plan.inputs().into_iter().any(|child| {
        let child_cols = child_enclosing_group_cols(plan, child, enclosing_group_cols);
        has_restorable_cast_below_aggregate(child, child_cols.as_ref())
    })
}

fn is_shielded_correlation_key_cast<'a>(
    expr: &'a Expr,
    schema: &DFSchema,
) -> Option<(&'a Column, &'a FieldRef)> {
    let Expr::Cast(cast) = expr else {
        return None;
    };
    if !cast.field.metadata().is_empty() {
        return None;
    }
    let Expr::Column(col) = cast.expr.as_ref() else {
        return None;
    };
    if !col.name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX) {
        return None;
    }
    let (_, col_field) = schema.qualified_field_from_column(col).ok()?;
    (col_field.data_type() == cast.field.data_type()).then_some((col, &cast.field))
}

fn has_shielded_exists_conjunct(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            has_shielded_exists_conjunct(left, schema)
                || has_shielded_exists_conjunct(right, schema)
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            (is_outer_only(right) && is_shielded_correlation_key_cast(left, schema).is_some())
                || (is_outer_only(left)
                    && is_shielded_correlation_key_cast(right, schema).is_some())
        }
        _ => false,
    }
}

fn subquery_expr_ref(expr: &Expr) -> Option<(&LogicalPlan, bool)> {
    match expr {
        Expr::Exists(exists) => Some((exists.subquery.subquery.as_ref(), true)),
        Expr::InSubquery(in_subquery) => Some((in_subquery.subquery.subquery.as_ref(), false)),
        Expr::ScalarSubquery(query) => Some((query.subquery.as_ref(), false)),
        Expr::SetComparison(set_cmp) => Some((set_cmp.subquery.subquery.as_ref(), false)),
        _ => None,
    }
}

fn subquery_expr_mut(expr: &mut Expr) -> Option<(&mut Arc<LogicalPlan>, bool)> {
    match expr {
        Expr::Exists(exists) => Some((&mut exists.subquery.subquery, true)),
        Expr::InSubquery(in_subquery) => Some((&mut in_subquery.subquery.subquery, false)),
        Expr::ScalarSubquery(query) => Some((&mut query.subquery, false)),
        Expr::SetComparison(set_cmp) => Some((&mut set_cmp.subquery.subquery, false)),
        _ => None,
    }
}

fn has_subquery_exprs(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        found = expr.exists(|e| Ok(subquery_expr_ref(e).is_some()))?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

fn has_shielded_exists_key_below_ungrouped_agg(
    plan: &LogicalPlan,
    below_ungrouped_agg: bool,
    allow_strip_here: bool,
) -> Result<bool> {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return Ok(false);
    }
    if allow_strip_here
        && below_ungrouped_agg
        && let LogicalPlan::Filter(filter) = plan
        && has_shielded_exists_conjunct(&filter.predicate, filter.input.schema())
    {
        return Ok(true);
    }
    // `DecorrelatePredicateSubquery` eagerly rewrites nested `EXISTS` subqueries via
    // `plan.map_subqueries(...)` (which visits `Exists`, `InSubquery`, `ScalarSubquery`, and
    // `SetComparison`), so check nested `Expr::Exists` recursively across all four forms.
    let mut nested = false;
    plan.apply_expressions(|expr| {
        nested = expr.exists(|e| match subquery_expr_ref(e) {
            Some((sq, is_exists)) => {
                has_shielded_exists_key_below_ungrouped_agg(sq, false, is_exists)
            }
            None => Ok(false),
        })?;
        Ok(if nested {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if nested {
        return Ok(true);
    }
    let next_below = below_ungrouped_agg
        || matches!(
            plan,
            LogicalPlan::Aggregate(agg) if agg.group_expr.is_empty() && !agg.aggr_expr.is_empty()
        );
    for child in plan.inputs() {
        if has_shielded_exists_key_below_ungrouped_agg(child, next_below, allow_strip_here)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn has_restorable_subquery(plan: &LogicalPlan, kind: DecorrelateKind) -> Result<bool> {
    match kind {
        DecorrelateKind::Predicate | DecorrelateKind::Scalar => {
            if matches!(kind, DecorrelateKind::Scalar)
                && !matches!(plan, LogicalPlan::Filter(_) | LogicalPlan::Projection(_))
            {
                return Ok(false);
            }
            let mut found = false;
            plan.apply_expressions(|expr| {
                found = expr.exists(|e| match kind {
                    DecorrelateKind::Scalar => Ok(matches!(
                        e,
                        Expr::ScalarSubquery(query)
                            if has_restorable_cast_below_aggregate(query.subquery.as_ref(), None)
                    )),
                    DecorrelateKind::Predicate => match subquery_expr_ref(e) {
                        Some((sq, is_exists)) => {
                            let restorable = matches!(e, Expr::Exists(_) | Expr::InSubquery(_))
                                && has_restorable_cast_below_aggregate(sq, None);
                            Ok(restorable
                                || has_shielded_exists_key_below_ungrouped_agg(
                                    sq, false, is_exists,
                                )?)
                        }
                        None => Ok(false),
                    },
                    DecorrelateKind::Lateral => Ok(false),
                })?;
                Ok(if found {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            Ok(found)
        }
        DecorrelateKind::Lateral => {
            let LogicalPlan::Join(join) = plan else {
                return Ok(false);
            };
            if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
                return Ok(false);
            }
            let subquery = match join.right.as_ref() {
                LogicalPlan::Subquery(sq) => Some(sq.subquery.as_ref()),
                LogicalPlan::SubqueryAlias(sa) => match sa.input.as_ref() {
                    LogicalPlan::Subquery(sq) => Some(sq.subquery.as_ref()),
                    _ => None,
                },
                _ => None,
            };
            Ok(subquery.is_some_and(|sq| has_restorable_cast_below_aggregate(sq, None)))
        }
    }
}

fn prepare_arc_subquery(subquery: &mut Arc<LogicalPlan>, saved: &mut Vec<Expr>) -> Result<bool> {
    if !has_restorable_cast_below_aggregate(subquery.as_ref(), None) {
        return Ok(false);
    }
    let result = prepare_subquery(subquery.as_ref().clone(), None, saved)?;
    *subquery = Arc::new(result.data);
    Ok(result.transformed)
}

fn prepare_exists_shielded_keys(
    subquery: &mut Arc<LogicalPlan>,
    allow_strip_here: bool,
    shielded_keys: &mut HashMap<String, FieldRef>,
) -> Result<bool> {
    if !has_shielded_exists_key_below_ungrouped_agg(subquery.as_ref(), false, allow_strip_here)? {
        return Ok(false);
    }
    let result = strip_shielded_exists_keys(
        subquery.as_ref().clone(),
        false,
        allow_strip_here,
        shielded_keys,
    )?;
    if result.transformed {
        *subquery = Arc::new(result.data);
    }
    Ok(result.transformed)
}

fn strip_shielded_exists_keys(
    plan: LogicalPlan,
    below_ungrouped_agg: bool,
    allow_strip_here: bool,
    shielded_keys: &mut HashMap<String, FieldRef>,
) -> Result<Transformed<LogicalPlan>> {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return Ok(Transformed::no(plan));
    }
    let next_below = below_ungrouped_agg
        || matches!(
            &plan,
            LogicalPlan::Aggregate(agg) if agg.group_expr.is_empty() && !agg.aggr_expr.is_empty()
        );
    plan.map_children(|child| {
        strip_shielded_exists_keys(child, next_below, allow_strip_here, shielded_keys)
    })?
    .transform_data(|node| {
        let mut transformed = false;
        let node = if has_subquery_exprs(&node)? {
            let names = NamePreserver::new(&node);
            let mapped = node.map_expressions(|expression| {
                let name = names.save(&expression);
                expression
                    .transform_up(|mut expr| {
                        let Some((sq, is_exists)) = subquery_expr_mut(&mut expr) else {
                            return Ok(Transformed::no(expr));
                        };
                        let changed = prepare_exists_shielded_keys(sq, is_exists, shielded_keys)?;
                        Ok(Transformed::new_transformed(expr, changed))
                    })
                    .map(|result| result.update_data(|expr| name.restore(expr)))
            })?;
            transformed |= mapped.transformed;
            mapped.data
        } else {
            node
        };
        let node = if allow_strip_here
            && below_ungrouped_agg
            && let LogicalPlan::Filter(mut filter) = node
        {
            let schema = Arc::clone(filter.input.schema());
            let predicate = rewrite_conjuncts(filter.predicate, &mut |conjunct| {
                strip_shielded_equality(conjunct, &schema, shielded_keys)
            })?;
            transformed |= predicate.transformed;
            filter.predicate = predicate.data;
            LogicalPlan::Filter(filter)
        } else {
            node
        };
        Ok(Transformed::new_transformed(node, transformed))
    })
}

fn strip_shielded_equality(
    expr: Expr,
    schema: &DFSchema,
    shielded_keys: &mut HashMap<String, FieldRef>,
) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = expr
    else {
        return Ok(Transformed::no(expr));
    };
    let mut record = |col: &Column, field: &FieldRef| -> bool {
        match shielded_keys.get(&col.name) {
            Some(existing) => existing.data_type() == field.data_type(),
            None => {
                shielded_keys.insert(col.name.clone(), Arc::clone(field));
                true
            }
        }
    };
    let (left, right, transformed) = if is_outer_only(&right)
        && let Some((col, field)) = is_shielded_correlation_key_cast(&left, schema)
        && record(col, field)
    {
        (Expr::Column(col.clone()), *right, true)
    } else if is_outer_only(&left)
        && let Some((col, field)) = is_shielded_correlation_key_cast(&right, schema)
        && record(col, field)
    {
        (*left, Expr::Column(col.clone()), true)
    } else {
        (*left, *right, false)
    };
    Ok(Transformed::new_transformed(
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Eq,
            Box::new(right),
        )),
        transformed,
    ))
}

fn prepare_plan(
    plan: LogicalPlan,
    kind: DecorrelateKind,
    saved: &mut Vec<Expr>,
    shielded_keys: &mut HashMap<String, FieldRef>,
) -> Result<LogicalPlan> {
    match kind {
        DecorrelateKind::Predicate | DecorrelateKind::Scalar => {
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expression| {
                let name = names.save(&expression);
                expression
                    .transform_up(|mut expr| match kind {
                        DecorrelateKind::Scalar => {
                            let Expr::ScalarSubquery(mut query) = expr else {
                                return Ok(Transformed::no(expr));
                            };
                            let transformed = prepare_arc_subquery(&mut query.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::ScalarSubquery(query),
                                transformed,
                            ))
                        }
                        DecorrelateKind::Predicate => {
                            let is_predicate_sq =
                                matches!(expr, Expr::Exists(_) | Expr::InSubquery(_));
                            let Some((sq, is_exists)) = subquery_expr_mut(&mut expr) else {
                                return Ok(Transformed::no(expr));
                            };
                            let mut transformed = if is_predicate_sq {
                                prepare_arc_subquery(sq, saved)?
                            } else {
                                false
                            };
                            transformed |=
                                prepare_exists_shielded_keys(sq, is_exists, shielded_keys)?;
                            Ok(Transformed::new_transformed(expr, transformed))
                        }
                        DecorrelateKind::Lateral => Ok(Transformed::no(expr)),
                    })
                    .map(|result| result.update_data(|expr| name.restore(expr)))
            })
            .map(|result| result.data)
        }
        DecorrelateKind::Lateral => {
            let LogicalPlan::Join(mut join) = plan else {
                return Ok(plan);
            };
            let right = match Arc::unwrap_or_clone(join.right) {
                LogicalPlan::Subquery(mut sq) => {
                    prepare_arc_subquery(&mut sq.subquery, saved)?;
                    LogicalPlan::Subquery(sq)
                }
                LogicalPlan::SubqueryAlias(mut sa) => {
                    sa.input = Arc::new(match Arc::unwrap_or_clone(sa.input) {
                        LogicalPlan::Subquery(mut sq) => {
                            prepare_arc_subquery(&mut sq.subquery, saved)?;
                            LogicalPlan::Subquery(sq)
                        }
                        other => other,
                    });
                    LogicalPlan::SubqueryAlias(sa)
                }
                other => other,
            };
            join.right = Arc::new(right);
            Ok(LogicalPlan::Join(join))
        }
    }
}

fn prepare_subquery(
    plan: LogicalPlan,
    enclosing_group_cols: Option<&HashSet<Column>>,
    saved: &mut Vec<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return Ok(Transformed::no(plan));
    }
    let child_groups: Vec<Option<HashSet<Column>>> = plan
        .inputs()
        .into_iter()
        .map(|child| child_enclosing_group_cols(&plan, child, enclosing_group_cols))
        .collect();
    let mut child_iter = child_groups.into_iter();
    plan.map_children(|child| {
        let cols = child_iter.next().flatten();
        prepare_subquery(child, cols.as_ref(), saved)
    })?
    .transform_data(|node| match node {
        LogicalPlan::Filter(mut filter) => {
            let Some(grouped) = enclosing_group_cols else {
                return Ok(Transformed::no(LogicalPlan::Filter(filter)));
            };
            let schema = Arc::clone(filter.input.schema());
            let predicate = rewrite_conjuncts(filter.predicate, &mut |conjunct| {
                prepare_correlated_equality(conjunct, &schema, grouped, saved)
            })?;
            filter.predicate = predicate.data;
            Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                predicate.transformed,
            ))
        }
        other => Ok(Transformed::no(other)),
    })
}

fn rewrite_conjuncts(
    expr: Expr,
    f: &mut impl FnMut(Expr) -> Result<Transformed<Expr>>,
) -> Result<Transformed<Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            let left = rewrite_conjuncts(*left, f)?;
            let right = rewrite_conjuncts(*right, f)?;
            let transformed = left.transformed || right.transformed;
            Ok(Transformed::new_transformed(
                Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left.data),
                    Operator::And,
                    Box::new(right.data),
                )),
                transformed,
            ))
        }
        other => f(other),
    }
}

fn prepare_correlated_equality(
    expr: Expr,
    schema: &DFSchema,
    grouped_columns: &HashSet<Column>,
    saved: &mut Vec<Expr>,
) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = expr
    else {
        return Ok(Transformed::no(expr));
    };
    let (left, right, transformed) = if is_outer_only(&right)
        && let Some(column) = restorable_cast_column(&left, schema, grouped_columns).cloned()
    {
        let placeholder = make_placeholder(*left, column, schema, saved)?;
        (placeholder, *right, true)
    } else if is_outer_only(&left)
        && let Some(column) = restorable_cast_column(&right, schema, grouped_columns).cloned()
    {
        let placeholder = make_placeholder(*right, column, schema, saved)?;
        (*left, placeholder, true)
    } else {
        (*left, *right, false)
    };
    Ok(Transformed::new_transformed(
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Eq,
            Box::new(right),
        )),
        transformed,
    ))
}

fn make_placeholder(
    original: Expr,
    column: Column,
    schema: &DFSchema,
    saved: &mut Vec<Expr>,
) -> Result<Expr> {
    let (_, orig_field) = original.to_field(schema)?;
    let token = saved.len();
    saved.push(original);
    let mut metadata = orig_field.metadata().clone();
    metadata.insert(RESTORE_CAST_TAG_KEY.to_string(), token.to_string());
    let name = if orig_field.name().is_empty() {
        "cast"
    } else {
        orig_field.name().as_str()
    };
    let field = Arc::new(
        Field::new(
            name,
            orig_field.data_type().clone(),
            orig_field.is_nullable(),
        )
        .with_metadata(metadata),
    );
    Ok(Expr::Cast(Cast::new_from_field(
        Box::new(Expr::Column(column)),
        field,
    )))
}

fn restore_plan(
    plan: LogicalPlan,
    saved: &[Expr],
    shielded_keys: &HashMap<String, FieldRef>,
) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| restore_node_casts(node, saved, shielded_keys))
        .map(|result| result.data)
}

fn restore_node_casts(
    plan: LogicalPlan,
    saved: &[Expr],
    shielded_keys: &HashMap<String, FieldRef>,
) -> Result<Transformed<LogicalPlan>> {
    let mut transformed = false;
    let plan = if !saved.is_empty() {
        let mut has_tag = false;
        plan.apply_expressions(|expr| {
            has_tag = expr.exists(|e| {
                Ok(matches!(
                    e,
                    Expr::Cast(Cast { field, .. })
                        if field.metadata().contains_key(RESTORE_CAST_TAG_KEY)
                ))
            })?;
            Ok(if has_tag {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if has_tag {
            let schema = plan_expr_schema(&plan)?;
            let names = NamePreserver::new(&plan);
            let res = plan.map_expressions(|expr| {
                let name = names.save(&expr);
                expr.transform_up(|e| restore_cast_expr(e, saved, &schema))
                    .map(|result| result.update_data(|expr| name.restore(expr)))
            })?;
            transformed |= res.transformed;
            res.data
        } else {
            plan
        }
    } else {
        plan
    };

    if shielded_keys.is_empty() {
        return Ok(Transformed::new_transformed(plan, transformed));
    }

    match plan {
        LogicalPlan::Join(mut join) => {
            let mut has_candidate = false;
            for expr in join
                .filter
                .as_ref()
                .into_iter()
                .chain(join.on.iter().flat_map(|(l, r)| [l, r]))
            {
                if expr.exists(|e| {
                    Ok(matches!(e, Expr::Column(c) if shielded_keys.contains_key(&c.name)))
                })? {
                    has_candidate = true;
                    break;
                }
            }
            if !has_candidate {
                return Ok(Transformed::new_transformed(
                    LogicalPlan::Join(join),
                    transformed,
                ));
            }
            let schema = merge_schema(&[join.left.as_ref(), join.right.as_ref()]);
            let mut join_changed = false;
            if let Some(filter) = join.filter.take() {
                let res = restore_shielded_key_expr(filter, shielded_keys, &schema)?;
                join_changed |= res.transformed;
                join.filter = Some(res.data);
            }
            let mut on = Vec::with_capacity(join.on.len());
            for (left, right) in join.on {
                let left_res = restore_shielded_key_expr(left, shielded_keys, &schema)?;
                join_changed |= left_res.transformed;
                let right_res = restore_shielded_key_expr(right, shielded_keys, &schema)?;
                join_changed |= right_res.transformed;
                on.push((left_res.data, right_res.data));
            }
            join.on = on;
            Ok(Transformed::new_transformed(
                LogicalPlan::Join(join),
                transformed || join_changed,
            ))
        }
        LogicalPlan::Filter(mut filter) if filter.predicate.contains_outer() => {
            let schema = Arc::clone(filter.input.schema());
            let res = restore_shielded_key_expr(filter.predicate, shielded_keys, &schema)?;
            filter.predicate = res.data;
            Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                transformed || res.transformed,
            ))
        }
        other => Ok(Transformed::new_transformed(other, transformed)),
    }
}

fn restore_shielded_key_expr(
    expr: Expr,
    shielded_keys: &HashMap<String, FieldRef>,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    expr.transform_down(|e| match e {
        Expr::Cast(cast)
            if cast.field.metadata().is_empty()
                && matches!(
                    cast.expr.as_ref(),
                    Expr::Column(col)
                        if shielded_keys
                            .get(&col.name)
                            .is_some_and(|f| f.data_type() == cast.field.data_type())
                ) =>
        {
            Ok(Transformed::new(
                Expr::Cast(cast),
                false,
                TreeNodeRecursion::Jump,
            ))
        }
        Expr::Column(col) => {
            let Some(field) = shielded_keys.get(&col.name) else {
                return Ok(Transformed::no(Expr::Column(col)));
            };
            let col_expr = Expr::Column(col);
            if col_expr.get_type(schema).ok().as_ref() != Some(field.data_type()) {
                return Ok(Transformed::no(col_expr));
            }
            let (synced_field, _) = sync_explicit_cast_field(Arc::clone(field), &col_expr, schema);
            Ok(Transformed::new(
                Expr::Cast(Cast::new_from_field(Box::new(col_expr), synced_field)),
                true,
                TreeNodeRecursion::Jump,
            ))
        }
        other => Ok(Transformed::no(other)),
    })
}

fn restore_cast_expr(expr: Expr, saved: &[Expr], schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::Cast(Cast { expr: inner, field }) = expr else {
        return Ok(Transformed::no(expr));
    };
    let Some(token_str) = field.metadata().get(RESTORE_CAST_TAG_KEY) else {
        return Ok(Transformed::no(Expr::Cast(Cast::new_from_field(
            inner, field,
        ))));
    };
    let token: usize = token_str
        .parse()
        .map_err(|_| internal_datafusion_err!("invalid decorrelation cast tag: {token_str}"))?;
    let Some(template) = saved.get(token) else {
        return internal_err!("missing decorrelation cast template for tag {token}");
    };
    let restored = rebind_cast_chain(template.clone(), *inner, schema)?;
    Ok(Transformed::yes(restored))
}

fn rebind_cast_chain(template: Expr, replacement: Expr, schema: &DFSchema) -> Result<Expr> {
    match template {
        Expr::Column(_) => Ok(replacement),
        Expr::Cast(Cast { expr, field }) => {
            let rebound = Box::new(rebind_cast_chain(*expr, replacement, schema)?);
            let (synced_field, _) = sync_explicit_cast_field(field, &rebound, schema);
            Ok(Expr::Cast(Cast::new_from_field(rebound, synced_field)))
        }
        Expr::TryCast(TryCast { expr, field }) => {
            let rebound = Box::new(rebind_cast_chain(*expr, replacement, schema)?);
            Ok(Expr::TryCast(TryCast::new_from_field(rebound, field)))
        }
        Expr::ScalarFunction(mut func) => {
            if func.args.len() != 1 {
                return internal_err!("expected single-argument cast UDF in decorrelation restore");
            }
            if let Some(arg) = func.args.pop() {
                let rebound = rebind_cast_chain(arg, replacement, schema)?;
                func.args.push(rebound);
            }
            Ok(Expr::ScalarFunction(func))
        }
        other => internal_err!("unexpected expression in decorrelation cast template: {other}"),
    }
}
