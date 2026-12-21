// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, internal_datafusion_err, internal_err};
use datafusion_expr::expr::{BinaryExpr, Cast, GroupingSet, ScalarFunction, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::enumerate_grouping_sets;
use datafusion_expr::{Expr, ExprSchemable, JoinType, LogicalPlan, Operator};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_function::scalar::datetime::lower_cast::cast_udf_info;
use sail_function::scalar::datetime::timestamp::Timestamp;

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
        let prepared = prepare_plan(plan, self.kind, &mut saved)?;
        if saved.is_empty() {
            return self.inner.rewrite(original, config);
        }
        let result = self.inner.rewrite(prepared, config)?;
        if !result.transformed {
            return Ok(Transformed::no(original));
        }
        let restored = restore_plan(result.data, &saved)?;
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

/// Strictly 1-to-1 scalar casts where grouping by the uncast input column produces the exact
/// same equivalence classes as grouping by the cast result (no rounding, downscaling, DST
/// fall-back collisions, signed-zero/NaN splitting, or string parsing collisions).
pub(crate) fn is_injective_scalar_cast(from: &DataType, to: &DataType) -> bool {
    let signed_digits = |dt: &DataType| match dt {
        DataType::Int8 => Some(3u8),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    };
    let unsigned_digits = |dt: &DataType| match dt {
        DataType::UInt8 => Some(3u8),
        DataType::UInt16 => Some(5),
        DataType::UInt32 => Some(10),
        DataType::UInt64 => Some(20),
        _ => None,
    };
    let unit_rank = |u: TimeUnit| match u {
        TimeUnit::Second => 0u8,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    };
    match (from, to) {
        _ if from == to => true,
        (DataType::Null, _) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        ) => signed_digits(from) < signed_digits(to),
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
        ) => unsigned_digits(from) < unsigned_digits(to),
        (DataType::UInt8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::UInt16, DataType::Int32 | DataType::Int64)
        | (DataType::UInt32, DataType::Int64) => true,
        (DataType::Date32, DataType::Date64) => true,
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
            let needed = signed_digits(from).or_else(|| unsigned_digits(from));
            needed.is_some_and(|n| *s >= 0 && i16::from(*p) - i16::from(*s) >= i16::from(n))
        }
        _ => false,
    }
}

/// Returns `true` when `func` is a strict non-try `Date32 -> Timestamp` cast UDF that is
/// guaranteed 1-to-1 injective (`TIMESTAMP_NTZ`, or `TIMESTAMP_LTZ` with a constant fixed-offset
/// timezone; full-day-skip IANA timezones such as `Pacific/Apia` can map two distinct dates to
/// the same UTC instant).
pub(crate) fn is_injective_date32_timestamp_udf(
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
///   `TIMESTAMP_LTZ` `Timestamp` UDF on `col` or encoded unpack of `col`),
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
        if !outer_cast && is_injective_date32_timestamp_udf(func, col, schema) {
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

fn has_restorable_subquery(plan: &LogicalPlan, kind: DecorrelateKind) -> Result<bool> {
    match kind {
        DecorrelateKind::Predicate | DecorrelateKind::Scalar => {
            if !matches!(plan, LogicalPlan::Filter(_) | LogicalPlan::Projection(_)) {
                return Ok(false);
            }
            let mut found = false;
            plan.apply_expressions(|expr| {
                found = expr.exists(|e| {
                    Ok(match (kind, e) {
                        (DecorrelateKind::Scalar, Expr::ScalarSubquery(query)) => {
                            has_restorable_cast_below_aggregate(query.subquery.as_ref(), None)
                        }
                        (DecorrelateKind::Predicate, Expr::Exists(exists)) => {
                            has_restorable_cast_below_aggregate(
                                exists.subquery.subquery.as_ref(),
                                None,
                            )
                        }
                        (DecorrelateKind::Predicate, Expr::InSubquery(in_subquery)) => {
                            has_restorable_cast_below_aggregate(
                                in_subquery.subquery.subquery.as_ref(),
                                None,
                            )
                        }
                        _ => false,
                    })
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

fn prepare_plan(
    plan: LogicalPlan,
    kind: DecorrelateKind,
    saved: &mut Vec<Expr>,
) -> Result<LogicalPlan> {
    match kind {
        DecorrelateKind::Predicate | DecorrelateKind::Scalar => {
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expression| {
                let name = names.save(&expression);
                expression
                    .transform_up(|expr| match (kind, expr) {
                        (DecorrelateKind::Scalar, Expr::ScalarSubquery(mut query)) => {
                            let transformed = prepare_arc_subquery(&mut query.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::ScalarSubquery(query),
                                transformed,
                            ))
                        }
                        (DecorrelateKind::Predicate, Expr::Exists(mut exists)) => {
                            let transformed =
                                prepare_arc_subquery(&mut exists.subquery.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::Exists(exists),
                                transformed,
                            ))
                        }
                        (DecorrelateKind::Predicate, Expr::InSubquery(mut in_subquery)) => {
                            let transformed =
                                prepare_arc_subquery(&mut in_subquery.subquery.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::InSubquery(in_subquery),
                                transformed,
                            ))
                        }
                        (_, other) => Ok(Transformed::no(other)),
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

fn restore_plan(plan: LogicalPlan, saved: &[Expr]) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| restore_node_casts(node, saved))
        .map(|result| result.data)
}

fn restore_node_casts(plan: LogicalPlan, saved: &[Expr]) -> Result<Transformed<LogicalPlan>> {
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
    if !has_tag {
        return Ok(Transformed::no(plan));
    }
    let schema = plan_expr_schema(&plan)?;
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        expr.transform_up(|e| restore_cast_expr(e, saved, &schema))
            .map(|result| result.update_data(|expr| name.restore(expr)))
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
