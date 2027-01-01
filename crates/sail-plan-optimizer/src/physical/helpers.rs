// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AttributeId, BinaryOperator, ColumnReference, DataType, Deferred, Expression,
    ExpressionId, ExpressionKind, GroupingSetExpression, JoinKind, LocalLimit, Origin, PlanGraph,
    Project, Relation, RelationId, RelationKind, RelationSchema, Repartition, RepartitionKind,
    SelectItem, Sort, SortOrderExpression, StatisticPrecision, UnaryOperator,
};
use sail_plan_core::properties::{Distribution, Ordering, provided_properties};
use sail_plan_core::rewrite::{ExpressionVisitor, WalkControl, walk_expression_unique};

use crate::logical::helpers::{
    expr_contains_input_file_metadata, expr_contains_lambda, is_aggregate_order_irrelevant_physical,
};

/// Fixed-point scaling factor for cardinality and cost computations (1000 = 1.0).
pub(crate) const FIXED_SCALE: u128 = 1000;

/// Default unknown row estimate when no statistics are available (10_000 rows).
pub(crate) const DEFAULT_UNKNOWN_ROWS: u64 = 10_000;

/// Estimated cardinality and byte size of a relation (using pure integer math for Lean).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub(crate) struct EstimatedStats {
    pub num_rows: Option<u64>,
    pub total_byte_size: Option<u64>,
    pub is_exact: bool,
}

impl EstimatedStats {
    pub(crate) const fn unknown() -> Self {
        Self {
            num_rows: None,
            total_byte_size: None,
            is_exact: false,
        }
    }
}

/// Estimates row count and byte size for a relation bottom-up without floating-point math.
pub(crate) fn estimate_relation_stats(graph: &PlanGraph, id: RelationId) -> EstimatedStats {
    let len = graph.relations().len();
    let mut memo = vec![None; len];
    let mut active = vec![false; len];
    estimate_relation_stats_inner(graph, id, &mut memo, &mut active)
}

fn estimate_relation_stats_inner(
    graph: &PlanGraph,
    id: RelationId,
    memo: &mut [Option<EstimatedStats>],
    active: &mut [bool],
) -> EstimatedStats {
    let idx = id.0 as usize;
    if idx >= memo.len() {
        return EstimatedStats::unknown();
    }
    if let Some(cached) = &memo[idx] {
        return *cached;
    }
    if active[idx] {
        return EstimatedStats::unknown();
    }
    active[idx] = true;
    let Some(relation) = graph.relation(id) else {
        active[idx] = false;
        return EstimatedStats::unknown();
    };
    let row_width = estimate_schema_row_width(graph, &relation.schema);
    let result = match &relation.kind {
        RelationKind::Empty(empty) => {
            let rows = u64::from(empty.produce_one_row);
            EstimatedStats {
                num_rows: Some(rows),
                total_byte_size: Some(rows.saturating_mul(row_width)),
                is_exact: true,
            }
        }
        RelationKind::Values(values) => {
            let rows = values.rows.len() as u64;
            EstimatedStats {
                num_rows: Some(rows),
                total_byte_size: Some(rows.saturating_mul(row_width)),
                is_exact: true,
            }
        }
        RelationKind::Range(range) => estimate_range_stats(range.start, range.end, range.step),
        RelationKind::LocalRelation(local) => match local.byte_size {
            Some(bytes) => {
                let rows = bytes.checked_div(row_width).unwrap_or(0);
                EstimatedStats {
                    num_rows: Some(rows),
                    total_byte_size: Some(bytes),
                    is_exact: false,
                }
            }
            None => EstimatedStats::unknown(),
        },
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Ready(read) => estimate_scan_stats(graph, read, row_width),
            Deferred::Pending(_) => EstimatedStats::unknown(),
        },
        RelationKind::Filter(filter) => {
            let child = estimate_relation_stats_inner(graph, filter.input, memo, active);
            estimate_filter_relation_stats(graph, filter, child, row_width)
        }
        RelationKind::Window(window) => {
            let child = estimate_relation_stats_inner(graph, window.input, memo, active);
            stats_from_rows(child.num_rows, row_width, child.is_exact)
        }
        RelationKind::Limit(limit) => {
            let child = estimate_relation_stats_inner(graph, limit.input, memo, active);
            estimate_limit_stats(
                child,
                limit.resolved_skip.unwrap_or(0),
                limit.resolved_fetch,
                row_width,
            )
        }
        RelationKind::LocalLimit(limit) => {
            let child = estimate_relation_stats_inner(graph, limit.input, memo, active);
            estimate_local_limit_stats(child, limit.fetch, row_width)
        }
        RelationKind::Tail(tail) => {
            let child = estimate_relation_stats_inner(graph, tail.input, memo, active);
            estimate_tail_stats(child, tail.resolved_limit, row_width)
        }
        RelationKind::Aggregate(agg) => {
            let child = estimate_relation_stats_inner(graph, agg.input, memo, active);
            let group_domain = estimate_aggregate_group_domain(graph, agg);
            estimate_aggregate_stats(
                agg.grouping.is_empty(),
                agg.limit,
                child.num_rows,
                group_domain,
                row_width,
            )
        }
        RelationKind::Join(join) => {
            let left = estimate_relation_stats_inner(graph, join.left, memo, active);
            let right = estimate_relation_stats_inner(graph, join.right, memo, active);
            let has_filter = match &join.condition {
                Deferred::Ready(cond) => cond.filter.is_some(),
                Deferred::Pending(_) => false,
            };
            estimate_join_stats(
                join.kind,
                left.num_rows,
                right.num_rows,
                has_filter,
                row_width,
            )
        }
        RelationKind::SetOperation(op) => {
            let left = estimate_relation_stats_inner(graph, op.left, memo, active);
            let right = estimate_relation_stats_inner(graph, op.right, memo, active);
            estimate_set_op_stats(left.num_rows, right.num_rows, row_width)
        }
        RelationKind::Project(project) => {
            let child = estimate_relation_stats_inner(graph, project.input, memo, active);
            stats_from_rows(child.num_rows, row_width, child.is_exact)
        }
        RelationKind::SharedCteRef(cte) => {
            let child = estimate_relation_stats_inner(graph, cte.body, memo, active);
            stats_from_rows(child.num_rows, row_width, child.is_exact)
        }
        _ => {
            let single = relation.kind.single_input();
            estimate_opt_input_stats(graph, single, memo, active)
        }
    };
    active[idx] = false;
    memo[idx] = Some(result);
    result
}

fn estimate_filter_relation_stats(
    graph: &PlanGraph,
    filter: &sail_plan_core::graph::Filter,
    child: EstimatedStats,
    row_width: u64,
) -> EstimatedStats {
    match estimate_window_rank_filter_cap(graph, filter) {
        Some(rank_cap) => {
            let capped_rows = match child.num_rows {
                Some(r) => Some(min_u64(r, rank_cap)),
                None => Some(rank_cap),
            };
            stats_from_rows(capped_rows, row_width, false)
        }
        None => {
            let sel = estimate_predicate_selectivity_milli(graph, filter.predicate);
            estimate_filter_stats(child, sel)
        }
    }
}

fn estimate_opt_input_stats(
    graph: &PlanGraph,
    input: Option<RelationId>,
    memo: &mut [Option<EstimatedStats>],
    active: &mut [bool],
) -> EstimatedStats {
    match input {
        Some(id) => estimate_relation_stats_inner(graph, id, memo, active),
        None => EstimatedStats::unknown(),
    }
}

/// Returns the smaller of two `u64` values without invoking `Ord::min` (Lean-safe).
pub(crate) fn min_u64(a: u64, b: u64) -> u64 {
    if a < b { a } else { b }
}

/// Returns the larger of two `u64` values without invoking `Ord::max` (Lean-safe).
pub(crate) fn max_u64(a: u64, b: u64) -> u64 {
    if a > b { a } else { b }
}

/// Returns the smaller of two `u128` values without invoking `Ord::min` (Lean-safe).
pub(crate) fn min_u128(a: u128, b: u128) -> u128 {
    if a < b { a } else { b }
}

/// Returns the larger of two `u128` values without invoking `Ord::max` (Lean-safe).
pub(crate) fn max_u128(a: u128, b: u128) -> u128 {
    if a > b { a } else { b }
}

/// Returns the larger of two `u32` values without invoking `Ord::max` (Lean-safe).
pub(crate) fn max_u32(a: u32, b: u32) -> u32 {
    if a > b { a } else { b }
}

/// Returns the smaller of two `usize` values without invoking `Ord::min` (Lean-safe).
pub(crate) fn min_usize(a: usize, b: usize) -> usize {
    if a < b { a } else { b }
}

/// Scales `value` by `milli / 1000` with saturating integer arithmetic (rounding up to >= 1 when `value > 0`).
pub(crate) fn scale_milli(value: u64, milli: u64) -> u64 {
    if value == 0 || milli == 0 {
        return 0;
    }
    let scaled = (value as u128).saturating_mul(milli as u128) / FIXED_SCALE;
    min_u128(max_u128(scaled, 1), u64::MAX as u128) as u64
}

/// Estimates predicate selectivity in milli-units (0..=1000) without floating-point math.
pub(crate) fn estimate_predicate_selectivity_milli(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> u64 {
    let Some(expr) = graph.expression(expr_id) else {
        return 200;
    };
    match &expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } => {
            let l = estimate_predicate_selectivity_milli(graph, *left) as u128;
            let r = estimate_predicate_selectivity_milli(graph, *right) as u128;
            max_u128((l * r) / FIXED_SCALE, 1) as u64
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } => {
            let l = estimate_predicate_selectivity_milli(graph, *left) as u128;
            let r = estimate_predicate_selectivity_milli(graph, *right) as u128;
            let combined = l + r - (l * r) / FIXED_SCALE;
            min_u128(combined, FIXED_SCALE) as u64
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom,
            ..
        } => 100,
        ExpressionKind::Binary {
            operator:
                BinaryOperator::LessThan
                | BinaryOperator::LessThanOrEqual
                | BinaryOperator::GreaterThan
                | BinaryOperator::GreaterThanOrEqual,
            ..
        } => 333,
        ExpressionKind::Binary {
            operator: BinaryOperator::NotEqual | BinaryOperator::IsDistinctFrom,
            ..
        } => 900,
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            ..
        } => 950,
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            ..
        } => 50,
        _ => 200,
    }
}

/// Estimates the average byte width of a row in `schema`.
fn estimate_range_stats(start: i64, end: i64, step: i64) -> EstimatedStats {
    let rows = if step == 0 {
        0
    } else if step > 0 && end > start {
        let diff = (end as i128 - start as i128) as u128;
        let step_u = step as u128;
        min_u128(diff.div_ceil(step_u), u64::MAX as u128) as u64
    } else if step < 0 && start > end {
        let diff = (start as i128 - end as i128) as u128;
        let step_u = (-(step as i128)) as u128;
        min_u128(diff.div_ceil(step_u), u64::MAX as u128) as u64
    } else {
        0
    };
    EstimatedStats {
        num_rows: Some(rows),
        total_byte_size: None,
        is_exact: true,
    }
}

#[expect(clippy::manual_map)]
fn scale_opt_milli(val: Option<u64>, milli: u64) -> Option<u64> {
    match val {
        Some(v) => Some(scale_milli(v, milli)),
        None => None,
    }
}

#[expect(clippy::manual_map)]
fn estimate_scan_stats(
    graph: &PlanGraph,
    read: &sail_plan_core::graph::ScanRead,
    row_width: u64,
) -> EstimatedStats {
    let stats = &read.statistics.relation;
    let (mut num_rows, mut is_exact) = match stats.row_count {
        StatisticPrecision::Exact(n) => (Some(n), true),
        StatisticPrecision::Estimate(n) => (Some(n), false),
        StatisticPrecision::Unknown => (None, false),
    };
    let mut total_byte_size = match stats.total_byte_size {
        StatisticPrecision::Exact(b) => Some(b),
        StatisticPrecision::Estimate(b) => {
            is_exact = false;
            Some(b)
        }
        StatisticPrecision::Unknown => match num_rows {
            Some(r) => Some(r.saturating_mul(row_width)),
            None => None,
        },
    };
    if num_rows.is_none()
        && let Some(bytes) = total_byte_size
    {
        let width = max_u64(row_width, 1);
        let derived = if bytes == 0 {
            0
        } else {
            max_u64(bytes / width, 1)
        };
        num_rows = Some(derived);
        is_exact = false;
    }
    if !read.pushed_filters.is_empty() {
        is_exact = false;
        let mut combined_sel: u128 = FIXED_SCALE;
        let mut fi = 0usize;
        while fi < read.pushed_filters.len() {
            let f_sel =
                estimate_predicate_selectivity_milli(graph, read.pushed_filters[fi].expression)
                    as u128;
            combined_sel = max_u128((combined_sel * f_sel) / FIXED_SCALE, 1);
            fi += 1;
        }
        let sel = combined_sel as u64;
        num_rows = scale_opt_milli(num_rows, sel);
        total_byte_size = scale_opt_milli(total_byte_size, sel);
    }
    if let Some(limit) = read.limit {
        match num_rows {
            Some(r) => {
                if limit < r {
                    num_rows = Some(limit);
                    total_byte_size = Some(limit.saturating_mul(row_width));
                }
            }
            None => {
                num_rows = Some(limit);
                total_byte_size = Some(limit.saturating_mul(row_width));
                is_exact = false;
            }
        }
    }
    EstimatedStats {
        num_rows,
        total_byte_size,
        is_exact,
    }
}

/// Estimates the domain size (TDom) of an attribute and whether explicit distinct-count statistics
/// exist by tracing column passthroughs down to a `Scan` node.
pub(crate) fn lookup_column_domain(
    graph: &PlanGraph,
    start_rel: RelationId,
    start_attr: sail_plan_core::graph::AttributeId,
) -> (Option<u64>, bool) {
    let mut current_rel = start_rel;
    let mut current_attr = start_attr;
    let mut steps = 0usize;
    let limit = graph.relations().len();
    while steps < limit {
        steps += 1;
        let Some(rel) = graph.relation(current_rel) else {
            return (None, false);
        };
        match &rel.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(read) = &scan.read else {
                    return (None, false);
                };
                let Deferred::Ready(schema) = &rel.schema else {
                    return (None, false);
                };
                let Some(pos) = schema.find_position(current_attr) else {
                    return (None, false);
                };
                let col_idx = match &read.projection {
                    Some(proj) => {
                        let p = pos as usize;
                        if p < proj.len() {
                            proj[p] as usize
                        } else {
                            return (None, false);
                        }
                    }
                    None => pos as usize,
                };
                let Some(col_stats) = read.statistics.columns.get(col_idx) else {
                    return (None, false);
                };
                match col_stats.distinct_count {
                    StatisticPrecision::Exact(n) | StatisticPrecision::Estimate(n) if n > 0 => {
                        return (Some(n), true);
                    }
                    _ => {}
                }
                if let (Some(min_v), Some(max_v)) = (&col_stats.min_value, &col_stats.max_value)
                    && let Some(span) = discrete_value_span(graph, min_v, max_v)
                {
                    return (Some(span), false);
                }
                return (None, false);
            }
            RelationKind::Project(proj) => {
                let Deferred::Ready(schema) = &rel.schema else {
                    return (None, false);
                };
                let Some(pos) = schema.find_position(current_attr) else {
                    return (None, false);
                };
                let Some(item) = proj.items.get(pos as usize) else {
                    return (None, false);
                };
                let sail_plan_core::graph::SelectItem::Expression { expression, .. } = item else {
                    return (None, false);
                };
                let Some(expr) = graph.expression(*expression) else {
                    return (None, false);
                };
                let ExpressionKind::Column(ColumnReference::Resolved(inner_attr)) = expr.kind
                else {
                    return (None, false);
                };
                current_attr = inner_attr;
                current_rel = proj.input;
            }
            RelationKind::Filter(f) => current_rel = f.input,
            RelationKind::Sort(s) => current_rel = s.input,
            RelationKind::Limit(l) => current_rel = l.input,
            RelationKind::LocalLimit(l) => current_rel = l.input,
            RelationKind::Repartition(r) => current_rel = r.input,
            RelationKind::Cooperative(c) => current_rel = c.input,
            RelationKind::Buffer(b) => current_rel = b.input,
            RelationKind::SubqueryAlias(a) => current_rel = a.input,
            RelationKind::SharedCteRef(cte) => {
                let Deferred::Ready(ref_schema) = &rel.schema else {
                    return (None, false);
                };
                let Some(pos) = ref_schema.find_position(current_attr) else {
                    return (None, false);
                };
                let Some(body_schema) = graph.relation_schema(cte.body) else {
                    return (None, false);
                };
                let Some(body_attr) = body_schema.attributes.get(pos as usize) else {
                    return (None, false);
                };
                current_attr = body_attr.id;
                current_rel = cte.body;
            }
            _ => return (None, false),
        }
    }
    (None, false)
}

fn typed_value_as_i128(graph: &PlanGraph, tv: &sail_plan_core::graph::TypedValue) -> Option<i128> {
    let val_id = tv.value?;
    let val = graph.value(val_id)?;
    match *val {
        sail_plan_core::graph::Value::Int8(v) => Some(v as i128),
        sail_plan_core::graph::Value::Int16(v) => Some(v as i128),
        sail_plan_core::graph::Value::Int32(v) => Some(v as i128),
        sail_plan_core::graph::Value::Int64(v) => Some(v as i128),
        sail_plan_core::graph::Value::UInt8(v) => Some(v as i128),
        sail_plan_core::graph::Value::UInt16(v) => Some(v as i128),
        sail_plan_core::graph::Value::UInt32(v) => Some(v as i128),
        sail_plan_core::graph::Value::UInt64(v) => Some(v as i128),
        sail_plan_core::graph::Value::Date32(v) => Some(v as i128),
        sail_plan_core::graph::Value::Boolean(v) => Some(i128::from(v)),
        _ => None,
    }
}

fn discrete_value_span(
    graph: &PlanGraph,
    min_v: &sail_plan_core::graph::TypedValue,
    max_v: &sail_plan_core::graph::TypedValue,
) -> Option<u64> {
    let lo = typed_value_as_i128(graph, min_v)?;
    let hi = typed_value_as_i128(graph, max_v)?;
    if hi < lo {
        return None;
    }
    let diff = (hi - lo) as u128;
    let span = diff.saturating_add(1);
    Some(min_u128(span, u64::MAX as u128) as u64)
}

fn extract_positive_int_literal(graph: &PlanGraph, expr_id: ExpressionId) -> Option<u64> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let v = typed_value_as_i128(graph, tv)?;
    if v < 0 {
        None
    } else {
        Some(min_u128(v as u128, u64::MAX as u128) as u64)
    }
}

fn estimate_window_rank_filter_cap(
    graph: &PlanGraph,
    filter: &sail_plan_core::graph::Filter,
) -> Option<u64> {
    let child_rel = graph.relation(filter.input)?;
    let RelationKind::Window(window) = &child_rel.kind else {
        return None;
    };
    let Deferred::Ready(win_schema) = &child_rel.schema else {
        return None;
    };
    let input_len = graph
        .relation_schema(window.input)
        .map_or(0, |s| s.attributes.len());
    let pred = graph.expression(filter.predicate)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = pred.kind
    else {
        return None;
    };
    let (col_expr, cap_k) = match operator {
        BinaryOperator::LessThanOrEqual => (left, extract_positive_int_literal(graph, right)?),
        BinaryOperator::LessThan => (
            left,
            extract_positive_int_literal(graph, right)?.saturating_sub(1),
        ),
        BinaryOperator::Equal => (left, extract_positive_int_literal(graph, right)?),
        BinaryOperator::GreaterThanOrEqual => (right, extract_positive_int_literal(graph, left)?),
        BinaryOperator::GreaterThan => (
            right,
            extract_positive_int_literal(graph, left)?.saturating_sub(1),
        ),
        _ => return None,
    };
    let col_node = graph.expression(col_expr)?;
    let ExpressionKind::Column(ColumnReference::Resolved(rank_attr)) = col_node.kind else {
        return None;
    };
    let pos = win_schema.find_position(rank_attr)? as usize;
    if pos < input_len {
        return None;
    }
    let item_idx = pos - input_len;
    let item = window.items.get(item_idx)?;
    let expr = graph.expression(item.expression)?;
    let ExpressionKind::Window(win_expr) = &expr.kind else {
        return None;
    };
    let prim = crate::logical::helpers::find_function_primitive_name(graph, win_expr.function)?;
    if prim != "spark.win.row_number" {
        return None;
    }
    let sail_plan_core::graph::WindowSpec::Inline {
        partition_by,
        cluster_by,
        ..
    } = &win_expr.spec
    else {
        return None;
    };
    if partition_by.is_empty() && cluster_by.is_empty() {
        Some(cap_k)
    } else {
        None
    }
}

fn estimate_aggregate_group_domain(
    graph: &PlanGraph,
    agg: &sail_plan_core::graph::Aggregate,
) -> Option<u64> {
    if agg.grouping.is_empty() || aggregate_has_grouping_sets(graph, agg) {
        return None;
    }
    let mut product: u128 = 1;
    let mut i = 0usize;
    while i < agg.grouping.len() {
        let g_expr = graph.expression(agg.grouping[i])?;
        let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = g_expr.kind else {
            return None;
        };
        let (dom_opt, _) = lookup_column_domain(graph, agg.input, attr_id);
        let dom = dom_opt?;
        product = product.saturating_mul(max_u64(dom, 1) as u128);
        i += 1;
    }
    Some(min_u128(product, u64::MAX as u128) as u64)
}

fn estimate_filter_stats(child: EstimatedStats, sel: u64) -> EstimatedStats {
    EstimatedStats {
        num_rows: scale_opt_milli(child.num_rows, sel),
        total_byte_size: scale_opt_milli(child.total_byte_size, sel),
        is_exact: false,
    }
}

#[expect(clippy::manual_map)]
fn stats_from_rows(num_rows: Option<u64>, row_width: u64, is_exact: bool) -> EstimatedStats {
    let total_byte_size = match num_rows {
        Some(r) => Some(r.saturating_mul(row_width)),
        None => None,
    };
    EstimatedStats {
        num_rows,
        total_byte_size,
        is_exact,
    }
}

fn estimate_join_stats(
    kind: JoinKind,
    left_rows: Option<u64>,
    right_rows: Option<u64>,
    has_filter: bool,
    row_width: u64,
) -> EstimatedStats {
    let mut num_rows = match (left_rows, right_rows) {
        (Some(l), Some(r)) => Some(match kind {
            JoinKind::Cross => l.saturating_mul(r),
            JoinKind::Inner => {
                let denom = max_u64(max_u64(l, r), 1) as u128;
                let prod = (l as u128).saturating_mul(r as u128);
                min_u128(prod / denom, u64::MAX as u128) as u64
            }
            JoinKind::LeftOuter => max_u64(l, min_u64(r, l.saturating_mul(2))),
            JoinKind::RightOuter => max_u64(r, min_u64(l, r.saturating_mul(2))),
            JoinKind::FullOuter => l.saturating_add(r),
            JoinKind::LeftSemi | JoinKind::LeftAnti => scale_milli(l, 500),
            JoinKind::RightSemi | JoinKind::RightAnti => scale_milli(r, 500),
            JoinKind::LeftMark => l,
            JoinKind::RightMark => r,
        }),
        _ => None,
    };
    if has_filter
        && matches!(
            kind,
            JoinKind::Inner
                | JoinKind::LeftSemi
                | JoinKind::LeftAnti
                | JoinKind::RightSemi
                | JoinKind::RightAnti
        )
    {
        num_rows = scale_opt_milli(num_rows, 250);
    }
    stats_from_rows(num_rows, row_width, false)
}

fn estimate_set_op_stats(
    left_rows: Option<u64>,
    right_rows: Option<u64>,
    row_width: u64,
) -> EstimatedStats {
    let num_rows = match (left_rows, right_rows) {
        (Some(l), Some(r)) => Some(l.saturating_add(r)),
        _ => None,
    };
    stats_from_rows(num_rows, row_width, false)
}

#[expect(clippy::manual_map)]
fn estimate_local_limit_stats(child: EstimatedStats, fetch: u64, row_width: u64) -> EstimatedStats {
    let num_rows = apply_optional_limit(child.num_rows, Some(fetch));
    let total_byte_size = match num_rows {
        Some(r) => Some(r.saturating_mul(row_width)),
        None => None,
    };
    EstimatedStats {
        num_rows,
        total_byte_size,
        is_exact: false,
    }
}

#[expect(clippy::manual_map)]
fn estimate_tail_stats(
    child: EstimatedStats,
    limit: Option<u64>,
    row_width: u64,
) -> EstimatedStats {
    let num_rows = apply_optional_limit(child.num_rows, limit);
    let total_byte_size = match num_rows {
        Some(r) => Some(r.saturating_mul(row_width)),
        None => None,
    };
    let exact = child.is_exact & child.num_rows.is_some() & limit.is_some();
    EstimatedStats {
        num_rows,
        total_byte_size,
        is_exact: exact,
    }
}

#[expect(clippy::manual_map)]
fn estimate_limit_stats(
    child: EstimatedStats,
    skip: u64,
    fetch: Option<u64>,
    row_width: u64,
) -> EstimatedStats {
    let after_skip = match child.num_rows {
        Some(r) => Some(r.saturating_sub(skip)),
        None => None,
    };
    let num_rows = apply_optional_limit(after_skip, fetch);
    let total_byte_size = match num_rows {
        Some(r) => Some(r.saturating_mul(row_width)),
        None => None,
    };
    let exact = child.is_exact & child.num_rows.is_some();
    EstimatedStats {
        num_rows,
        total_byte_size,
        is_exact: exact,
    }
}

#[expect(clippy::manual_map)]
fn estimate_aggregate_stats(
    is_global: bool,
    limit: Option<u64>,
    child_rows: Option<u64>,
    group_domain: Option<u64>,
    row_width: u64,
) -> EstimatedStats {
    if is_global {
        return EstimatedStats {
            num_rows: Some(1),
            total_byte_size: Some(row_width),
            is_exact: true,
        };
    }
    let estimated = match (child_rows, group_domain) {
        (Some(r), Some(dom)) => Some(min_u64(r, dom)),
        (None, Some(dom)) => Some(dom),
        (Some(r), None) => Some(scale_milli(r, 500)),
        (None, None) => None,
    };
    let rows = apply_optional_limit(estimated, limit);
    let total_byte_size = match rows {
        Some(r) => Some(r.saturating_mul(row_width)),
        None => None,
    };
    EstimatedStats {
        num_rows: rows,
        total_byte_size,
        is_exact: false,
    }
}

fn apply_optional_limit(rows: Option<u64>, limit: Option<u64>) -> Option<u64> {
    match (rows, limit) {
        (Some(r), Some(lim)) => Some(min_u64(r, lim)),
        (None, Some(lim)) => Some(lim),
        (other, None) => other,
    }
}

fn estimate_data_type_width(graph: &PlanGraph, dt_id: sail_plan_core::graph::DataTypeId) -> u64 {
    match graph.data_type(dt_id) {
        Some(DataType::Boolean | DataType::Int8 | DataType::UInt8) => 1,
        Some(DataType::Int16 | DataType::UInt16 | DataType::Float16) => 2,
        Some(
            DataType::Int32
            | DataType::UInt32
            | DataType::Float32
            | DataType::Date32
            | DataType::Time32 { .. },
        ) => 4,
        Some(
            DataType::Int64
            | DataType::UInt64
            | DataType::Float64
            | DataType::Date64
            | DataType::Time64 { .. }
            | DataType::Timestamp { .. }
            | DataType::Duration { .. },
        ) => 8,
        Some(DataType::Decimal128 { .. }) => 16,
        Some(DataType::Decimal256 { .. }) => 32,
        Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary) => 32,
        _ => 16,
    }
}

pub(crate) fn estimate_schema_row_width(
    graph: &PlanGraph,
    schema: &Deferred<RelationSchema>,
) -> u64 {
    let Deferred::Ready(schema) = schema else {
        return 8;
    };
    if schema.attributes.is_empty() {
        return 1;
    }
    let mut total: u64 = 0;
    let mut i = 0usize;
    while i < schema.attributes.len() {
        let width = estimate_data_type_width(graph, schema.attributes[i].field.data_type);
        total = total.saturating_add(width);
        i += 1;
    }
    max_u64(total, 1)
}

/// Collects all resolved `AttributeId`s referenced anywhere inside `root`.
pub(crate) fn collect_expression_attributes(
    graph: &PlanGraph,
    root: ExpressionId,
    out: &mut Vec<AttributeId>,
) {
    struct AttrCollector {
        out: Vec<AttributeId>,
    }
    impl ExpressionVisitor for AttrCollector {
        fn visit(
            &mut self,
            _graph: &PlanGraph,
            _id: ExpressionId,
            expression: &Expression,
        ) -> PlanResult<WalkControl> {
            match &expression.kind {
                ExpressionKind::Column(
                    ColumnReference::Resolved(attr)
                    | ColumnReference::Bound {
                        attribute: attr, ..
                    },
                )
                | ExpressionKind::OuterReference { attribute: attr }
                    if !self.out.contains(attr) =>
                {
                    self.out.push(*attr);
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        }
    }
    let mut visitor = AttrCollector { out: Vec::new() };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    let mut i = 0usize;
    while i < visitor.out.len() {
        let attr = visitor.out[i];
        if !out.contains(&attr) {
            out.push(attr);
        }
        i += 1;
    }
}

/// Returns whether a relation is partition-sensitive (its output depends on partition IDs or
/// row order within partitions).
pub(crate) fn is_partition_sensitive_relation(relation: &Relation) -> bool {
    matches!(
        relation.kind,
        RelationKind::MonotonicId(_)
            | RelationKind::SparkPartitionId(_)
            | RelationKind::SeededRandom(_)
    )
}

/// Returns whether an `Aggregate` has complex grouping sets (`GroupingSets`/`Cube`/`Rollup`).
pub(crate) fn aggregate_has_grouping_sets(graph: &PlanGraph, agg: &Aggregate) -> bool {
    let mut i = 0usize;
    while i < agg.grouping.len() {
        if let Some(expr) = graph.expression(agg.grouping[i])
            && matches!(
                expr.kind,
                ExpressionKind::GroupingSet(
                    GroupingSetExpression::GroupingSets(_)
                        | GroupingSetExpression::Cube(_)
                        | GroupingSetExpression::Rollup(_)
                )
            )
        {
            return true;
        }
        i += 1;
    }
    false
}

/// Returns whether an `Aggregate` is physically sensitive to its input ordering.
pub(crate) fn is_order_sensitive_aggregate(graph: &PlanGraph, agg: &Aggregate) -> bool {
    !is_aggregate_order_irrelevant_physical(graph, agg)
}

/// Returns whether a `Project` contains any lambda expression or input file metadata expression.
pub(crate) fn project_has_boundary_expression(graph: &PlanGraph, project: &Project) -> bool {
    let mut i = 0usize;
    while i < project.items.len() {
        if let SelectItem::Expression { expression, .. } = &project.items[i]
            && (expr_contains_lambda(graph, *expression)
                || expr_contains_input_file_metadata(graph, *expression))
        {
            return true;
        }
        i += 1;
    }
    false
}

/// Returns whether `project` selects a pure subset/reordering of columns from `input_schema`.
pub(crate) fn extract_column_subset_indices(
    graph: &PlanGraph,
    project: &Project,
    input_schema: &RelationSchema,
) -> Option<Vec<usize>> {
    let mut indices = Vec::with_capacity(project.items.len());
    let mut i = 0usize;
    while i < project.items.len() {
        let SelectItem::Expression { expression, .. } = &project.items[i] else {
            return None;
        };
        let expr = graph.expression(*expression)?;
        let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind else {
            return None;
        };
        let mut found = None;
        let mut j = 0usize;
        while j < input_schema.attributes.len() {
            if input_schema.attributes[j].id == attr_id {
                found = Some(j);
                break;
            }
            j += 1;
        }
        indices.push(found?);
        i += 1;
    }
    Some(indices)
}

/// Wraps `input` in a `Repartition` relation preserving `input`'s schema.
pub(crate) fn make_repartition(
    graph: &mut PlanGraph,
    input: RelationId,
    kind: RepartitionKind,
    num_partitions: Option<u32>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let schema = graph.require_relation_schema(input, origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::Repartition(Repartition {
            input,
            kind,
            num_partitions,
        }),
        schema: Deferred::Ready(schema),
        origin,
    })
}

/// Wraps `input` in a local `Sort` relation preserving `input`'s schema.
pub(crate) fn make_local_sort(
    graph: &mut PlanGraph,
    input: RelationId,
    order: Vec<SortOrderExpression>,
    fetch: Option<u64>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let schema = graph.require_relation_schema(input, origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::Sort(Sort {
            input,
            order,
            is_global: false,
            fetch,
        }),
        schema: Deferred::Ready(schema),
        origin,
    })
}

/// Wraps `input` in a `LocalLimit` relation preserving `input`'s schema.
pub(crate) fn make_local_limit(
    graph: &mut PlanGraph,
    input: RelationId,
    fetch: u64,
    origin: Origin,
) -> PlanResult<RelationId> {
    let schema = graph.require_relation_schema(input, origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::LocalLimit(LocalLimit { input, fetch }),
        schema: Deferred::Ready(schema),
        origin,
    })
}

/// Returns whether a relation currently has single-partition output.
pub(crate) fn is_single_partition(graph: &PlanGraph, id: RelationId) -> bool {
    match provided_properties(graph, id) {
        Some(props) => {
            props.distribution == Distribution::Single || props.partition_count == Some(1)
        }
        None => false,
    }
}

/// Returns the known partition count of a relation, or 1 if single-partition.
pub(crate) fn known_partition_count(graph: &PlanGraph, id: RelationId) -> Option<u32> {
    let props = provided_properties(graph, id)?;
    if let Some(count) = props.partition_count {
        Some(count)
    } else if props.distribution == Distribution::Single {
        Some(1)
    } else {
        None
    }
}

/// Returns whether a relation provides a non-empty sort ordering.
pub(crate) fn provided_ordering(graph: &PlanGraph, id: RelationId) -> Ordering {
    match provided_properties(graph, id) {
        Some(props) => props.ordering,
        None => Ordering::Unspecified,
    }
}

/// Combines a non-empty slice of boolean conjuncts into a single `AND` expression.
pub(crate) fn combine_conjuncts_nonempty(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let bool_ty = graph.add_data_type(DataType::Boolean)?;
    let and_sym = graph.intern_symbol("and")?;
    match sail_plan_core::rewrite::combine_conjuncts(graph, conjuncts, bool_ty, and_sym, origin)? {
        Some(expr) => Ok(expr),
        None => Err(sail_plan_core::error::PlanError::ConstraintViolation { origin }),
    }
}
