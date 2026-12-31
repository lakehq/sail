// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/window_topn.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, CastExpression, ColumnReference, DataType, Deferred, ExpressionId,
    ExpressionKind, Origin, PartitionedTopK, PlanGraph, Project, Relation, RelationId,
    RelationKind, RelationSchema, SelectItem, SortOrderExpression, WindowRelation, WindowSpec,
    WindowTopNKind, expressions_equal_bound,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    find_function_primitive_name, integer_literal_value, remap_relation_children,
};

/// Rewrites `Filter(rn <= K) -> [Project] -> Window(ROW_NUMBER/RANK/DENSE_RANK PARTITION BY ...
/// ORDER BY ...)` into a `PartitionedTopK` operator, eliminating the full sort and filter.
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
    ),
    preserves(),
)]
pub struct WindowTopN;

impl WindowTopN {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_window_topn {
            return Ok(graph);
        }
        let mut rewriter = WindowTopNRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct WindowTopNRewriter;

impl RelationRewriter for WindowTopNRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Filter(filter) = &relation.kind {
            let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
            if let Some(rewritten) =
                try_rewrite_window_topn(graph, mapped_input, filter.predicate, origin)?
            {
                return Ok(rewritten);
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn find_window_attr_index(
    window_schema: &RelationSchema,
    input_col_count: usize,
    item_count: usize,
    window_attr: AttributeId,
) -> Option<usize> {
    let mut found: Option<usize> = None;
    let mut i = 0usize;
    while found.is_none() && i < item_count {
        let eq = window_schema.attributes[input_col_count + i].id == window_attr;
        found = if eq { Some(i) } else { None };
        i += 1;
    }
    found
}

fn parse_ranking_window_item(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(WindowTopNKind, Vec<ExpressionId>, Vec<SortOrderExpression>)> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Window(w_expr) = &expr.kind else {
        return None;
    };
    let fn_expr = graph.expression(w_expr.function)?;
    let ExpressionKind::FunctionCall(call) = &fn_expr.kind else {
        return None;
    };
    if !call.arguments.is_empty() || call.is_distinct || call.filter.is_some() {
        return None;
    }
    let prim = find_function_primitive_name(graph, w_expr.function)?;
    let kind = match prim {
        "spark.win.row_number" => WindowTopNKind::RowNumber,
        "spark.win.rank" => WindowTopNKind::Rank,
        "spark.win.dense_rank" => WindowTopNKind::DenseRank,
        _ => return None,
    };
    let WindowSpec::Inline {
        partition_by: spec_part_by,
        order_by: spec_order_by,
        ..
    } = &w_expr.spec
    else {
        return None;
    };
    if spec_part_by.is_empty() || spec_order_by.is_empty() {
        return None;
    }
    Some((kind, spec_part_by.clone(), spec_order_by.clone()))
}

fn extract_uniform_ranking_spec(
    graph: &PlanGraph,
    window: &WindowRelation,
    matched_idx: usize,
) -> Option<(Vec<ExpressionId>, Vec<SortOrderExpression>, WindowTopNKind)> {
    let mut first_partition_by: Option<Vec<ExpressionId>> = None;
    let mut first_order_by: Option<Vec<SortOrderExpression>> = None;
    let mut matched_kind: Option<WindowTopNKind> = None;
    let mut ok = true;
    let mut idx = 0usize;
    while ok && idx < window.items.len() {
        match parse_ranking_window_item(graph, window.items[idx].expression) {
            Some((kind, spec_part_by, spec_order_by)) => {
                match (&first_partition_by, &first_order_by) {
                    (None, None) => {
                        first_partition_by = Some(spec_part_by);
                        first_order_by = Some(spec_order_by);
                    }
                    (Some(pb), Some(ob)) => {
                        let same_p =
                            expr_slices_equal(graph, pb.as_slice(), spec_part_by.as_slice());
                        let same_o =
                            sort_slices_equal(graph, ob.as_slice(), spec_order_by.as_slice());
                        ok = same_p & same_o;
                    }
                    _ => ok = false,
                }
                if ok && idx == matched_idx {
                    matched_kind = Some(kind);
                }
            }
            None => ok = false,
        }
        idx += 1;
    }
    if !ok {
        return None;
    }
    match (first_partition_by, first_order_by, matched_kind) {
        (Some(pb), Some(ob), Some(kind)) => Some((pb, ob, kind)),
        _ => None,
    }
}

fn expr_in_list(graph: &PlanGraph, needle: ExpressionId, list: &[ExpressionId]) -> bool {
    let mut found = false;
    let mut p = 0usize;
    while !found && p < list.len() {
        found = expressions_equal_bound(graph, needle, list[p]);
        p += 1;
    }
    found
}

fn filter_effective_order_by(
    graph: &PlanGraph,
    order_by: &[SortOrderExpression],
    partition_by: &[ExpressionId],
) -> Vec<SortOrderExpression> {
    let mut effective_order = Vec::new();
    let mut o = 0usize;
    while o < order_by.len() {
        let item = &order_by[o];
        if !expr_in_list(graph, item.expression, partition_by) {
            effective_order.push(*item);
        }
        o += 1;
    }
    effective_order
}

fn try_rewrite_window_topn(
    graph: &mut PlanGraph,
    filter_input: RelationId,
    predicate: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Some((target_attr, fetch)) = extract_ranking_bound(graph, predicate) else {
        return Ok(None);
    };
    if fetch == 0 {
        return Ok(None);
    }

    let (mid_project, window_id, window_attr) =
        match unwrap_to_window(graph, filter_input, target_attr) {
            Some(found) => found,
            None => return Ok(None),
        };

    let Some(window_rel) = graph.relation(window_id).cloned() else {
        return Ok(None);
    };
    let RelationKind::Window(window) = window_rel.kind else {
        return Ok(None);
    };
    let Deferred::Ready(window_schema) = window_rel.schema else {
        return Ok(None);
    };
    let window_input_schema = graph.require_relation_schema(window.input, origin)?.clone();
    let input_col_count = window_input_schema.attributes.len();

    if window.items.is_empty()
        || window_schema.attributes.len() != input_col_count + window.items.len()
    {
        return Ok(None);
    }

    let Some(matched_idx) = find_window_attr_index(
        &window_schema,
        input_col_count,
        window.items.len(),
        window_attr,
    ) else {
        return Ok(None);
    };

    let Some((partition_by, order_by, function_kind)) =
        extract_uniform_ranking_spec(graph, &window, matched_idx)
    else {
        return Ok(None);
    };

    let effective_order =
        filter_effective_order_by(graph, order_by.as_slice(), partition_by.as_slice());
    if effective_order.is_empty() {
        return Ok(None);
    }

    let replacement = if window.items.len() == 1 {
        let output_attr = window_schema.attributes[input_col_count].clone();
        graph.add_relation_detached(Relation {
            kind: RelationKind::PartitionedTopK(PartitionedTopK {
                input: window.input,
                function: function_kind,
                partition_by,
                order_by: effective_order,
                fetch,
                emit_rank_column: Some(output_attr.field.name),
            }),
            schema: Deferred::Ready(window_schema),
            origin,
        })?
    } else {
        let topk = graph.add_relation_detached(Relation {
            kind: RelationKind::PartitionedTopK(PartitionedTopK {
                input: window.input,
                function: function_kind,
                partition_by,
                order_by: effective_order,
                fetch,
                emit_rank_column: None,
            }),
            schema: Deferred::Ready(window_input_schema),
            origin,
        })?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Window(WindowRelation {
                input: topk,
                items: window.items,
            }),
            schema: Deferred::Ready(window_schema),
            origin: window_rel.origin,
        })?
    };

    if let Some((proj_items, proj_schema, proj_origin)) = mid_project {
        let new_proj = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: replacement,
                items: proj_items,
            }),
            schema: Deferred::Ready(proj_schema),
            origin: proj_origin,
        })?;
        Ok(Some(new_proj))
    } else {
        Ok(Some(replacement))
    }
}

fn extract_ranking_bound(graph: &PlanGraph, predicate: ExpressionId) -> Option<(AttributeId, u64)> {
    let expr = graph.expression(predicate)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    if let Some(attr) = unwrap_ranking_column(graph, left)
        && let Some(val) = integer_literal_value(graph, right)
    {
        return match operator {
            BinaryOperator::LessThanOrEqual if val >= 1 => Some((attr, val as u64)),
            BinaryOperator::LessThan if val >= 2 => Some((attr, (val - 1) as u64)),
            _ => None,
        };
    }
    if let Some(attr) = unwrap_ranking_column(graph, right)
        && let Some(val) = integer_literal_value(graph, left)
    {
        return match operator {
            BinaryOperator::GreaterThanOrEqual if val >= 1 => Some((attr, val as u64)),
            BinaryOperator::GreaterThan if val >= 2 => Some((attr, (val - 1) as u64)),
            _ => None,
        };
    }
    None
}

fn unwrap_ranking_column(graph: &PlanGraph, expr_id: ExpressionId) -> Option<AttributeId> {
    let mut current = expr_id;
    let mut depth = 0usize;
    while depth < 8 {
        depth += 1;
        let expr = graph.expression(current)?;
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attr)) => return Some(*attr),
            ExpressionKind::Cast(CastExpression {
                expression,
                target_type,
                ..
            }) => {
                let target_dt = graph.data_type(*target_type)?;
                if matches!(
                    target_dt,
                    DataType::Int32 | DataType::Int64 | DataType::UInt32 | DataType::UInt64
                ) {
                    current = *expression;
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
    None
}

type MidProjectInfo = (Vec<SelectItem>, RelationSchema, Origin);

fn unwrap_to_window(
    graph: &PlanGraph,
    start: RelationId,
    target_attr: AttributeId,
) -> Option<(Option<MidProjectInfo>, RelationId, AttributeId)> {
    let rel = graph.relation(start)?;
    match &rel.kind {
        RelationKind::Window(_) => Some((None, start, target_attr)),
        RelationKind::Project(project) => {
            let Deferred::Ready(proj_schema) = &rel.schema else {
                return None;
            };
            let mut src_attr = None;
            let mut i = 0usize;
            while i < proj_schema.attributes.len() && i < project.items.len() {
                if proj_schema.attributes[i].id == target_attr {
                    if let SelectItem::Expression { expression, .. } = &project.items[i]
                        && let Some(expr) = graph.expression(*expression)
                        && let ExpressionKind::Column(ColumnReference::Resolved(a)) = expr.kind
                    {
                        src_attr = Some(a);
                    }
                    break;
                }
                i += 1;
            }
            let src_attr = src_attr?;
            let child_rel = graph.relation(project.input)?;
            if matches!(child_rel.kind, RelationKind::Window(_)) {
                Some((
                    Some((project.items.clone(), proj_schema.clone(), rel.origin)),
                    project.input,
                    src_attr,
                ))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn expr_slices_equal(graph: &PlanGraph, a: &[ExpressionId], b: &[ExpressionId]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        if !expressions_equal_bound(graph, a[i], b[i]) {
            return false;
        }
        i += 1;
    }
    true
}

fn sort_slices_equal(
    graph: &PlanGraph,
    a: &[SortOrderExpression],
    b: &[SortOrderExpression],
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        if a[i].ascending != b[i].ascending
            || a[i].nulls_first != b[i].nulls_first
            || !expressions_equal_bound(graph, a[i].expression, b[i].expression)
        {
            return false;
        }
        i += 1;
    }
    true
}
