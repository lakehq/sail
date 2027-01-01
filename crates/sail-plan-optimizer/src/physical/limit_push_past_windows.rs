// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/limit_pushdown_past_window.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ExpressionKind, Limit, PlanGraph, Relation, RelationId, RelationKind, WindowFrameBoundary,
    WindowFrameKind, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{find_function_primitive_name, remap_relation_children};
use crate::physical::helpers::make_local_limit;

/// Pushes a `Limit` past an unpartitioned `Window` node whose window items only inspect preceding
/// or current rows (e.g., `row_number()`, `rank()`, `dense_rank()`, or `ROWS` frames bounded by
/// `CURRENT ROW`), matching DataFusion `LimitPushPastWindows`.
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
        PhysicalRequirementsMet,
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
        PhysicalRequirementsMet,
    ),
    preserves(),
)]
pub struct LimitPushPastWindows;

impl LimitPushPastWindows {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_limit_push_past_windows {
            return Ok(graph);
        }
        let mut rewriter = LimitPushPastWindowsRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct LimitPushPastWindowsRewriter;

fn is_local_limit_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(r) => matches!(r.kind, RelationKind::LocalLimit(_)),
        None => false,
    }
}

impl RelationRewriter for LimitPushPastWindowsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Limit(limit) = &relation.kind
            && let Some(fetch) = limit.resolved_fetch
        {
            let mapped_input = require_mapped_relation(mapped, limit.input, origin)?;
            let total_rows = limit.resolved_skip.unwrap_or(0).saturating_add(fetch);
            if let Some(child_rel) = graph.relation(mapped_input).cloned()
                && let RelationKind::Window(window) = &child_rel.kind
                && window_allows_limit_pushdown(graph, window)
                && !is_local_limit_relation(graph, window.input)
            {
                let limited_input = make_local_limit(graph, window.input, total_rows, origin)?;
                let new_window = graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: limited_input,
                        items: window.items.clone(),
                    }),
                    schema: child_rel.schema,
                    origin: child_rel.origin,
                })?;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: new_window,
                        skip: limit.skip,
                        fetch: limit.fetch,
                        resolved_skip: limit.resolved_skip,
                        resolved_fetch: limit.resolved_fetch,
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn window_allows_limit_pushdown(graph: &PlanGraph, window: &WindowRelation) -> bool {
    if window.items.is_empty() {
        return false;
    }
    let mut i = 0usize;
    while i < window.items.len() {
        let Some(expr) = graph.expression(window.items[i].expression) else {
            return false;
        };
        let ExpressionKind::Window(w) = &expr.kind else {
            return false;
        };
        let WindowSpec::Inline {
            partition_by,
            frame,
            ..
        } = &w.spec
        else {
            return false;
        };
        if !partition_by.is_empty() {
            return false;
        }
        let is_safe_fn = is_safe_limit_push_window_fn(graph, w.function);
        let is_safe_frame = match frame {
            Some(frame) => {
                frame.kind == WindowFrameKind::Rows
                    && matches!(
                        frame.upper,
                        WindowFrameBoundary::CurrentRow | WindowFrameBoundary::Preceding(_)
                    )
            }
            None => false,
        };
        if !is_safe_fn && !is_safe_frame {
            return false;
        }
        i += 1;
    }
    true
}

fn is_safe_limit_push_window_fn(
    graph: &PlanGraph,
    fn_expr: sail_plan_core::graph::ExpressionId,
) -> bool {
    let Some(p) = find_function_primitive_name(graph, fn_expr) else {
        return false;
    };
    matches!(
        p,
        "spark.win.row_number" | "spark.win.rank" | "spark.win.dense_rank"
    )
}
