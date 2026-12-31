// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/update_aggr_exprs.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, Expression, ExpressionKind, FunctionCall, PlanGraph, Relation, RelationId,
    RelationKind,
};
use sail_plan_core::properties::{Ordering, ordering_satisfies};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::provided_ordering;

/// Removes redundant per-aggregate `ORDER BY` clauses when the input relation already satisfies
/// the required sort ordering (matching DataFusion `OptimizeAggregateOrder`).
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
pub struct OptimizeAggregateOrder;

impl OptimizeAggregateOrder {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = OptimizeAggregateOrderRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct OptimizeAggregateOrderRewriter;

impl RelationRewriter for OptimizeAggregateOrderRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Aggregate(agg) = &relation.kind {
            let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
            let prov = provided_ordering(graph, mapped_input);
            if matches!(prov, Ordering::Lex(_)) {
                let mut changed = false;
                let mut new_aggs = Vec::with_capacity(agg.aggregates.len());
                let mut i = 0usize;
                while i < agg.aggregates.len() {
                    let expr_id = agg.aggregates[i];
                    if let Some(expr) = graph.expression(expr_id).cloned()
                        && let ExpressionKind::FunctionCall(call) = &expr.kind
                        && !call.order_by.is_empty()
                        && ordering_satisfies(graph, &prov, &Ordering::Lex(call.order_by.clone()))
                    {
                        changed = true;
                        let new_expr = graph.add_expression(Expression {
                            kind: ExpressionKind::FunctionCall(FunctionCall {
                                order_by: Vec::new(),
                                ..call.clone()
                            }),
                            field: expr.field,
                            properties: expr.properties,
                            origin: expr.origin,
                        })?;
                        new_aggs.push(new_expr);
                    } else {
                        new_aggs.push(expr_id);
                    }
                    i += 1;
                }
                if changed {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate {
                            input: mapped_input,
                            aggregates: new_aggs,
                            ..agg.clone()
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
