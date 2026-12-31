// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AggregateMode, AttributeId, ColumnReference, Deferred, ExpressionKind, Join, JoinKeyPair,
    JoinKind, JoinPartitionMode, JoinStrategy, PlanGraph, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{aggregate_has_grouping_sets, estimate_relation_stats};

/// Prefers an aggregated filtering input as the build side of a partitioned `LeftSemi` join
/// when statistics cannot distinguish build costs, swapping it to `RightSemi`.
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
pub struct SelectSemiJoinBuildSide;

impl SelectSemiJoinBuildSide {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_join_reorder {
            return Ok(graph);
        }
        let mut rewriter = SelectSemiJoinBuildSideRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct SelectSemiJoinBuildSideRewriter;

impl RelationRewriter for SelectSemiJoinBuildSideRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Join(join) = &relation.kind
            && join.kind == JoinKind::LeftSemi
            && let Deferred::Ready(JoinStrategy::Hash {
                mode: JoinPartitionMode::Partitioned,
                projection,
            }) = &join.strategy
            && let Deferred::Ready(cond) = &join.condition
            && !cond.null_aware
            && !cond.equi_keys.is_empty()
        {
            let left = require_mapped_relation(mapped, join.left, origin)?;
            let right = require_mapped_relation(mapped, join.right, origin)?;
            if let Some(right_key_attrs) = extract_right_key_attrs(graph, cond.equi_keys.as_slice())
                && is_grouped_on_attrs(graph, right, right_key_attrs.as_slice())
            {
                let left_stats = estimate_relation_stats(graph, left);
                let right_stats = estimate_relation_stats(graph, right);
                let inconclusive = match (left_stats.total_byte_size, right_stats.total_byte_size) {
                    (Some(l), Some(r)) => l == r,
                    _ => match (left_stats.num_rows, right_stats.num_rows) {
                        (Some(l), Some(r)) => l == r,
                        _ => true,
                    },
                };
                if inconclusive {
                    let mut swapped_keys = Vec::with_capacity(cond.equi_keys.len());
                    let mut i = 0usize;
                    while i < cond.equi_keys.len() {
                        swapped_keys.push(JoinKeyPair {
                            left: cond.equi_keys[i].right,
                            right: cond.equi_keys[i].left,
                            null_safe: cond.equi_keys[i].null_safe,
                        });
                        i += 1;
                    }
                    let mut new_cond = cond.clone();
                    new_cond.equi_keys = swapped_keys;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(Join {
                            left: right,
                            right: left,
                            kind: JoinKind::RightSemi,
                            condition: Deferred::Ready(new_cond),
                            join_data_type: join.join_data_type,
                            strategy: Deferred::Ready(JoinStrategy::Hash {
                                mode: JoinPartitionMode::Partitioned,
                                projection: projection.clone(),
                            }),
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

fn extract_right_key_attrs(graph: &PlanGraph, keys: &[JoinKeyPair]) -> Option<Vec<AttributeId>> {
    let mut attrs = Vec::with_capacity(keys.len());
    let mut i = 0usize;
    while i < keys.len() {
        let expr = graph.expression(keys[i].right)?;
        let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind else {
            return None;
        };
        attrs.push(attr_id);
        i += 1;
    }
    Some(attrs)
}

fn attr_in_group_prefix(schema: &RelationSchema, num_groups: usize, target: AttributeId) -> bool {
    let mut found = false;
    let mut g = 0usize;
    while !found && g < num_groups {
        found = schema.attributes[g].id == target;
        g += 1;
    }
    found
}

fn attr_in_slice(slice: &[AttributeId], target: AttributeId) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < slice.len() {
        found = slice[i] == target;
        i += 1;
    }
    found
}

fn aggregate_matches_target_attrs(
    graph: &PlanGraph,
    agg: &sail_plan_core::graph::Aggregate,
    schema: &RelationSchema,
    target_attrs: &[AttributeId],
) -> bool {
    let valid_mode = matches!(
        agg.mode,
        AggregateMode::Single
            | AggregateMode::SinglePartitioned
            | AggregateMode::Final
            | AggregateMode::FinalPartitioned
    );
    if !valid_mode || aggregate_has_grouping_sets(graph, agg) || agg.grouping.is_empty() {
        return false;
    }
    let num_groups = agg.grouping.len();
    if !agg.with_grouping_expressions || schema.attributes.len() < num_groups {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < target_attrs.len() {
        ok = attr_in_group_prefix(schema, num_groups, target_attrs[i]);
        i += 1;
    }
    let mut g = 0usize;
    while ok && g < num_groups {
        ok = attr_in_slice(target_attrs, schema.attributes[g].id);
        g += 1;
    }
    ok
}

fn resolve_projected_source_attr(
    graph: &PlanGraph,
    project: &sail_plan_core::graph::Project,
    schema: &RelationSchema,
    target: AttributeId,
) -> Option<AttributeId> {
    let mut found: Option<AttributeId> = None;
    let mut j = 0usize;
    while found.is_none() && j < schema.attributes.len() && j < project.items.len() {
        if schema.attributes[j].id == target
            && let SelectItem::Expression { expression, .. } = project.items[j]
            && let Some(expr) = graph.expression(expression)
            && let ExpressionKind::Column(ColumnReference::Resolved(src)) = expr.kind
        {
            found = Some(src);
        }
        j += 1;
    }
    found
}

fn remap_attrs_through_project(
    graph: &PlanGraph,
    project: &sail_plan_core::graph::Project,
    schema: &RelationSchema,
    target_attrs: &[AttributeId],
) -> Option<Vec<AttributeId>> {
    let mut next_attrs = Vec::with_capacity(target_attrs.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < target_attrs.len() {
        match resolve_projected_source_attr(graph, project, schema, target_attrs[i]) {
            Some(a) => next_attrs.push(a),
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(next_attrs) } else { None }
}

fn is_grouped_on_attrs(graph: &PlanGraph, id: RelationId, attrs: &[AttributeId]) -> bool {
    let mut current = id;
    let mut target_attrs = attrs.to_vec();
    let mut steps = 0usize;
    let limit = graph.relations().len();
    let mut result: Option<bool> = None;
    while result.is_none() && steps < limit {
        steps += 1;
        match graph.relation(current) {
            Some(rel) => match &rel.kind {
                RelationKind::Aggregate(agg) => match &rel.schema {
                    Deferred::Ready(schema) => {
                        result = Some(aggregate_matches_target_attrs(
                            graph,
                            agg,
                            schema,
                            target_attrs.as_slice(),
                        ));
                    }
                    Deferred::Pending(_) => result = Some(false),
                },
                RelationKind::Project(project) => match &rel.schema {
                    Deferred::Ready(schema) => {
                        match remap_attrs_through_project(
                            graph,
                            project,
                            schema,
                            target_attrs.as_slice(),
                        ) {
                            Some(next_attrs) => {
                                target_attrs = next_attrs;
                                current = project.input;
                            }
                            None => result = Some(false),
                        }
                    }
                    Deferred::Pending(_) => result = Some(false),
                },
                RelationKind::Filter(filter) => {
                    current = filter.input;
                }
                RelationKind::Window(window) => {
                    current = window.input;
                }
                RelationKind::Sort(sort) => {
                    current = sort.input;
                }
                RelationKind::SubqueryAlias(alias) => {
                    current = alias.input;
                }
                RelationKind::OutputRequirement(req) => {
                    current = req.input;
                }
                _ => result = Some(false),
            },
            None => result = Some(false),
        }
    }
    result.unwrap_or(false)
}
