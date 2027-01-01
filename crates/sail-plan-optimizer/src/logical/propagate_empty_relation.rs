// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/propagate_empty_relation.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Distinct, JoinKind, PlanGraph, Project, Relation, RelationId, RelationKind, SetOpKind,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::eliminate_join::project_surviving_with_nulls;
use crate::logical::helpers::{
    make_empty_relation, make_resolved_column, remap_relation_children, subtree_has_side_effects,
};

/// Propagates zero-row `Empty` relations upward through operators that produce zero rows when
/// their inputs are empty.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct PropagateEmptyRelation;

impl PropagateEmptyRelation {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = PropagateEmptyRelationRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for PropagateEmptyRelation {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct PropagateEmptyRelationRewriter {
    changed: bool,
}

fn is_zero_row_empty(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(rel) => match rel.kind {
            RelationKind::Empty(empty) => !empty.produce_one_row,
            _ => false,
        },
        None => false,
    }
}

impl RelationRewriter for PropagateEmptyRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        let Deferred::Ready(schema) = relation.schema.clone() else {
            return remap_relation_children(graph, id, relation, mapped);
        };
        match &relation.kind {
            RelationKind::Filter(_)
            | RelationKind::Project(_)
            | RelationKind::SubqueryAlias(_)
            | RelationKind::Sort(_)
            | RelationKind::Limit(_)
            | RelationKind::LocalLimit(_)
            | RelationKind::Distinct(_)
            | RelationKind::Window(_)
            | RelationKind::Generate(_)
            | RelationKind::Repartition(_)
            | RelationKind::Sample(_)
            | RelationKind::Tail(_)
            | RelationKind::MonotonicId(_)
            | RelationKind::SparkPartitionId(_)
            | RelationKind::SeededRandom(_) => {
                if let Some(child_id) = relation.kind.single_input() {
                    let mapped_child = require_mapped_relation(mapped, child_id, origin)?;
                    if is_zero_row_empty(graph, mapped_child) {
                        self.changed = true;
                        return make_empty_relation(graph, schema, false, origin);
                    }
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            RelationKind::Aggregate(agg) => {
                let mapped_child = require_mapped_relation(mapped, agg.input, origin)?;
                // Only grouped aggregates without grouping sets produce 0 rows on empty input.
                let has_grouping_set = grouping_has_grouping_set(graph, agg.grouping.as_slice());
                if !agg.grouping.is_empty()
                    && !has_grouping_set
                    && is_zero_row_empty(graph, mapped_child)
                {
                    self.changed = true;
                    return make_empty_relation(graph, schema, false, origin);
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let left_empty = is_zero_row_empty(graph, left);
                let right_empty = is_zero_row_empty(graph, right);
                if (left_empty || right_empty)
                    && !subtree_has_side_effects(graph, left)
                    && !subtree_has_side_effects(graph, right)
                {
                    match join.kind {
                        JoinKind::Inner
                        | JoinKind::Cross
                        | JoinKind::LeftSemi
                        | JoinKind::RightSemi => {
                            self.changed = true;
                            return make_empty_relation(graph, schema, false, origin);
                        }
                        JoinKind::LeftAnti => {
                            if left_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if right_empty && graph.relation_schema(left) == Some(&schema) {
                                self.changed = true;
                                return Ok(left);
                            }
                        }
                        JoinKind::RightAnti => {
                            if right_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if left_empty && graph.relation_schema(right) == Some(&schema) {
                                self.changed = true;
                                return Ok(right);
                            }
                        }
                        JoinKind::LeftOuter => {
                            if left_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if right_empty
                                && let Some(proj) = project_surviving_with_nulls(
                                    graph, left, true, &schema, origin,
                                )?
                            {
                                self.changed = true;
                                return Ok(proj);
                            }
                        }
                        JoinKind::RightOuter => {
                            if right_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if left_empty
                                && let Some(proj) = project_surviving_with_nulls(
                                    graph, right, false, &schema, origin,
                                )?
                            {
                                self.changed = true;
                                return Ok(proj);
                            }
                        }
                        JoinKind::FullOuter => {
                            if left_empty && right_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if left_empty
                                && let Some(proj) = project_surviving_with_nulls(
                                    graph, right, false, &schema, origin,
                                )?
                            {
                                self.changed = true;
                                return Ok(proj);
                            }
                            if right_empty
                                && let Some(proj) = project_surviving_with_nulls(
                                    graph, left, true, &schema, origin,
                                )?
                            {
                                self.changed = true;
                                return Ok(proj);
                            }
                        }
                        JoinKind::LeftMark | JoinKind::RightMark => {}
                    }
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            RelationKind::SetOperation(op) => {
                let left = require_mapped_relation(mapped, op.left, origin)?;
                let right = require_mapped_relation(mapped, op.right, origin)?;
                let left_empty = is_zero_row_empty(graph, left);
                let right_empty = is_zero_row_empty(graph, right);
                if (left_empty || right_empty)
                    && !subtree_has_side_effects(graph, left)
                    && !subtree_has_side_effects(graph, right)
                {
                    match op.kind {
                        SetOpKind::Intersect => {
                            self.changed = true;
                            return make_empty_relation(graph, schema, false, origin);
                        }
                        SetOpKind::Except => {
                            if left_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if right_empty
                                && let Some(projected) =
                                    align_set_op_branch(graph, left, &schema, !op.is_all, origin)?
                            {
                                self.changed = true;
                                return Ok(projected);
                            }
                        }
                        SetOpKind::Union => {
                            if left_empty && right_empty {
                                self.changed = true;
                                return make_empty_relation(graph, schema, false, origin);
                            }
                            if left_empty
                                && let Some(projected) =
                                    align_set_op_branch(graph, right, &schema, !op.is_all, origin)?
                            {
                                self.changed = true;
                                return Ok(projected);
                            }
                            if right_empty
                                && let Some(projected) =
                                    align_set_op_branch(graph, left, &schema, !op.is_all, origin)?
                            {
                                self.changed = true;
                                return Ok(projected);
                            }
                        }
                    }
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn grouping_has_grouping_set(
    graph: &PlanGraph,
    grouping: &[sail_plan_core::graph::ExpressionId],
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < grouping.len() {
        if let Some(expr) = graph.expression(grouping[i])
            && matches!(
                expr.kind,
                sail_plan_core::graph::ExpressionKind::GroupingSet(_)
            )
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn build_aligned_projection_items(
    graph: &mut PlanGraph,
    branch_schema: &sail_plan_core::graph::RelationSchema,
    origin: sail_plan_core::graph::Origin,
) -> PlanResult<alloc::vec::Vec<sail_plan_core::graph::SelectItem>> {
    let mut items = alloc::vec::Vec::with_capacity(branch_schema.attributes.len());
    let mut k = 0usize;
    while k < branch_schema.attributes.len() {
        let col = make_resolved_column(graph, &branch_schema.attributes[k], origin)?;
        items.push(sail_plan_core::graph::SelectItem::Expression {
            expression: col,
            alias: None,
            metadata: None,
        });
        k += 1;
    }
    Ok(items)
}

fn fields_match_type_and_nullability(
    a: &sail_plan_core::graph::Field,
    b: &sail_plan_core::graph::Field,
) -> bool {
    let same_ty = a.data_type == b.data_type;
    let same_null = a.nullable == b.nullable;
    same_ty & same_null
}

fn align_set_op_branch(
    graph: &mut PlanGraph,
    branch: RelationId,
    target_schema: &sail_plan_core::graph::RelationSchema,
    add_distinct: bool,
    origin: sail_plan_core::graph::Origin,
) -> PlanResult<Option<RelationId>> {
    let Some(branch_schema) = graph.relation_schema(branch).cloned() else {
        return Ok(None);
    };
    if branch_schema.attributes.len() != target_schema.attributes.len() {
        return Ok(None);
    }
    let mut compatible = true;
    let mut i = 0usize;
    while compatible && i < target_schema.attributes.len() {
        compatible = fields_match_type_and_nullability(
            &branch_schema.attributes[i].field,
            &target_schema.attributes[i].field,
        );
        i += 1;
    }
    if !compatible {
        return Ok(None);
    }
    let mut current = if &branch_schema == target_schema {
        branch
    } else {
        let items = build_aligned_projection_items(graph, &branch_schema, origin)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: branch,
                items,
            }),
            schema: Deferred::Ready(target_schema.clone()),
            origin,
        })?
    };
    if add_distinct {
        current = graph.add_relation_detached(Relation {
            kind: RelationKind::Distinct(Distinct {
                input: current,
                on_expressions: None,
            }),
            schema: Deferred::Ready(target_schema.clone()),
            origin,
        })?;
    }
    Ok(Some(current))
}
