// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_outer_join.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, ColumnReference, Deferred, ExpressionId, ExpressionKind, Filter,
    Join, JoinKind, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema,
    SelectItem, UnaryOperator,
};
use sail_plan_core::rewrite::{
    RelationRewriter, require_mapped_relation, rewrite_relations, split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{remap_relation_children, substitute_attribute_expressions};

/// Simplifies `LeftOuter`, `RightOuter`, and `FullOuter` joins to `Inner`/`LeftOuter`/`RightOuter`
/// when an enclosing `Filter` rejects rows where the null-producing side is all `NULL`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateOuterJoin;

impl EliminateOuterJoin {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateOuterJoinRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateOuterJoin {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateOuterJoinRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateOuterJoinRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                if let Some(rebuilt_input) =
                    self.try_simplify_below_filter(graph, mapped_input, filter.predicate)?
                {
                    self.changed = true;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: rebuilt_input,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: filter.predicate,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn peel_projects_to_join(
    graph: &mut PlanGraph,
    input_id: RelationId,
    predicate: ExpressionId,
) -> PlanResult<Option<(RelationId, ExpressionId, Vec<RelationId>)>> {
    let mut rewritten_pred = predicate;
    let mut proj_chain: Vec<RelationId> = Vec::new();
    let mut current = input_id;
    let mut found_join: Option<RelationId> = None;
    let mut keep_going = true;

    while keep_going {
        match graph.relation(current).cloned() {
            Some(rel) => match &rel.kind {
                RelationKind::Project(project) => match &rel.schema {
                    Deferred::Ready(proj_schema) => {
                        let subst = build_project_substitution(project, proj_schema);
                        rewritten_pred = substitute_attribute_expressions(
                            graph,
                            rewritten_pred,
                            subst.as_slice(),
                        )?;
                        proj_chain.push(current);
                        current = project.input;
                    }
                    Deferred::Pending(_) => keep_going = false,
                },
                RelationKind::Join(_) => {
                    found_join = Some(current);
                    keep_going = false;
                }
                _ => keep_going = false,
            },
            None => keep_going = false,
        }
    }

    match found_join {
        Some(join_id) => Ok(Some((join_id, rewritten_pred, proj_chain))),
        None => Ok(None),
    }
}

fn rewrap_project_chain(
    graph: &mut PlanGraph,
    mut rebuilt: RelationId,
    proj_chain: &[RelationId],
) -> PlanResult<Option<RelationId>> {
    let mut ok = true;
    let mut i = proj_chain.len();
    while ok && i > 0 {
        i -= 1;
        match graph.relation(proj_chain[i]).cloned() {
            Some(proj_rel) => match proj_rel.kind {
                RelationKind::Project(project) => {
                    rebuilt = graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: rebuilt,
                            items: project.items,
                        }),
                        schema: proj_rel.schema,
                        origin: proj_rel.origin,
                    })?;
                }
                _ => ok = false,
            },
            None => ok = false,
        }
    }
    if ok { Ok(Some(rebuilt)) } else { Ok(None) }
}

impl EliminateOuterJoinRewriter {
    fn try_simplify_below_filter(
        &self,
        graph: &mut PlanGraph,
        input_id: RelationId,
        predicate: ExpressionId,
    ) -> PlanResult<Option<RelationId>> {
        let Some((join_id, rewritten_pred, proj_chain)) =
            peel_projects_to_join(graph, input_id, predicate)?
        else {
            return Ok(None);
        };

        let Some(join_rel) = graph.relation(join_id).cloned() else {
            return Ok(None);
        };
        let RelationKind::Join(join) = join_rel.kind else {
            return Ok(None);
        };
        if !matches!(
            join.kind,
            JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::FullOuter
        ) {
            return Ok(None);
        }

        let left_schema = graph
            .require_relation_schema(join.left, join_rel.origin)?
            .clone();
        let right_schema = graph
            .require_relation_schema(join.right, join_rel.origin)?
            .clone();

        let (rejects_left, rejects_right) =
            detect_null_rejecting_sides(graph, rewritten_pred, &left_schema, &right_schema)?;

        let Some(new_kind) = simplify_outer_join_kind(join.kind, rejects_left, rejects_right)
        else {
            return Ok(None);
        };

        let rebuilt = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: join.left,
                right: join.right,
                kind: new_kind,
                condition: join.condition,
                join_data_type: join.join_data_type,
                strategy: Deferred::pending(),
            }),
            schema: join_rel.schema,
            origin: join_rel.origin,
        })?;

        rewrap_project_chain(graph, rebuilt, proj_chain.as_slice())
    }
}

fn simplify_outer_join_kind(
    kind: JoinKind,
    rejects_left: bool,
    rejects_right: bool,
) -> Option<JoinKind> {
    match (kind, rejects_left, rejects_right) {
        (JoinKind::LeftOuter, _, true) => Some(JoinKind::Inner),
        (JoinKind::RightOuter, true, _) => Some(JoinKind::Inner),
        (JoinKind::FullOuter, true, true) => Some(JoinKind::Inner),
        (JoinKind::FullOuter, true, false) => Some(JoinKind::LeftOuter),
        (JoinKind::FullOuter, false, true) => Some(JoinKind::RightOuter),
        _ => None,
    }
}

fn build_project_substitution(
    project: &Project,
    schema: &RelationSchema,
) -> Vec<(AttributeId, ExpressionId)> {
    let mut subst = Vec::with_capacity(project.items.len());
    let mut i = 0usize;
    while i < project.items.len() && i < schema.attributes.len() {
        if let SelectItem::Expression { expression, .. } = project.items[i] {
            subst.push((schema.attributes[i].id, expression));
        }
        i += 1;
    }
    subst
}

fn detect_null_rejecting_sides(
    graph: &PlanGraph,
    predicate: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<(bool, bool)> {
    let conjuncts = split_conjuncts(graph, predicate)?;
    let mut rejects_left = false;
    let mut rejects_right = false;
    for c in conjuncts {
        if !rejects_left && is_expr_null_rejecting_for_side(graph, c, left_schema) {
            rejects_left = true;
        }
        if !rejects_right && is_expr_null_rejecting_for_side(graph, c, right_schema) {
            rejects_right = true;
        }
    }
    Ok((rejects_left, rejects_right))
}

/// Conservatively returns `true` only when `expr` is guaranteed to evaluate to `false` or `NULL`
/// whenever every column in `null_side` is `NULL`.
fn is_expr_null_rejecting_for_side(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    null_side: &RelationSchema,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull | UnaryOperator::IsTrue | UnaryOperator::IsFalse,
            expression: inner,
        } => is_null_propagating_from_side(graph, *inner, null_side),
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: inner,
        } => is_null_propagating_from_side(graph, *inner, null_side),
        ExpressionKind::Binary {
            operator:
                BinaryOperator::Equal
                | BinaryOperator::NotEqual
                | BinaryOperator::LessThan
                | BinaryOperator::LessThanOrEqual
                | BinaryOperator::GreaterThan
                | BinaryOperator::GreaterThanOrEqual
                | BinaryOperator::RegexMatch
                | BinaryOperator::RegexNotMatch,
            left,
            right,
        } => {
            is_null_propagating_from_side(graph, *left, null_side)
                || is_null_propagating_from_side(graph, *right, null_side)
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } => {
            is_expr_null_rejecting_for_side(graph, *left, null_side)
                || is_expr_null_rejecting_for_side(graph, *right, null_side)
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } => {
            is_expr_null_rejecting_for_side(graph, *left, null_side)
                && is_expr_null_rejecting_for_side(graph, *right, null_side)
        }
        ExpressionKind::InList(in_list) => {
            if in_list.negated && in_list.list.is_empty() {
                false
            } else {
                is_null_propagating_from_side(graph, in_list.expression, null_side)
            }
        }
        ExpressionKind::Like(like) => {
            is_null_propagating_from_side(graph, like.expression, null_side)
                || is_null_propagating_from_side(graph, like.pattern, null_side)
        }
        _ => is_null_propagating_from_side(graph, expr_id, null_side),
    }
}

/// Returns `true` when `expr_id` is guaranteed to evaluate to `NULL` if all columns in `null_side`
/// are `NULL`.
fn is_null_propagating_from_side(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    null_side: &RelationSchema,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
            null_side.find_attribute(*attr_id).is_some()
        }
        ExpressionKind::Cast(cast) => {
            is_null_propagating_from_side(graph, cast.expression, null_side)
        }
        ExpressionKind::GetStructField(get) => {
            is_null_propagating_from_side(graph, get.expression, null_side)
        }
        ExpressionKind::Unary {
            operator: UnaryOperator::Not | UnaryOperator::Negate | UnaryOperator::BitwiseNot,
            expression: inner,
        } => is_null_propagating_from_side(graph, *inner, null_side),
        ExpressionKind::Binary {
            operator:
                BinaryOperator::Equal
                | BinaryOperator::NotEqual
                | BinaryOperator::LessThan
                | BinaryOperator::LessThanOrEqual
                | BinaryOperator::GreaterThan
                | BinaryOperator::GreaterThanOrEqual
                | BinaryOperator::Add
                | BinaryOperator::Subtract
                | BinaryOperator::Multiply
                | BinaryOperator::Divide
                | BinaryOperator::Modulo
                | BinaryOperator::BitwiseAnd
                | BinaryOperator::BitwiseOr
                | BinaryOperator::BitwiseXor
                | BinaryOperator::BitwiseShiftLeft
                | BinaryOperator::BitwiseShiftRight
                | BinaryOperator::StringConcat,
            left,
            right,
        } => {
            is_null_propagating_from_side(graph, *left, null_side)
                || is_null_propagating_from_side(graph, *right, null_side)
        }
        _ => false,
    }
}
