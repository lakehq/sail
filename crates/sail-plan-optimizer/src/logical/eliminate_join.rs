// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_join.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Join, JoinKind, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    boolean_literal_value, is_null_literal, make_empty_relation, make_null_literal,
    make_resolved_column, remap_relation_children, subtree_has_side_effects,
};

/// Eliminates joins whose condition is statically `false` or `NULL`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateJoin;

impl EliminateJoin {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateJoinRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateJoin {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateJoinRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateJoinRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let Deferred::Ready(cond) = &join.condition else {
                    return remap_relation_children(
                        graph,
                        id,
                        Relation {
                            kind: RelationKind::Join(join),
                            schema: relation.schema,
                            origin,
                        },
                        mapped,
                    );
                };
                let is_false_cond = match cond.filter {
                    Some(f) => {
                        boolean_literal_value(graph, f) == Some(false) || is_null_literal(graph, f)
                    }
                    None => false,
                };
                if is_false_cond && !cond.null_aware {
                    let left_effects = subtree_has_side_effects(graph, left);
                    let right_effects = subtree_has_side_effects(graph, right);
                    if !left_effects
                        && !right_effects
                        && let Deferred::Ready(schema) = &relation.schema
                    {
                        match join.kind {
                            JoinKind::Inner
                            | JoinKind::Cross
                            | JoinKind::LeftSemi
                            | JoinKind::RightSemi => {
                                self.changed = true;
                                return make_empty_relation(graph, schema.clone(), false, origin);
                            }
                            JoinKind::LeftAnti => {
                                if graph.relation_schema(left) == Some(schema) {
                                    self.changed = true;
                                    return Ok(left);
                                }
                            }
                            JoinKind::RightAnti => {
                                if graph.relation_schema(right) == Some(schema) {
                                    self.changed = true;
                                    return Ok(right);
                                }
                            }
                            JoinKind::LeftOuter => {
                                if let Some(proj) =
                                    project_surviving_with_nulls(graph, left, true, schema, origin)?
                                {
                                    self.changed = true;
                                    return Ok(proj);
                                }
                            }
                            JoinKind::RightOuter => {
                                if let Some(proj) = project_surviving_with_nulls(
                                    graph, right, false, schema, origin,
                                )? {
                                    self.changed = true;
                                    return Ok(proj);
                                }
                            }
                            JoinKind::FullOuter | JoinKind::LeftMark | JoinKind::RightMark => {}
                        }
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: join.condition,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn surviving_slot_compatible(
    surviving_schema: &RelationSchema,
    surviving_is_left: bool,
    join_schema: &RelationSchema,
    i: usize,
) -> bool {
    let surviving_len = surviving_schema.attributes.len();
    let total_len = join_schema.attributes.len();
    let out_attr = &join_schema.attributes[i];
    let src_idx = if surviving_is_left {
        if i < surviving_len { Some(i) } else { None }
    } else {
        let offset = total_len - surviving_len;
        if i >= offset { Some(i - offset) } else { None }
    };
    match src_idx {
        Some(idx) => {
            let attr = &surviving_schema.attributes[idx];
            let same_ty = attr.field.data_type == out_attr.field.data_type;
            let same_null = attr.field.nullable == out_attr.field.nullable;
            same_ty & same_null
        }
        None => out_attr.field.nullable,
    }
}

fn can_project_surviving_with_nulls(
    surviving_schema: &RelationSchema,
    surviving_is_left: bool,
    join_schema: &RelationSchema,
) -> bool {
    let surviving_len = surviving_schema.attributes.len();
    let total_len = join_schema.attributes.len();
    if surviving_len > total_len {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < total_len {
        ok = surviving_slot_compatible(surviving_schema, surviving_is_left, join_schema, i);
        i += 1;
    }
    ok
}

fn build_surviving_with_nulls_items(
    graph: &mut PlanGraph,
    surviving_schema: &RelationSchema,
    surviving_is_left: bool,
    join_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let surviving_len = surviving_schema.attributes.len();
    let total_len = join_schema.attributes.len();
    let mut items = Vec::with_capacity(total_len);
    let mut i = 0usize;
    while i < total_len {
        let out_attr = &join_schema.attributes[i];
        let src_attr = if surviving_is_left {
            if i < surviving_len {
                Some(&surviving_schema.attributes[i])
            } else {
                None
            }
        } else {
            let offset = total_len - surviving_len;
            if i >= offset {
                Some(&surviving_schema.attributes[i - offset])
            } else {
                None
            }
        };
        let expr_id = match src_attr {
            Some(attr) => make_resolved_column(graph, attr, origin)?,
            None => make_null_literal(graph, out_attr.field.clone(), origin)?,
        };
        items.push(SelectItem::Expression {
            expression: expr_id,
            alias: None,
            metadata: None,
        });
        i += 1;
    }
    Ok(items)
}

/// Projects `surviving` columns alongside typed `NULL` literals for the eliminated side.
pub(crate) fn project_surviving_with_nulls(
    graph: &mut PlanGraph,
    surviving: RelationId,
    surviving_is_left: bool,
    join_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Some(surviving_schema) = graph.relation_schema(surviving).cloned() else {
        return Ok(None);
    };
    if !can_project_surviving_with_nulls(&surviving_schema, surviving_is_left, join_schema) {
        return Ok(None);
    }
    let items = build_surviving_with_nulls_items(
        graph,
        &surviving_schema,
        surviving_is_left,
        join_schema,
        origin,
    )?;
    let rel_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: surviving,
            items,
        }),
        schema: Deferred::Ready(join_schema.clone()),
        origin,
    })?;
    Ok(Some(rel_id))
}
