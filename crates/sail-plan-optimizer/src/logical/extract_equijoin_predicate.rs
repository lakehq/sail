// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/extract_equijoin_predicate.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind, Join,
    JoinCondition, JoinKeyPair, JoinKind, PlanGraph, Relation, RelationId, RelationKind,
    RelationSchema, SymbolId,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, combine_conjuncts, is_pure_total_expression,
    require_mapped_relation, rewrite_relations, split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{all_attrs_in_schema, remap_relation_children};

/// Extracts equality (`=`) and null-safe equality (`<=>`) predicates from `Join.condition.filter`
/// into `Join.condition.equi_keys`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct ExtractEquijoinPredicate;

impl ExtractEquijoinPredicate {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let mut rewriter = ExtractEquijoinPredicateRewriter {
            boolean_type,
            and_name,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for ExtractEquijoinPredicate {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct ExtractEquijoinPredicateRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for ExtractEquijoinPredicateRewriter {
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
                let Deferred::Ready(mut cond) = join.condition else {
                    return remap_relation_children(
                        graph,
                        id,
                        Relation {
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
                        },
                        mapped,
                    );
                };
                let Some(filter_expr) = cond.filter else {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(Join {
                            left,
                            right,
                            kind: join.kind,
                            condition: Deferred::Ready(cond),
                            join_data_type: join.join_data_type,
                            strategy: join.strategy,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                };
                if cond.null_aware {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(Join {
                            left,
                            right,
                            kind: join.kind,
                            condition: Deferred::Ready(cond),
                            join_data_type: join.join_data_type,
                            strategy: join.strategy,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let left_schema = graph.require_relation_schema(left, origin)?.clone();
                let right_schema = graph.require_relation_schema(right, origin)?.clone();
                let conjuncts = split_conjuncts(graph, filter_expr)?;
                let existing_null_safe = first_equi_key_null_safe(cond.equi_keys.as_slice());
                let (new_equi, kept) = split_equijoin_conjuncts(
                    graph,
                    conjuncts.as_slice(),
                    &left_schema,
                    &right_schema,
                    existing_null_safe,
                );
                if new_equi.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(Join {
                            left,
                            right,
                            kind: join.kind,
                            condition: Deferred::Ready(cond),
                            join_data_type: join.join_data_type,
                            strategy: join.strategy,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                self.changed = true;
                append_equi_keys(&mut cond.equi_keys, new_equi.as_slice());
                cond.filter = combine_conjuncts(
                    graph,
                    kept.as_slice(),
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let kind = if join.kind == JoinKind::Cross {
                    JoinKind::Inner
                } else {
                    join.kind
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys: cond.equi_keys,
                            filter: cond.filter,
                            null_aware: cond.null_aware,
                        }),
                        join_data_type: join.join_data_type,
                        strategy: Deferred::pending(),
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

pub(crate) fn append_equi_keys(dst: &mut Vec<JoinKeyPair>, src: &[JoinKeyPair]) {
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i]);
        i += 1;
    }
}

fn split_equijoin_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    existing_null_safe: Option<bool>,
) -> (Vec<JoinKeyPair>, Vec<ExpressionId>) {
    let mut target_null_safe = existing_null_safe;
    let mut new_equi = Vec::new();
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let conjunct = conjuncts[i];
        let mut extracted = false;
        if is_pure_total_expression(graph, conjunct)
            && let Some(pair) = try_split_equijoin_pair(graph, conjunct, left_schema, right_schema)
        {
            let compatible = match target_null_safe {
                Some(ns) => ns == pair.null_safe,
                None => {
                    target_null_safe = Some(pair.null_safe);
                    true
                }
            };
            if compatible {
                new_equi.push(pair);
                extracted = true;
            }
        }
        if !extracted {
            kept.push(conjunct);
        }
        i += 1;
    }
    (new_equi, kept)
}

fn first_equi_key_null_safe(keys: &[JoinKeyPair]) -> Option<bool> {
    if keys.is_empty() {
        None
    } else {
        Some(keys[0].null_safe)
    }
}

fn try_split_equijoin_pair(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let (null_safe, lhs, rhs) = match expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => (false, left, right),
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } => (true, left, right),
        _ => return None,
    };
    let lhs_refs = collect_referenced_attributes(graph, lhs).ok()?;
    let rhs_refs = collect_referenced_attributes(graph, rhs).ok()?;
    if lhs_refs.is_empty() || rhs_refs.is_empty() {
        return None;
    }
    if all_attrs_in_schema(lhs_refs.as_slice(), left_schema)
        && all_attrs_in_schema(rhs_refs.as_slice(), right_schema)
        && !all_attrs_in_schema(lhs_refs.as_slice(), right_schema)
        && !all_attrs_in_schema(rhs_refs.as_slice(), left_schema)
    {
        return Some(JoinKeyPair {
            left: lhs,
            right: rhs,
            null_safe,
        });
    }
    if all_attrs_in_schema(lhs_refs.as_slice(), right_schema)
        && all_attrs_in_schema(rhs_refs.as_slice(), left_schema)
        && !all_attrs_in_schema(lhs_refs.as_slice(), left_schema)
        && !all_attrs_in_schema(rhs_refs.as_slice(), right_schema)
    {
        return Some(JoinKeyPair {
            left: rhs,
            right: lhs,
            null_safe,
        });
    }
    None
}
