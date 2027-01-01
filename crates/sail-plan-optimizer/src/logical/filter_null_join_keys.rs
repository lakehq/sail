// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/filter_null_join_keys.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind, ExpressionProperties,
    Field, Filter, Join, JoinKind, Origin, PlanGraph, Relation, RelationId, RelationKind, SymbolId,
    UnaryOperator, expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    RelationRewriter, combine_conjuncts, is_pure_total_expression, require_mapped_relation,
    rewrite_relations, split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;

/// Inserts `IS NOT NULL` filters on nullable equi-join keys for joins where `NULL` keys can
/// never match (`Inner`, `LeftSemi`, `RightSemi`, `LeftOuter` right side, `RightOuter` left side).
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct FilterNullJoinKeys;

impl FilterNullJoinKeys {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        if !graph.context().planning.enable_filter_null_join_keys {
            return Ok((graph, false));
        }
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let is_not_null_name = graph.intern_symbol("is_not_null")?;
        let mut rewriter = FilterNullJoinKeysRewriter {
            boolean_type,
            and_name,
            is_not_null_name,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for FilterNullJoinKeys {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct FilterNullJoinKeysRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    is_not_null_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for FilterNullJoinKeysRewriter {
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
                let mut left = require_mapped_relation(mapped, join.left, origin)?;
                let mut right = require_mapped_relation(mapped, join.right, origin)?;
                let Deferred::Ready(cond) = &join.condition else {
                    return graph.add_relation_detached(Relation {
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
                    });
                };
                if cond.equi_keys.is_empty() || cond.null_aware {
                    return graph.add_relation_detached(Relation {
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
                    });
                }
                let (filter_left, filter_right) = match join.kind {
                    JoinKind::Inner | JoinKind::Cross => (true, true),
                    JoinKind::LeftOuter => (false, true),
                    JoinKind::RightOuter => (true, false),
                    JoinKind::LeftSemi => (true, true),
                    JoinKind::RightSemi => (true, true),
                    JoinKind::LeftAnti | JoinKind::LeftMark => (false, true),
                    JoinKind::RightAnti | JoinKind::RightMark => (true, false),
                    JoinKind::FullOuter => (false, false),
                };

                let mut left_keys: Vec<ExpressionId> = Vec::new();
                let mut right_keys: Vec<ExpressionId> = Vec::new();
                for pair in &cond.equi_keys {
                    if pair.null_safe {
                        continue;
                    }
                    if filter_left
                        && is_pure_total_expression(graph, pair.left)
                        && is_nullable_expr(graph, pair.left)
                        && !child_already_filters_not_null(graph, left, pair.left)?
                        && !expr_list_contains(graph, left_keys.as_slice(), pair.left)
                    {
                        left_keys.push(pair.left);
                    }
                    if filter_right
                        && is_pure_total_expression(graph, pair.right)
                        && is_nullable_expr(graph, pair.right)
                        && !child_already_filters_not_null(graph, right, pair.right)?
                        && !expr_list_contains(graph, right_keys.as_slice(), pair.right)
                    {
                        right_keys.push(pair.right);
                    }
                }

                if !left_keys.is_empty() {
                    left = self.wrap_not_null_filter(graph, left, left_keys.as_slice(), origin)?;
                    self.changed = true;
                }
                if !right_keys.is_empty() {
                    right =
                        self.wrap_not_null_filter(graph, right, right_keys.as_slice(), origin)?;
                    self.changed = true;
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

impl FilterNullJoinKeysRewriter {
    fn wrap_not_null_filter(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        keys: &[ExpressionId],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mut predicates = Vec::with_capacity(keys.len());
        for &key in keys {
            let pred = graph.add_expression(Expression {
                kind: ExpressionKind::Unary {
                    operator: UnaryOperator::IsNotNull,
                    expression: key,
                },
                field: Deferred::Ready(Field::new(self.is_not_null_name, self.boolean_type, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            predicates.push(pred);
        }
        let Some(combined) = combine_conjuncts(
            graph,
            predicates.as_slice(),
            self.boolean_type,
            self.and_name,
            origin,
        )?
        else {
            return Ok(input);
        };
        let child_schema = graph.require_relation_schema(input, origin)?.clone();
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input,
                predicate: combined,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }
}

fn is_nullable_expr(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression_field(id) {
        Some(field) => field.nullable,
        None => false,
    }
}

fn expr_list_contains(graph: &PlanGraph, list: &[ExpressionId], target: ExpressionId) -> bool {
    let mut i = 0usize;
    while i < list.len() {
        if expressions_equal_bound(graph, list[i], target) {
            return true;
        }
        i += 1;
    }
    false
}

fn filter_conjuncts_require_not_null(
    graph: &PlanGraph,
    predicate: ExpressionId,
    target_key: ExpressionId,
) -> PlanResult<bool> {
    let conjuncts = split_conjuncts(graph, predicate)?;
    let mut found = false;
    let mut ci = 0usize;
    while !found && ci < conjuncts.len() {
        if let Some(expr) = graph.expression(conjuncts[ci])
            && let ExpressionKind::Unary {
                operator: UnaryOperator::IsNotNull,
                expression: inner,
            } = expr.kind
            && expressions_equal_bound(graph, inner, target_key)
        {
            found = true;
        }
        ci += 1;
    }
    Ok(found)
}

fn project_preserves_target_key(
    graph: &PlanGraph,
    proj_input: RelationId,
    target_key: ExpressionId,
) -> bool {
    let Some(in_schema) = graph.relation_schema(proj_input) else {
        return false;
    };
    let Ok(attrs) = sail_plan_core::rewrite::collect_referenced_attributes(graph, target_key)
    else {
        return false;
    };
    let mut all_present = true;
    let mut ai = 0usize;
    while all_present && ai < attrs.len() {
        if in_schema.find_attribute(attrs[ai]).is_none() {
            all_present = false;
        }
        ai += 1;
    }
    all_present
}

fn child_already_filters_not_null(
    graph: &PlanGraph,
    child_id: RelationId,
    target_key: ExpressionId,
) -> PlanResult<bool> {
    let mut cur = child_id;
    let mut steps = 0usize;
    let limit = graph.relations().len();
    let mut found = false;
    let mut keep_going = true;
    while keep_going && steps < limit {
        steps += 1;
        match graph.relation(cur) {
            None => keep_going = false,
            Some(rel) => match &rel.kind {
                RelationKind::Filter(filter) => {
                    if filter_conjuncts_require_not_null(graph, filter.predicate, target_key)? {
                        found = true;
                        keep_going = false;
                    } else {
                        cur = filter.input;
                    }
                }
                RelationKind::SubqueryAlias(alias) => cur = alias.input,
                RelationKind::Sort(sort) => cur = sort.input,
                RelationKind::Limit(limit_rel) => cur = limit_rel.input,
                RelationKind::LocalLimit(limit_rel) => cur = limit_rel.input,
                RelationKind::Repartition(rep) => cur = rep.input,
                RelationKind::Project(proj) => {
                    if project_preserves_target_key(graph, proj.input, target_key) {
                        cur = proj.input;
                    } else {
                        keep_going = false;
                    }
                }
                _ => keep_going = false,
            },
        }
    }
    Ok(found)
}
