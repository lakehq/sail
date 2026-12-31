// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_limit.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Expression, ExpressionId, ExpressionKind, Filter, Limit, PlanGraph, Project,
    Relation, RelationId, RelationKind, SelectItem,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, require_mapped_relation,
    rewrite_expression, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    combine_limit, make_empty_relation, rebuild_analyzed_expression, remap_relation_children,
    subtree_has_side_effects,
};

/// Eliminates no-op or zero-fetch `Limit` nodes and merges consecutive `Limit` nodes.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(Decorrelated, SourcesPrepared, EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateLimit;

impl EliminateLimit {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateLimitRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateLimit {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateLimitRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateLimitRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Limit(limit) => {
                let mut input = require_mapped_relation(mapped, limit.input, origin)?;
                let has_unresolved_skip = limit.skip.is_some() && limit.resolved_skip.is_none();
                let has_unresolved_fetch = limit.fetch.is_some() && limit.resolved_fetch.is_none();
                if has_unresolved_skip || has_unresolved_fetch {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input,
                            skip: limit.skip,
                            fetch: limit.fetch,
                            resolved_skip: limit.resolved_skip,
                            resolved_fetch: limit.resolved_fetch,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let mut skip = limit.resolved_skip.unwrap_or(0);
                let mut fetch = limit.resolved_fetch;

                // Merge consecutive resolved Limit nodes.
                while let Some(child_rel) = graph.relation(input) {
                    if let RelationKind::Limit(child) = &child_rel.kind {
                        if !limit_is_resolved(child) {
                            break;
                        }
                        let child_skip = child.resolved_skip.unwrap_or(0);
                        let child_fetch = child.resolved_fetch;
                        let (new_skip, new_fetch) =
                            combine_limit(skip, fetch, child_skip, child_fetch);
                        skip = new_skip;
                        fetch = new_fetch;
                        input = child.input;
                        self.changed = true;
                    } else {
                        break;
                    }
                }

                if fetch == Some(0)
                    && !subtree_has_side_effects(graph, input)
                    && let Deferred::Ready(schema) = relation.schema
                {
                    self.changed = true;
                    return make_empty_relation(graph, schema, false, origin);
                }

                if skip == 0 && fetch.is_none() {
                    self.changed = true;
                    return Ok(input);
                }

                graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input,
                        skip: if skip == limit.resolved_skip.unwrap_or(0) {
                            limit.skip
                        } else {
                            None
                        },
                        fetch: if fetch == limit.resolved_fetch {
                            limit.fetch
                        } else {
                            None
                        },
                        resolved_skip: if skip > 0 { Some(skip) } else { None },
                        resolved_fetch: fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let input = require_mapped_relation(mapped, filter.input, origin)?;
                let (predicate, sub_changed) =
                    eliminate_subquery_limits_in_expr(graph, filter.predicate)?;
                if sub_changed {
                    self.changed = true;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter { input, predicate }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let input = require_mapped_relation(mapped, project.input, origin)?;
                let mut items = Vec::with_capacity(project.items.len());
                for item in project.items {
                    match item {
                        SelectItem::Expression {
                            expression,
                            alias,
                            metadata,
                        } => {
                            let (expression, sub_changed) =
                                eliminate_subquery_limits_in_expr(graph, expression)?;
                            if sub_changed {
                                self.changed = true;
                            }
                            items.push(SelectItem::Expression {
                                expression,
                                alias,
                                metadata,
                            });
                        }
                        other => items.push(other),
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project { input, items }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

struct EliminateSubqueryLimitRewriter {
    changed: bool,
}

impl ExpressionRewriter for EliminateSubqueryLimitRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery } => {
                let (rewritten, changed) = eliminate_limits_in_subtree(graph, subquery)?;
                if !changed {
                    return Ok(id);
                }
                self.changed = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::ScalarSubquery {
                        subquery: rewritten,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::Exists { subquery, negated } => {
                let (rewritten, changed) = eliminate_limits_in_subtree(graph, subquery)?;
                if !changed {
                    return Ok(id);
                }
                self.changed = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Exists {
                        subquery: rewritten,
                        negated,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::InSubquery {
                expression: lhs,
                subquery,
                negated,
            } => {
                let mapped_lhs = require_mapped_expression(mapped, lhs, origin)?;
                let (rewritten, changed) = eliminate_limits_in_subtree(graph, subquery)?;
                if !changed && mapped_lhs == lhs {
                    return Ok(id);
                }
                if changed {
                    self.changed = true;
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression: mapped_lhs,
                        subquery: rewritten,
                        negated,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn eliminate_subquery_limits_in_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
) -> PlanResult<(ExpressionId, bool)> {
    let mut rewriter = EliminateSubqueryLimitRewriter { changed: false };
    let out = rewrite_expression(graph, root, false, &mut rewriter)?;
    Ok((out, rewriter.changed))
}

fn rebuild_chain_without_limits(
    graph: &mut PlanGraph,
    chain: &[RelationId],
    mut rebuilt: RelationId,
) -> PlanResult<RelationId> {
    let mut i = chain.len();
    while i > 0 {
        i -= 1;
        let Some(node) = graph.relation(chain[i]).cloned() else {
            break;
        };
        rebuilt = match node.kind {
            RelationKind::Project(mut p) => {
                p.input = rebuilt;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(p),
                    schema: node.schema,
                    origin: node.origin,
                })?
            }
            RelationKind::Filter(mut f) => {
                f.input = rebuilt;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(f),
                    schema: node.schema,
                    origin: node.origin,
                })?
            }
            RelationKind::Aggregate(mut a) => {
                a.input = rebuilt;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(a),
                    schema: node.schema,
                    origin: node.origin,
                })?
            }
            RelationKind::SubqueryAlias(mut a) => {
                a.input = rebuilt;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::SubqueryAlias(a),
                    schema: node.schema,
                    origin: node.origin,
                })?
            }
            RelationKind::Sort(mut s) => {
                s.input = rebuilt;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(s),
                    schema: node.schema,
                    origin: node.origin,
                })?
            }
            _ => rebuilt,
        };
    }
    Ok(rebuilt)
}

fn eliminate_limits_in_subtree(
    graph: &mut PlanGraph,
    id: RelationId,
) -> PlanResult<(RelationId, bool)> {
    let mut chain: Vec<RelationId> = Vec::new();
    let mut current = id;
    let mut changed = false;
    let mut fuel = graph.relations().len();
    while fuel > 0 {
        fuel -= 1;
        let Some(relation) = graph.relation(current) else {
            break;
        };
        match &relation.kind {
            RelationKind::Limit(limit)
                if limit_is_resolved(limit)
                    && limit.resolved_skip.unwrap_or(0) == 0
                    && limit.resolved_fetch.is_none() =>
            {
                changed = true;
                current = limit.input;
            }
            RelationKind::Project(p) => {
                chain.push(current);
                current = p.input;
            }
            RelationKind::Filter(f) => {
                chain.push(current);
                current = f.input;
            }
            RelationKind::Aggregate(a) => {
                chain.push(current);
                current = a.input;
            }
            RelationKind::SubqueryAlias(a) => {
                chain.push(current);
                current = a.input;
            }
            RelationKind::Sort(s) => {
                chain.push(current);
                current = s.input;
            }
            _ => break,
        }
    }
    if !changed {
        return Ok((id, false));
    }
    let rebuilt = rebuild_chain_without_limits(graph, chain.as_slice(), current)?;
    Ok((rebuilt, true))
}

fn limit_is_resolved(limit: &Limit) -> bool {
    let skip_bad = limit.skip.is_some() & limit.resolved_skip.is_none();
    let fetch_bad = limit.fetch.is_some() & limit.resolved_fetch.is_none();
    !(skip_bad | fetch_bad)
}
