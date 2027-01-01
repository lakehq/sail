// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/push_down_limit.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/push_down_limit/topk_through_join.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AttributeId, ColumnReference, Deferred, ExpressionKind, Join, JoinKind, Limit, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem, SetOpKind, SetOperation,
    Sort, SortOrderExpression,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    combine_limit, project_contains_input_file_metadata, project_has_volatile_expression,
    remap_relation_children, substitute_attributes,
};

/// Pushes `Limit` down through `Project` (preserving input-file metadata context), `Sort`
/// (fusing into TopK `Sort.fetch`), `Union ALL`, and eligible `Join` sides.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct PushDownLimit;

impl PushDownLimit {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        if !graph.context().planning.enable_limit_pushdown {
            return Ok((graph, false));
        }
        let mut rewriter = PushDownLimitRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for PushDownLimit {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct PushDownLimitRewriter {
    changed: bool,
}

impl RelationRewriter for PushDownLimitRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Sort(mut sort) if sort.is_global && sort.fetch.is_some() => {
                sort.input = require_mapped_relation(mapped, sort.input, origin)?;
                try_push_topk_below_project(graph, sort, relation.schema, origin, &mut self.changed)
            }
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

                // Merge nested limits first so recursion cannot bypass the metadata guard.
                while let Some(child_rel) = graph.relation(input) {
                    if let RelationKind::Limit(child) = &child_rel.kind {
                        if !limit_is_resolved(child) {
                            break;
                        }
                        let (ns, nf) = combine_limit(
                            skip,
                            fetch,
                            child.resolved_skip.unwrap_or(0),
                            child.resolved_fetch,
                        );
                        skip = ns;
                        fetch = nf;
                        input = child.input;
                        self.changed = true;
                    } else {
                        break;
                    }
                }

                let Some(fetch_val) = fetch else {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input,
                            skip: None,
                            fetch: None,
                            resolved_skip: if skip > 0 { Some(skip) } else { None },
                            resolved_fetch: None,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                };

                let total_needed = skip.saturating_add(fetch_val);
                let Some(child_rel) = graph.relation(input).cloned() else {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input,
                            skip: None,
                            fetch: None,
                            resolved_skip: if skip > 0 { Some(skip) } else { None },
                            resolved_fetch: Some(fetch_val),
                        }),
                        schema: relation.schema,
                        origin,
                    });
                };

                match child_rel.kind {
                    RelationKind::Sort(mut sort) if sort.is_global => {
                        let new_fetch = match sort.fetch {
                            Some(existing) => Some(if existing < total_needed {
                                existing
                            } else {
                                total_needed
                            }),
                            None => Some(total_needed),
                        };
                        let fetch_changed = new_fetch != sort.fetch;
                        sort.fetch = new_fetch;
                        let sort_id = try_push_topk_below_project(
                            graph,
                            sort,
                            child_rel.schema,
                            child_rel.origin,
                            &mut self.changed,
                        )?;
                        if skip == 0 {
                            self.changed = true;
                            return Ok(sort_id);
                        }
                        if fetch_changed {
                            self.changed = true;
                        }
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Limit(Limit {
                                input: sort_id,
                                skip: None,
                                fetch: None,
                                resolved_skip: Some(skip),
                                resolved_fetch: Some(fetch_val),
                            }),
                            schema: relation.schema,
                            origin,
                        })
                    }
                    RelationKind::Project(project)
                        if !project_contains_input_file_metadata(graph, &project)
                            && !project_has_volatile_expression(graph, &project) =>
                    {
                        self.changed = true;
                        let grandchild_schema = graph
                            .require_relation_schema(project.input, origin)?
                            .clone();
                        let pushed_limit = graph.add_relation_detached(Relation {
                            kind: RelationKind::Limit(Limit {
                                input: project.input,
                                skip: None,
                                fetch: None,
                                resolved_skip: if skip > 0 { Some(skip) } else { None },
                                resolved_fetch: Some(fetch_val),
                            }),
                            schema: Deferred::Ready(grandchild_schema),
                            origin,
                        })?;
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Project(Project {
                                input: pushed_limit,
                                items: project.items,
                            }),
                            schema: child_rel.schema,
                            origin: child_rel.origin,
                        })
                    }
                    RelationKind::SetOperation(op)
                        if matches!(op.kind, SetOpKind::Union) && op.is_all =>
                    {
                        let (new_left, left_changed) =
                            wrap_branch_limit(graph, op.left, total_needed, origin)?;
                        let (new_right, right_changed) =
                            wrap_branch_limit(graph, op.right, total_needed, origin)?;
                        if left_changed || right_changed {
                            self.changed = true;
                        }
                        let union_id = graph.add_relation_detached(Relation {
                            kind: RelationKind::SetOperation(SetOperation {
                                left: new_left,
                                right: new_right,
                                kind: op.kind,
                                is_all: op.is_all,
                                by_name: op.by_name,
                                allow_missing_columns: op.allow_missing_columns,
                            }),
                            schema: child_rel.schema,
                            origin: child_rel.origin,
                        })?;
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Limit(Limit {
                                input: union_id,
                                skip: None,
                                fetch: None,
                                resolved_skip: if skip > 0 { Some(skip) } else { None },
                                resolved_fetch: Some(fetch_val),
                            }),
                            schema: relation.schema,
                            origin,
                        })
                    }
                    RelationKind::Join(join) => {
                        let (push_left, push_right) = match join.kind {
                            JoinKind::LeftOuter => (true, false),
                            JoinKind::RightOuter => (false, true),
                            JoinKind::Cross => (true, true),
                            _ => (false, false),
                        };
                        if !push_left && !push_right {
                            return graph.add_relation_detached(Relation {
                                kind: RelationKind::Limit(Limit {
                                    input,
                                    skip: None,
                                    fetch: None,
                                    resolved_skip: if skip > 0 { Some(skip) } else { None },
                                    resolved_fetch: Some(fetch_val),
                                }),
                                schema: relation.schema,
                                origin,
                            });
                        }
                        let (new_left, left_changed) = if push_left {
                            wrap_branch_limit(graph, join.left, total_needed, origin)?
                        } else {
                            (join.left, false)
                        };
                        let (new_right, right_changed) = if push_right {
                            wrap_branch_limit(graph, join.right, total_needed, origin)?
                        } else {
                            (join.right, false)
                        };
                        if left_changed || right_changed {
                            self.changed = true;
                        }
                        let join_id = graph.add_relation_detached(Relation {
                            kind: RelationKind::Join(Join {
                                left: new_left,
                                right: new_right,
                                kind: join.kind,
                                condition: join.condition,
                                join_data_type: join.join_data_type,
                                strategy: join.strategy,
                            }),
                            schema: child_rel.schema,
                            origin: child_rel.origin,
                        })?;
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Limit(Limit {
                                input: join_id,
                                skip: None,
                                fetch: None,
                                resolved_skip: if skip > 0 { Some(skip) } else { None },
                                resolved_fetch: Some(fetch_val),
                            }),
                            schema: relation.schema,
                            origin,
                        })
                    }
                    _ => graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input,
                            skip: None,
                            fetch: None,
                            resolved_skip: if skip > 0 { Some(skip) } else { None },
                            resolved_fetch: Some(fetch_val),
                        }),
                        schema: relation.schema,
                        origin,
                    }),
                }
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn branch_already_bounded_or_metadata(graph: &PlanGraph, branch: RelationId, fetch: u64) -> bool {
    let Some(rel) = graph.relation(branch) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Limit(existing) => {
            let skip_zero = existing.resolved_skip.unwrap_or(0) == 0;
            let fetch_ok = match existing.resolved_fetch {
                Some(f) => f <= fetch,
                None => false,
            };
            skip_zero && fetch_ok
        }
        RelationKind::Sort(sort) => match sort.fetch {
            Some(f) => f <= fetch,
            None => false,
        },
        RelationKind::Project(project) => project_contains_input_file_metadata(graph, project),
        _ => false,
    }
}

fn wrap_branch_limit(
    graph: &mut PlanGraph,
    branch: RelationId,
    fetch: u64,
    origin: Origin,
) -> PlanResult<(RelationId, bool)> {
    if branch_already_bounded_or_metadata(graph, branch, fetch) {
        return Ok((branch, false));
    }
    let schema = graph.require_relation_schema(branch, origin)?.clone();
    let wrapped = graph.add_relation_detached(Relation {
        kind: RelationKind::Limit(Limit {
            input: branch,
            skip: None,
            fetch: None,
            resolved_skip: None,
            resolved_fetch: Some(fetch),
        }),
        schema: Deferred::Ready(schema),
        origin,
    })?;
    Ok((wrapped, true))
}

fn limit_is_resolved(limit: &Limit) -> bool {
    let skip_bad = limit.skip.is_some() & limit.resolved_skip.is_none();
    let fetch_bad = limit.fetch.is_some() & limit.resolved_fetch.is_none();
    !(skip_bad | fetch_bad)
}

/// Pushes a TopK `Sort` (`fetch.is_some()`) below a non-volatile `Project` when every sort key
/// references only direct passthrough columns of `Project`, avoiding evaluating fallible or
/// expensive projection expressions on rows discarded by the TopK limit.
fn try_push_topk_below_project(
    graph: &mut PlanGraph,
    sort: Sort,
    sort_schema: Deferred<sail_plan_core::graph::RelationSchema>,
    sort_origin: Origin,
    changed: &mut bool,
) -> PlanResult<RelationId> {
    if sort.fetch.is_some()
        && let Some(proj_rel) = graph.relation(sort.input).cloned()
        && let RelationKind::Project(project) = proj_rel.kind
        && let Deferred::Ready(ref proj_schema) = proj_rel.schema
        && !project_contains_input_file_metadata(graph, &project)
        && !project_has_volatile_expression(graph, &project)
    {
        let mut subst: Vec<(AttributeId, AttributeId)> = Vec::new();
        let mut ok = true;
        let mut i = 0usize;
        while ok && i < sort.order.len() {
            let refs = collect_referenced_attributes(graph, sort.order[i].expression)?;
            let mut j = 0usize;
            while ok && j < refs.len() {
                let attr_id = refs[j];
                let mut found = false;
                let mut k = 0usize;
                while k < proj_schema.attributes.len() && k < project.items.len() {
                    if proj_schema.attributes[k].id == attr_id {
                        if let SelectItem::Expression { expression, .. } = project.items[k]
                            && let Some(expr) = graph.expression(expression)
                            && let ExpressionKind::Column(ColumnReference::Resolved(src_attr)) =
                                expr.kind
                        {
                            subst.push((attr_id, src_attr));
                            found = true;
                        }
                        break;
                    }
                    k += 1;
                }
                if !found {
                    ok = false;
                }
                j += 1;
            }
            i += 1;
        }
        if ok && let Some(grandchild_schema) = graph.relation_schema(project.input).cloned() {
            let mut new_order = Vec::with_capacity(sort.order.len());
            let mut i = 0usize;
            while i < sort.order.len() {
                let ord = sort.order[i];
                let expr = substitute_attributes(graph, ord.expression, subst.as_slice())?;
                new_order.push(SortOrderExpression {
                    expression: expr,
                    ..ord
                });
                i += 1;
            }
            let pushed_sort = graph.add_relation_detached(Relation {
                kind: RelationKind::Sort(Sort {
                    input: project.input,
                    order: new_order,
                    is_global: sort.is_global,
                    fetch: sort.fetch,
                }),
                schema: Deferred::Ready(grandchild_schema),
                origin: sort_origin,
            })?;
            *changed = true;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: pushed_sort,
                    items: project.items,
                }),
                schema: sort_schema,
                origin: proj_rel.origin,
            });
        }
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Sort(sort),
        schema: sort_schema,
        origin: sort_origin,
    })
}
