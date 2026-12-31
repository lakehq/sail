// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/limit_pushdown.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Limit, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, Repartition,
    RepartitionKind, Scan, ScanRead, SetOpKind, SetOperation, Sort,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{project_contains_input_file_metadata, remap_relation_children};
use crate::physical::helpers::{is_single_partition, make_local_limit, min_u64};

/// Physical limit pushdown: fuses `Limit` into `Sort.fetch`, `SortPreservingMerge.fetch`,
/// `Single.fetch`, and `ScanRead.limit`, and inserts `LocalLimit` below `Single` and `UnionAll`.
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
pub struct LimitPushdown;

impl LimitPushdown {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_limit_pushdown {
            return Ok(graph);
        }
        let mut rewriter = LimitPushdownRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct LimitPushdownRewriter;

impl RelationRewriter for LimitPushdownRewriter {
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
            let skip = limit.resolved_skip.unwrap_or(0);
            let total = skip.saturating_add(fetch);

            if let Some(fused) =
                try_push_or_fuse_limit(graph, mapped_input, limit, skip, total, origin)?
            {
                return Ok(fused);
            }
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input: mapped_input,
                    skip: limit.skip,
                    fetch: limit.fetch,
                    resolved_skip: limit.resolved_skip,
                    resolved_fetch: limit.resolved_fetch,
                }),
                schema: relation.schema,
                origin,
            });
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn is_limit_or_local_limit_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(r) => matches!(r.kind, RelationKind::LocalLimit(_) | RelationKind::Limit(_)),
        None => false,
    }
}

fn try_push_or_fuse_limit(
    graph: &mut PlanGraph,
    child: RelationId,
    orig_limit: &Limit,
    skip: u64,
    total: u64,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Some(child_rel) = graph.relation(child).cloned() else {
        return Ok(None);
    };
    match child_rel.kind {
        RelationKind::Sort(sort) => {
            let new_fetch = match sort.fetch {
                Some(existing) => min_u64(existing, total),
                None => total,
            };
            let new_sort = graph.add_relation_detached(Relation {
                kind: RelationKind::Sort(Sort {
                    input: sort.input,
                    order: sort.order,
                    is_global: sort.is_global,
                    fetch: Some(new_fetch),
                }),
                schema: child_rel.schema.clone(),
                origin: child_rel.origin,
            })?;
            if skip == 0 && is_single_partition(graph, new_sort) {
                return Ok(Some(new_sort));
            }
            if sort.fetch == Some(new_fetch) {
                return Ok(None);
            }
            let outer = graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input: new_sort,
                    skip: orig_limit.skip,
                    fetch: orig_limit.fetch,
                    resolved_skip: orig_limit.resolved_skip,
                    resolved_fetch: orig_limit.resolved_fetch,
                }),
                schema: child_rel.schema,
                origin,
            })?;
            Ok(Some(outer))
        }

        RelationKind::Repartition(rep) => match rep.kind {
            RepartitionKind::SortPreservingMerge {
                order,
                fetch: existing_fetch,
            } => {
                let new_fetch = match existing_fetch {
                    Some(e) => min_u64(e, total),
                    None => total,
                };
                let new_input = if let Some(inner_rel) = graph.relation(rep.input).cloned()
                    && let RelationKind::Sort(inner_sort) = inner_rel.kind
                {
                    let inner_fetch = match inner_sort.fetch {
                        Some(e) => min_u64(e, new_fetch),
                        None => new_fetch,
                    };
                    graph.add_relation_detached(Relation {
                        kind: RelationKind::Sort(Sort {
                            input: inner_sort.input,
                            order: inner_sort.order,
                            is_global: inner_sort.is_global,
                            fetch: Some(inner_fetch),
                        }),
                        schema: inner_rel.schema,
                        origin: inner_rel.origin,
                    })?
                } else {
                    rep.input
                };
                let new_spm = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: new_input,
                        kind: RepartitionKind::SortPreservingMerge {
                            order,
                            fetch: Some(new_fetch),
                        },
                        num_partitions: rep.num_partitions,
                    }),
                    schema: child_rel.schema.clone(),
                    origin: child_rel.origin,
                })?;
                if skip == 0 {
                    return Ok(Some(new_spm));
                }
                if existing_fetch == Some(new_fetch) {
                    return Ok(None);
                }
                let outer = graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: new_spm,
                        skip: orig_limit.skip,
                        fetch: orig_limit.fetch,
                        resolved_skip: orig_limit.resolved_skip,
                        resolved_fetch: orig_limit.resolved_fetch,
                    }),
                    schema: child_rel.schema,
                    origin,
                })?;
                Ok(Some(outer))
            }
            RepartitionKind::Single {
                fetch: existing_fetch,
            } => {
                let new_fetch = match existing_fetch {
                    Some(e) => min_u64(e, total),
                    None => total,
                };
                let new_input = if !is_limit_or_local_limit_relation(graph, rep.input) {
                    let pushed_input =
                        try_push_limit_into_scan(graph, rep.input, new_fetch)?.unwrap_or(rep.input);
                    make_local_limit(graph, pushed_input, new_fetch, origin)?
                } else {
                    rep.input
                };
                let new_single = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: new_input,
                        kind: RepartitionKind::Single {
                            fetch: Some(new_fetch),
                        },
                        num_partitions: rep.num_partitions,
                    }),
                    schema: child_rel.schema.clone(),
                    origin: child_rel.origin,
                })?;
                if skip == 0 {
                    return Ok(Some(new_single));
                }
                if existing_fetch == Some(new_fetch) && new_input == rep.input {
                    return Ok(None);
                }
                let outer = graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: new_single,
                        skip: orig_limit.skip,
                        fetch: orig_limit.fetch,
                        resolved_skip: orig_limit.resolved_skip,
                        resolved_fetch: orig_limit.resolved_fetch,
                    }),
                    schema: child_rel.schema,
                    origin,
                })?;
                Ok(Some(outer))
            }
            _ => Ok(None),
        },

        RelationKind::Cooperative(coop) => {
            if let Some(new_inner) = try_push_limit_into_scan(graph, coop.input, total)? {
                let new_coop = graph.add_relation_detached(Relation {
                    kind: RelationKind::Cooperative(sail_plan_core::graph::Cooperative {
                        input: new_inner,
                    }),
                    schema: child_rel.schema.clone(),
                    origin: child_rel.origin,
                })?;
                let outer = graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: new_coop,
                        skip: orig_limit.skip,
                        fetch: orig_limit.fetch,
                        resolved_skip: orig_limit.resolved_skip,
                        resolved_fetch: orig_limit.resolved_fetch,
                    }),
                    schema: child_rel.schema,
                    origin,
                })?;
                return Ok(Some(outer));
            }
            Ok(None)
        }

        RelationKind::Scan(scan) => {
            let Deferred::Ready(read) = scan.read else {
                return Ok(None);
            };
            if !read.supports_limit_pushdown || read.wrap_input_file_metadata {
                return Ok(None);
            }
            let new_limit = match read.limit {
                Some(e) => min_u64(e, total),
                None => total,
            };
            if read.limit == Some(new_limit) {
                return Ok(None);
            }
            let new_scan = graph.add_relation_detached(Relation {
                kind: RelationKind::Scan(Scan {
                    site: scan.site,
                    source: scan.source,
                    snapshot: scan.snapshot,
                    read: Deferred::Ready(ScanRead {
                        limit: Some(new_limit),
                        ..read
                    }),
                }),
                schema: child_rel.schema.clone(),
                origin: child_rel.origin,
            })?;
            let outer = graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input: new_scan,
                    skip: orig_limit.skip,
                    fetch: orig_limit.fetch,
                    resolved_skip: orig_limit.resolved_skip,
                    resolved_fetch: orig_limit.resolved_fetch,
                }),
                schema: child_rel.schema,
                origin,
            })?;
            Ok(Some(outer))
        }

        RelationKind::SetOperation(op) if matches!(op.kind, SetOpKind::Union) && op.is_all => {
            let left_already = is_limit_or_local_limit_relation(graph, op.left);
            let right_already = is_limit_or_local_limit_relation(graph, op.right);
            if left_already && right_already {
                return Ok(None);
            }
            let new_left = if left_already {
                op.left
            } else {
                make_local_limit(graph, op.left, total, origin)?
            };
            let new_right = if right_already {
                op.right
            } else {
                make_local_limit(graph, op.right, total, origin)?
            };
            let new_union = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left: new_left,
                    right: new_right,
                    kind: op.kind,
                    is_all: op.is_all,
                    by_name: op.by_name,
                    allow_missing_columns: op.allow_missing_columns,
                }),
                schema: child_rel.schema.clone(),
                origin: child_rel.origin,
            })?;
            let outer = graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input: new_union,
                    skip: orig_limit.skip,
                    fetch: orig_limit.fetch,
                    resolved_skip: orig_limit.resolved_skip,
                    resolved_fetch: orig_limit.resolved_fetch,
                }),
                schema: child_rel.schema,
                origin,
            })?;
            Ok(Some(outer))
        }

        RelationKind::Project(project)
            if !project_contains_input_file_metadata(graph, &project) =>
        {
            if let Some(pushed_child) =
                try_push_or_fuse_limit(graph, project.input, orig_limit, skip, total, origin)?
            {
                let new_proj = graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: pushed_child,
                        items: project.items,
                    }),
                    schema: child_rel.schema,
                    origin: child_rel.origin,
                })?;
                return Ok(Some(new_proj));
            }
            Ok(None)
        }

        _ => Ok(None),
    }
}

fn try_push_limit_into_scan(
    graph: &mut PlanGraph,
    node_id: RelationId,
    limit: u64,
) -> PlanResult<Option<RelationId>> {
    let Some(rel) = graph.relation(node_id).cloned() else {
        return Ok(None);
    };
    match rel.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Ready(read) = scan.read else {
                return Ok(None);
            };
            if !read.supports_limit_pushdown || read.wrap_input_file_metadata {
                return Ok(None);
            }
            let new_limit = match read.limit {
                Some(e) => min_u64(e, limit),
                None => limit,
            };
            if read.limit == Some(new_limit) {
                return Ok(None);
            }
            let new_scan = graph.add_relation_detached(Relation {
                kind: RelationKind::Scan(Scan {
                    site: scan.site,
                    source: scan.source,
                    snapshot: scan.snapshot,
                    read: Deferred::Ready(ScanRead {
                        limit: Some(new_limit),
                        ..read
                    }),
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok(Some(new_scan))
        }
        RelationKind::Cooperative(coop) => {
            if let Some(new_inner) = try_push_limit_into_scan(graph, coop.input, limit)? {
                let new_coop = graph.add_relation_detached(Relation {
                    kind: RelationKind::Cooperative(sail_plan_core::graph::Cooperative {
                        input: new_inner,
                    }),
                    schema: rel.schema,
                    origin: rel.origin,
                })?;
                return Ok(Some(new_coop));
            }
            Ok(None)
        }
        RelationKind::Project(project)
            if !project_contains_input_file_metadata(graph, &project) =>
        {
            if let Some(new_inner) = try_push_limit_into_scan(graph, project.input, limit)? {
                let new_proj = graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: new_inner,
                        items: project.items,
                    }),
                    schema: rel.schema,
                    origin: rel.origin,
                })?;
                return Ok(Some(new_proj));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}
