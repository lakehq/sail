// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Filter, Limit, MonotonicId, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    Repartition, RepartitionKind, SeededRandom, Sort, SparkPartitionId, Tail,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{
    is_partition_sensitive_relation, is_single_partition, known_partition_count, make_repartition,
    provided_ordering,
};

/// Preserves query-defined partitions below partition-sensitive operators (`MonotonicId`,
/// `SparkPartitionId`, `SeededRandom`, `Tail`, and `Limit` with `offset > 0`) by removing
/// optimizer-inserted `OptimizerRoundRobin` exchanges beneath them.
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
pub struct KeepPartitionSensitiveInputs;

impl KeepPartitionSensitiveInputs {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = KeepPartitionSensitiveInputsRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct KeepPartitionSensitiveInputsRewriter;

impl RelationRewriter for KeepPartitionSensitiveInputsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;

        // 1. Tail and Limit(offset > 0): strip OptimizerRoundRobin below CoalescePartitions /
        //    SortPreservingMerge (and drop redundant Single/SPM if only 1 partition remains).
        match &relation.kind {
            RelationKind::Tail(tail) => {
                let mapped_input = require_mapped_relation(mapped, tail.input, origin)?;
                let (stripped, changed) = strip_round_robin_for_positional(graph, mapped_input)?;
                if changed {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Tail(Tail {
                            input: stripped,
                            limit: tail.limit,
                            resolved_limit: tail.resolved_limit,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
            }
            RelationKind::Limit(limit) if limit.resolved_skip.unwrap_or(0) > 0 => {
                let mapped_input = require_mapped_relation(mapped, limit.input, origin)?;
                let (stripped, changed) = strip_round_robin_for_positional(graph, mapped_input)?;
                if changed {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input: stripped,
                            skip: limit.skip,
                            fetch: limit.fetch,
                            resolved_skip: limit.resolved_skip,
                            resolved_fetch: limit.resolved_fetch,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
            }
            _ => {}
        }

        // 2. Partition-sensitive operators (`MonotonicId`, `SparkPartitionId`, `SeededRandom`):
        //    strip OptimizerRoundRobin from their input and restore parallelism above if ordering
        //    is not lost.
        if is_partition_sensitive_relation(&relation)
            && let Some(orig_input) = relation.kind.single_input()
        {
            let mapped_input = require_mapped_relation(mapped, orig_input, origin)?;
            let prev_parts = known_partition_count(graph, mapped_input);
            let prev_order = provided_ordering(graph, mapped_input);
            let (stripped, changed) = strip_optimizer_round_robin(graph, mapped_input)?;
            if changed {
                let rebuilt = rebuild_partition_sensitive(graph, &relation, stripped, origin)?;
                let new_parts = known_partition_count(graph, rebuilt);
                if let Some(p) = prev_parts
                    && new_parts != Some(p)
                    && p > 1
                    && matches!(
                        prev_order,
                        sail_plan_core::properties::Ordering::Unspecified
                    )
                {
                    return make_repartition(
                        graph,
                        rebuilt,
                        RepartitionKind::OptimizerRoundRobin,
                        Some(p),
                        origin,
                    );
                }
                return Ok(rebuilt);
            }
        }

        remap_relation_children(graph, id, relation, mapped)
    }
}

fn rebuild_partition_sensitive(
    graph: &mut PlanGraph,
    relation: &Relation,
    new_input: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let kind = match &relation.kind {
        RelationKind::MonotonicId(m) => RelationKind::MonotonicId(MonotonicId {
            input: new_input,
            column_name: m.column_name,
        }),
        RelationKind::SparkPartitionId(s) => RelationKind::SparkPartitionId(SparkPartitionId {
            input: new_input,
            column_name: s.column_name,
        }),
        RelationKind::SeededRandom(r) => RelationKind::SeededRandom(SeededRandom {
            input: new_input,
            columns: r.columns.clone(),
        }),
        other => other.clone(),
    };
    graph.add_relation_detached(Relation {
        kind,
        schema: relation.schema.clone(),
        origin,
    })
}

fn strip_round_robin_for_positional(
    graph: &mut PlanGraph,
    id: RelationId,
) -> PlanResult<(RelationId, bool)> {
    let Some(rel) = graph.relation(id).cloned() else {
        return Ok((id, false));
    };
    if let RelationKind::Repartition(rep) = &rel.kind
        && let RepartitionKind::Single { fetch } = &rep.kind
    {
        let (stripped_child, changed) = strip_optimizer_round_robin(graph, rep.input)?;
        if !changed {
            return Ok((id, false));
        }
        if fetch.is_none() && is_single_partition(graph, stripped_child) {
            return Ok((stripped_child, true));
        }
        let rebuilt = graph.add_relation_detached(Relation {
            kind: RelationKind::Repartition(Repartition {
                input: stripped_child,
                kind: rep.kind.clone(),
                num_partitions: rep.num_partitions,
            }),
            schema: rel.schema,
            origin: rel.origin,
        })?;
        return Ok((rebuilt, true));
    }
    strip_optimizer_round_robin(graph, id)
}

fn strip_optimizer_round_robin(
    graph: &mut PlanGraph,
    id: RelationId,
) -> PlanResult<(RelationId, bool)> {
    let Some(rel) = graph.relation(id).cloned() else {
        return Ok((id, false));
    };
    match rel.kind {
        RelationKind::Repartition(rep)
            if matches!(rep.kind, RepartitionKind::OptimizerRoundRobin) =>
        {
            let (inner, _) = strip_optimizer_round_robin(graph, rep.input)?;
            Ok((inner, true))
        }
        RelationKind::Filter(filter) => {
            let (inner, changed) = strip_optimizer_round_robin(graph, filter.input)?;
            if !changed {
                return Ok((id, false));
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: inner,
                    predicate: filter.predicate,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok((rebuilt, true))
        }
        RelationKind::Project(project) => {
            let (inner, changed) = strip_optimizer_round_robin(graph, project.input)?;
            if !changed {
                return Ok((id, false));
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: inner,
                    items: project.items,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok((rebuilt, true))
        }
        RelationKind::Sort(sort) if !sort.is_global => {
            let (inner, changed) = strip_optimizer_round_robin(graph, sort.input)?;
            if !changed {
                return Ok((id, false));
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Sort(Sort {
                    input: inner,
                    order: sort.order,
                    is_global: sort.is_global,
                    fetch: sort.fetch,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok((rebuilt, true))
        }
        RelationKind::Cooperative(coop) => {
            let (inner, changed) = strip_optimizer_round_robin(graph, coop.input)?;
            if !changed {
                return Ok((id, false));
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Cooperative(sail_plan_core::graph::Cooperative {
                    input: inner,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok((rebuilt, true))
        }
        RelationKind::Buffer(buf) => {
            let (inner, changed) = strip_optimizer_round_robin(graph, buf.input)?;
            if !changed {
                return Ok((id, false));
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Buffer(sail_plan_core::graph::Buffer {
                    input: inner,
                    capacity: buf.capacity,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok((rebuilt, true))
        }
        RelationKind::LocalLimit(lim) => {
            let (inner, changed) = strip_optimizer_round_robin(graph, lim.input)?;
            if !changed {
                return Ok((id, false));
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::LocalLimit(sail_plan_core::graph::LocalLimit {
                    input: inner,
                    fetch: lim.fetch,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok((rebuilt, true))
        }
        _ => Ok((id, false)),
    }
}
