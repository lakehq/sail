// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CommandKind, PlanGraph, PlanRoot, Relation, RelationId, RelationKind, Repartition,
    RepartitionKind,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{known_partition_count, max_u32};

/// Lowers explicit repartition nodes (`Coalesce` and `Hash`) to executable physical operators,
/// matching Sail `RewriteExplicitRepartition`:
/// - `Coalesce(n)` where `n >= input_partitions` -> pass through `input`
/// - `Coalesce(1)` -> `RepartitionKind::Single` (`CoalescePartitionsExec`)
/// - `Coalesce(n)` where `1 < n < input_partitions` -> `RepartitionKind::LoweredCoalesce`
/// - `Hash(keys)` -> `RepartitionKind::OptimizerHash { keys, preserve_order: false }`
/// - `RoundRobin` -> kept as explicit round-robin repartition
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
pub struct RewriteExplicitRepartition;

impl RewriteExplicitRepartition {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        // Keep explicit repartition nodes intact for write/CTAS commands so `WriterInputExec`
        // detects user-specified partitioning (`has_query_partitions`) before finalization
        // lowers `ExplicitRepartitionExec`.
        if let PlanRoot::Command(cmd_id) = graph.root()
            && let Some(cmd) = graph.command(cmd_id)
            && matches!(cmd.kind, CommandKind::Write(_) | CommandKind::Catalog(_))
        {
            return Ok(graph);
        }
        let mut rewriter = RewriteExplicitRepartitionRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct RewriteExplicitRepartitionRewriter;

impl RelationRewriter for RewriteExplicitRepartitionRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Repartition(rep) = &relation.kind {
            let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
            match &rep.kind {
                RepartitionKind::Coalesce => {
                    let target = max_u32(rep.num_partitions.unwrap_or(1), 1);
                    if let Some(input_parts) = known_partition_count(graph, mapped_input)
                        && target >= input_parts
                    {
                        return Ok(mapped_input);
                    }
                    let lowered_kind = if target == 1 {
                        RepartitionKind::Single { fetch: None }
                    } else {
                        RepartitionKind::LoweredCoalesce
                    };
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Repartition(Repartition {
                            input: mapped_input,
                            kind: lowered_kind,
                            num_partitions: Some(target),
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                RepartitionKind::RoundRobin => {}
                RepartitionKind::Hash(keys) => {
                    let default_p = max_u32(graph.context().planning.shuffle_partitions, 1);
                    let target = max_u32(rep.num_partitions.unwrap_or(default_p), 1);
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Repartition(Repartition {
                            input: mapped_input,
                            kind: RepartitionKind::OptimizerHash {
                                keys: keys.clone(),
                                preserve_order: false,
                            },
                            num_partitions: Some(target),
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                _ => {}
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
