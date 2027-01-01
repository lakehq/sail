// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{PlanGraph, Relation, RelationId, RelationKind, RepartitionKind};
use sail_plan_core::properties::{Distribution, expr_lists_match, provided_properties};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::is_single_partition;

/// Removes `Repartition(KeyDistribution(keys))` nodes when their input already has a single
/// partition or is already hash-partitioned on the required keys (matching Sail
/// `RemoveSatisfiedKeyDistribution`).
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
pub struct RemoveSatisfiedKeyDistribution;

impl RemoveSatisfiedKeyDistribution {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = RemoveSatisfiedKeyDistributionRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct RemoveSatisfiedKeyDistributionRewriter;

impl RelationRewriter for RemoveSatisfiedKeyDistributionRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Repartition(rep) = &relation.kind
            && let RepartitionKind::KeyDistribution(keys) = &rep.kind
        {
            let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
            if is_single_partition(graph, mapped_input) {
                return Ok(mapped_input);
            }
            if let Some(props) = provided_properties(graph, mapped_input)
                && let Distribution::Hash(existing) = props.distribution
                && expr_lists_match(graph, existing.as_slice(), keys.as_slice())
            {
                return Ok(mapped_input);
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
