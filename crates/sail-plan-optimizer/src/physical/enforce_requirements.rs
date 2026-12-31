// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::constraint::PhysicalRequirementsMet;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{Origin, PlanGraph};
use sail_plan_core::rule::Constraint;
use sail_plan_macro::rule;

/// Enforces ordering, distribution, and domain requirements across operator inputs.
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
pub struct EnforcePhysicalRequirements;

impl EnforcePhysicalRequirements {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !PhysicalRequirementsMet::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}
