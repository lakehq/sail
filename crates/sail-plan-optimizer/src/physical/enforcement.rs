// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::constraint::{ExchangesValid, PhysicalRequirementsMet};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::rule::Constraint;
use sail_plan_macros::rule;

/// Enforces ordering, distribution, and domain requirements across operator inputs.
#[rule(
    method = enforce,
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
    fn enforce(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !PhysicalRequirementsMet::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}

/// Validates exchange endpoints, routing expressions, and deployment limits.
#[rule(
    method = validate,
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
        ExchangesValid,
    ),
    preserves(),
)]
pub struct ValidateExchanges;

impl ValidateExchanges {
    fn validate(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !ExchangesValid::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}
