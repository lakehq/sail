// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::constraint::PhysicalStrategiesSelected;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::rule::Constraint;
use sail_plan_macros::rule;

/// Selects and validates locally legal physical operator strategies.
#[rule(
    method = select_strategies,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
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
    ),
    preserves(),
)]
pub struct SelectPhysicalStrategies;

impl SelectPhysicalStrategies {
    fn select_strategies(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !PhysicalStrategiesSelected::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}
