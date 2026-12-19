// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::constraint::DomainsConsistent;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::rule::Constraint;
use sail_plan_macros::rule;

/// Verifies batch and flow domain consistency across all reachable operators.
#[rule(
    method = check_domains,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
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
    ),
    preserves(),
)]
pub struct CheckDomains;

impl CheckDomains {
    fn check_domains(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !DomainsConsistent::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}
