// SPDX-License-Identifier: Apache-2.0

use crate::constraint::fragment::{fragment_closed, parameters_bound};
use crate::constraint::{
    ColumnSlotsBound, ColumnsResolved, Decorrelated, Desugared, DomainsConsistent, EffectsPlanned,
    ExchangesValid, FunctionsResolved, InputSyntaxValid, PhysicalRequirementsMet,
    PhysicalStrategiesSelected, SourcesPrepared, WellTyped,
};
use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::fragment::PlanFragment;
use crate::graph::origin::Origin;
use crate::rule::Constraint;

/// Checks storage validity and `InputSyntaxValid` at the planner entry boundary.
pub fn check_input_boundary(graph: &PlanGraph) -> PlanResult<()> {
    if !graph.validate_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    if !InputSyntaxValid::holds(graph) {
        return Err(PlanError::ConstraintViolation {
            origin: Origin::none(),
        });
    }
    Ok(())
}

/// Checks storage validity and all twelve dispatch constraints at untrusted boundaries.
pub fn check_dispatch_constraints(graph: &PlanGraph) -> PlanResult<()> {
    if !graph.validate_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let ok = Desugared::holds(graph)
        && ColumnsResolved::holds(graph)
        && FunctionsResolved::holds(graph)
        && WellTyped::holds(graph)
        && Decorrelated::holds(graph)
        && SourcesPrepared::holds(graph)
        && EffectsPlanned::holds(graph)
        && DomainsConsistent::holds(graph)
        && PhysicalStrategiesSelected::holds(graph)
        && PhysicalRequirementsMet::holds(graph)
        && ExchangesValid::holds(graph)
        && ColumnSlotsBound::holds(graph);
    if !ok {
        return Err(PlanError::ConstraintViolation {
            origin: Origin::none(),
        });
    }
    Ok(())
}

/// Checks `FragmentClosed` and `ParametersBound` on an extracted fragment.
pub fn check_fragment_boundary(fragment: &PlanFragment) -> PlanResult<()> {
    if !fragment_closed(fragment) || !parameters_bound(fragment) {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    }
    Ok(())
}
