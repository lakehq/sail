// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{CommandEffect, CommandKind, Deferred, Origin, PlanGraph, PlanRoot};
use sail_plan_macros::rule;

/// Declares command effects and verifies execution preconditions, establishing `EffectsPlanned`.
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
    ),
    preserves(DomainsConsistent),
)]
pub struct PlanEffects;

impl PlanEffects {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        if let PlanRoot::Command(command_id) = graph.root() {
            let Some(command) = graph.command_mut(command_id) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            let effect = match command.kind {
                CommandKind::Explain { .. } | CommandKind::Noop => CommandEffect::ReadOnly,
            };
            command.effect = Deferred::Ready(effect);
        }
        Ok(graph)
    }
}
