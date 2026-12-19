// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::command::{CommandEffect, CommandKind};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_macros::rule;

/// Declares command effects and verifies execution preconditions, establishing `EffectsPlanned`.
#[rule(
    method = plan_effects,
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
    fn plan_effects(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        if let PlanRoot::Command(cid) = graph.root() {
            let Some(cmd) = graph.command_mut(cid) else {
                return Err(PlanError::InvalidIndex {
                    origin: sail_plan_core::graph::origin::Origin::none(),
                });
            };
            let effect = match cmd.kind {
                CommandKind::Explain { .. } | CommandKind::Noop => CommandEffect::ReadOnly,
            };
            cmd.effect = Deferred::Ready(effect);
        }
        Ok(graph)
    }
}
