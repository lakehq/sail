// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{Command, CommandEffects, CommandKind, Deferred};

/// Resolves the complete, independent `CommandEffects` for `command`.
/// Never substitutes a default guess for commands whose effects depend on host/provider
/// metadata (such as procedures). `Explain` always remains read-only even when its target
/// describes mutations.
pub(crate) fn resolve_command_effects(command: &Command) -> PlanResult<CommandEffects> {
    if command.skipped {
        return Ok(CommandEffects::read_only());
    }
    if matches!(command.kind, CommandKind::Explain(_)) {
        return Ok(CommandEffects::read_only());
    }
    match command.effects {
        Deferred::Ready(resolved) => Ok(resolved),
        Deferred::Pending(()) => match command.declared_effects() {
            Some(declared) => Ok(declared),
            None => Err(PlanError::InvalidGraph {
                origin: command.origin,
            }),
        },
    }
}
