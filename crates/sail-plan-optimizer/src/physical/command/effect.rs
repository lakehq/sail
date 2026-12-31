// SPDX-License-Identifier: Apache-2.0

use alloc::vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Command, CommandEffects, CommandKind, Deferred, PlanGraph, RelationId, RelationKind,
    WritePublication,
};

/// Resolves the complete, independent `CommandEffects` for `command`, composing provider-supplied
/// extra effects and executable input extension effects.
/// Never substitutes a default guess for commands whose effects depend on host/provider
/// metadata (such as procedures). `Explain` always remains read-only even when its target
/// describes mutations.
pub(crate) fn resolve_command_effects(
    graph: &PlanGraph,
    command: &Command,
    executable_inputs: &[RelationId],
) -> PlanResult<CommandEffects> {
    if command.skipped {
        return Ok(CommandEffects::read_only());
    }
    if matches!(command.kind, CommandKind::Explain(_)) {
        return Ok(CommandEffects::read_only());
    }
    let base = match command.effects {
        Deferred::Ready(resolved) => resolved,
        Deferred::Pending(()) => match command.declared_effects() {
            Some(declared) => declared,
            None => {
                return Err(PlanError::InvalidGraph {
                    origin: command.origin,
                });
            }
        },
    };
    let publication_effects = match command.physical_requirements.publication {
        WritePublication::Direct | WritePublication::Atomic => CommandEffects::read_only(),
        WritePublication::Staged | WritePublication::InPlaceReplace => {
            CommandEffects::catalog_and_data()
        }
    };
    let input_effects = collect_input_extension_effects(graph, executable_inputs);
    Ok(base
        .union(publication_effects)
        .union(command.physical_requirements.extra_effects)
        .union(input_effects))
}

/// Collects the union of execution effects declared on reachable `RelationKind::Extension` nodes
/// inside `executable_inputs`.
fn collect_input_extension_effects(
    graph: &PlanGraph,
    executable_inputs: &[RelationId],
) -> CommandEffects {
    let mut effects = CommandEffects::read_only();
    let mut visited = vec![false; graph.relations().len()];
    let mut stack = executable_inputs.to_vec();
    while let Some(relation_id) = stack.pop() {
        let index = relation_id.0 as usize;
        if index < visited.len() && !visited[index] {
            visited[index] = true;
            let Some(relation) = graph.relation(relation_id) else {
                continue;
            };
            if let RelationKind::Extension(ext) = &relation.kind {
                effects = effects.union(ext.effect);
            }
            relation.kind.push_inputs(&mut stack);
        }
    }
    effects
}
