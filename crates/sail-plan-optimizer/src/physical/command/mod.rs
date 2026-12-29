// SPDX-License-Identifier: Apache-2.0

mod effect;
mod placement;
mod write;

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandId, CommandKind, DataType, Deferred, DisplayCommand, Field, Origin, PlanGraph, Schema,
};
use sail_plan_macro::rule;

use crate::physical::command::effect::resolve_command_effects;
use crate::physical::command::placement::resolve_command_placement;
use crate::physical::command::write::{
    enforce_command_physical_requirements, resolve_command_executable_inputs,
    resolve_command_result_contract,
};

/// Declares command schema, result contract, independent effects, executable input slots, and
/// placement requirements, establishing `EffectsPlanned`.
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
        let reachable = graph.reachable_commands();
        let command_count = graph.commands().len();
        let mut i = 0usize;
        while i < command_count {
            if i < reachable.len() && reachable[i] {
                plan_command(&mut graph, CommandId(i as u32))?;
            }
            i += 1;
        }
        Ok(graph)
    }
}

fn plan_command(graph: &mut PlanGraph, command_id: CommandId) -> PlanResult<()> {
    let Some(command) = graph.command(command_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let mut executable_inputs = resolve_command_executable_inputs(&command);
    let effects = resolve_command_effects(graph, &command, executable_inputs.as_slice())?;
    let placement = resolve_command_placement(&command);
    let result = resolve_command_result_contract(&command);
    enforce_command_physical_requirements(
        graph,
        &command.physical_requirements,
        command.schema_bindings.as_slice(),
        command.skipped,
        command.origin,
        executable_inputs.as_mut_slice(),
    )?;
    let schema = if command.schema.is_pending() {
        Some(build_default_command_schema(graph, &command.kind)?)
    } else {
        None
    };
    let Some(slot) = graph.command_mut(command_id) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    if let Some(ready_schema) = schema {
        slot.schema = Deferred::Ready(ready_schema);
    }
    slot.result = Deferred::Ready(result);
    slot.effects = Deferred::Ready(effects);
    slot.placement = Deferred::Ready(placement);
    slot.executable_inputs = Deferred::Ready(executable_inputs);
    Ok(())
}

fn build_default_command_schema(graph: &mut PlanGraph, kind: &CommandKind) -> PlanResult<Schema> {
    match kind {
        CommandKind::Display(DisplayCommand::ShowString(_)) => {
            build_single_utf8_schema(graph, "show_string")
        }
        CommandKind::Display(DisplayCommand::HtmlString(_)) => {
            build_single_utf8_schema(graph, "html_string")
        }
        CommandKind::Explain(_) => build_single_utf8_schema(graph, "plan"),
        CommandKind::Catalog(_)
        | CommandKind::Write(_)
        | CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Session(_)
        | CommandKind::Procedure(_)
        | CommandKind::Streaming(_)
        | CommandKind::Noop => Ok(Schema::new(Vec::new())),
    }
}

fn build_single_utf8_schema(graph: &mut PlanGraph, col_name: &str) -> PlanResult<Schema> {
    let name = graph.intern_symbol(col_name)?;
    let utf8 = graph.add_data_type(DataType::Utf8)?;
    Ok(Schema::new(vec![Field::new(name, utf8, false)]))
}
