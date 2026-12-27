// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandEffect, CommandId, CommandKind, DataType, Deferred, DmlCommand, Field, Origin,
    PlanGraph, Schema, TaskPlacement,
};
use sail_plan_macro::rule;

/// Declares command effects and placement requirements independently, establishing `EffectsPlanned`.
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
                plan_root_command_effects(&mut graph, CommandId(i as u32))?;
            }
            i += 1;
        }
        Ok(graph)
    }
}

fn plan_root_command_effects(graph: &mut PlanGraph, command_id: CommandId) -> PlanResult<()> {
    let Some((schema_kind, effect, placement)) = inspect_command_plan(graph, command_id) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let schema = match schema_kind {
        0 => None,
        1 => Some(build_single_utf8_schema(graph, "show_string")?),
        2 => Some(build_single_utf8_schema(graph, "html_string")?),
        3 => Some(build_single_utf8_schema(graph, "plan")?),
        _ => Some(Schema::new(Vec::new())),
    };
    let Some(command) = graph.command_mut(command_id) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    if let Some(ready_schema) = schema {
        command.schema = Deferred::Ready(ready_schema);
    }
    command.effect = Deferred::Ready(effect);
    command.placement = Deferred::Ready(placement);
    Ok(())
}

fn resolve_deferred_effect(
    current: Deferred<CommandEffect>,
    fallback: CommandEffect,
) -> CommandEffect {
    match current {
        Deferred::Ready(existing) => existing,
        Deferred::Pending(_) => fallback,
    }
}

fn resolve_deferred_placement(
    current: Deferred<TaskPlacement>,
    fallback: TaskPlacement,
) -> TaskPlacement {
    match current {
        Deferred::Ready(existing) => existing,
        Deferred::Pending(_) => fallback,
    }
}

fn inspect_command_kind(
    kind: &CommandKind,
    needs_schema: bool,
    current_effect: Deferred<CommandEffect>,
    current_placement: Deferred<TaskPlacement>,
    requires_driver_handle: bool,
) -> (u8, CommandEffect, TaskPlacement) {
    match kind {
        CommandKind::ShowString { .. } => (
            if needs_schema { 1 } else { 0 },
            CommandEffect::ReadOnly,
            TaskPlacement::Worker,
        ),
        CommandKind::HtmlString { .. } => (
            if needs_schema { 2 } else { 0 },
            CommandEffect::ReadOnly,
            TaskPlacement::Worker,
        ),
        CommandKind::Explain { .. } => (
            if needs_schema { 3 } else { 0 },
            CommandEffect::ReadOnly,
            TaskPlacement::Driver,
        ),
        CommandKind::Noop => (
            if needs_schema { 4 } else { 0 },
            CommandEffect::ReadOnly,
            TaskPlacement::Driver,
        ),
        CommandKind::Dml(dml) => {
            let eff = resolve_deferred_effect(current_effect, kind.declared_effect());
            let default_place = match dml {
                DmlCommand::ScopedExpressions { .. } => TaskPlacement::Driver,
                DmlCommand::Delete { .. }
                | DmlCommand::Update { .. }
                | DmlCommand::Merge { .. } => {
                    if requires_driver_handle {
                        TaskPlacement::Driver
                    } else {
                        TaskPlacement::Worker
                    }
                }
            };
            let place = resolve_deferred_placement(current_placement, default_place);
            let schema_kind = if needs_schema { 4 } else { 0 };
            (schema_kind, eff, place)
        }
        CommandKind::Session(_)
        | CommandKind::Catalog(_)
        | CommandKind::Write(_)
        | CommandKind::Procedure(_)
        | CommandKind::Maintenance(_) => {
            let eff = resolve_deferred_effect(current_effect, kind.declared_effect());
            let default_place = if requires_driver_handle {
                TaskPlacement::Driver
            } else {
                TaskPlacement::Worker
            };
            let place = resolve_deferred_placement(current_placement, default_place);
            let schema_kind = if needs_schema { 4 } else { 0 };
            (schema_kind, eff, place)
        }
    }
}

fn inspect_command_plan(
    graph: &PlanGraph,
    command_id: CommandId,
) -> Option<(u8, CommandEffect, TaskPlacement)> {
    let command = graph.command(command_id)?;
    let needs_schema = command.schema.is_pending();
    Some(inspect_command_kind(
        &command.kind,
        needs_schema,
        command.effect,
        command.placement,
        command.requires_driver_handle,
    ))
}

fn build_single_utf8_schema(graph: &mut PlanGraph, col_name: &str) -> PlanResult<Schema> {
    let name = graph.intern_symbol(col_name)?;
    let utf8 = graph.add_data_type(DataType::Utf8)?;
    Ok(Schema::new(vec![Field::new(name, utf8, false)]))
}
