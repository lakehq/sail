// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandEffect, CommandId, CommandKind, DataType, Deferred, Field, Origin, PlanGraph, PlanRoot,
    Schema,
};
use sail_plan_macro::rule;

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
            plan_root_command_effects(&mut graph, command_id)?;
        }
        Ok(graph)
    }
}

fn plan_root_command_effects(graph: &mut PlanGraph, command_id: CommandId) -> PlanResult<()> {
    let Some((schema_kind, effect)) = inspect_command_plan(graph, command_id) else {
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
    Ok(())
}

fn inspect_command_plan(graph: &PlanGraph, command_id: CommandId) -> Option<(u8, CommandEffect)> {
    let command = graph.command(command_id)?;
    let needs_schema = command.schema.is_pending();
    match command.kind {
        CommandKind::ShowString { .. } => {
            let kind = if needs_schema { 1 } else { 0 };
            Some((kind, CommandEffect::ReadOnly))
        }
        CommandKind::HtmlString { .. } => {
            let kind = if needs_schema { 2 } else { 0 };
            Some((kind, CommandEffect::ReadOnly))
        }
        CommandKind::Explain { .. } => {
            let kind = if needs_schema { 3 } else { 0 };
            Some((kind, CommandEffect::ReadOnly))
        }
        CommandKind::Noop => {
            let kind = if needs_schema { 4 } else { 0 };
            Some((kind, CommandEffect::ReadOnly))
        }
        CommandKind::Action {
            declared_effect, ..
        } => {
            let kind = if needs_schema { 4 } else { 0 };
            let eff = match command.effect {
                Deferred::Ready(existing) => existing,
                Deferred::Pending(_) => declared_effect,
            };
            Some((kind, eff))
        }
    }
}

fn build_single_utf8_schema(graph: &mut PlanGraph, col_name: &str) -> PlanResult<Schema> {
    let name = graph.intern_symbol(col_name)?;
    let utf8 = graph.add_data_type(DataType::Utf8)?;
    Ok(Schema::new(vec![Field::new(name, utf8, false)]))
}
