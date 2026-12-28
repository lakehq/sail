// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::graph::{
    Command, CommandKind, CommandResultContract, Deferred, RelationId, WriteCommand,
};

/// Resolves the ordered executable relational input slots selected for `command`.
pub(crate) fn resolve_command_executable_inputs(command: &Command) -> Vec<RelationId> {
    if command.skipped {
        return Vec::new();
    }
    match &command.executable_inputs {
        Deferred::Ready(inputs) => inputs.clone(),
        Deferred::Pending(()) => command.default_executable_inputs(),
    }
}

/// Resolves the default portable result contract for `command` when not already set by analysis
/// or host metadata.
pub(crate) fn resolve_command_result_contract(command: &Command) -> CommandResultContract {
    if let Deferred::Ready(existing) = command.result {
        return existing;
    }
    match &command.kind {
        CommandKind::Display(_) | CommandKind::Explain(_) => {
            CommandResultContract::formatted_text()
        }
        CommandKind::Noop => CommandResultContract::empty(),
        CommandKind::Write(write) => match write {
            WriteCommand::Delete(_) | WriteCommand::Update(_) => {
                CommandResultContract::affected_rows()
            }
            WriteCommand::Merge(_) => CommandResultContract::provider_metrics(),
            WriteCommand::Insert(_) | WriteCommand::Truncate(_) | WriteCommand::Load(_) => {
                CommandResultContract::empty()
            }
        },
        CommandKind::Procedure(_) => CommandResultContract::dynamic(),
        CommandKind::Catalog(_)
        | CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Session(_)
        | CommandKind::Streaming(_) => CommandResultContract::dynamic(),
    }
}
