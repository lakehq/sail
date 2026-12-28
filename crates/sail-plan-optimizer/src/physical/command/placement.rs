// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{Command, CommandKind, Deferred, TaskPlacement};

/// Resolves execution placement independently of command family and mutation effects.
pub(crate) fn resolve_command_placement(command: &Command) -> TaskPlacement {
    if let Deferred::Ready(existing) = command.placement {
        return existing;
    }
    match &command.kind {
        CommandKind::Display(_) => TaskPlacement::Worker,
        CommandKind::Explain(_) | CommandKind::Noop => TaskPlacement::Driver,
        CommandKind::Catalog(_)
        | CommandKind::Write(_)
        | CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Session(_)
        | CommandKind::Procedure(_)
        | CommandKind::Streaming(_) => {
            if command.skipped || command.requires_driver_handle {
                TaskPlacement::Driver
            } else {
                TaskPlacement::Worker
            }
        }
    }
}
