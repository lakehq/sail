// SPDX-License-Identifier: Apache-2.0

pub mod assignment;
pub mod evolution;
pub mod insert;
pub mod mapping;
pub mod merge;
pub mod target;

use sail_plan_core::graph::{Command, CommandKind, PlanGraph, WriteCommand};

/// Returns true when `command` requires its host target metadata before resolving dependent
/// scan relations (row-level writes for target eligibility, or inserts containing `DEFAULT`
/// placeholders that must be resolved before desugaring).
pub fn is_target_required_before_scans(graph: &PlanGraph, command: &Command) -> bool {
    if command.schema.is_ready() {
        return false;
    }
    match &command.kind {
        CommandKind::Write(
            WriteCommand::Delete(_) | WriteCommand::Update(_) | WriteCommand::Merge(_),
        ) => true,
        CommandKind::Write(WriteCommand::Insert(_)) => insert::has_default_column_value(graph),
        _ => false,
    }
}
