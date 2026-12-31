// SPDX-License-Identifier: Apache-2.0

pub(crate) mod assignment;
pub(crate) mod evolution;
pub(crate) mod insert;
pub(crate) mod mapping;
pub(crate) mod merge;
pub(crate) mod target;

use sail_plan_core::graph::{Command, CommandKind, PlanGraph, WriteCommand};

use crate::analysis::command::write::insert::has_default_column_value;

/// Returns `true` when `command` requires its host target metadata before resolving dependent
/// scan relations (row-level writes for target eligibility, or inserts containing `DEFAULT`
/// placeholders that must be resolved before desugaring).
pub(crate) fn is_target_required_before_scans(graph: &PlanGraph, command: &Command) -> bool {
    if command.schema.is_ready() {
        return false;
    }
    match &command.kind {
        CommandKind::Write(
            WriteCommand::Delete(_) | WriteCommand::Update(_) | WriteCommand::Merge(_),
        ) => true,
        CommandKind::Write(WriteCommand::Insert(_)) => has_default_column_value(graph),
        _ => false,
    }
}
