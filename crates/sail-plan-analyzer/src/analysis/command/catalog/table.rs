// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::Command;

/// Returns `true` when `command` is an `ALTER TABLE IF EXISTS ... ADD CONSTRAINT` whose target
/// table does not exist (no-op command), so its CHECK expression must not be analyzed against
/// an empty schema.
pub(crate) fn is_skipped_if_exists_check_constraint(command: &Command) -> bool {
    command.is_skipped_if_exists_check_constraint()
}
