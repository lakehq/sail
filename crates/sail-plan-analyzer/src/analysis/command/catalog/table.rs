// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{AlterTableOperation, CatalogCommand, Command, CommandKind};

/// Returns true when `command` is an `ALTER TABLE IF EXISTS ... ADD CONSTRAINT` whose target
/// table does not exist (no-op command), so its CHECK expression must not be analyzed against
/// an empty schema.
pub fn is_skipped_if_exists_check_constraint(command: &Command) -> bool {
    if command.skipped {
        return true;
    }
    matches!(
        &command.kind,
        CommandKind::Catalog(CatalogCommand::AlterTable(alter))
            if alter.if_exists && matches!(alter.operation, AlterTableOperation::AddCheckConstraint { .. })
    ) && command.schema_bindings.is_empty()
}
