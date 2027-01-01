// SPDX-License-Identifier: Apache-2.0

mod analyze;
mod recover;
mod refresh;

use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::MaintenanceCommand;

use crate::error::PlanServiceResult;

pub(crate) fn resolve(cmd: &MaintenanceCommand) -> PlanServiceResult<ExternalSchemaDescription> {
    match cmd {
        MaintenanceCommand::RecoverPartitions(cmd) => recover::resolve(cmd),
        MaintenanceCommand::RefreshTable(cmd) => refresh::resolve_table(cmd),
        MaintenanceCommand::RefreshByPath(cmd) => refresh::resolve_by_path(cmd),
        MaintenanceCommand::AnalyzeTable(cmd) => analyze::resolve_table(cmd),
        MaintenanceCommand::AnalyzeTables(cmd) => analyze::resolve_tables(cmd),
    }
}
