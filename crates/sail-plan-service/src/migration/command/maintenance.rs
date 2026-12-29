// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    AnalyzeTable, AnalyzeTables, ColumnPath, CommandKind, MaintenanceCommand, RecoverPartitions,
    RefreshByPath, RefreshTable,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(super) fn translate_maintenance_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::RecoverPartitions { table } => {
                let origin = self.origins.record("RecoverPartitions", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Maintenance(MaintenanceCommand::RecoverPartitions(
                        RecoverPartitions { table },
                    )),
                    origin,
                )
            }
            spec::CommandNode::RefreshTable { table } => {
                let origin = self.origins.record("RefreshTable", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Maintenance(MaintenanceCommand::RefreshTable(RefreshTable {
                        table,
                    })),
                    origin,
                )
            }
            spec::CommandNode::RefreshByPath { path } => {
                let origin = self.origins.record("RefreshByPath", plan_id);
                let path = self.intern(path)?;
                self.set_root_site_command(
                    CommandKind::Maintenance(MaintenanceCommand::RefreshByPath(RefreshByPath {
                        path,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AnalyzeTable {
                table,
                partition,
                columns,
                no_scan,
            } => {
                let origin = self.origins.record("AnalyzeTable", plan_id);
                let table = self.intern_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                let mut cols = Vec::with_capacity(columns.len());
                for c in columns {
                    cols.push(ColumnPath::new(self.intern_object_name(c)?));
                }
                self.set_root_site_command(
                    CommandKind::Maintenance(MaintenanceCommand::AnalyzeTable(AnalyzeTable {
                        table,
                        partition,
                        columns: cols,
                        no_scan: *no_scan,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AnalyzeTables { from, no_scan } => {
                let origin = self.origins.record("AnalyzeTables", plan_id);
                let from = self.intern_optional_name(from.as_ref())?;
                self.set_root_site_command(
                    CommandKind::Maintenance(MaintenanceCommand::AnalyzeTables(AnalyzeTables {
                        from,
                        no_scan: *no_scan,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in maintenance translation".to_string(),
            )),
        }
    }
}
