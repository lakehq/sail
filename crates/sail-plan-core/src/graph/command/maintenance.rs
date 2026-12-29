// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::{
    PartitionItem, map_partition_items, partition_items_ok, push_partition_scoped_expressions,
};
use crate::graph::command::{
    ColumnPath, ObjectName, all_column_paths_ok, name_ok, opt_name_ok, sym_ok,
};
use crate::graph::id::{ExpressionId, SymbolId};
use crate::graph::origin::Origin;

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RecoverPartitions {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RefreshTable {
    pub table: ObjectName,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RefreshByPath {
    pub path: SymbolId,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AnalyzeTable {
    pub table: ObjectName,
    pub partition: Vec<PartitionItem>,
    pub columns: Vec<ColumnPath>,
    pub no_scan: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AnalyzeTables {
    pub from: Option<ObjectName>,
    pub no_scan: bool,
}

/// Commands maintaining data organization, metadata consistency, and statistics.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MaintenanceCommand {
    RecoverPartitions(RecoverPartitions),
    RefreshTable(RefreshTable),
    RefreshByPath(RefreshByPath),
    AnalyzeTable(AnalyzeTable),
    AnalyzeTables(AnalyzeTables),
}

impl MaintenanceCommand {
    pub fn declared_effects(&self) -> CommandEffects {
        match self {
            MaintenanceCommand::RefreshTable(_) | MaintenanceCommand::RefreshByPath(_) => {
                CommandEffects::session_only()
            }
            MaintenanceCommand::RecoverPartitions(_)
            | MaintenanceCommand::AnalyzeTable(_)
            | MaintenanceCommand::AnalyzeTables(_) => CommandEffects::catalog_only(),
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if let MaintenanceCommand::AnalyzeTable(cmd) = self {
            push_partition_scoped_expressions(cmd.partition.as_slice(), out);
        }
    }

    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId], cursor: &mut usize) {
        if let MaintenanceCommand::AnalyzeTable(cmd) = self {
            crate::graph::command::write::partition::apply_partition_scoped_expressions(
                cmd.partition.as_mut_slice(),
                replacements,
                cursor,
            );
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let MaintenanceCommand::AnalyzeTable(cmd) = self {
            for item in &cmd.partition {
                if let Some(expr) = item.value {
                    out.push(expr);
                }
            }
        }
    }

    pub fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            MaintenanceCommand::AnalyzeTable(cmd) => {
                Ok(MaintenanceCommand::AnalyzeTable(AnalyzeTable {
                    table: cmd.table.clone(),
                    partition: map_partition_items(
                        cmd.partition.as_slice(),
                        expression_map,
                        origin,
                    )?,
                    columns: cmd.columns.clone(),
                    no_scan: cmd.no_scan,
                }))
            }
            MaintenanceCommand::RecoverPartitions(_)
            | MaintenanceCommand::RefreshTable(_)
            | MaintenanceCommand::RefreshByPath(_)
            | MaintenanceCommand::AnalyzeTables(_) => Ok(self.clone()),
        }
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            MaintenanceCommand::RecoverPartitions(cmd) => name_ok(graph, &cmd.table),
            MaintenanceCommand::RefreshTable(cmd) => name_ok(graph, &cmd.table),
            MaintenanceCommand::RefreshByPath(cmd) => sym_ok(graph, cmd.path),
            MaintenanceCommand::AnalyzeTable(cmd) => {
                name_ok(graph, &cmd.table)
                    && partition_items_ok(graph, cmd.partition.as_slice())
                    && all_column_paths_ok(graph, cmd.columns.as_slice())
            }
            MaintenanceCommand::AnalyzeTables(cmd) => opt_name_ok(graph, &cmd.from),
        }
    }
}
