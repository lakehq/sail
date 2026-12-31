// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::{
    PartitionItem, apply_partition_scoped_expressions, are_partition_items_valid,
    map_partition_items, push_partition_scoped_expressions,
};
use crate::graph::command::{
    ColumnPath, ObjectName, are_column_paths_valid, is_name_valid, is_optional_name_valid,
    is_symbol_valid,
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

    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if let MaintenanceCommand::AnalyzeTable(command) = self {
            push_partition_scoped_expressions(command.partition.as_slice(), out);
        }
    }

    pub(crate) fn apply_scoped_expressions(
        &mut self,
        replacements: &[ExpressionId],
        cursor: &mut usize,
    ) {
        if let MaintenanceCommand::AnalyzeTable(command) = self {
            apply_partition_scoped_expressions(
                command.partition.as_mut_slice(),
                replacements,
                cursor,
            );
        }
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let MaintenanceCommand::AnalyzeTable(cmd) = self {
            for item in &cmd.partition {
                if let Some(expr) = item.value {
                    out.push(expr);
                }
            }
        }
    }

    pub(crate) fn remap_expressions(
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

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            MaintenanceCommand::RecoverPartitions(cmd) => is_name_valid(graph, &cmd.table),
            MaintenanceCommand::RefreshTable(cmd) => is_name_valid(graph, &cmd.table),
            MaintenanceCommand::RefreshByPath(cmd) => is_symbol_valid(graph, cmd.path),
            MaintenanceCommand::AnalyzeTable(cmd) => {
                is_name_valid(graph, &cmd.table)
                    && are_partition_items_valid(graph, cmd.partition.as_slice())
                    && are_column_paths_valid(graph, cmd.columns.as_slice())
            }
            MaintenanceCommand::AnalyzeTables(cmd) => is_optional_name_valid(graph, &cmd.from),
        }
    }
}
