// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::{
    PartitionTransform, is_partition_transform_valid,
};
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::{
    ColumnPath, CommandOption, CommandSortOrder, ObjectName, are_column_paths_valid,
    are_command_sort_orders_valid, are_options_valid, are_symbols_valid, is_column_path_valid,
    is_data_type_valid, is_expression_valid, is_name_valid, is_optional_symbol_valid,
    is_symbol_valid, map_expression,
};
use crate::graph::id::{DataTypeId, ExpressionId, SymbolId};
use crate::graph::metadata::Metadata;
use crate::graph::origin::Origin;

/// Snapshot reference kind for `ALTER TABLE ... CREATE/DROP BRANCH/TAG`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceType {
    Branch,
    Tag,
}

/// Snapshot reference creation mode.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceCreateMode {
    Create,
    CreateIfNotExists,
    CreateOrReplace,
    Replace,
}

/// Snapshot reference mutation for `AlterTableOperation::AlterSnapshotReference`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceOperation {
    Create {
        name: SymbolId,
        reference_type: SnapshotReferenceType,
        mode: SnapshotReferenceCreateMode,
        snapshot_id: Option<i64>,
        max_ref_age_ms: Option<i64>,
        min_snapshots_to_keep: Option<i32>,
        max_snapshot_age_ms: Option<i64>,
    },
    Drop {
        name: SymbolId,
        reference_type: SnapshotReferenceType,
        if_exists: bool,
    },
}

/// Column placement inside `ColumnChange`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnPosition {
    First,
    After(SymbolId),
}

/// Column schema mutation inside `AlterTableOperation::ReplaceColumns` or `AlterColumns`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnChange {
    Add {
        path: ColumnPath,
        data_type: DataTypeId,
        metadata: Metadata,
        nullable: bool,
        comment: Option<SymbolId>,
        default_sql: Option<SymbolId>,
        position: Option<ColumnPosition>,
    },
    Rename {
        path: ColumnPath,
        new_name: SymbolId,
    },
    UpdateType {
        path: ColumnPath,
        data_type: DataTypeId,
        metadata: Metadata,
    },
    UpdateComment {
        path: ColumnPath,
        comment: Option<SymbolId>,
    },
    UpdateNullability {
        path: ColumnPath,
        nullable: bool,
    },
    UpdatePosition {
        path: ColumnPath,
        position: ColumnPosition,
    },
    UpdateDefault {
        path: ColumnPath,
        default_sql: Option<SymbolId>,
    },
    Drop {
        path: ColumnPath,
        if_exists: bool,
    },
}

/// `ALTER TABLE` operation variants.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AlterTableOperation {
    AlterSnapshotReference {
        operation: SnapshotReferenceOperation,
    },
    AlterIdentifierFields {
        names: Vec<ColumnPath>,
        drop: bool,
    },
    AlterPartitionSpec {
        add: Option<(PartitionTransform, Option<SymbolId>)>,
        drop: Option<PartitionTransform>,
    },
    SetWriteOrder {
        order: Vec<CommandSortOrder>,
        distribution: Option<SymbolId>,
    },
    SetLocation {
        location: SymbolId,
    },
    RenameTable {
        name: ObjectName,
    },
    Unknown,
    ReplaceColumns {
        columns: Vec<ColumnChange>,
    },
    AlterColumns {
        changes: Vec<ColumnChange>,
    },
    SetTableProperties {
        properties: Vec<CommandOption>,
    },
    UnsetTableProperties {
        keys: Vec<SymbolId>,
        if_exists: bool,
    },
    AlterColumnType {
        name: ColumnPath,
        data_type: DataTypeId,
        metadata: Metadata,
    },
    AlterColumnDefault {
        name: ColumnPath,
        default_sql: Option<SymbolId>,
    },
    SyncIdentity {
        name: ColumnPath,
    },
    DropCheckConstraint {
        name: SymbolId,
        if_exists: bool,
    },
    AddCheckConstraint {
        name: SymbolId,
        expression: ExpressionId,
        source: Option<SymbolId>,
    },
    ClusterBy {
        columns: Vec<ColumnPath>,
    },
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AlterTable {
    pub table: ObjectName,
    pub if_exists: bool,
    pub operation: AlterTableOperation,
}

impl AlterTable {
    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if let AlterTableOperation::AddCheckConstraint { expression, .. } = &self.operation {
            let slot = out.len() as u32;
            out.push(ScopedExpression {
                expression: *expression,
                scope: ExpressionScope::schema(0, None),
                context: ExpressionUseContext::predicate(),
                slot,
            });
        }
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let AlterTableOperation::AddCheckConstraint { expression, .. } = &self.operation {
            out.push(*expression);
        }
    }

    pub(crate) fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        let operation = match &self.operation {
            AlterTableOperation::AddCheckConstraint {
                name,
                expression,
                source,
            } => AlterTableOperation::AddCheckConstraint {
                name: *name,
                expression: map_expression(expression_map, *expression, origin)?,
                source: *source,
            },
            AlterTableOperation::AlterSnapshotReference { .. }
            | AlterTableOperation::AlterIdentifierFields { .. }
            | AlterTableOperation::AlterPartitionSpec { .. }
            | AlterTableOperation::SetWriteOrder { .. }
            | AlterTableOperation::SetLocation { .. }
            | AlterTableOperation::RenameTable { .. }
            | AlterTableOperation::Unknown
            | AlterTableOperation::ReplaceColumns { .. }
            | AlterTableOperation::AlterColumns { .. }
            | AlterTableOperation::SetTableProperties { .. }
            | AlterTableOperation::UnsetTableProperties { .. }
            | AlterTableOperation::AlterColumnType { .. }
            | AlterTableOperation::AlterColumnDefault { .. }
            | AlterTableOperation::SyncIdentity { .. }
            | AlterTableOperation::DropCheckConstraint { .. }
            | AlterTableOperation::ClusterBy { .. } => self.operation.clone(),
        };
        Ok(Self {
            table: self.table.clone(),
            if_exists: self.if_exists,
            operation,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table) && is_alter_table_operation_valid(graph, &self.operation)
    }
}

fn is_column_position_valid(graph: &PlanGraph, pos: &ColumnPosition) -> bool {
    match pos {
        ColumnPosition::First => true,
        ColumnPosition::After(sym) => is_symbol_valid(graph, *sym),
    }
}

fn is_column_change_valid(graph: &PlanGraph, change: &ColumnChange) -> bool {
    match change {
        ColumnChange::Add {
            path,
            data_type,
            metadata,
            comment,
            default_sql,
            position,
            ..
        } => {
            is_column_path_valid(graph, path)
                && is_data_type_valid(graph, *data_type)
                && graph.is_valid_metadata(metadata)
                && is_optional_symbol_valid(graph, *comment)
                && is_optional_symbol_valid(graph, *default_sql)
                && match position {
                    Some(p) => is_column_position_valid(graph, p),
                    None => true,
                }
        }
        ColumnChange::Rename { path, new_name } => {
            is_column_path_valid(graph, path) && is_symbol_valid(graph, *new_name)
        }
        ColumnChange::UpdateType {
            path,
            data_type,
            metadata,
        } => {
            is_column_path_valid(graph, path)
                && is_data_type_valid(graph, *data_type)
                && graph.is_valid_metadata(metadata)
        }
        ColumnChange::UpdateComment { path, comment } => {
            is_column_path_valid(graph, path) && is_optional_symbol_valid(graph, *comment)
        }
        ColumnChange::UpdateNullability { path, .. } | ColumnChange::Drop { path, .. } => {
            is_column_path_valid(graph, path)
        }
        ColumnChange::UpdatePosition { path, position } => {
            is_column_path_valid(graph, path) && is_column_position_valid(graph, position)
        }
        ColumnChange::UpdateDefault { path, default_sql } => {
            is_column_path_valid(graph, path) && is_optional_symbol_valid(graph, *default_sql)
        }
    }
}

fn are_column_changes_valid(graph: &PlanGraph, changes: &[ColumnChange]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < changes.len() && valid {
        valid = is_column_change_valid(graph, &changes[i]);
        i += 1;
    }
    valid
}

fn is_alter_partition_spec_valid(
    graph: &PlanGraph,
    add: &Option<(PartitionTransform, Option<SymbolId>)>,
    drop: &Option<PartitionTransform>,
) -> bool {
    let add_ok = match add {
        Some(pair) => {
            is_partition_transform_valid(graph, &pair.0) && is_optional_symbol_valid(graph, pair.1)
        }
        None => true,
    };
    let drop_ok = match drop {
        Some(t) => is_partition_transform_valid(graph, t),
        None => true,
    };
    add_ok && drop_ok
}

fn is_alter_table_operation_valid(graph: &PlanGraph, op: &AlterTableOperation) -> bool {
    match op {
        AlterTableOperation::AlterSnapshotReference { operation } => match operation {
            SnapshotReferenceOperation::Create { name, .. }
            | SnapshotReferenceOperation::Drop { name, .. } => is_symbol_valid(graph, *name),
        },
        AlterTableOperation::AlterIdentifierFields { names, .. } => {
            are_column_paths_valid(graph, names.as_slice())
        }
        AlterTableOperation::AlterPartitionSpec { add, drop } => {
            is_alter_partition_spec_valid(graph, add, drop)
        }
        AlterTableOperation::SetWriteOrder {
            order,
            distribution,
        } => {
            are_command_sort_orders_valid(graph, order.as_slice())
                && is_optional_symbol_valid(graph, *distribution)
        }
        AlterTableOperation::SetLocation { location } => is_symbol_valid(graph, *location),
        AlterTableOperation::RenameTable { name } => is_name_valid(graph, name),
        AlterTableOperation::SyncIdentity { name } => is_column_path_valid(graph, name),
        AlterTableOperation::Unknown => true,
        AlterTableOperation::ReplaceColumns { columns } => {
            are_column_changes_valid(graph, columns.as_slice())
        }
        AlterTableOperation::AlterColumns { changes } => {
            are_column_changes_valid(graph, changes.as_slice())
        }
        AlterTableOperation::SetTableProperties { properties } => {
            are_options_valid(graph, properties.as_slice())
        }
        AlterTableOperation::UnsetTableProperties { keys, .. } => {
            are_symbols_valid(graph, keys.as_slice())
        }
        AlterTableOperation::AlterColumnType {
            name,
            data_type,
            metadata,
        } => {
            is_column_path_valid(graph, name)
                && is_data_type_valid(graph, *data_type)
                && graph.is_valid_metadata(metadata)
        }
        AlterTableOperation::AlterColumnDefault { name, default_sql } => {
            is_column_path_valid(graph, name) && is_optional_symbol_valid(graph, *default_sql)
        }
        AlterTableOperation::DropCheckConstraint { name, .. } => is_symbol_valid(graph, *name),
        AlterTableOperation::AddCheckConstraint {
            name,
            expression,
            source,
        } => {
            is_symbol_valid(graph, *name)
                && is_expression_valid(graph, *expression)
                && is_optional_symbol_valid(graph, *source)
        }
        AlterTableOperation::ClusterBy { columns } => {
            are_column_paths_valid(graph, columns.as_slice())
        }
    }
}
