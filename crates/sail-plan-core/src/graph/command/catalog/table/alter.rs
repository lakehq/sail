// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::{
    PartitionTransform, partition_transform_ok,
};
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::{
    ColumnPath, CommandOption, CommandSortOrder, ObjectName, all_column_paths_ok,
    all_command_sort_orders_ok, column_path_ok, dt_ok, expr_ok, map_expr, name_ok, opt_sym_ok,
    options_ok, sym_ok, syms_ok,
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

/// Snapshot reference mutation for `AlterTableOp::AlterSnapshotReference`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceOp {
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

/// Column schema mutation inside `AlterTableOp::ReplaceColumns` or `AlterColumns`.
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
pub enum AlterTableOp {
    AlterSnapshotReference {
        operation: SnapshotReferenceOp,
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
    pub operation: AlterTableOp,
}

impl AlterTable {
    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if let AlterTableOp::AddCheckConstraint { expression, .. } = &self.operation {
            let slot = out.len() as u32;
            out.push(ScopedExpression {
                expression: *expression,
                scope: ExpressionScope::schema(0, None),
                context: ExpressionUseContext::predicate(),
                slot,
            });
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let AlterTableOp::AddCheckConstraint { expression, .. } = &self.operation {
            out.push(*expression);
        }
    }

    pub fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        let operation = match &self.operation {
            AlterTableOp::AddCheckConstraint {
                name,
                expression,
                source,
            } => AlterTableOp::AddCheckConstraint {
                name: *name,
                expression: map_expr(expression_map, *expression, origin)?,
                source: *source,
            },
            AlterTableOp::AlterSnapshotReference { .. }
            | AlterTableOp::AlterIdentifierFields { .. }
            | AlterTableOp::AlterPartitionSpec { .. }
            | AlterTableOp::SetWriteOrder { .. }
            | AlterTableOp::SetLocation { .. }
            | AlterTableOp::RenameTable { .. }
            | AlterTableOp::Unknown
            | AlterTableOp::ReplaceColumns { .. }
            | AlterTableOp::AlterColumns { .. }
            | AlterTableOp::SetTableProperties { .. }
            | AlterTableOp::UnsetTableProperties { .. }
            | AlterTableOp::AlterColumnType { .. }
            | AlterTableOp::AlterColumnDefault { .. }
            | AlterTableOp::SyncIdentity { .. }
            | AlterTableOp::DropCheckConstraint { .. }
            | AlterTableOp::ClusterBy { .. } => self.operation.clone(),
        };
        Ok(Self {
            table: self.table.clone(),
            if_exists: self.if_exists,
            operation,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table) && alter_table_op_ok(graph, &self.operation)
    }
}

fn column_position_ok(graph: &PlanGraph, pos: &ColumnPosition) -> bool {
    match pos {
        ColumnPosition::First => true,
        ColumnPosition::After(sym) => sym_ok(graph, *sym),
    }
}

fn column_change_ok(graph: &PlanGraph, change: &ColumnChange) -> bool {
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
            column_path_ok(graph, path)
                && dt_ok(graph, *data_type)
                && graph.is_valid_metadata(metadata)
                && opt_sym_ok(graph, *comment)
                && opt_sym_ok(graph, *default_sql)
                && match position {
                    Some(p) => column_position_ok(graph, p),
                    None => true,
                }
        }
        ColumnChange::Rename { path, new_name } => {
            column_path_ok(graph, path) && sym_ok(graph, *new_name)
        }
        ColumnChange::UpdateType {
            path,
            data_type,
            metadata,
        } => {
            column_path_ok(graph, path)
                && dt_ok(graph, *data_type)
                && graph.is_valid_metadata(metadata)
        }
        ColumnChange::UpdateComment { path, comment } => {
            column_path_ok(graph, path) && opt_sym_ok(graph, *comment)
        }
        ColumnChange::UpdateNullability { path, .. } | ColumnChange::Drop { path, .. } => {
            column_path_ok(graph, path)
        }
        ColumnChange::UpdatePosition { path, position } => {
            column_path_ok(graph, path) && column_position_ok(graph, position)
        }
        ColumnChange::UpdateDefault { path, default_sql } => {
            column_path_ok(graph, path) && opt_sym_ok(graph, *default_sql)
        }
    }
}

fn all_column_changes_ok(graph: &PlanGraph, changes: &[ColumnChange]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < changes.len() && valid {
        valid = column_change_ok(graph, &changes[i]);
        i += 1;
    }
    valid
}

fn alter_partition_spec_ok(
    graph: &PlanGraph,
    add: &Option<(PartitionTransform, Option<SymbolId>)>,
    drop: &Option<PartitionTransform>,
) -> bool {
    let add_ok = match add {
        Some(pair) => partition_transform_ok(graph, &pair.0) && opt_sym_ok(graph, pair.1),
        None => true,
    };
    let drop_ok = match drop {
        Some(t) => partition_transform_ok(graph, t),
        None => true,
    };
    add_ok && drop_ok
}

fn alter_table_op_ok(graph: &PlanGraph, op: &AlterTableOp) -> bool {
    match op {
        AlterTableOp::AlterSnapshotReference { operation } => match operation {
            SnapshotReferenceOp::Create { name, .. } | SnapshotReferenceOp::Drop { name, .. } => {
                sym_ok(graph, *name)
            }
        },
        AlterTableOp::AlterIdentifierFields { names, .. } => {
            all_column_paths_ok(graph, names.as_slice())
        }
        AlterTableOp::AlterPartitionSpec { add, drop } => alter_partition_spec_ok(graph, add, drop),
        AlterTableOp::SetWriteOrder {
            order,
            distribution,
        } => {
            all_command_sort_orders_ok(graph, order.as_slice()) && opt_sym_ok(graph, *distribution)
        }
        AlterTableOp::SetLocation { location } => sym_ok(graph, *location),
        AlterTableOp::RenameTable { name } => name_ok(graph, name),
        AlterTableOp::SyncIdentity { name } => column_path_ok(graph, name),
        AlterTableOp::Unknown => true,
        AlterTableOp::ReplaceColumns { columns } => {
            all_column_changes_ok(graph, columns.as_slice())
        }
        AlterTableOp::AlterColumns { changes } => all_column_changes_ok(graph, changes.as_slice()),
        AlterTableOp::SetTableProperties { properties } => options_ok(graph, properties.as_slice()),
        AlterTableOp::UnsetTableProperties { keys, .. } => syms_ok(graph, keys.as_slice()),
        AlterTableOp::AlterColumnType {
            name,
            data_type,
            metadata,
        } => {
            column_path_ok(graph, name)
                && dt_ok(graph, *data_type)
                && graph.is_valid_metadata(metadata)
        }
        AlterTableOp::AlterColumnDefault { name, default_sql } => {
            column_path_ok(graph, name) && opt_sym_ok(graph, *default_sql)
        }
        AlterTableOp::DropCheckConstraint { name, .. } => sym_ok(graph, *name),
        AlterTableOp::AddCheckConstraint {
            name,
            expression,
            source,
        } => sym_ok(graph, *name) && expr_ok(graph, *expression) && opt_sym_ok(graph, *source),
        AlterTableOp::ClusterBy { columns } => all_column_paths_ok(graph, columns.as_slice()),
    }
}
