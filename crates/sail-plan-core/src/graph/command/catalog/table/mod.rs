// SPDX-License-Identifier: Apache-2.0

mod alter;
mod clone;
mod create;
mod definition;
mod ops;

use alloc::vec::Vec;

pub use crate::graph::command::catalog::table::alter::{
    AlterTable, AlterTableOperation, ColumnChange, ColumnPosition, SnapshotReferenceCreateMode,
    SnapshotReferenceOperation, SnapshotReferenceType,
};
pub use crate::graph::command::catalog::table::clone::{CloneTable, TableTemporal};
pub use crate::graph::command::catalog::table::create::{
    CreateTable, CreateTableMode, TableContents, TableLike,
};
pub use crate::graph::command::catalog::table::definition::{
    BucketBy, PartitionColumn, PartitionTransform, TableColumnDefinition, TableColumnIdentity,
    TableConstraint, TableDefinition, TableFileFormat, TableRowFormat,
};
pub(crate) use crate::graph::command::catalog::table::definition::{
    are_partition_transforms_valid, is_bucket_by_valid, is_file_format_valid,
    is_partition_transform_valid, is_row_format_valid,
};
use crate::graph::command::write::PartitionItem;
use crate::graph::command::{ColumnPath, ObjectName};
use crate::graph::id::{RelationId, SymbolId};

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowTables {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowTableExtended {
    pub database: Option<ObjectName>,
    pub pattern: SymbolId,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListTables {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct GetTable {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableExists {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListColumns {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowPartitions {
    pub table: ObjectName,
    pub partition: Vec<PartitionItem>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowTableProperties {
    pub table: ObjectName,
    pub property: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowCreateTable {
    pub table: ObjectName,
    pub as_serde: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeTable {
    pub table: ObjectName,
    pub extended: bool,
    pub partition: Vec<PartitionItem>,
    pub column: Option<ColumnPath>,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeQuery {
    pub query: RelationId,
}

/// Convert a table to a requested storage format (for example `CONVERT TO DELTA`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ConvertTable {
    pub table: ObjectName,
    pub target_format: SymbolId,
    pub collect_stats: bool,
    pub partition_by: Vec<TableColumnDefinition>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DropTable {
    pub table: ObjectName,
    pub if_exists: bool,
    pub purge: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommentOnTable {
    pub table: ObjectName,
    pub value: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommentOnColumn {
    pub column: ColumnPath,
    pub value: Option<SymbolId>,
}
