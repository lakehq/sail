// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::{DataTypeId, ExpressionId, SymbolId};
use crate::graph::metadata::Metadata;

/// Portable explain mode preserved natively on `CommandKind::Explain`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExplainModeCmd {
    Unspecified,
    Simple,
    Analyze,
    Verbose,
    Extended,
    Codegen,
    Cost,
    Formatted,
}

/// Key-value string option or property attached to a command.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandOption {
    pub key: SymbolId,
    pub value: SymbolId,
}

/// One column entry in a `PARTITION (...)` specification with an optional scalar expression value.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandPartitionItem {
    pub column: SymbolId,
    pub value: Option<ExpressionId>,
}

/// Temporal selector for `CloneTable` (`VERSION AS OF` or `TIMESTAMP AS OF`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandTemporal {
    Version { value: ExpressionId },
    Timestamp { value: ExpressionId },
}

/// Typed partition transform expression used in DDL, writes, and `ALTER TABLE`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum PartitionTransformCmd {
    Identity(Vec<SymbolId>),
    Year(Vec<SymbolId>),
    Month(Vec<SymbolId>),
    Day(Vec<SymbolId>),
    Hour(Vec<SymbolId>),
    Bucket {
        num_buckets: u32,
        column: Vec<SymbolId>,
    },
    Truncate {
        width: u32,
        column: Vec<SymbolId>,
    },
    /// Unrecognized partition transform preserved so the host reports a diagnostic.
    Unsupported {
        name: SymbolId,
    },
}

/// One sort item for table write ordering (`ALTER TABLE ... WRITE ORDERED BY`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandSortOrder {
    pub field: PartitionTransformCmd,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// One sort column for `Write` or `TableDefinition.sort_by`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WriteSortColumn {
    pub column: Vec<SymbolId>,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// Delta identity column configuration.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableColumnIdentityCmd {
    pub start: Option<i64>,
    pub step: Option<i64>,
    pub allow_explicit_insert: bool,
}

/// Typed column definition inside `CreateTable`, `ConvertToDelta`, or Hive-style `PARTITIONED BY`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableColumnDefCmd {
    pub name: SymbolId,
    pub data_type: DataTypeId,
    pub metadata: Metadata,
    pub nullable: bool,
    pub comment: Option<SymbolId>,
    pub default_sql: Option<SymbolId>,
    pub generated_always_as: Option<SymbolId>,
    pub identity: Option<TableColumnIdentityCmd>,
}

/// Partition column entry inside `TableDefinitionCmd.partition_by`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum PartitionColumnCmd {
    Transform(PartitionTransformCmd),
    Definition(TableColumnDefCmd),
}

/// Declarative table constraint inside `TableDefinitionCmd`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableConstraintCmd {
    Unique {
        name: Option<SymbolId>,
        columns: Vec<SymbolId>,
    },
    PrimaryKey {
        name: Option<SymbolId>,
        columns: Vec<SymbolId>,
    },
}

/// Storage file format inside `TableDefinitionCmd` or `InsertOverwriteDirectory`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableFileFormatCmd {
    General {
        format: SymbolId,
    },
    Table {
        input_format: SymbolId,
        output_format: SymbolId,
    },
}

/// Row format inside `TableDefinitionCmd` or `InsertOverwriteDirectory`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableRowFormatCmd {
    Serde {
        name: SymbolId,
        properties: Vec<CommandOption>,
    },
    Delimited {
        fields_terminated_by: Option<SymbolId>,
        fields_escaped_by: Option<SymbolId>,
        collection_items_terminated_by: Option<SymbolId>,
        map_keys_terminated_by: Option<SymbolId>,
        lines_terminated_by: Option<SymbolId>,
        null_defined_as: Option<SymbolId>,
    },
}

/// Bucketing specification inside `TableDefinitionCmd` or `Write`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct BucketByCmd {
    pub bucket_column_names: Vec<SymbolId>,
    pub num_buckets: u32,
}

/// Creation mode for `CreateTable`, `CreateTableAsSelect`, `CreateTableLike`, and `CloneTable`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CreateTableModeCmd {
    Create,
    CreateIfNotExists,
    Replace,
    CreateOrReplace,
}

/// Portable table definition for `CreateTable`, `CreateTableAsSelect`, `CreateTableLike`, and
/// `CloneTable`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableDefinitionCmd {
    pub external: bool,
    pub columns: Vec<TableColumnDefCmd>,
    pub comment: Option<SymbolId>,
    pub constraints: Vec<TableConstraintCmd>,
    pub location: Option<SymbolId>,
    pub file_format: Option<TableFileFormatCmd>,
    pub row_format: Option<TableRowFormatCmd>,
    pub partition_by: Vec<PartitionColumnCmd>,
    pub sort_by: Vec<WriteSortColumn>,
    pub bucket_by: Option<BucketByCmd>,
    pub cluster_by: Option<Vec<Vec<SymbolId>>>,
    pub mode: CreateTableModeCmd,
    pub options: Vec<CommandOption>,
    pub properties: Vec<CommandOption>,
}

/// View column name and optional comment for `CreateView` and `CreateTemporaryView`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ViewColumnDefCmd {
    pub name: SymbolId,
    pub comment: Option<SymbolId>,
}

/// Storage level for `CacheTable`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct StorageLevelCmd {
    pub use_disk: bool,
    pub use_memory: bool,
    pub use_off_heap: bool,
    pub deserialized: bool,
    pub replication: u32,
}

/// Snapshot reference kind for `ALTER TABLE ... CREATE/DROP BRANCH/TAG`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceTypeCmd {
    Branch,
    Tag,
}

/// Snapshot reference creation mode.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceCreateModeCmd {
    Create,
    CreateIfNotExists,
    CreateOrReplace,
    Replace,
}

/// Snapshot reference mutation for `AlterTableOpCmd::AlterSnapshotReference`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotReferenceOpCmd {
    Create {
        name: SymbolId,
        reference_type: SnapshotReferenceTypeCmd,
        mode: SnapshotReferenceCreateModeCmd,
        snapshot_id: Option<i64>,
        max_ref_age_ms: Option<i64>,
        min_snapshots_to_keep: Option<i32>,
        max_snapshot_age_ms: Option<i64>,
    },
    Drop {
        name: SymbolId,
        reference_type: SnapshotReferenceTypeCmd,
        if_exists: bool,
    },
}

/// Column placement inside `ColumnChangeCmd`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnPositionCmd {
    First,
    After(SymbolId),
}

/// Column schema mutation inside `AlterTableOpCmd::ReplaceColumns` or `AlterColumns`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnChangeCmd {
    Add {
        path: Vec<SymbolId>,
        data_type: DataTypeId,
        metadata: Metadata,
        nullable: bool,
        comment: Option<SymbolId>,
        default_sql: Option<SymbolId>,
        position: Option<ColumnPositionCmd>,
    },
    Rename {
        path: Vec<SymbolId>,
        new_name: SymbolId,
    },
    UpdateType {
        path: Vec<SymbolId>,
        data_type: DataTypeId,
        metadata: Metadata,
    },
    UpdateComment {
        path: Vec<SymbolId>,
        comment: Option<SymbolId>,
    },
    UpdateNullability {
        path: Vec<SymbolId>,
        nullable: bool,
    },
    UpdatePosition {
        path: Vec<SymbolId>,
        position: ColumnPositionCmd,
    },
    UpdateDefault {
        path: Vec<SymbolId>,
        default_sql: Option<SymbolId>,
    },
    Drop {
        path: Vec<SymbolId>,
        if_exists: bool,
    },
}

/// Native `ALTER TABLE` operation variants.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AlterTableOpCmd {
    AlterSnapshotReference {
        operation: SnapshotReferenceOpCmd,
    },
    AlterIdentifierFields {
        names: Vec<Vec<SymbolId>>,
        drop: bool,
    },
    AlterPartitionSpec {
        add: Option<(PartitionTransformCmd, Option<SymbolId>)>,
        drop: Option<PartitionTransformCmd>,
    },
    SetWriteOrder {
        order: Vec<CommandSortOrder>,
        distribution: Option<SymbolId>,
    },
    SetLocation {
        location: SymbolId,
    },
    RenameTable {
        name: Vec<SymbolId>,
    },
    Unknown,
    ReplaceColumns {
        columns: Vec<ColumnChangeCmd>,
    },
    AlterColumns {
        changes: Vec<ColumnChangeCmd>,
    },
    SetTableProperties {
        properties: Vec<CommandOption>,
    },
    UnsetTableProperties {
        keys: Vec<SymbolId>,
        if_exists: bool,
    },
    AlterColumnType {
        name: Vec<SymbolId>,
        data_type: DataTypeId,
        metadata: Metadata,
    },
    AlterColumnDefault {
        name: Vec<SymbolId>,
        default_sql: Option<SymbolId>,
    },
    SyncIdentity {
        name: Vec<SymbolId>,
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
        columns: Vec<Vec<SymbolId>>,
    },
}

/// Native `ALTER VIEW` operation variants.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AlterViewOpCmd {
    Unknown,
}

/// Save mode for `WriteCommand::Write`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SaveModeCmd {
    Append,
    Overwrite,
    ErrorIfExists,
    Ignore,
    OverwritePartitions,
}

/// Table save method for `SaveTypeCmd::Table`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableSaveMethodCmd {
    SaveAsTable,
    InsertInto,
}

/// Save destination for `WriteCommand::Write`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SaveTypeCmd {
    Path(SymbolId),
    Sink,
    Table {
        table: Vec<SymbolId>,
        save_method: TableSaveMethodCmd,
    },
}

/// Write mode for `WriteCommand::WriteTo`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteToModeCmd {
    Append,
    Create,
    CreateOrReplace,
    Overwrite { condition: ExpressionId },
    OverwritePartitions,
    Replace,
}

/// Streaming sink destination for `WriteCommand::WriteStream`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteStreamSinkCmd {
    Path(SymbolId),
    Table(Vec<SymbolId>),
}

/// Insertion mode for `WriteCommand::InsertInto`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum InsertModeCmd {
    InsertByPosition {
        overwrite: bool,
    },
    InsertByName {
        overwrite: bool,
    },
    InsertByColumns {
        columns: Vec<SymbolId>,
        overwrite: bool,
    },
    Replace {
        condition: ExpressionId,
        condition_source: Option<SymbolId>,
    },
    ReplaceOn {
        condition: ExpressionId,
        condition_source: Option<SymbolId>,
        target_alias: Option<SymbolId>,
        by_name: bool,
    },
    ReplaceUsing {
        columns: Vec<SymbolId>,
        by_name: bool,
    },
}

/// Target for `ProcedureCommand::CallTableProcedure`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum LakehouseTargetCmd {
    Table(Vec<SymbolId>),
    Path(SymbolId),
}
