// SPDX-License-Identifier: Apache-2.0

mod ops;
mod types;

use alloc::vec::Vec;

use crate::graph::PlanRoot;
pub use crate::graph::command::types::{
    AlterTableOpCmd, AlterViewOpCmd, BucketByCmd, ColumnChangeCmd, ColumnPositionCmd,
    CommandOption, CommandPartitionItem, CommandSortOrder, CommandTemporal, CreateTableModeCmd,
    ExplainModeCmd, InsertModeCmd, LakehouseTargetCmd, PartitionColumnCmd, PartitionTransformCmd,
    SaveModeCmd, SaveTypeCmd, SnapshotReferenceCreateModeCmd, SnapshotReferenceOpCmd,
    SnapshotReferenceTypeCmd, StorageLevelCmd, TableColumnDefCmd, TableColumnIdentityCmd,
    TableConstraintCmd, TableDefinitionCmd, TableFileFormatCmd, TableRowFormatCmd,
    TableSaveMethodCmd, ViewColumnDefCmd, WriteSortColumn, WriteStreamSinkCmd, WriteToModeCmd,
};
use crate::graph::data_type::{RelationSchema, Schema};
use crate::graph::deferred::Deferred;
use crate::graph::id::{DataTypeId, ExpressionId, RelationId, SiteId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::relation::TaskPlacement;

/// Publication and effect policy declared by a command.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandEffect {
    ReadOnly,
    SessionState,
    CatalogMetadata,
    DataPublication,
}

/// Visibility scope for a DML expression relative to the command target and source relations.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DmlExprScope {
    /// Sees only the target relation (DELETE/UPDATE predicates, UPDATE values,
    /// MERGE NOT MATCHED BY SOURCE predicates and values).
    Target,
    /// Sees only the source relation (MERGE NOT MATCHED BY TARGET predicates and values).
    Source,
    /// Sees both target and source relations (MERGE ON condition, MATCHED predicates and values).
    TargetAndSource,
}

/// Explicit visibility scope for any expression attached directly to a `Command`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandExprScope {
    /// Sees no table columns (procedure arguments, partition spec values, temporal expressions).
    Scalar,
    /// Sees DML target and/or source relations explicitly.
    Dml(DmlExprScope),
    /// Sees the resolved target table schema (falling back to command input schema when creating
    /// a new path target), used for `WriteTo(Overwrite)`, `InsertInto(Replace)`, and
    /// `AlterTable(AddCheckConstraint)`.
    TargetTable,
    /// Sees both the resolved target table schema (with optional `target_alias`) and the command
    /// input relation schema, used for `InsertInto(ReplaceOn)`.
    TargetAndInput { target_alias: Option<SymbolId> },
}

/// One root expression owned directly by a command paired with its explicit visibility scope.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandExprItem {
    pub expression: ExpressionId,
    pub scope: CommandExprScope,
}

/// One typed column assignment (`destination = value`) in an UPDATE or MERGE command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DmlAssignment {
    pub target_column: Vec<SymbolId>,
    pub value: ExpressionId,
}

/// One expression resolved against an explicit DML visibility scope.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ScopedDmlExpr {
    pub expression: ExpressionId,
    pub scope: DmlExprScope,
}

/// Visibility class of a MERGE clause.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeClauseKind {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

/// Action carried by one ordered MERGE clause.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeActionKind {
    Delete,
    UpdateAll,
    UpdateSet(Vec<DmlAssignment>),
    InsertAll,
    InsertColumns {
        columns: Vec<Vec<SymbolId>>,
        values: Vec<ExpressionId>,
    },
}

/// One ordered MERGE clause preserving SQL clause order.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct MergeClause {
    pub kind: MergeClauseKind,
    pub condition: Option<ExpressionId>,
    pub condition_source: Option<SymbolId>,
    pub action: MergeActionKind,
}

/// Native portable DML command resolved with explicit target/source visibility rules.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DmlCommand {
    Delete {
        site: SiteId,
        table: Vec<SymbolId>,
        table_alias: Option<SymbolId>,
        target: RelationId,
        condition: Option<ExpressionId>,
        condition_source: Option<SymbolId>,
    },
    Update {
        site: SiteId,
        table: Vec<SymbolId>,
        table_alias: Option<SymbolId>,
        target: RelationId,
        condition: Option<ExpressionId>,
        condition_source: Option<SymbolId>,
        assignments: Vec<DmlAssignment>,
    },
    Merge {
        site: SiteId,
        target_table: Vec<SymbolId>,
        target_alias: Option<SymbolId>,
        source_alias: Option<SymbolId>,
        target: RelationId,
        source: RelationId,
        match_condition: ExpressionId,
        match_condition_source: Option<SymbolId>,
        clauses: Vec<MergeClause>,
        with_schema_evolution: bool,
    },
    /// Scoped DML expression resolution command with explicit target and optional source relations.
    ScopedExpressions {
        target: RelationId,
        source: Option<RelationId>,
        items: Vec<ScopedDmlExpr>,
    },
}

/// Native session state inspection and mutation commands.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SessionCommand {
    CurrentCatalog {
        site: SiteId,
    },
    SetCurrentCatalog {
        site: SiteId,
        catalog: SymbolId,
    },
    CurrentDatabase {
        site: SiteId,
    },
    SetCurrentDatabase {
        site: SiteId,
        database: Vec<SymbolId>,
    },
    SetCurrentNamespace {
        site: SiteId,
        name: Vec<SymbolId>,
    },
    SetVariable {
        site: SiteId,
        variable: SymbolId,
        value: SymbolId,
    },
    ResetVariable {
        site: SiteId,
        variable: Option<SymbolId>,
    },
}

/// Native catalog, database, table, view, and function DDL and inspection commands.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CatalogCommand {
    ListCatalogs {
        site: SiteId,
        pattern: Option<SymbolId>,
    },
    CreateCatalog {
        site: SiteId,
        catalog: SymbolId,
        options: Vec<CommandOption>,
    },
    DescribeCatalog {
        site: SiteId,
        catalog: Vec<SymbolId>,
        extended: bool,
    },
    CommentOnCatalog {
        site: SiteId,
        catalog: Vec<SymbolId>,
        value: Option<SymbolId>,
    },
    ListDatabases {
        site: SiteId,
        qualifier: Option<Vec<SymbolId>>,
        pattern: Option<SymbolId>,
    },
    GetDatabase {
        site: SiteId,
        database: Vec<SymbolId>,
    },
    DatabaseExists {
        site: SiteId,
        database: Vec<SymbolId>,
    },
    CreateDatabase {
        site: SiteId,
        database: Vec<SymbolId>,
        if_not_exists: bool,
        comment: Option<SymbolId>,
        location: Option<SymbolId>,
        properties: Vec<CommandOption>,
    },
    DropDatabase {
        site: SiteId,
        database: Vec<SymbolId>,
        if_exists: bool,
        cascade: bool,
    },
    DescribeDatabase {
        site: SiteId,
        database: Vec<SymbolId>,
        extended: bool,
    },
    CommentOnDatabase {
        site: SiteId,
        database: Vec<SymbolId>,
        value: Option<SymbolId>,
    },
    ShowTables {
        site: SiteId,
        database: Option<Vec<SymbolId>>,
        pattern: Option<SymbolId>,
    },
    ShowTableExtended {
        site: SiteId,
        database: Option<Vec<SymbolId>>,
        pattern: SymbolId,
    },
    ListTables {
        site: SiteId,
        database: Option<Vec<SymbolId>>,
        pattern: Option<SymbolId>,
    },
    GetTable {
        site: SiteId,
        table: Vec<SymbolId>,
    },
    TableExists {
        site: SiteId,
        table: Vec<SymbolId>,
    },
    ListColumns {
        site: SiteId,
        table: Vec<SymbolId>,
    },
    ShowPartitions {
        site: SiteId,
        table: Vec<SymbolId>,
        partition: Vec<CommandPartitionItem>,
    },
    ShowTableProperties {
        site: SiteId,
        table: Vec<SymbolId>,
        property: Option<SymbolId>,
    },
    ShowCreateTable {
        site: SiteId,
        table: Vec<SymbolId>,
        as_serde: bool,
    },
    DescribeTable {
        site: SiteId,
        table: Vec<SymbolId>,
        extended: bool,
        partition: Vec<CommandPartitionItem>,
        column: Option<Vec<SymbolId>>,
    },
    DescribeQuery {
        site: SiteId,
        query: RelationId,
    },
    CreateTable {
        site: SiteId,
        table: Vec<SymbolId>,
        definition: TableDefinitionCmd,
    },
    CreateTableAsSelect {
        site: SiteId,
        table: Vec<SymbolId>,
        definition: TableDefinitionCmd,
        query: RelationId,
    },
    CreateTableLike {
        site: SiteId,
        table: Vec<SymbolId>,
        source: Vec<SymbolId>,
        definition: TableDefinitionCmd,
    },
    CloneTable {
        site: SiteId,
        table: Vec<SymbolId>,
        source: Vec<SymbolId>,
        temporal: Option<CommandTemporal>,
        definition: TableDefinitionCmd,
    },
    ConvertToDelta {
        site: SiteId,
        table: Vec<SymbolId>,
        collect_stats: bool,
        partition_by: Vec<TableColumnDefCmd>,
    },
    DropTable {
        site: SiteId,
        table: Vec<SymbolId>,
        if_exists: bool,
        purge: bool,
    },
    TruncateTable {
        site: SiteId,
        table: Vec<SymbolId>,
        partition: Vec<CommandPartitionItem>,
    },
    AlterTable {
        site: SiteId,
        table: Vec<SymbolId>,
        if_exists: bool,
        operation: AlterTableOpCmd,
    },
    CommentOnTable {
        site: SiteId,
        table: Vec<SymbolId>,
        value: Option<SymbolId>,
    },
    CommentOnColumn {
        site: SiteId,
        column: Vec<SymbolId>,
        value: Option<SymbolId>,
    },
    ListViews {
        site: SiteId,
        database: Option<Vec<SymbolId>>,
        pattern: Option<SymbolId>,
    },
    CreateView {
        site: SiteId,
        view: Vec<SymbolId>,
        definition_sql: SymbolId,
        input: RelationId,
        columns: Option<Vec<ViewColumnDefCmd>>,
        if_not_exists: bool,
        replace: bool,
        comment: Option<SymbolId>,
        properties: Vec<CommandOption>,
    },
    DropView {
        site: SiteId,
        view: Vec<SymbolId>,
        if_exists: bool,
    },
    AlterView {
        site: SiteId,
        view: Vec<SymbolId>,
        if_exists: bool,
        operation: AlterViewOpCmd,
    },
    CreateTemporaryView {
        site: SiteId,
        view: SymbolId,
        is_global: bool,
        input: RelationId,
        columns: Option<Vec<ViewColumnDefCmd>>,
        if_not_exists: bool,
        replace: bool,
        comment: Option<SymbolId>,
        properties: Vec<CommandOption>,
    },
    DropTemporaryView {
        site: SiteId,
        view: SymbolId,
        is_global: bool,
        if_exists: bool,
    },
    ShowFunctions {
        site: SiteId,
        database: Option<Vec<SymbolId>>,
        pattern: Option<SymbolId>,
        show_user_functions: bool,
        show_system_functions: bool,
    },
    ListFunctions {
        site: SiteId,
        database: Option<Vec<SymbolId>>,
        pattern: Option<SymbolId>,
    },
    GetFunction {
        site: SiteId,
        function: Vec<SymbolId>,
    },
    FunctionExists {
        site: SiteId,
        function: Vec<SymbolId>,
    },
    DescribeFunction {
        site: SiteId,
        function: Vec<SymbolId>,
        extended: bool,
    },
    RegisterFunction {
        site: SiteId,
        name: SymbolId,
        deterministic: bool,
        output_type: Option<DataTypeId>,
        registration_handle: u32,
    },
    RegisterTableFunction {
        site: SiteId,
        name: SymbolId,
        deterministic: bool,
        output_type: Option<DataTypeId>,
        registration_handle: u32,
    },
    RefreshFunction {
        site: SiteId,
        function: Vec<SymbolId>,
    },
    DropFunction {
        site: SiteId,
        function: Vec<SymbolId>,
        if_exists: bool,
        is_temporary: bool,
    },
}

/// Native data publication, insert, streaming write, and checkpoint commands.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteCommand {
    Write {
        site: SiteId,
        input: RelationId,
        source: Option<SymbolId>,
        save_type: SaveTypeCmd,
        mode: Option<SaveModeCmd>,
        sort_columns: Vec<WriteSortColumn>,
        partitioning_columns: Vec<PartitionTransformCmd>,
        clustering_columns: Vec<SymbolId>,
        bucket_by: Option<BucketByCmd>,
        options: Vec<CommandOption>,
    },
    WriteTo {
        site: SiteId,
        input: RelationId,
        provider: Option<SymbolId>,
        table: Vec<SymbolId>,
        mode: WriteToModeCmd,
        partitioning_columns: Vec<PartitionTransformCmd>,
        clustering_columns: Vec<SymbolId>,
        options: Vec<CommandOption>,
        table_properties: Vec<CommandOption>,
    },
    WriteStream {
        site: SiteId,
        input: RelationId,
        format: SymbolId,
        options: Vec<CommandOption>,
        partitioning_column_names: Vec<SymbolId>,
        query_name: SymbolId,
        has_foreach_writer: bool,
        has_foreach_batch: bool,
        clustering_column_names: Vec<SymbolId>,
        sink_destination: Option<WriteStreamSinkCmd>,
    },
    InsertInto {
        site: SiteId,
        input: RelationId,
        table: Vec<SymbolId>,
        mode: InsertModeCmd,
        partition: Vec<CommandPartitionItem>,
        if_not_exists: bool,
    },
    InsertOverwriteDirectory {
        site: SiteId,
        input: RelationId,
        local: bool,
        location: Option<SymbolId>,
        file_format: Option<TableFileFormatCmd>,
        row_format: Option<TableRowFormatCmd>,
        options: Vec<CommandOption>,
    },
    RemoteCheckpoint {
        site: SiteId,
        relation_id: SymbolId,
        input: RelationId,
    },
}

/// Native lakehouse and catalog procedure call commands.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ProcedureCommand {
    CallProcedure {
        site: SiteId,
        procedure: Vec<SymbolId>,
        arguments: Vec<ExpressionId>,
        named_arguments: Vec<(SymbolId, ExpressionId)>,
    },
    CallTableProcedure {
        site: SiteId,
        format: SymbolId,
        procedure: SymbolId,
        target: LakehouseTargetCmd,
        arguments: Vec<(SymbolId, ExpressionId)>,
    },
}

/// Native cache, refresh, load, and statistics maintenance commands.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MaintenanceCommand {
    RecoverPartitions {
        site: SiteId,
        table: Vec<SymbolId>,
    },
    IsCached {
        site: SiteId,
        table: Vec<SymbolId>,
    },
    CacheTable {
        site: SiteId,
        table: Vec<SymbolId>,
        lazy: bool,
        storage_level: Option<StorageLevelCmd>,
        query: Option<RelationId>,
    },
    UncacheTable {
        site: SiteId,
        table: Vec<SymbolId>,
        if_exists: bool,
    },
    ClearCache {
        site: SiteId,
    },
    RefreshTable {
        site: SiteId,
        table: Vec<SymbolId>,
    },
    RefreshByPath {
        site: SiteId,
        path: SymbolId,
    },
    LoadData {
        site: SiteId,
        local: bool,
        location: SymbolId,
        table: Vec<SymbolId>,
        overwrite: bool,
        partition: Vec<CommandPartitionItem>,
    },
    AnalyzeTable {
        site: SiteId,
        table: Vec<SymbolId>,
        partition: Vec<CommandPartitionItem>,
        columns: Vec<Vec<SymbolId>>,
        no_scan: bool,
    },
    AnalyzeTables {
        site: SiteId,
        from: Option<Vec<SymbolId>>,
        no_scan: bool,
    },
}

/// Closed set of native command kinds in a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandKind {
    Explain {
        mode: ExplainModeCmd,
        target: PlanRoot,
    },
    Noop,
    ShowString {
        input: RelationId,
        num_rows: u32,
        truncate: u32,
        vertical: bool,
    },
    HtmlString {
        input: RelationId,
        num_rows: u32,
        truncate: u32,
    },
    Dml(DmlCommand),
    Session(SessionCommand),
    Catalog(CatalogCommand),
    Write(WriteCommand),
    Procedure(ProcedureCommand),
    Maintenance(MaintenanceCommand),
}

/// Command arena entry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Command {
    pub kind: CommandKind,
    pub schema: Deferred<Schema>,
    /// Optional target table schema resolved by the host for target-table-scoped command
    /// expressions (`WriteTo(Overwrite)`, `InsertInto(Replace/ReplaceOn)`,
    /// `AlterTable(AddCheckConstraint)`).
    pub expression_target_schema: Option<RelationSchema>,
    pub effect: Deferred<CommandEffect>,
    pub placement: Deferred<TaskPlacement>,
    pub requires_driver_handle: bool,
    pub origin: Origin,
}

impl Command {
    pub fn new(kind: CommandKind, origin: Origin) -> Self {
        Self {
            kind,
            schema: Deferred::pending(),
            expression_target_schema: None,
            effect: Deferred::pending(),
            placement: Deferred::pending(),
            requires_driver_handle: false,
            origin,
        }
    }
}
