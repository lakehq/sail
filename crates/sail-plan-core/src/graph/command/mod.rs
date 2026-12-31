// SPDX-License-Identifier: Apache-2.0

mod cache;
mod catalog;
mod display;
mod effect;
mod explain;
mod helpers;
mod maintenance;
mod ops;
mod procedure;
mod scope;
mod session;
mod streaming;
mod write;

use alloc::vec::Vec;

pub use crate::graph::command::cache::{
    CacheCommand, CacheTable, IsCached, StorageLevel, UncacheTable,
};
pub use crate::graph::command::catalog::{
    AlterDatabase, AlterDatabaseOperation, AlterTable, AlterTableOperation, AlterView,
    AlterViewOperation, BucketBy, CatalogCommand, CloneTable, ColumnChange, ColumnPosition,
    CommentOnCatalog, CommentOnColumn, CommentOnDatabase, CommentOnTable, ConvertTable,
    CreateCatalog, CreateDatabase, CreateTable, CreateTableMode, CreateTemporaryView, CreateView,
    DatabaseExists, DescribeCatalog, DescribeDatabase, DescribeFunction, DescribeQuery,
    DescribeTable, DropDatabase, DropFunction, DropTable, DropTemporaryView, DropView,
    FunctionExists, GetDatabase, GetFunction, GetTable, ListCatalogs, ListColumns, ListDatabases,
    ListFunctions, ListTables, ListViews, PartitionColumn, PartitionTransform, RefreshFunction,
    RegisterFunction, RegisterTableFunction, ShowCreateTable, ShowFunctions, ShowPartitions,
    ShowTableExtended, ShowTableProperties, ShowTables, SnapshotReferenceCreateMode,
    SnapshotReferenceOperation, SnapshotReferenceType, TableColumnDefinition, TableColumnIdentity,
    TableConstraint, TableContents, TableDefinition, TableExists, TableFileFormat, TableLike,
    TableRowFormat, TableTemporal, ViewColumnDefinition,
};
pub use crate::graph::command::display::{DisplayCommand, HtmlString, ShowString};
pub use crate::graph::command::effect::{
    CommandEffects, CommandPhysicalRequirements, WriteDistribution, WritePublication,
    WriteSortRequirement,
};
pub use crate::graph::command::explain::{Explain, ExplainMode};
pub(crate) use crate::graph::command::helpers::{
    are_column_paths_valid, are_command_sort_orders_valid, are_expressions_valid,
    are_named_expressions_valid, are_options_valid, are_symbols_valid, are_write_sorts_valid,
    is_column_path_valid, is_data_type_valid, is_expression_valid, is_name_valid,
    is_optional_column_path_valid, is_optional_expression_valid, is_optional_name_valid,
    is_optional_relation_valid, is_optional_symbol_valid, is_relation_valid, is_symbol_valid,
    map_command, map_expression, map_optional_expression, map_optional_relation, map_relation,
    remap_expressions, remap_named_expressions,
};
pub use crate::graph::command::maintenance::{
    AnalyzeTable, AnalyzeTables, MaintenanceCommand, RecoverPartitions, RefreshByPath, RefreshTable,
};
pub use crate::graph::command::procedure::{
    CallProcedure, CallTableProcedure, ProcedureCommand, ProcedureTarget,
};
pub use crate::graph::command::scope::{
    DynamicExpression, DynamicExpressionRole, DynamicExpressionStatus, ExpressionScope,
    ExpressionUseContext, SchemaBinding, ScopeInput, ScopedExpression,
};
pub use crate::graph::command::session::{
    Checkpoint, ResetVariable, SessionCommand, SetCurrentCatalog, SetCurrentDatabase,
    SetCurrentNamespace, SetVariable,
};
pub use crate::graph::command::streaming::{
    OutputMode, StartStream, StreamingCommand, StreamingSink,
};
pub use crate::graph::command::write::{
    Assignment, ColumnMapping, Delete, Insert, InsertMode, Load, Merge, MergeActionKind,
    MergeClause, MergeClauseKind, PartitionItem, PartitionSpec, PathTarget, ReplaceOn,
    ReplaceUsing, ReplaceWhere, SinkTarget, TargetRelation, Truncate, Update, WriteCommand,
    WriteExistencePolicy, WriteInput, WriteOptions, WriteSaveMode, WriteTarget,
};
use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::id::{RelationId, SiteId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::relation::TaskPlacement;

/// Multipart catalog object identity.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ObjectName(pub Vec<SymbolId>);

impl ObjectName {
    pub fn new(parts: Vec<SymbolId>) -> Self {
        Self(parts)
    }

    pub fn parts(&self) -> &[SymbolId] {
        self.0.as_slice()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// Column path, including nested struct fields.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ColumnPath(pub Vec<SymbolId>);

impl ColumnPath {
    pub fn new(parts: Vec<SymbolId>) -> Self {
        Self(parts)
    }

    pub fn parts(&self) -> &[SymbolId] {
        self.0.as_slice()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// Key-value string option or property attached to a command.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandOption {
    pub key: SymbolId,
    pub value: SymbolId,
}

/// One sort item for table write ordering (`ALTER TABLE ... WRITE ORDERED BY`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandSortOrder {
    pub field: PartitionTransform,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// One sort column for `WriteOptions` or `TableDefinition.sort_by`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WriteSortColumn {
    pub column: ColumnPath,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// Row cardinality contract of a command result.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandResultCardinality {
    ZeroRows,
    SingleRow,
    Dynamic,
}

/// Value production contract of a command result.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandResultProduction {
    Empty,
    ConstantBool(bool),
    AffectedRows,
    ProviderMetrics,
    QueryOrProcedure,
    FormattedText,
}

/// Portable result behavior contract independent of command family, effects, and placement.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandResultContract {
    pub cardinality: CommandResultCardinality,
    pub production: CommandResultProduction,
    pub skipped_production: CommandResultProduction,
}

impl CommandResultContract {
    pub const fn empty() -> Self {
        Self {
            cardinality: CommandResultCardinality::ZeroRows,
            production: CommandResultProduction::Empty,
            skipped_production: CommandResultProduction::Empty,
        }
    }

    pub const fn status_bool(value: bool) -> Self {
        Self {
            cardinality: CommandResultCardinality::SingleRow,
            production: CommandResultProduction::ConstantBool(value),
            skipped_production: CommandResultProduction::ConstantBool(value),
        }
    }

    pub const fn formatted_text() -> Self {
        Self {
            cardinality: CommandResultCardinality::SingleRow,
            production: CommandResultProduction::FormattedText,
            skipped_production: CommandResultProduction::FormattedText,
        }
    }

    pub const fn affected_rows() -> Self {
        Self {
            cardinality: CommandResultCardinality::SingleRow,
            production: CommandResultProduction::AffectedRows,
            skipped_production: CommandResultProduction::Empty,
        }
    }

    pub const fn provider_metrics() -> Self {
        Self {
            cardinality: CommandResultCardinality::SingleRow,
            production: CommandResultProduction::ProviderMetrics,
            skipped_production: CommandResultProduction::Empty,
        }
    }

    pub const fn dynamic() -> Self {
        Self {
            cardinality: CommandResultCardinality::Dynamic,
            production: CommandResultProduction::QueryOrProcedure,
            skipped_production: CommandResultProduction::Empty,
        }
    }
}

/// Closed set of semantic command families in a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandKind {
    Catalog(CatalogCommand),
    Write(WriteCommand),
    Maintenance(MaintenanceCommand),
    Cache(CacheCommand),
    Session(SessionCommand),
    Procedure(ProcedureCommand),
    Streaming(StreamingCommand),
    Display(DisplayCommand),
    Explain(Explain),
    Noop,
}

/// Command arena entry owning semantic kind, host resolution site, result contract, effects,
/// placement, explicit executable input slots, schema-only bindings, and dynamic expressions.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Command {
    pub kind: CommandKind,
    pub site: Option<SiteId>,
    pub schema: Deferred<Schema>,
    pub result: Deferred<CommandResultContract>,
    pub effects: Deferred<CommandEffects>,
    pub placement: Deferred<TaskPlacement>,
    pub executable_inputs: Deferred<Vec<RelationId>>,
    /// Schema-only bindings resolved by the host for command-owned expressions without
    /// introducing synthetic scan relations.
    pub schema_bindings: Vec<SchemaBinding>,
    /// Dynamically introduced command expressions (defaults, generated columns, constraints,
    /// option-derived predicates, schema-evolution proposals) scheduled in the same graph.
    pub dynamic_expressions: Vec<DynamicExpression>,
    /// Marks a conditional command whose mutation and inactive expressions have been skipped.
    pub skipped: bool,
    /// When true, static command-owned expressions wait for an earlier analysis round (for
    /// example schema evolution) while input relations and dynamic expressions analyze first.
    pub defer_command_expressions: bool,
    /// Number of completed post-input command-analysis rounds on this command.
    pub analysis_round: u8,
    /// Marks whether scheduled post-input command analysis has completed for this command.
    pub analysis_complete: bool,
    pub requires_driver_handle: bool,
    /// Portable physical requirements supplied by a storage provider (ordering, distribution,
    /// publication contract, and extra mutation effects).
    pub physical_requirements: CommandPhysicalRequirements,
    pub origin: Origin,
}
