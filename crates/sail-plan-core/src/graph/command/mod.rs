// SPDX-License-Identifier: Apache-2.0

pub mod cache;
pub mod catalog;
pub mod display;
pub mod effect;
pub mod explain;
pub mod maintenance;
pub mod procedure;
pub mod scope;
pub mod session;
pub mod streaming;
pub mod write;

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
pub use crate::graph::command::cache::{
    CacheCommand, CacheTable, IsCached, StorageLevel, UncacheTable,
};
pub use crate::graph::command::catalog::CatalogCommand;
pub use crate::graph::command::catalog::function::{
    DescribeFunction, DropFunction, FunctionExists, GetFunction, ListFunctions, RefreshFunction,
    RegisterFunction, RegisterTableFunction, ShowFunctions,
};
pub use crate::graph::command::catalog::namespace::{
    AlterDatabase, AlterDatabaseOperation, CommentOnCatalog, CommentOnDatabase, CreateCatalog,
    CreateDatabase, DatabaseExists, DescribeCatalog, DescribeDatabase, DropDatabase, GetDatabase,
    ListCatalogs, ListDatabases,
};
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
pub use crate::graph::command::catalog::table::{
    CommentOnColumn, CommentOnTable, ConvertTable, DescribeQuery, DescribeTable, DropTable,
    GetTable, ListColumns, ListTables, ShowCreateTable, ShowPartitions, ShowTableExtended,
    ShowTableProperties, ShowTables, TableExists,
};
pub use crate::graph::command::catalog::view::{
    AlterView, AlterViewOperation, CreateTemporaryView, CreateView, DropTemporaryView, DropView,
    ListViews, ViewColumnDefinition,
};
pub use crate::graph::command::display::{DisplayCommand, HtmlString, ShowString};
pub use crate::graph::command::effect::{
    CommandEffects, CommandPhysicalRequirements, WriteDistribution, WritePublication,
    WriteSortRequirement,
};
pub use crate::graph::command::explain::{Explain, ExplainMode};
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
use crate::graph::id::{CommandId, DataTypeId, ExpressionId, RelationId, SiteId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::relation::TaskPlacement;
use crate::rewrite::{require_mapped_expression, require_mapped_relation};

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

impl Command {
    pub fn new(kind: CommandKind, origin: Origin) -> Self {
        Self {
            kind,
            site: None,
            schema: Deferred::pending(),
            result: Deferred::pending(),
            effects: Deferred::pending(),
            placement: Deferred::pending(),
            executable_inputs: Deferred::pending(),
            schema_bindings: Vec::new(),
            dynamic_expressions: Vec::new(),
            skipped: false,
            defer_command_expressions: false,
            analysis_round: 0,
            analysis_complete: false,
            requires_driver_handle: false,
            physical_requirements: CommandPhysicalRequirements::default(),
            origin,
        }
    }

    /// Returns whether this command requires scheduled post-input semantic analysis before
    /// optimization and physical planning.
    pub fn needs_command_analysis(&self) -> bool {
        if self.skipped || self.analysis_complete || self.site.is_none() {
            return false;
        }
        match &self.kind {
            CommandKind::Write(write) => match write {
                WriteCommand::Insert(_)
                | WriteCommand::Delete(_)
                | WriteCommand::Update(_)
                | WriteCommand::Merge(_)
                | WriteCommand::Truncate(_) => true,
                WriteCommand::Load(_) => false,
            },
            CommandKind::Catalog(cat) => match cat {
                CatalogCommand::CreateTable(cmd) => {
                    matches!(cmd.contents, TableContents::Query(_))
                        || !self.dynamic_expressions.is_empty()
                }
                CatalogCommand::ShowPartitions(_) => true,
                CatalogCommand::AlterTable(cmd) => {
                    matches!(
                        cmd.operation,
                        AlterTableOperation::AddCheckConstraint { .. }
                    )
                }
                CatalogCommand::CloneTable(cmd) => cmd.temporal.is_some(),
                CatalogCommand::CreateView(cmd) => cmd.columns.is_some(),
                CatalogCommand::CreateTemporaryView(cmd) => cmd.columns.is_some(),
                CatalogCommand::ListCatalogs(_)
                | CatalogCommand::CreateCatalog(_)
                | CatalogCommand::DescribeCatalog(_)
                | CatalogCommand::CommentOnCatalog(_)
                | CatalogCommand::ListDatabases(_)
                | CatalogCommand::GetDatabase(_)
                | CatalogCommand::DatabaseExists(_)
                | CatalogCommand::DescribeDatabase(_)
                | CatalogCommand::CreateDatabase(_)
                | CatalogCommand::AlterDatabase(_)
                | CatalogCommand::DropDatabase(_)
                | CatalogCommand::CommentOnDatabase(_)
                | CatalogCommand::ShowTables(_)
                | CatalogCommand::ShowTableExtended(_)
                | CatalogCommand::ListTables(_)
                | CatalogCommand::GetTable(_)
                | CatalogCommand::TableExists(_)
                | CatalogCommand::ListColumns(_)
                | CatalogCommand::ShowTableProperties(_)
                | CatalogCommand::ShowCreateTable(_)
                | CatalogCommand::DescribeTable(_)
                | CatalogCommand::DescribeQuery(_)
                | CatalogCommand::ConvertTable(_)
                | CatalogCommand::DropTable(_)
                | CatalogCommand::CommentOnTable(_)
                | CatalogCommand::CommentOnColumn(_)
                | CatalogCommand::ListViews(_)
                | CatalogCommand::DropView(_)
                | CatalogCommand::AlterView(_)
                | CatalogCommand::DropTemporaryView(_)
                | CatalogCommand::ShowFunctions(_)
                | CatalogCommand::ListFunctions(_)
                | CatalogCommand::GetFunction(_)
                | CatalogCommand::FunctionExists(_)
                | CatalogCommand::DescribeFunction(_)
                | CatalogCommand::RegisterFunction(_)
                | CatalogCommand::RegisterTableFunction(_)
                | CatalogCommand::RefreshFunction(_)
                | CatalogCommand::DropFunction(_) => false,
            },
            CommandKind::Procedure(_) => true,
            CommandKind::Maintenance(_)
            | CommandKind::Cache(_)
            | CommandKind::Session(_)
            | CommandKind::Streaming(_)
            | CommandKind::Display(_)
            | CommandKind::Explain(_)
            | CommandKind::Noop => false,
        }
    }

    pub fn with_site(kind: CommandKind, site: SiteId, origin: Origin) -> Self {
        let mut cmd = Self::new(kind, origin);
        cmd.site = Some(site);
        cmd
    }

    /// Returns the host-resolution site ID for commands resolved against host services.
    pub fn site(&self) -> Option<SiteId> {
        self.site
    }

    /// Returns the unconditional declared effects when known purely from the command kind,
    /// or `None` when effects depend on resolved host/provider metadata (for example procedures
    /// or table-kind-dependent drops).
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        if self.skipped {
            return Some(CommandEffects::read_only());
        }
        self.kind.declared_effects()
    }

    /// Computes the default ordered executable relational inputs selected by this command kind.
    pub fn default_executable_inputs(&self) -> Vec<RelationId> {
        if self.skipped {
            return Vec::new();
        }
        self.kind.default_executable_inputs()
    }

    /// Pushes all direct structural child relation IDs referenced by this command onto `out`.
    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        self.kind.push_input_relations(out);
        if let Deferred::Ready(inputs) = &self.executable_inputs {
            let mut j = 0usize;
            while j < inputs.len() {
                if !has_relation_id(out.as_slice(), inputs[j]) {
                    out.push(inputs[j]);
                }
                j += 1;
            }
        }
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            push_scope_relation_inputs(self.dynamic_expressions[i].scope.inputs.as_slice(), out);
            i += 1;
        }
    }

    /// Pushes the ordered executable relational input slots selected for backend construction
    /// and execution lease collection.
    pub fn push_executable_relations(&self, out: &mut Vec<RelationId>) {
        match &self.executable_inputs {
            Deferred::Ready(inputs) => {
                let mut i = 0usize;
                while i < inputs.len() {
                    out.push(inputs[i]);
                    i += 1;
                }
            }
            Deferred::Pending(_) => {
                let defaults = self.default_executable_inputs();
                let mut i = 0usize;
                while i < defaults.len() {
                    out.push(defaults[i]);
                    i += 1;
                }
            }
        }
    }

    /// Pushes all direct nested command IDs referenced by this command onto `out`.
    pub fn push_nested_commands(&self, out: &mut Vec<CommandId>) {
        self.kind.push_nested_commands(out);
    }

    /// Pushes all structural root expression IDs owned by this command (including dynamic and
    /// skipped/deferred expressions) for graph integrity, remapping, and compaction.
    pub fn push_expressions(&self, out: &mut Vec<ExpressionId>) {
        self.kind.push_all_expressions(out);
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            out.push(self.dynamic_expressions[i].expression);
            i += 1;
        }
    }

    /// Pushes active root expression uses owned by this command paired with their derived
    /// visibility scope, semantic context, and slot index.
    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if self.skipped {
            return;
        }
        if !self.defer_command_expressions {
            self.kind.push_scoped_expressions(out);
        }
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            let item = &self.dynamic_expressions[i];
            if !matches!(item.status, DynamicExpressionStatus::Failed) {
                let slot = out.len() as u32;
                out.push(ScopedExpression {
                    expression: item.expression,
                    scope: item.scope.clone(),
                    context: item.context,
                    slot,
                });
            }
            i += 1;
        }
    }

    /// Remaps every `RelationId`, `ExpressionId`, and nested `CommandId` inside this command.
    pub fn remap_ids(
        &self,
        relation_map: &[Option<RelationId>],
        expression_map: &[Option<ExpressionId>],
        command_map: &[Option<CommandId>],
    ) -> PlanResult<Command> {
        let kind = self
            .kind
            .remap_ids(relation_map, expression_map, command_map, self.origin)?;
        let executable_inputs =
            remap_deferred_relations(&self.executable_inputs, Some(relation_map), self.origin)?;
        let dynamic_expressions = remap_dynamic_expressions(
            self.dynamic_expressions.as_slice(),
            Some(relation_map),
            Some(expression_map),
            self.origin,
        )?;
        Ok(Command {
            kind,
            site: self.site,
            schema: self.schema.clone(),
            result: self.result,
            effects: self.effects,
            placement: self.placement,
            executable_inputs,
            schema_bindings: self.schema_bindings.clone(),
            dynamic_expressions,
            skipped: self.skipped,
            defer_command_expressions: self.defer_command_expressions,
            analysis_round: self.analysis_round,
            analysis_complete: self.analysis_complete,
            requires_driver_handle: self.requires_driver_handle,
            physical_requirements: self.physical_requirements.clone(),
            origin: self.origin,
        })
    }

    /// Remaps only `RelationId` references inside this command.
    pub fn remap_relations(&self, relation_map: &[Option<RelationId>]) -> PlanResult<Command> {
        let kind = self.kind.remap_relations(relation_map, self.origin)?;
        let executable_inputs =
            remap_deferred_relations(&self.executable_inputs, Some(relation_map), self.origin)?;
        let dynamic_expressions = remap_dynamic_expressions(
            self.dynamic_expressions.as_slice(),
            Some(relation_map),
            None,
            self.origin,
        )?;
        Ok(Command {
            kind,
            site: self.site,
            schema: self.schema.clone(),
            result: self.result,
            effects: self.effects,
            placement: self.placement,
            executable_inputs,
            schema_bindings: self.schema_bindings.clone(),
            dynamic_expressions,
            skipped: self.skipped,
            defer_command_expressions: self.defer_command_expressions,
            analysis_round: self.analysis_round,
            analysis_complete: self.analysis_complete,
            requires_driver_handle: self.requires_driver_handle,
            physical_requirements: self.physical_requirements.clone(),
            origin: self.origin,
        })
    }

    /// Replaces active scoped root expression IDs by slot index in the exact order produced by
    /// `push_scoped_expressions`, preserving occurrence isolation when two uses initially share
    /// the same `ExpressionId` under different scopes or contexts.
    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId]) {
        if self.skipped {
            return;
        }
        let mut cursor = 0usize;
        if !self.defer_command_expressions {
            self.kind
                .apply_scoped_expressions(replacements, &mut cursor);
        }
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            if !matches!(
                self.dynamic_expressions[i].status,
                DynamicExpressionStatus::Failed
            ) {
                if cursor < replacements.len() {
                    self.dynamic_expressions[i].expression = replacements[cursor];
                }
                cursor += 1;
            }
            i += 1;
        }
    }

    /// Remaps only `ExpressionId` references inside this command.
    pub fn remap_expressions(
        &self,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<(CommandKind, Vec<DynamicExpression>)> {
        let kind = self.kind.remap_expressions(expression_map, self.origin)?;
        let dynamic_expressions = remap_dynamic_expressions(
            self.dynamic_expressions.as_slice(),
            None,
            Some(expression_map),
            self.origin,
        )?;
        Ok((kind, dynamic_expressions))
    }

    /// Returns true when this command is an `ALTER TABLE IF EXISTS ... ADD CONSTRAINT` whose
    /// target table does not exist (no-op command), so its CHECK expression must not be analyzed
    /// against an empty schema.
    pub fn is_skipped_if_exists_check_constraint(&self) -> bool {
        if self.skipped {
            return true;
        }
        matches!(
            &self.kind,
            CommandKind::Catalog(CatalogCommand::AlterTable(alter))
                if alter.if_exists
                    && matches!(
                        alter.operation,
                        AlterTableOperation::AddCheckConstraint { .. }
                    )
        ) && self.schema_bindings.is_empty()
    }

    /// Validates every symbol, data type, metadata, relation, expression, schema binding,
    /// and nested command reference inside this command against `graph`.
    pub fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        let schema_ok = match &self.schema {
            Deferred::Ready(schema) => graph.is_valid_schema(schema),
            Deferred::Pending(()) => true,
        };
        let exec_ok = match &self.executable_inputs {
            Deferred::Ready(inputs) => are_relations_valid(graph, inputs.as_slice()),
            Deferred::Pending(()) => true,
        };
        let bindings_ok = are_schema_bindings_valid(graph, self.schema_bindings.as_slice());
        let dynamic_ok = are_dynamic_expressions_valid(
            graph,
            self.dynamic_expressions.as_slice(),
            self.schema_bindings.len(),
        );
        let merge_binding_ok = match &self.kind {
            CommandKind::Write(WriteCommand::Merge(merge)) => match merge.target_schema_binding {
                Some(idx) => (idx as usize) < self.schema_bindings.len(),
                None => true,
            },
            _ => true,
        };
        let insert_binding_ok = if !self.skipped
            && !self.defer_command_expressions
            && matches!(self.schema, Deferred::Ready(_))
        {
            match &self.kind {
                CommandKind::Write(WriteCommand::Insert(insert)) => {
                    if matches!(
                        insert.mode,
                        InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_)
                    ) {
                        !self.schema_bindings.is_empty()
                    } else {
                        true
                    }
                }
                _ => true,
            }
        } else {
            true
        };
        let req_ok = are_physical_requirements_valid(graph, &self.physical_requirements);
        schema_ok
            && exec_ok
            && bindings_ok
            && dynamic_ok
            && merge_binding_ok
            && insert_binding_ok
            && req_ok
            && self.kind.is_valid(graph, max_command_rank)
    }
}

impl CommandKind {
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        match self {
            CommandKind::Noop => Some(CommandEffects::read_only()),
            CommandKind::Explain(cmd) => Some(cmd.declared_effects()),
            CommandKind::Display(cmd) => Some(cmd.declared_effects()),
            CommandKind::Session(cmd) => Some(cmd.declared_effects()),
            CommandKind::Cache(cmd) => Some(cmd.declared_effects()),
            CommandKind::Maintenance(cmd) => Some(cmd.declared_effects()),
            CommandKind::Streaming(cmd) => Some(cmd.declared_effects()),
            CommandKind::Catalog(cmd) => cmd.declared_effects(),
            CommandKind::Write(cmd) => cmd.declared_effects(),
            CommandKind::Procedure(_) => None,
        }
    }

    pub fn default_executable_inputs(&self) -> Vec<RelationId> {
        match self {
            CommandKind::Noop | CommandKind::Explain(_) | CommandKind::Procedure(_) => Vec::new(),
            CommandKind::Display(cmd) => {
                let mut out = Vec::new();
                cmd.push_input_relations(&mut out);
                out
            }
            CommandKind::Session(cmd) => {
                let mut out = Vec::new();
                cmd.push_input_relations(&mut out);
                out
            }
            CommandKind::Streaming(cmd) => {
                let mut out = Vec::new();
                cmd.push_input_relations(&mut out);
                out
            }
            CommandKind::Cache(cmd) => {
                let mut out = Vec::new();
                cmd.push_input_relations(&mut out);
                out
            }
            CommandKind::Maintenance(_) => Vec::new(),
            CommandKind::Write(write) => match write {
                WriteCommand::Insert(cmd) => vec![cmd.input.relation],
                WriteCommand::Delete(_) | WriteCommand::Update(_) => Vec::new(),
                WriteCommand::Merge(cmd) => vec![cmd.source],
                WriteCommand::Truncate(_) | WriteCommand::Load(_) => Vec::new(),
            },
            CommandKind::Catalog(cat) => cat.default_executable_inputs(),
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        match self {
            CommandKind::Noop | CommandKind::Procedure(_) | CommandKind::Maintenance(_) => {}
            CommandKind::Explain(cmd) => cmd.push_input_relations(out),
            CommandKind::Display(cmd) => cmd.push_input_relations(out),
            CommandKind::Session(cmd) => cmd.push_input_relations(out),
            CommandKind::Cache(cmd) => cmd.push_input_relations(out),
            CommandKind::Streaming(cmd) => cmd.push_input_relations(out),
            CommandKind::Catalog(cmd) => cmd.push_input_relations(out),
            CommandKind::Write(cmd) => cmd.push_input_relations(out),
        }
    }

    pub fn push_nested_commands(&self, out: &mut Vec<CommandId>) {
        if let CommandKind::Explain(cmd) = self {
            cmd.push_nested_commands(out);
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => {}
            CommandKind::Catalog(cmd) => cmd.push_scoped_expressions(out),
            CommandKind::Write(cmd) => cmd.push_scoped_expressions(out),
            CommandKind::Procedure(cmd) => cmd.push_scoped_expressions(out),
            CommandKind::Maintenance(cmd) => cmd.push_scoped_expressions(out),
        }
    }

    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId], cursor: &mut usize) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => {}
            CommandKind::Catalog(cmd) => cmd.apply_scoped_expressions(replacements, cursor),
            CommandKind::Write(cmd) => cmd.apply_scoped_expressions(replacements, cursor),
            CommandKind::Procedure(cmd) => cmd.apply_scoped_expressions(replacements, cursor),
            CommandKind::Maintenance(cmd) => cmd.apply_scoped_expressions(replacements, cursor),
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => {}
            CommandKind::Catalog(cmd) => cmd.push_all_expressions(out),
            CommandKind::Write(cmd) => cmd.push_all_expressions(out),
            CommandKind::Procedure(cmd) => cmd.push_all_expressions(out),
            CommandKind::Maintenance(cmd) => cmd.push_all_expressions(out),
        }
    }

    pub fn remap_ids(
        &self,
        relation_map: &[Option<RelationId>],
        expression_map: &[Option<ExpressionId>],
        command_map: &[Option<CommandId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop => Ok(CommandKind::Noop),
            CommandKind::Explain(cmd) => Ok(CommandKind::Explain(cmd.remap_ids(
                Some(relation_map),
                Some(command_map),
                origin,
            )?)),
            CommandKind::Display(cmd) => Ok(CommandKind::Display(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Session(cmd) => Ok(CommandKind::Session(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Cache(cmd) => Ok(CommandKind::Cache(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Streaming(cmd) => Ok(CommandKind::Streaming(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Catalog(cmd) => Ok(CommandKind::Catalog(cmd.remap_ids(
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Write(cmd) => Ok(CommandKind::Write(cmd.remap_ids(
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Procedure(cmd) => Ok(CommandKind::Procedure(
                cmd.remap_expressions(Some(expression_map), origin)?,
            )),
            CommandKind::Maintenance(cmd) => Ok(CommandKind::Maintenance(
                cmd.remap_expressions(Some(expression_map), origin)?,
            )),
        }
    }

    pub fn remap_relations(
        &self,
        relation_map: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop => Ok(CommandKind::Noop),
            CommandKind::Explain(cmd) => Ok(CommandKind::Explain(cmd.remap_ids(
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Display(cmd) => Ok(CommandKind::Display(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Session(cmd) => Ok(CommandKind::Session(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Cache(cmd) => Ok(CommandKind::Cache(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Streaming(cmd) => Ok(CommandKind::Streaming(
                cmd.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Catalog(cmd) => Ok(CommandKind::Catalog(cmd.remap_ids(
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Write(cmd) => Ok(CommandKind::Write(cmd.remap_ids(
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Procedure(cmd) => Ok(CommandKind::Procedure(cmd.clone())),
            CommandKind::Maintenance(cmd) => Ok(CommandKind::Maintenance(cmd.clone())),
        }
    }

    pub fn remap_expressions(
        &self,
        expression_map: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => Ok(self.clone()),
            CommandKind::Catalog(cmd) => Ok(CommandKind::Catalog(cmd.remap_ids(
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Write(cmd) => Ok(CommandKind::Write(cmd.remap_ids(
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Procedure(cmd) => Ok(CommandKind::Procedure(
                cmd.remap_expressions(Some(expression_map), origin)?,
            )),
            CommandKind::Maintenance(cmd) => Ok(CommandKind::Maintenance(
                cmd.remap_expressions(Some(expression_map), origin)?,
            )),
        }
    }

    pub fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        match self {
            CommandKind::Noop => true,
            CommandKind::Explain(cmd) => cmd.is_valid(graph, max_command_rank),
            CommandKind::Display(cmd) => cmd.is_valid(graph),
            CommandKind::Session(cmd) => cmd.is_valid(graph),
            CommandKind::Cache(cmd) => cmd.is_valid(graph),
            CommandKind::Streaming(cmd) => cmd.is_valid(graph),
            CommandKind::Catalog(cmd) => cmd.is_valid(graph),
            CommandKind::Write(cmd) => cmd.is_valid(graph),
            CommandKind::Procedure(cmd) => cmd.is_valid(graph),
            CommandKind::Maintenance(cmd) => cmd.is_valid(graph),
        }
    }
}

// --- Shared Remapping and Validation Primitives ---

pub(crate) fn map_cmd(
    command_map: Option<&[Option<CommandId>]>,
    id: CommandId,
    origin: Origin,
) -> PlanResult<CommandId> {
    match command_map {
        Some(map) => {
            let Some(&Some(mapped)) = map.get(id.0 as usize) else {
                return Err(PlanError::InvalidIndex { origin });
            };
            Ok(mapped)
        }
        None => Ok(id),
    }
}

pub(crate) fn map_relation(
    relation_map: Option<&[Option<RelationId>]>,
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    match relation_map {
        Some(map) => require_mapped_relation(map, id, origin),
        None => Ok(id),
    }
}

pub(crate) fn map_optional_relation(
    relation_map: Option<&[Option<RelationId>]>,
    id: Option<RelationId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    match id {
        Some(relation) => Ok(Some(map_relation(relation_map, relation, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn map_expression(
    expression_map: Option<&[Option<ExpressionId>]>,
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match expression_map {
        Some(map) => require_mapped_expression(map, id, origin),
        None => Ok(id),
    }
}

pub(crate) fn map_optional_expression(
    expression_map: Option<&[Option<ExpressionId>]>,
    id: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match id {
        Some(expr) => Ok(Some(map_expression(expression_map, expr, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_expressions(
    exprs: &[ExpressionId],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        out.push(map_expression(expression_map, exprs[i], origin)?);
        i += 1;
    }
    Ok(out)
}

pub(crate) fn remap_named_expressions(
    exprs: &[(SymbolId, ExpressionId)],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        let (name, expr) = exprs[i];
        out.push((name, map_expression(expression_map, expr, origin)?));
        i += 1;
    }
    Ok(out)
}

fn remap_deferred_relations(
    inputs: &Deferred<Vec<RelationId>>,
    relation_map: Option<&[Option<RelationId>]>,
    origin: Origin,
) -> PlanResult<Deferred<Vec<RelationId>>> {
    match inputs {
        Deferred::Pending(()) => Ok(Deferred::pending()),
        Deferred::Ready(relations) => {
            let mut out = Vec::with_capacity(relations.len());
            let mut i = 0usize;
            while i < relations.len() {
                out.push(map_relation(relation_map, relations[i], origin)?);
                i += 1;
            }
            Ok(Deferred::Ready(out))
        }
    }
}

fn push_scope_relation_inputs(inputs: &[ScopeInput], out: &mut Vec<RelationId>) {
    let mut j = 0usize;
    while j < inputs.len() {
        let input = inputs[j];
        match input {
            ScopeInput::Relation(relation_id) => out.push(relation_id),
            ScopeInput::Schema { .. } => {}
        }
        j += 1;
    }
}

fn are_relations_valid(graph: &PlanGraph, inputs: &[RelationId]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while i < inputs.len() {
        if !is_relation_valid(graph, inputs[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn is_schema_binding_valid(graph: &PlanGraph, binding: &SchemaBinding) -> bool {
    let schema_ok = graph.is_valid_relation_schema(&binding.schema);
    let qual_ok = is_optional_symbol_valid(graph, binding.qualifier);
    schema_ok && qual_ok
}

fn are_schema_bindings_valid(graph: &PlanGraph, bindings: &[SchemaBinding]) -> bool {
    let mut ok = true;
    let mut bi = 0usize;
    while bi < bindings.len() {
        if !is_schema_binding_valid(graph, &bindings[bi]) {
            ok = false;
        }
        bi += 1;
    }
    ok
}

fn are_scope_inputs_valid(
    graph: &PlanGraph,
    inputs: &[ScopeInput],
    schema_binding_len: usize,
) -> bool {
    let mut ok = true;
    let mut si = 0usize;
    while si < inputs.len() {
        let input = inputs[si];
        let item_ok = match input {
            ScopeInput::Relation(relation_id) => is_relation_valid(graph, relation_id),
            ScopeInput::Schema { index, alias } => {
                (index as usize) < schema_binding_len && is_optional_symbol_valid(graph, alias)
            }
        };
        if !item_ok {
            ok = false;
        }
        si += 1;
    }
    ok
}

fn is_dynamic_expression_valid(
    graph: &PlanGraph,
    dyn_expr: &DynamicExpression,
    schema_binding_len: usize,
) -> bool {
    let e_ok = is_expression_valid(graph, dyn_expr.expression);
    let l_ok = is_optional_symbol_valid(graph, dyn_expr.label);
    let s_ok = are_scope_inputs_valid(graph, dyn_expr.scope.inputs.as_slice(), schema_binding_len);
    e_ok && l_ok && s_ok
}

fn are_dynamic_expressions_valid(
    graph: &PlanGraph,
    items: &[DynamicExpression],
    schema_binding_len: usize,
) -> bool {
    let mut ok = true;
    let mut di = 0usize;
    while di < items.len() {
        if !is_dynamic_expression_valid(graph, &items[di], schema_binding_len) {
            ok = false;
        }
        di += 1;
    }
    ok
}

fn remap_scope_inputs(
    inputs: &[ScopeInput],
    relation_map: Option<&[Option<RelationId>]>,
    origin: Origin,
) -> PlanResult<Vec<ScopeInput>> {
    let mut mapped_inputs = Vec::with_capacity(inputs.len());
    let mut j = 0usize;
    while j < inputs.len() {
        let input = inputs[j];
        let mapped = match input {
            ScopeInput::Relation(relation_id) => {
                ScopeInput::Relation(map_relation(relation_map, relation_id, origin)?)
            }
            ScopeInput::Schema { index, alias } => ScopeInput::Schema { index, alias },
        };
        mapped_inputs.push(mapped);
        j += 1;
    }
    Ok(mapped_inputs)
}

fn remap_dynamic_expressions(
    items: &[DynamicExpression],
    relation_map: Option<&[Option<RelationId>]>,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<DynamicExpression>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let item = &items[i];
        let mapped_inputs = remap_scope_inputs(item.scope.inputs.as_slice(), relation_map, origin)?;
        out.push(DynamicExpression {
            expression: map_expression(expression_map, item.expression, origin)?,
            role: item.role,
            label: item.label,
            scope: ExpressionScope {
                inputs: mapped_inputs,
            },
            context: item.context,
            status: item.status,
        });
        i += 1;
    }
    Ok(out)
}

pub(crate) fn is_symbol_valid(graph: &PlanGraph, id: SymbolId) -> bool {
    graph.symbols().contains(id)
}

pub(crate) fn is_optional_symbol_valid(graph: &PlanGraph, id: Option<SymbolId>) -> bool {
    match id {
        Some(s) => is_symbol_valid(graph, s),
        None => true,
    }
}

pub(crate) fn are_symbols_valid(graph: &PlanGraph, ids: &[SymbolId]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < ids.len() && valid {
        valid = is_symbol_valid(graph, ids[i]);
        i += 1;
    }
    valid
}

pub(crate) fn is_name_valid(graph: &PlanGraph, name: &ObjectName) -> bool {
    !name.0.is_empty() && are_symbols_valid(graph, name.0.as_slice())
}

pub(crate) fn is_optional_name_valid(graph: &PlanGraph, name: &Option<ObjectName>) -> bool {
    match name {
        Some(n) => is_name_valid(graph, n),
        None => true,
    }
}

pub(crate) fn is_column_path_valid(graph: &PlanGraph, path: &ColumnPath) -> bool {
    !path.0.is_empty() && are_symbols_valid(graph, path.0.as_slice())
}

pub(crate) fn is_optional_column_path_valid(graph: &PlanGraph, path: &Option<ColumnPath>) -> bool {
    match path {
        Some(p) => is_column_path_valid(graph, p),
        None => true,
    }
}

pub(crate) fn are_column_paths_valid(graph: &PlanGraph, paths: &[ColumnPath]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < paths.len() && valid {
        valid = is_column_path_valid(graph, &paths[i]);
        i += 1;
    }
    valid
}

pub(crate) fn is_relation_valid(graph: &PlanGraph, id: RelationId) -> bool {
    (id.0 as usize) < graph.relations().len()
}

pub(crate) fn is_optional_relation_valid(graph: &PlanGraph, id: Option<RelationId>) -> bool {
    match id {
        Some(r) => is_relation_valid(graph, r),
        None => true,
    }
}

pub(crate) fn is_expression_valid(graph: &PlanGraph, id: ExpressionId) -> bool {
    (id.0 as usize) < graph.expressions().len()
}

pub(crate) fn is_optional_expression_valid(graph: &PlanGraph, id: Option<ExpressionId>) -> bool {
    match id {
        Some(e) => is_expression_valid(graph, e),
        None => true,
    }
}

pub(crate) fn is_data_type_valid(graph: &PlanGraph, id: DataTypeId) -> bool {
    (id.0 as usize) < graph.data_types().len()
}

pub(crate) fn are_options_valid(graph: &PlanGraph, options: &[CommandOption]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < options.len() && valid {
        valid = is_symbol_valid(graph, options[i].key) && is_symbol_valid(graph, options[i].value);
        i += 1;
    }
    valid
}

pub(crate) fn are_physical_requirements_valid(
    graph: &PlanGraph,
    requirements: &CommandPhysicalRequirements,
) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < requirements.required_ordering.len() && valid {
        valid = is_symbol_valid(graph, requirements.required_ordering[i].column);
        i += 1;
    }
    if valid && let WriteDistribution::HashPartitioned(cols) = &requirements.required_distribution {
        let mut ci = 0usize;
        while ci < cols.len() && valid {
            valid = is_symbol_valid(graph, cols[ci]);
            ci += 1;
        }
    }
    valid
}

pub(crate) fn are_write_sorts_valid(graph: &PlanGraph, sorts: &[WriteSortColumn]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < sorts.len() && valid {
        valid = is_column_path_valid(graph, &sorts[i].column);
        i += 1;
    }
    valid
}

pub(crate) fn are_command_sort_orders_valid(graph: &PlanGraph, order: &[CommandSortOrder]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < order.len() && valid {
        valid = catalog::table::definition::is_partition_transform_valid(graph, &order[i].field);
        i += 1;
    }
    valid
}

pub(crate) fn are_expressions_valid(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < exprs.len() && valid {
        valid = is_expression_valid(graph, exprs[i]);
        i += 1;
    }
    valid
}

pub(crate) fn has_relation_id(relations: &[RelationId], needle: RelationId) -> bool {
    let mut i = 0usize;
    while i < relations.len() {
        if relations[i] == needle {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn are_named_expressions_valid(
    graph: &PlanGraph,
    exprs: &[(SymbolId, ExpressionId)],
) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < exprs.len() && valid {
        let (name, expr) = exprs[i];
        valid = is_symbol_valid(graph, name) && is_expression_valid(graph, expr);
        i += 1;
    }
    valid
}
