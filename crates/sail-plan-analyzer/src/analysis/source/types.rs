// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::vec::Vec;

use sail_plan_core::graph::{
    CommandEffects, CommandId, CommandPhysicalRequirements, CommandResultContract, CreateTableMode,
    DataType, DynamicExpressionRole, ExpressionFragment, ExpressionScope, ExpressionUseContext,
    InsertMode, PlanGraph, RelationId, Schema, SiteId, SnapshotSelector, SourceCapabilities,
    SourceSyntax, SymbolId, SymbolTable, WriteExistencePolicy,
};

/// Pending scan source, local relation, extension, or command metadata lookup collected from a `PlanGraph`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub enum PendingSourceItem {
    Scan {
        relation: RelationId,
        site: SiteId,
        syntax: SourceSyntax,
        selector: SnapshotSelector,
        use_temp_view_schema_stub: bool,
    },
    LocalRelation {
        relation: RelationId,
        site: SiteId,
        binding_id: SymbolId,
    },
    Extension {
        relation: RelationId,
        site: SiteId,
        kind: SymbolId,
        payload_id: u32,
    },
    Command {
        command: CommandId,
        site: SiteId,
    },
}

/// Self-contained portable description returned by the service for a resolved table source.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalSourceDescription {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub key_format: SymbolId,
    pub key_identifier: SymbolId,
    pub schema: Schema,
    pub capabilities: SourceCapabilities,
    pub primary_key: Vec<u32>,
    pub snapshot_version: Option<SymbolId>,
    pub snapshot_row_count_exact: Option<u64>,
}

/// Self-contained portable view fragment returned when a named table resolves to a view.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalViewDescription {
    pub fragment: Box<PlanGraph>,
    pub alias: Option<SymbolId>,
    pub column_names: Vec<SymbolId>,
    pub view_identity: Option<SymbolId>,
}

/// One schema-only binding returned by host resolution for command-owned expressions.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalSchemaBinding {
    pub schema: Schema,
    pub qualifier: Option<SymbolId>,
    pub plan_id: Option<i64>,
}

/// Portable command-resolution rewrite applied inside the authoritative `PlanGraph` once
/// catalog existence and destination resolution facts arrive.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandResolutionAction {
    Keep,
    QualifyInsertTarget(Vec<SymbolId>),
    RewriteInsertToCreateTable {
        name: Vec<SymbolId>,
        mode: CreateTableMode,
        external: bool,
        location: Option<SymbolId>,
        file_format: Option<SymbolId>,
    },
    RewriteCreateTableToPathInsert {
        format: SymbolId,
        path: SymbolId,
        mode: InsertMode,
        existence: WriteExistencePolicy,
    },
    Skip,
}

/// One dynamically introduced command expression returned by host resolution or scheduled
/// command analysis to be imported directly into `Command.dynamic_expressions` on the
/// authoritative `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalDynamicExpression {
    pub fragment: ExpressionFragment,
    pub root_index: u32,
    pub role: DynamicExpressionRole,
    pub label: Option<SymbolId>,
    pub scope: ExpressionScope,
    pub context: ExpressionUseContext,
}

/// Option-derived `InsertMode` override returned by scheduled command normalization so the
/// authoritative `Insert` node holds the normalized semantic policy before expression analysis.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExternalInsertMode {
    Append,
    Overwrite,
    OverwritePartitions,
    ReplaceWhere {
        condition: ExpressionFragment,
        condition_source: Option<SymbolId>,
    },
    ReplaceOn {
        condition: ExpressionFragment,
        condition_source: Option<SymbolId>,
        target_alias: Option<SymbolId>,
    },
    ReplaceUsing {
        columns: Vec<SymbolId>,
    },
}

/// Portable command-analysis update returned by a scheduled `AnalyzeCommand` request and imported
/// directly into the authoritative `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalCommandAnalysis {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub schema_bindings: Option<Vec<ExternalSchemaBinding>>,
    pub target_relation_schema_override: Option<(RelationId, Schema)>,
    pub dynamic_expressions: Vec<ExternalDynamicExpression>,
    pub insert_mode_override: Option<Box<ExternalInsertMode>>,
    pub extra_executable_inputs: Vec<PlanGraph>,
    pub defer_command_expressions: Option<bool>,
    pub effects: Option<CommandEffects>,
    pub schema: Option<Schema>,
    pub result: Option<CommandResultContract>,
    pub skipped: Option<bool>,
    pub physical_requirements: Option<CommandPhysicalRequirements>,
    pub needs_reanalysis: bool,
}

impl ExternalCommandAnalysis {
    pub fn done() -> Self {
        Self {
            symbols: SymbolTable::new(),
            data_types: Vec::new(),
            schema_bindings: None,
            target_relation_schema_override: None,
            dynamic_expressions: Vec::new(),
            insert_mode_override: None,
            extra_executable_inputs: Vec::new(),
            defer_command_expressions: None,
            effects: None,
            schema: None,
            result: None,
            skipped: None,
            physical_requirements: None,
            needs_reanalysis: false,
        }
    }
}

/// One resolved command-analysis entry paired with its target command node.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandAnalysisEntry {
    pub command: CommandId,
    pub site: SiteId,
    pub analysis: ExternalCommandAnalysis,
}

/// Self-contained portable schema description for a local relation, extension, or command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalSchemaDescription {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub schema: Schema,
    pub result: Option<CommandResultContract>,
    pub schema_bindings: Vec<ExternalSchemaBinding>,
    pub dynamic_expressions: Vec<ExternalDynamicExpression>,
    pub insert_mode_override: Option<Box<ExternalInsertMode>>,
    pub defer_command_expressions: bool,
    pub insert_defaults: Option<Vec<Option<ExpressionFragment>>>,
    pub action: CommandResolutionAction,
    pub effects: CommandEffects,
    pub volatile: bool,
    pub skipped: bool,
    pub executable_inputs: Option<Vec<RelationId>>,
    pub requires_driver_handle: bool,
    pub physical_requirements: Option<CommandPhysicalRequirements>,
}

/// Resolved payload for one pending source or metadata request.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ResolvedSourcePayload {
    Table(ExternalSourceDescription),
    View(ExternalViewDescription),
    Schema(ExternalSchemaDescription),
}

/// One resolved scan source or view answer paired with its target site.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ResolvedSourceEntry {
    pub relation: Option<RelationId>,
    pub command: Option<CommandId>,
    pub site: SiteId,
    pub payload: ResolvedSourcePayload,
}
