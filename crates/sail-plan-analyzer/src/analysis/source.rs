// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AliasSyntax, BetweenSyntax, CallArgument, CaseExpression, CastExpression,
    CatalogCommand, CommandEffects, CommandId, CommandKind, CommandPhysicalRequirements,
    CommandResultContract, CreateTable, CreateTableMode, DataType, DataTypeId, Deferred,
    DynamicExpression, DynamicExpressionRole, DynamicExpressionStatus, Expression,
    ExpressionFragment, ExpressionId, ExpressionKind, ExpressionScope, ExpressionUseContext, Field,
    Filter, FunctionCall, FunctionDefinition, FunctionId, FunctionKey, FunctionPrimitiveKey,
    FunctionSyntax, Generate, GetStructField, GroupingSetExpr, Hint, InListExpression, Insert,
    InsertMode, Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair, LambdaExpression,
    LambdaParam, LateralJoin, LikeExpression, Limit, Metadata, MetadataEntry, MonotonicId,
    MultiAliasSyntax, NamedWindows, ObjectName, Origin, PartitionColumn, PartitionSpec, PathTarget,
    PivotSyntax, PivotValueSyntax, PlanGraph, PlanIdScope, PlanRoot, Project, PushedFilter,
    Relation, RelationExtension, RelationId, RelationKind, RelationSchema, Repartition,
    RepartitionKind, ReplaceOn, ReplaceUsing, ReplaceWhere, Sample, SampleFraction, Scan, ScanRead,
    Schema, SchemaBinding, SchemaPivot, ScopeInput, SeededRandom, SelectItem, SetOperation, SiteId,
    SnapshotDefinition, SnapshotId, SnapshotKey, SnapshotMetadata, SnapshotSelector, Sort,
    SortOrderExpr, SourceCapabilities, SourceDefinition, SourceId, SourceKey, SourceOption,
    SourceSyntax, SparkPartitionId, SubqueryAlias, SurfaceRelationOp, SymbolId, SymbolTable,
    TableContents, TableDefinition, TableFileFormat, TableSampleMethod, Tail, TimestampZone,
    TypedValue, UnionField, UnpivotSyntax, UnpivotValueSyntax, UnresolvedColumn, UpdateFields,
    Value, ValueId, ValueReplacement, Values, WildcardOptions, WildcardReplaceColumn,
    WindowExpression, WindowFrame, WindowFrameBoundary, WindowItem, WindowRelation, WindowSpec,
    WithCtes, WithParameters, WithRelations, WriteCommand, WriteDistribution, WriteExistencePolicy,
    WriteSortRequirement, WriteTarget,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, require_mapped_relation,
    rewrite_expression, rewrite_relations, rewrite_relations_without_compact,
    set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::analysis::command::{
    CommandExprRewriter, has_command_requiring_target_before_scans,
    is_temp_view_schema_stub_allowed, reachable_commands_with_expressions,
    rewrite_command_expressions,
};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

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

/// Imports scheduled command-analysis updates (evolved schemas, normalized write modes, dynamic
/// expressions, and dynamically introduced executable input relations) into the authoritative
/// `PlanGraph`.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct ImportCommandAnalysis {
    pub entries: Vec<CommandAnalysisEntry>,
}

impl ImportCommandAnalysis {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        import_command_analyses(&mut graph, self.entries.as_slice())?;
        Ok(graph)
    }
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

/// Imports validated external source, view, local relation, and command descriptions into a `PlanGraph`.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct ImportResolvedSources {
    pub resolved: Vec<ResolvedSourceEntry>,
}

impl ImportResolvedSources {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut view_replacements = Vec::new();
        import_resolved_sources(&mut graph, self.resolved.as_slice(), &mut view_replacements)?;
        if view_replacements.is_empty() {
            Ok(graph)
        } else {
            let cmd_ids = reachable_commands_with_expressions(&graph);
            let mut rewriter = ReplaceViewRelationsRewriter {
                replacements: view_replacements,
            };
            if !cmd_ids.is_empty() {
                let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
                rewrite_commands_for_views(&mut graph, cmd_ids.as_slice(), mapped.as_slice())?;
                set_mapped_relation_root(&mut graph, mapped.as_slice())?;
                graph.compact()
            } else {
                rewrite_relations(graph, &mut rewriter)
            }
        }
    }
}

fn rewrite_commands_for_views(
    graph: &mut PlanGraph,
    cmd_ids: &[CommandId],
    mapped_rels: &[Option<RelationId>],
) -> PlanResult<()> {
    let mut cmd_rewriter = RemapViewCommandExprRewriter { mapped_rels };
    let mut i = 0usize;
    while i < cmd_ids.len() {
        rewrite_command_expressions(graph, cmd_ids[i], &mut cmd_rewriter)?;
        i += 1;
    }
    Ok(())
}

/// Counts the exact number of `SiteId` values allocated when importing `fragment` via
/// `import_plan_graph_fragment` (used to map each expanded view to its child scan sites).
pub fn count_fragment_sites(fragment: &PlanGraph) -> u32 {
    let expr_sites = count_expr_sites(fragment.expressions());
    let rel_sites = count_rel_sites(fragment.relations());
    expr_sites.saturating_add(rel_sites)
}

fn count_expr_sites(expressions: &[Expression]) -> u32 {
    let mut count = 0u32;
    let mut i = 0usize;
    while i < expressions.len() {
        if matches!(expressions[i].kind, ExpressionKind::FunctionCall(_)) {
            count = count.saturating_add(1);
        }
        i += 1;
    }
    count
}

fn is_site_relation(rel: &Relation) -> bool {
    matches!(
        rel.kind,
        RelationKind::Scan(_)
            | RelationKind::LocalRelation(_)
            | RelationKind::Extension(_)
            | RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(_))
    )
}

fn count_rel_sites(relations: &[Relation]) -> u32 {
    let mut count = 0u32;
    let mut i = 0usize;
    while i < relations.len() {
        let delta = if is_site_relation(&relations[i]) {
            1
        } else {
            0
        };
        count = count.saturating_add(delta);
        i += 1;
    }
    count
}

fn pending_scan_site(rel: &Relation) -> Option<SiteId> {
    match &rel.kind {
        RelationKind::Scan(scan) => {
            if scan.source.is_pending() {
                Some(scan.site)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Collects all reachable pending scan site IDs in the graph (used to assign per-path view
/// ancestry after importing view fragments).
pub fn collect_reachable_scan_sites(graph: &PlanGraph) -> Vec<SiteId> {
    let reachable = graph.reachable_relations();
    let relations = graph.relations();
    let mut sites = Vec::new();
    let mut i = 0usize;
    while i < relations.len() {
        if i < reachable.len()
            && reachable[i]
            && let Some(site) = pending_scan_site(&relations[i])
        {
            sites.push(site);
        }
        i += 1;
    }
    sites
}

/// Collects all reachable scans, local relations, extensions, and command actions whose external
/// schema or source binding is still pending.
pub fn collect_pending_sources(graph: &PlanGraph) -> PlanResult<Vec<PendingSourceItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let defer_scans = has_command_requiring_target_before_scans(graph);
    let mut pending = Vec::new();
    let reachable_commands = graph.reachable_commands();
    for (i, command) in graph.commands().iter().enumerate() {
        if i < reachable_commands.len()
            && reachable_commands[i]
            && !command.schema.is_ready()
            && let Some(site) = command.site()
        {
            pending.push(PendingSourceItem::Command {
                command: CommandId(i as u32),
                site,
            });
        }
    }
    if defer_scans && !pending.is_empty() {
        return Ok(pending);
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && let Some(item) = pending_source_from_relation(graph, RelationId(i as u32), relation)
        {
            pending.push(item);
        }
    }
    Ok(pending)
}

fn pending_source_from_relation(
    graph: &PlanGraph,
    id: RelationId,
    relation: &Relation,
) -> Option<PendingSourceItem> {
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Pending(syntax) = &scan.source else {
                return None;
            };
            let selector = match &scan.snapshot {
                Deferred::Pending(selector) => selector.clone(),
                Deferred::Ready(_) => SnapshotSelector::Latest,
            };
            let use_temp_view_schema_stub = is_temp_view_schema_stub_allowed(graph, scan.site);
            Some(PendingSourceItem::Scan {
                relation: id,
                site: scan.site,
                syntax: syntax.clone(),
                selector,
                use_temp_view_schema_stub,
            })
        }
        RelationKind::LocalRelation(local) => {
            if relation.schema.is_ready() {
                None
            } else {
                Some(PendingSourceItem::LocalRelation {
                    relation: id,
                    site: local.site,
                    binding_id: local.binding_id,
                })
            }
        }
        RelationKind::Extension(ext) => {
            if relation.schema.is_ready() {
                None
            } else {
                Some(PendingSourceItem::Extension {
                    relation: id,
                    site: ext.site,
                    kind: ext.kind,
                    payload_id: ext.payload_id,
                })
            }
        }
        _ => None,
    }
}

fn import_resolved_sources(
    graph: &mut PlanGraph,
    entries: &[ResolvedSourceEntry],
    view_replacements: &mut Vec<(RelationId, RelationId)>,
) -> PlanResult<()> {
    for entry in entries {
        import_resolved_source(graph, entry, view_replacements)?;
    }
    Ok(())
}

fn import_resolved_source(
    graph: &mut PlanGraph,
    entry: &ResolvedSourceEntry,
    view_replacements: &mut Vec<(RelationId, RelationId)>,
) -> PlanResult<()> {
    match &entry.payload {
        ResolvedSourcePayload::Table(description) => {
            let Some(relation_id) = entry.relation else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            let (source_id, snapshot_id, schema) = import_external_source(graph, description)?;
            let attributes = graph.allocate_attributes(schema.fields.as_slice())?;
            let relation_schema = RelationSchema {
                attributes,
                metadata: schema.metadata,
            };
            let Some(relation) = graph.relation_mut(relation_id) else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            let RelationKind::Scan(scan) = &mut relation.kind else {
                return Err(PlanError::InvalidResponse {
                    origin: relation.origin,
                });
            };
            if scan.site != entry.site {
                return Err(PlanError::InvalidResponse {
                    origin: relation.origin,
                });
            }
            scan.source = Deferred::Ready(source_id);
            scan.snapshot = Deferred::Ready(snapshot_id);
            relation.schema = Deferred::Ready(relation_schema);
            Ok(())
        }
        ResolvedSourcePayload::View(view) => {
            let Some(relation_id) = entry.relation else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            let origin = match graph.relation(relation_id) {
                Some(relation) => match &relation.kind {
                    RelationKind::Scan(scan) if scan.site == entry.site => relation.origin,
                    _ => {
                        return Err(PlanError::InvalidResponse {
                            origin: relation.origin,
                        });
                    }
                },
                None => {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                }
            };
            let imported_root = import_plan_graph_fragment(graph, &view.fragment, origin)?;
            let wrapped = match view.alias {
                Some(alias_sym) => {
                    let alias_text = view.fragment.require_symbol_owned(alias_sym, origin)?;
                    let mapped_alias = graph.intern_symbol_owned(alias_text)?;
                    let mapped_columns = remap_view_column_names(
                        graph,
                        &view.fragment,
                        view.column_names.as_slice(),
                        origin,
                    )?;
                    graph.add_relation_detached(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: imported_root,
                            alias: mapped_alias,
                            qualifier: Vec::new(),
                            columns: mapped_columns,
                        }),
                        origin,
                    ))?
                }
                None => imported_root,
            };
            view_replacements.push((relation_id, wrapped));
            Ok(())
        }
        ResolvedSourcePayload::Schema(description) => {
            let schema = import_external_schema(graph, description)?;
            if let Some(relation_id) = entry.relation {
                let attributes = graph.allocate_attributes(schema.fields.as_slice())?;
                let relation_schema = RelationSchema {
                    attributes,
                    metadata: schema.metadata,
                };
                let scan_site = scan_relation_site(graph, relation_id);
                let ext_kind = match scan_site {
                    Some(_) => Some(graph.intern_symbol("TableFunction")?),
                    None => None,
                };
                let Some(relation) = graph.relation_mut(relation_id) else {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                };
                if let (Some(site), Some(kind)) = (scan_site, ext_kind) {
                    relation.kind = RelationKind::Extension(RelationExtension {
                        site,
                        kind,
                        payload_id: 0,
                        inputs: Vec::new(),
                        effect: description.effects,
                    });
                }
                relation.schema = Deferred::Ready(relation_schema);
                Ok(())
            } else if let Some(command_id) = entry.command {
                let has_req_symbols = match &description.physical_requirements {
                    Some(req) => req.has_symbols(),
                    None => false,
                };
                let needs_symbol_map = !description.schema_bindings.is_empty()
                    || !description.dynamic_expressions.is_empty()
                    || description.insert_mode_override.is_some()
                    || has_req_symbols
                    || !matches!(
                        description.action,
                        CommandResolutionAction::Keep | CommandResolutionAction::Skip
                    );
                let symbol_map = if needs_symbol_map {
                    remap_symbol_table(graph, &description.symbols)?
                } else {
                    Vec::new()
                };
                let bindings = if !description.schema_bindings.is_empty() {
                    let type_map = remap_data_type_table(
                        graph,
                        description.data_types.as_slice(),
                        symbol_map.as_slice(),
                    )?;
                    import_external_schema_bindings(
                        graph,
                        description.schema_bindings.as_slice(),
                        symbol_map.as_slice(),
                        type_map.as_slice(),
                    )?
                } else {
                    Vec::new()
                };
                apply_command_resolution_action(
                    graph,
                    command_id,
                    &description.action,
                    symbol_map.as_slice(),
                )?;
                if let Some(mode_override) = &description.insert_mode_override {
                    apply_external_insert_mode(
                        graph,
                        command_id,
                        mode_override,
                        symbol_map.as_slice(),
                    )?;
                }
                let imported_dynamic = import_external_dynamic_expressions(
                    graph,
                    description.dynamic_expressions.as_slice(),
                    symbol_map.as_slice(),
                )?;
                let imported_requirements = match &description.physical_requirements {
                    Some(req) => Some(remap_physical_requirements(req, symbol_map.as_slice())?),
                    None => None,
                };
                let Some(command) = graph.command_mut(command_id) else {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                };
                if matches!(
                    description.action,
                    CommandResolutionAction::RewriteCreateTableToPathInsert { .. }
                        | CommandResolutionAction::RewriteInsertToCreateTable { .. }
                ) {
                    command.schema = Deferred::pending();
                    return Ok(());
                }
                command.schema = Deferred::Ready(schema);
                if let Some(result) = description.result {
                    command.result = Deferred::Ready(result);
                }
                command.schema_bindings = bindings;
                append_dynamic_expressions(&mut command.dynamic_expressions, imported_dynamic);
                command.defer_command_expressions = description.defer_command_expressions;
                command.effects = Deferred::Ready(description.effects);
                command.skipped = description.skipped
                    || matches!(description.action, CommandResolutionAction::Skip);
                if let Some(exec_inputs) = &description.executable_inputs {
                    command.executable_inputs = Deferred::Ready(exec_inputs.clone());
                }
                command.requires_driver_handle = description.requires_driver_handle;
                if let Some(req) = imported_requirements {
                    command.physical_requirements = req;
                }
                if let Some(slot_defaults) = &description.insert_defaults {
                    crate::analysis::command::apply_insert_default_fragments(
                        graph,
                        command_id,
                        slot_defaults.as_slice(),
                    )?;
                }
                Ok(())
            } else {
                Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                })
            }
        }
    }
}

fn append_dynamic_expressions(
    dest: &mut Vec<DynamicExpression>,
    mut added: Vec<DynamicExpression>,
) {
    dest.append(&mut added);
}

fn remap_scope_input_symbols(input: ScopeInput, symbol_map: &[SymbolId]) -> PlanResult<ScopeInput> {
    match input {
        ScopeInput::Relation(rel_id) => Ok(ScopeInput::Relation(rel_id)),
        ScopeInput::Schema { index, alias } => {
            let mapped_alias = match alias {
                Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
                None => None,
            };
            Ok(ScopeInput::Schema {
                index,
                alias: mapped_alias,
            })
        }
    }
}

fn remap_expression_scope_symbols(
    scope: &ExpressionScope,
    symbol_map: &[SymbolId],
) -> PlanResult<ExpressionScope> {
    let mut inputs = Vec::with_capacity(scope.inputs.len());
    let mut i = 0usize;
    while i < scope.inputs.len() {
        inputs.push(remap_scope_input_symbols(scope.inputs[i], symbol_map)?);
        i += 1;
    }
    Ok(ExpressionScope { inputs })
}

fn import_one_dynamic_expression(
    graph: &mut PlanGraph,
    ext: &ExternalDynamicExpression,
    symbol_map: &[SymbolId],
) -> PlanResult<DynamicExpression> {
    let roots = graph.import_expression_fragment(&ext.fragment, &[], None)?;
    let root_idx = ext.root_index as usize;
    if root_idx >= roots.len() {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    }
    let label = match ext.label {
        Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
        None => None,
    };
    let scope = remap_expression_scope_symbols(&ext.scope, symbol_map)?;
    Ok(DynamicExpression {
        expression: roots[root_idx],
        role: ext.role,
        label,
        scope,
        context: ext.context,
        status: DynamicExpressionStatus::Pending,
    })
}

fn import_external_dynamic_expressions(
    graph: &mut PlanGraph,
    ext_exprs: &[ExternalDynamicExpression],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DynamicExpression>> {
    let mut out = Vec::with_capacity(ext_exprs.len());
    let mut i = 0usize;
    while i < ext_exprs.len() {
        out.push(import_one_dynamic_expression(
            graph,
            &ext_exprs[i],
            symbol_map,
        )?);
        i += 1;
    }
    Ok(out)
}

fn build_insert_mode_from_external(
    graph: &mut PlanGraph,
    ext: &ExternalInsertMode,
    symbol_map: &[SymbolId],
) -> PlanResult<InsertMode> {
    match ext {
        ExternalInsertMode::Append => Ok(InsertMode::Append),
        ExternalInsertMode::Overwrite => Ok(InsertMode::Overwrite),
        ExternalInsertMode::OverwritePartitions => Ok(InsertMode::OverwritePartitions),
        ExternalInsertMode::ReplaceWhere {
            condition,
            condition_source,
        } => {
            let roots = graph.import_expression_fragment(condition, &[], None)?;
            if roots.is_empty() {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            }
            let src = match condition_source {
                Some(sym) => Some(require_mapped_symbol(*sym, symbol_map)?),
                None => None,
            };
            Ok(InsertMode::ReplaceWhere(ReplaceWhere {
                condition: roots[0],
                condition_source: src,
            }))
        }
        ExternalInsertMode::ReplaceOn {
            condition,
            condition_source,
            target_alias,
        } => {
            let roots = graph.import_expression_fragment(condition, &[], None)?;
            if roots.is_empty() {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            }
            let src = match condition_source {
                Some(sym) => Some(require_mapped_symbol(*sym, symbol_map)?),
                None => None,
            };
            let alias = match target_alias {
                Some(sym) => Some(require_mapped_symbol(*sym, symbol_map)?),
                None => None,
            };
            Ok(InsertMode::ReplaceOn(ReplaceOn {
                condition: roots[0],
                condition_source: src,
                target_alias: alias,
            }))
        }
        ExternalInsertMode::ReplaceUsing { columns } => {
            let mapped = remap_symbol_slice(columns.as_slice(), symbol_map)?;
            Ok(InsertMode::ReplaceUsing(ReplaceUsing { columns: mapped }))
        }
    }
}

fn apply_external_insert_mode(
    graph: &mut PlanGraph,
    command_id: CommandId,
    ext: &ExternalInsertMode,
    symbol_map: &[SymbolId],
) -> PlanResult<()> {
    let mode = build_insert_mode_from_external(graph, ext, symbol_map)?;
    if let Some(cmd) = graph.command_mut(command_id)
        && let CommandKind::Write(WriteCommand::Insert(insert)) = &mut cmd.kind
    {
        insert.mode = mode;
    }
    Ok(())
}

fn import_extra_executable_inputs(
    graph: &mut PlanGraph,
    fragments: &[PlanGraph],
) -> PlanResult<Vec<RelationId>> {
    let mut imported = Vec::with_capacity(fragments.len());
    let mut i = 0usize;
    while i < fragments.len() {
        let rel_id = import_plan_graph_fragment(graph, &fragments[i], Origin::none())?;
        imported.push(rel_id);
        i += 1;
    }
    Ok(imported)
}

fn verify_command_analysis_site(
    graph: &PlanGraph,
    command_id: CommandId,
    expected_site: SiteId,
) -> PlanResult<()> {
    let Some(cmd) = graph.command(command_id) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    match cmd.site() {
        Some(site) if site == expected_site => Ok(()),
        _ => Err(PlanError::InvalidResponse { origin: cmd.origin }),
    }
}

fn build_evolved_target_binding(
    graph: &mut PlanGraph,
    ext_schema: &Schema,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<SchemaBinding> {
    let remapped_schema = remap_schema(ext_schema, symbol_map, type_map)?;
    let attributes = graph.allocate_attributes(remapped_schema.fields.as_slice())?;
    Ok(SchemaBinding {
        schema: RelationSchema {
            attributes,
            metadata: remapped_schema.metadata,
        },
        qualifier: None,
        plan_id: None,
    })
}

fn set_merge_target_schema_binding(kind: &mut CommandKind, binding_idx: u32) {
    if let CommandKind::Write(write) = kind
        && let WriteCommand::Merge(merge) = write
    {
        merge.target_schema_binding = Some(binding_idx);
    }
}

fn drop_schema_evolution_proposals(items: &mut Vec<DynamicExpression>) {
    let mut kept = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        if !matches!(
            items[i].role,
            DynamicExpressionRole::SchemaEvolutionProposal
        ) {
            kept.push(items[i].clone());
        }
        i += 1;
    }
    *items = kept;
}

fn command_analysis_has_symbols(analysis: &ExternalCommandAnalysis) -> bool {
    if analysis.schema_bindings.is_some() {
        return true;
    }
    if analysis.target_relation_schema_override.is_some() {
        return true;
    }
    if !analysis.dynamic_expressions.is_empty() {
        return true;
    }
    if analysis.insert_mode_override.is_some() {
        return true;
    }
    if let Some(req) = &analysis.physical_requirements
        && req.has_symbols()
    {
        return true;
    }
    analysis.schema.is_some()
}

fn command_analysis_needs_types(analysis: &ExternalCommandAnalysis) -> bool {
    if analysis.schema_bindings.is_some() {
        return true;
    }
    if analysis.target_relation_schema_override.is_some() {
        return true;
    }
    analysis.schema.is_some()
}

fn apply_command_analysis_bindings(
    cmd: &mut sail_plan_core::graph::Command,
    new_bindings: Option<Vec<SchemaBinding>>,
    evolved_binding: Option<SchemaBinding>,
    new_schema: Option<Schema>,
    imported_requirements: Option<CommandPhysicalRequirements>,
) {
    if let Some(bindings) = new_bindings {
        cmd.schema_bindings = bindings;
    }
    if let Some(binding) = evolved_binding {
        let binding_idx = cmd.schema_bindings.len() as u32;
        cmd.schema_bindings.push(binding);
        set_merge_target_schema_binding(&mut cmd.kind, binding_idx);
    }
    if let Some(schema) = new_schema {
        cmd.schema = Deferred::Ready(schema);
    }
    if let Some(req) = imported_requirements {
        cmd.physical_requirements = req;
    }
}

fn apply_command_analysis_outcomes(
    cmd: &mut sail_plan_core::graph::Command,
    result: Option<CommandResultContract>,
    effects: Option<CommandEffects>,
    skipped: Option<bool>,
    defer: Option<bool>,
) {
    if let Some(res) = result {
        cmd.result = Deferred::Ready(res);
    }
    if let Some(eff) = effects {
        cmd.effects = Deferred::Ready(eff);
    }
    if let Some(is_skipped) = skipped {
        cmd.skipped = is_skipped;
        if is_skipped {
            cmd.effects = Deferred::Ready(CommandEffects::read_only());
            cmd.executable_inputs = Deferred::Ready(Vec::new());
        }
    }
    if let Some(defer_exprs) = defer {
        cmd.defer_command_expressions = defer_exprs;
        if !defer_exprs {
            drop_schema_evolution_proposals(&mut cmd.dynamic_expressions);
        }
    }
}

fn append_command_executable_inputs(
    cmd: &mut sail_plan_core::graph::Command,
    imported_inputs: &[RelationId],
) {
    if imported_inputs.is_empty() {
        return;
    }
    let mut current = match &cmd.executable_inputs {
        Deferred::Ready(existing) => existing.clone(),
        Deferred::Pending(_) => cmd.default_executable_inputs(),
    };
    let mut j = 0usize;
    while j < imported_inputs.len() {
        current.push(imported_inputs[j]);
        j += 1;
    }
    cmd.executable_inputs = Deferred::Ready(current);
}

fn import_one_command_analysis(
    graph: &mut PlanGraph,
    entry: &CommandAnalysisEntry,
) -> PlanResult<()> {
    verify_command_analysis_site(graph, entry.command, entry.site)?;
    let analysis = &entry.analysis;
    let has_symbols = command_analysis_has_symbols(analysis);
    let symbol_map = if has_symbols {
        remap_symbol_table(graph, &analysis.symbols)?
    } else {
        Vec::new()
    };
    let needs_types = command_analysis_needs_types(analysis);
    let type_map = if needs_types {
        remap_data_type_table(graph, analysis.data_types.as_slice(), symbol_map.as_slice())?
    } else {
        Vec::new()
    };
    let new_bindings = match &analysis.schema_bindings {
        Some(ext_bindings) => Some(import_external_schema_bindings(
            graph,
            ext_bindings.as_slice(),
            symbol_map.as_slice(),
            type_map.as_slice(),
        )?),
        None => None,
    };
    let evolved_binding = match &analysis.target_relation_schema_override {
        Some((_, target_schema)) => Some(build_evolved_target_binding(
            graph,
            target_schema,
            symbol_map.as_slice(),
            type_map.as_slice(),
        )?),
        None => None,
    };
    let new_schema = match &analysis.schema {
        Some(ext_schema) => Some(remap_schema(
            ext_schema,
            symbol_map.as_slice(),
            type_map.as_slice(),
        )?),
        None => None,
    };
    if let Some(mode_override) = &analysis.insert_mode_override {
        apply_external_insert_mode(graph, entry.command, mode_override, symbol_map.as_slice())?;
    }
    let imported_dynamic = import_external_dynamic_expressions(
        graph,
        analysis.dynamic_expressions.as_slice(),
        symbol_map.as_slice(),
    )?;
    let imported_inputs =
        import_extra_executable_inputs(graph, analysis.extra_executable_inputs.as_slice())?;
    let imported_requirements = match &analysis.physical_requirements {
        Some(req) => Some(remap_physical_requirements(req, symbol_map.as_slice())?),
        None => None,
    };

    let Some(cmd) = graph.command_mut(entry.command) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    apply_command_analysis_bindings(
        cmd,
        new_bindings,
        evolved_binding,
        new_schema,
        imported_requirements,
    );
    apply_command_analysis_outcomes(
        cmd,
        analysis.result,
        analysis.effects,
        analysis.skipped,
        analysis.defer_command_expressions,
    );
    append_dynamic_expressions(&mut cmd.dynamic_expressions, imported_dynamic);
    append_command_executable_inputs(cmd, imported_inputs.as_slice());
    cmd.analysis_round = cmd.analysis_round.saturating_add(1);
    cmd.analysis_complete = !analysis.needs_reanalysis;
    Ok(())
}

fn import_command_analyses(
    graph: &mut PlanGraph,
    entries: &[CommandAnalysisEntry],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < entries.len() {
        import_one_command_analysis(graph, &entries[i])?;
        i += 1;
    }
    Ok(())
}

fn import_external_schema_bindings(
    graph: &mut PlanGraph,
    ext_bindings: &[ExternalSchemaBinding],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<SchemaBinding>> {
    let mut bindings = Vec::with_capacity(ext_bindings.len());
    let mut bi = 0usize;
    while bi < ext_bindings.len() {
        let ext_binding = &ext_bindings[bi];
        let remapped_schema = remap_schema(&ext_binding.schema, symbol_map, type_map)?;
        let attributes = graph.allocate_attributes(remapped_schema.fields.as_slice())?;
        let qualifier = match ext_binding.qualifier {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        bindings.push(SchemaBinding {
            schema: RelationSchema {
                attributes,
                metadata: remapped_schema.metadata,
            },
            qualifier,
            plan_id: ext_binding.plan_id,
        });
        bi += 1;
    }
    Ok(bindings)
}

fn remap_symbol_slice(syms: &[SymbolId], symbol_map: &[SymbolId]) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(syms.len());
    let mut i = 0usize;
    while i < syms.len() {
        out.push(require_mapped_symbol(syms[i], symbol_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_physical_requirements(
    req: &CommandPhysicalRequirements,
    symbol_map: &[SymbolId],
) -> PlanResult<CommandPhysicalRequirements> {
    let mut ordering = Vec::with_capacity(req.required_ordering.len());
    let mut i = 0usize;
    while i < req.required_ordering.len() {
        let item = req.required_ordering[i];
        ordering.push(WriteSortRequirement {
            column: require_mapped_symbol(item.column, symbol_map)?,
            descending: item.descending,
            nulls_first: item.nulls_first,
        });
        i += 1;
    }
    let distribution = match &req.required_distribution {
        WriteDistribution::Unspecified => WriteDistribution::Unspecified,
        WriteDistribution::SinglePartition => WriteDistribution::SinglePartition,
        WriteDistribution::HashPartitioned(cols) => {
            WriteDistribution::HashPartitioned(remap_symbol_slice(cols.as_slice(), symbol_map)?)
        }
    };
    Ok(CommandPhysicalRequirements {
        required_ordering: ordering,
        required_distribution: distribution,
        publication: req.publication,
        extra_effects: req.extra_effects,
    })
}

fn apply_command_resolution_action(
    graph: &mut PlanGraph,
    command_id: CommandId,
    action: &CommandResolutionAction,
    symbol_map: &[SymbolId],
) -> PlanResult<()> {
    match action {
        CommandResolutionAction::Keep | CommandResolutionAction::Skip => Ok(()),
        CommandResolutionAction::QualifyInsertTarget(name_syms) => {
            let mapped = remap_symbol_slice(name_syms.as_slice(), symbol_map)?;
            if let Some(cmd) = graph.command_mut(command_id)
                && let CommandKind::Write(WriteCommand::Insert(insert)) = &mut cmd.kind
            {
                insert.target = WriteTarget::Table(ObjectName::new(mapped));
            }
            Ok(())
        }
        CommandResolutionAction::RewriteInsertToCreateTable {
            name,
            mode,
            external,
            location,
            file_format,
        } => {
            let mapped_name = remap_symbol_slice(name.as_slice(), symbol_map)?;
            let mapped_loc = match location {
                Some(sym) => Some(require_mapped_symbol(*sym, symbol_map)?),
                None => None,
            };
            let mapped_fmt = match file_format {
                Some(sym) => Some(TableFileFormat::General {
                    format: require_mapped_symbol(*sym, symbol_map)?,
                }),
                None => None,
            };
            let Some(cmd) = graph.command_mut(command_id) else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            if let CommandKind::Write(WriteCommand::Insert(insert)) = &cmd.kind {
                let mut partition_by =
                    Vec::with_capacity(insert.input.options.partitioning_columns.len());
                let mut i = 0usize;
                while i < insert.input.options.partitioning_columns.len() {
                    partition_by.push(PartitionColumn::Transform(
                        insert.input.options.partitioning_columns[i].clone(),
                    ));
                    i += 1;
                }
                let cluster_by = if insert.input.options.clustering_columns.is_empty() {
                    None
                } else {
                    let mut cols =
                        Vec::with_capacity(insert.input.options.clustering_columns.len());
                    let mut ci = 0usize;
                    while ci < insert.input.options.clustering_columns.len() {
                        cols.push(sail_plan_core::graph::ColumnPath::new(vec![
                            insert.input.options.clustering_columns[ci],
                        ]));
                        ci += 1;
                    }
                    Some(cols)
                };
                let definition = TableDefinition {
                    external: *external,
                    columns: Vec::new(),
                    comment: None,
                    constraints: Vec::new(),
                    location: mapped_loc,
                    file_format: mapped_fmt,
                    row_format: None,
                    partition_by,
                    sort_by: insert.input.options.sort_columns.clone(),
                    bucket_by: insert.input.options.bucket_by.clone(),
                    cluster_by,
                    options: insert.input.options.options.clone(),
                    properties: insert.input.options.table_properties.clone(),
                };
                let contents = TableContents::Query(insert.input.clone());
                cmd.kind = CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                    name: ObjectName::new(mapped_name),
                    definition,
                    mode: *mode,
                    contents,
                    empty_result: true,
                    allow_format_path_write: false,
                }));
            }
            Ok(())
        }
        CommandResolutionAction::RewriteCreateTableToPathInsert {
            format,
            path,
            mode,
            existence,
        } => {
            let mapped_fmt = require_mapped_symbol(*format, symbol_map)?;
            let mapped_path = require_mapped_symbol(*path, symbol_map)?;
            let Some(cmd) = graph.command_mut(command_id) else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            if let CommandKind::Catalog(CatalogCommand::CreateTable(create)) = &cmd.kind
                && let TableContents::Query(input) = &create.contents
            {
                let target = WriteTarget::Path(PathTarget {
                    location: Some(mapped_path),
                    provider: Some(mapped_fmt),
                    local: false,
                    file_format: Some(TableFileFormat::General { format: mapped_fmt }),
                    row_format: None,
                    is_directory_insert: false,
                });
                cmd.kind = CommandKind::Write(WriteCommand::Insert(Insert {
                    target,
                    input: input.clone(),
                    mode: mode.clone(),
                    partition: PartitionSpec::default(),
                    existence: *existence,
                    is_sql_insert: false,
                    resolve_format_path: false,
                }));
            }
            Ok(())
        }
    }
}

fn scan_relation_site(
    graph: &PlanGraph,
    relation_id: RelationId,
) -> Option<sail_plan_core::graph::SiteId> {
    let relation = graph.relation(relation_id)?;
    match &relation.kind {
        RelationKind::Scan(scan) => Some(scan.site),
        _ => None,
    }
}

fn remap_view_column_names(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<SymbolId>> {
    let mut mapped = Vec::with_capacity(names.len());
    for &sym in names {
        let text = fragment.require_symbol_owned(sym, origin)?;
        mapped.push(graph.intern_symbol_owned(text)?);
    }
    Ok(mapped)
}

struct ReplaceViewRelationsRewriter {
    replacements: Vec<(RelationId, RelationId)>,
}

impl RelationRewriter for ReplaceViewRelationsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        if let Some(replacement) = find_relation_replacement(self.replacements.as_slice(), id) {
            return Ok(replacement);
        }
        remap_relation_inputs_only(graph, id, relation, mapped)
    }
}

fn find_relation_replacement(
    replacements: &[(RelationId, RelationId)],
    target: RelationId,
) -> Option<RelationId> {
    for &(from, to) in replacements {
        if from == target {
            return Some(to);
        }
    }
    None
}

struct RemapViewSubqueryExprRewriter {
    mapped_rels: Vec<Option<RelationId>>,
}

impl ExpressionRewriter for RemapViewSubqueryExprRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery } => {
                let remapped = remap_view_rel_id(self.mapped_rels.as_slice(), subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery: remapped },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let remapped = remap_view_rel_id(self.mapped_rels.as_slice(), subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists {
                        subquery: remapped,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression,
                subquery,
                negated,
            } => {
                let new_expr = require_mapped_expression(mapped, expression, origin)?;
                let remapped = remap_view_rel_id(self.mapped_rels.as_slice(), subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: new_expr,
                        subquery: remapped,
                        negated,
                    },
                    origin,
                ))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn remap_view_rel_id(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

fn remap_view_subquery_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    mapped: &[Option<RelationId>],
) -> PlanResult<ExpressionId> {
    let mut rewriter = RemapViewSubqueryExprRewriter {
        mapped_rels: mapped.to_vec(),
    };
    rewrite_expression(graph, expr_id, true, &mut rewriter)
}

struct RemapViewCommandExprRewriter<'a> {
    mapped_rels: &'a [Option<RelationId>],
}

impl CommandExprRewriter for RemapViewCommandExprRewriter<'_> {
    fn rewrite_expr(
        &mut self,
        graph: &mut PlanGraph,
        _command_id: CommandId,
        expr: ExpressionId,
        _scope: &sail_plan_core::graph::ExpressionScope,
        _context: sail_plan_core::graph::ExpressionUseContext,
    ) -> PlanResult<ExpressionId> {
        remap_view_subquery_expr(graph, expr, self.mapped_rels)
    }
}

fn remap_view_subquery_expr_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    mapped: &[Option<RelationId>],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &e in exprs {
        out.push(remap_view_subquery_expr(graph, e, mapped)?);
    }
    Ok(out)
}

fn remap_view_subquery_select_items(
    graph: &mut PlanGraph,
    items: Vec<SelectItem>,
    mapped: &[Option<RelationId>],
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let new_expr = remap_view_subquery_expr(graph, expression, mapped)?;
                out.push(SelectItem::Expression {
                    expression: new_expr,
                    alias,
                    metadata,
                });
            }
            other => out.push(other),
        }
    }
    Ok(out)
}

/// Remaps direct child `RelationId`s and subquery `RelationId`s inside expressions using `mapped`.
pub(crate) fn remap_relation_inputs_only(
    graph: &mut PlanGraph,
    id: RelationId,
    relation: Relation,
    mapped: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let origin = relation.origin;
    let schema = relation.schema;
    let kind = match relation.kind {
        RelationKind::Scan(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::FragmentInput(_) => return Ok(id),
        RelationKind::Project(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            node.items = remap_view_subquery_select_items(graph, node.items, mapped)?;
            RelationKind::Project(node)
        }
        RelationKind::Filter(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            node.predicate = remap_view_subquery_expr(graph, node.predicate, mapped)?;
            RelationKind::Filter(node)
        }
        RelationKind::Join(mut node) => {
            node.left = require_mapped_relation(mapped, node.left, origin)?;
            node.right = require_mapped_relation(mapped, node.right, origin)?;
            node.condition = match node.condition {
                Deferred::Pending(JoinCriteriaSyntax::On(expr)) => Deferred::Pending(
                    JoinCriteriaSyntax::On(remap_view_subquery_expr(graph, expr, mapped)?),
                ),
                Deferred::Ready(mut cond) => {
                    if let Some(f) = cond.filter {
                        cond.filter = Some(remap_view_subquery_expr(graph, f, mapped)?);
                    }
                    Deferred::Ready(cond)
                }
                other => other,
            };
            RelationKind::Join(node)
        }
        RelationKind::Aggregate(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            node.grouping = remap_view_subquery_expr_list(graph, node.grouping.as_slice(), mapped)?;
            node.aggregates =
                remap_view_subquery_expr_list(graph, node.aggregates.as_slice(), mapped)?;
            if let Some(h) = node.having {
                node.having = Some(remap_view_subquery_expr(graph, h, mapped)?);
            }
            RelationKind::Aggregate(node)
        }
        RelationKind::Window(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Window(node)
        }
        RelationKind::Sort(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Sort(node)
        }
        RelationKind::Limit(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Limit(node)
        }
        RelationKind::Distinct(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Distinct(node)
        }
        RelationKind::SetOperation(mut node) => {
            node.left = require_mapped_relation(mapped, node.left, origin)?;
            node.right = require_mapped_relation(mapped, node.right, origin)?;
            RelationKind::SetOperation(node)
        }
        RelationKind::Generate(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Generate(node)
        }
        RelationKind::LateralJoin(mut node) => {
            node.left = require_mapped_relation(mapped, node.left, origin)?;
            node.right = require_mapped_relation(mapped, node.right, origin)?;
            RelationKind::LateralJoin(node)
        }
        RelationKind::Repartition(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Repartition(node)
        }
        RelationKind::Sample(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Sample(node)
        }
        RelationKind::Tail(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Tail(node)
        }
        RelationKind::MonotonicId(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::MonotonicId(node)
        }
        RelationKind::SparkPartitionId(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::SparkPartitionId(node)
        }
        RelationKind::SeededRandom(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::SeededRandom(node)
        }
        RelationKind::SchemaPivot(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::SchemaPivot(node)
        }
        RelationKind::Extension(mut node) => {
            node.inputs = remap_relation_ids(node.inputs.as_slice(), mapped, origin)?;
            RelationKind::Extension(node)
        }
        RelationKind::ExchangeWrite(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::ExchangeWrite(node)
        }
        RelationKind::ExchangeRead(mut node) => {
            node.producer = require_mapped_relation(mapped, node.producer, origin)?;
            RelationKind::ExchangeRead(node)
        }
        RelationKind::SubqueryAlias(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::SubqueryAlias(node)
        }
        RelationKind::WithCtes(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            node.ctes = remap_cte_relations(node.ctes.as_slice(), mapped, origin)?;
            RelationKind::WithCtes(node)
        }
        RelationKind::WithRelations(mut node) => {
            node.root = require_mapped_relation(mapped, node.root, origin)?;
            node.references = remap_with_rel_ids(node.references.as_slice(), mapped, origin)?;
            RelationKind::WithRelations(node)
        }
        RelationKind::WithParameters(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::WithParameters(node)
        }
        RelationKind::NamedWindows(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::NamedWindows(node)
        }
        RelationKind::PlanIdScope(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::PlanIdScope(node)
        }
        RelationKind::Hint(mut node) => {
            node.input = require_mapped_relation(mapped, node.input, origin)?;
            RelationKind::Hint(node)
        }
        RelationKind::SurfaceOp(op) => {
            RelationKind::SurfaceOp(remap_surface_op_input(op, mapped, origin)?)
        }
    };
    graph.add_relation_detached(Relation {
        kind,
        schema,
        origin,
    })
}

fn remap_relation_ids(
    ids: &[RelationId],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

fn remap_cte_relations(
    ctes: &[(SymbolId, RelationId)],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, RelationId)>> {
    let mut out = Vec::with_capacity(ctes.len());
    for &(name, rel) in ctes {
        out.push((name, require_mapped_relation(mapped, rel, origin)?));
    }
    Ok(out)
}

fn remap_with_rel_ids(
    refs: &[(Option<i64>, RelationId)],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<(Option<i64>, RelationId)>> {
    let mut out = Vec::with_capacity(refs.len());
    for &(plan_id, rel) in refs {
        out.push((plan_id, require_mapped_relation(mapped, rel, origin)?));
    }
    Ok(out)
}

fn remap_surface_op_input(
    op: SurfaceRelationOp,
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<SurfaceRelationOp> {
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: require_mapped_relation(mapped, input, origin)?,
            column_names,
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: require_mapped_relation(mapped, input, origin)?,
                renames,
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: require_mapped_relation(mapped, input, origin)?,
            columns,
            column_names,
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: require_mapped_relation(mapped, input, origin)?,
            aliases,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: require_mapped_relation(mapped, input, origin)?,
            target_schema,
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: require_mapped_relation(mapped, input, origin)?,
            columns,
            values,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: require_mapped_relation(mapped, input, origin)?,
            columns,
            min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: require_mapped_relation(mapped, input, origin)?,
            columns,
            replacements,
        }),
        SurfaceRelationOp::Pivot(mut pivot) => {
            pivot.input = require_mapped_relation(mapped, pivot.input, origin)?;
            Ok(SurfaceRelationOp::Pivot(pivot))
        }
        SurfaceRelationOp::Unpivot(mut unpivot) => {
            unpivot.input = require_mapped_relation(mapped, unpivot.input, origin)?;
            Ok(SurfaceRelationOp::Unpivot(unpivot))
        }
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => Ok(SurfaceRelationOp::TableSample {
            input: require_mapped_relation(mapped, input, origin)?,
            method,
            seed,
        }),
        SurfaceRelationOp::StatSummary { input, statistics } => {
            Ok(SurfaceRelationOp::StatSummary {
                input: require_mapped_relation(mapped, input, origin)?,
                statistics,
            })
        }
        SurfaceRelationOp::StatDescribe { input, columns } => Ok(SurfaceRelationOp::StatDescribe {
            input: require_mapped_relation(mapped, input, origin)?,
            columns,
        }),
        SurfaceRelationOp::StatCrosstab {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            input: require_mapped_relation(mapped, input, origin)?,
            left_column,
            right_column,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: require_mapped_relation(mapped, input, origin)?,
            left_column,
            right_column,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: require_mapped_relation(mapped, input, origin)?,
            left_column,
            right_column,
            method,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: require_mapped_relation(mapped, input, origin)?,
            column,
            fractions,
            seed,
        }),
        SurfaceRelationOp::LateralView {
            input,
            function,
            arguments,
            table_alias,
            column_aliases,
            outer,
        } => {
            let input = match input {
                Some(id) => Some(require_mapped_relation(mapped, id, origin)?),
                None => None,
            };
            Ok(SurfaceRelationOp::LateralView {
                input,
                function,
                arguments,
                table_alias,
                column_aliases,
                outer,
            })
        }
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: require_mapped_relation(mapped, input, origin)?,
            column_names,
            all_columns_as_keys,
            within_watermark,
        }),
    }
}

/// Imports an entire self-contained `PlanGraph` fragment (e.g., an expanded view) into `graph`,
/// remapping symbols, data types, values, resources, expressions, and relations with fresh sites.
pub(crate) fn import_plan_graph_fragment(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    origin: Origin,
) -> PlanResult<RelationId> {
    if !fragment.is_valid_storage() {
        return Err(PlanError::InvalidResponse { origin });
    }
    let PlanRoot::Relation(fragment_root) = fragment.root() else {
        return Err(PlanError::InvalidResponse { origin });
    };
    let symbol_map = remap_symbol_table(graph, fragment.symbols())?;
    let type_map = remap_data_type_table(graph, fragment.data_types(), symbol_map.as_slice())?;
    let value_map = remap_value_table(graph, fragment, symbol_map.as_slice())?;
    let source_map = import_fragment_sources(
        graph,
        fragment.resources().sources.as_slice(),
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;
    let snapshot_map = import_fragment_snapshots(
        graph,
        fragment.resources().snapshots.as_slice(),
        symbol_map.as_slice(),
        source_map.as_slice(),
    )?;
    let function_map = import_fragment_functions(
        graph,
        fragment.resources().functions.as_slice(),
        symbol_map.as_slice(),
    )?;

    // Import relations and expressions in dependency order (interleaved pass for subqueries).
    let mut relation_map = vec![None; fragment.relations().len()];
    let mut expression_map = vec![None; fragment.expressions().len()];
    import_fragment_nodes(
        graph,
        fragment,
        symbol_map.as_slice(),
        type_map.as_slice(),
        value_map.as_slice(),
        source_map.as_slice(),
        snapshot_map.as_slice(),
        function_map.as_slice(),
        relation_map.as_mut_slice(),
        expression_map.as_mut_slice(),
        origin,
    )?;
    require_mapped_relation(relation_map.as_slice(), fragment_root, origin)
}

#[expect(clippy::too_many_arguments)]
fn import_fragment_nodes(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    source_map: &[SourceId],
    snapshot_map: &[SnapshotId],
    function_map: &[FunctionId],
    relation_map: &mut [Option<RelationId>],
    expression_map: &mut [Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<()> {
    let max_rounds = fragment.relations().len() + fragment.expressions().len() + 2;
    for _ in 0..max_rounds {
        let mut progressed = false;
        if import_ready_expressions(
            graph,
            fragment,
            symbol_map,
            type_map,
            value_map,
            function_map,
            relation_map,
            expression_map,
            origin,
        )? {
            progressed = true;
        }
        if import_ready_relations(
            graph,
            fragment,
            symbol_map,
            type_map,
            value_map,
            source_map,
            snapshot_map,
            relation_map,
            expression_map,
            origin,
        )? {
            progressed = true;
        }
        if !progressed {
            break;
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn import_ready_expressions(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    function_map: &[FunctionId],
    relation_map: &[Option<RelationId>],
    expression_map: &mut [Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<bool> {
    let mut progressed = false;
    for (i, expr) in fragment.expressions().iter().enumerate() {
        if expression_map[i].is_some() {
            continue;
        }
        if expression_deps_ready(expr, expression_map, relation_map) {
            let imported = import_expression(
                graph,
                expr,
                symbol_map,
                type_map,
                value_map,
                function_map,
                relation_map,
                expression_map,
                origin,
            )?;
            let id = graph.add_expression(imported)?;
            expression_map[i] = Some(id);
            progressed = true;
        }
    }
    Ok(progressed)
}

#[expect(clippy::too_many_arguments)]
fn import_ready_relations(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    source_map: &[SourceId],
    snapshot_map: &[SnapshotId],
    relation_map: &mut [Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<bool> {
    let mut progressed = false;
    for (i, relation) in fragment.relations().iter().enumerate() {
        if relation_map[i].is_some() {
            continue;
        }
        if relation_deps_ready(relation, relation_map, expression_map) {
            let imported = import_relation(
                graph,
                relation,
                symbol_map,
                type_map,
                value_map,
                source_map,
                snapshot_map,
                relation_map,
                expression_map,
                origin,
            )?;
            let id = graph.add_relation_detached(imported)?;
            relation_map[i] = Some(id);
            progressed = true;
        }
    }
    Ok(progressed)
}

fn expression_deps_ready(
    expr: &Expression,
    expression_map: &[Option<ExpressionId>],
    relation_map: &[Option<RelationId>],
) -> bool {
    let mut child_exprs = Vec::new();
    expr.push_children(&mut child_exprs);
    if !all_expressions_mapped(child_exprs.as_slice(), expression_map) {
        return false;
    }
    let mut subqueries = Vec::new();
    expr.push_subquery_relations(&mut subqueries);
    all_relations_mapped(subqueries.as_slice(), relation_map)
}

fn relation_deps_ready(
    relation: &Relation,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> bool {
    let mut inputs = Vec::new();
    relation.kind.push_inputs(&mut inputs);
    if !all_relations_mapped(inputs.as_slice(), relation_map) {
        return false;
    }
    let mut exprs = Vec::new();
    relation.kind.push_root_expressions(&mut exprs);
    all_expressions_mapped(exprs.as_slice(), expression_map)
}

fn all_expressions_mapped(ids: &[ExpressionId], map: &[Option<ExpressionId>]) -> bool {
    for &id in ids {
        let Some(&Some(_)) = map.get(id.0 as usize) else {
            return false;
        };
    }
    true
}

fn all_relations_mapped(ids: &[RelationId], map: &[Option<RelationId>]) -> bool {
    for &id in ids {
        let Some(&Some(_)) = map.get(id.0 as usize) else {
            return false;
        };
    }
    true
}

pub(crate) fn remap_value_store(
    graph: &mut PlanGraph,
    values: &sail_plan_core::graph::ValueStore,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<ValueId>> {
    let count = values.len();
    let mut value_map = Vec::with_capacity(count);
    for i in 0..count {
        let Some(value) = values.get(ValueId(i as u32)) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let remapped = remap_value(value, symbol_map, value_map.as_slice())?;
        let id = graph.add_value(remapped)?;
        value_map.push(id);
    }
    Ok(value_map)
}

fn remap_value_table(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<ValueId>> {
    remap_value_store(graph, fragment.values(), symbol_map)
}

fn remap_value(value: &Value, symbol_map: &[SymbolId], value_map: &[ValueId]) -> PlanResult<Value> {
    match value {
        Value::Boolean(v) => Ok(Value::Boolean(*v)),
        Value::Int8(v) => Ok(Value::Int8(*v)),
        Value::Int16(v) => Ok(Value::Int16(*v)),
        Value::Int32(v) => Ok(Value::Int32(*v)),
        Value::Int64(v) => Ok(Value::Int64(*v)),
        Value::UInt8(v) => Ok(Value::UInt8(*v)),
        Value::UInt16(v) => Ok(Value::UInt16(*v)),
        Value::UInt32(v) => Ok(Value::UInt32(*v)),
        Value::UInt64(v) => Ok(Value::UInt64(*v)),
        Value::Float16Bits(v) => Ok(Value::Float16Bits(*v)),
        Value::Float32Bits(v) => Ok(Value::Float32Bits(*v)),
        Value::Float64Bits(v) => Ok(Value::Float64Bits(*v)),
        Value::Decimal128(v) => Ok(Value::Decimal128(*v)),
        Value::Decimal256(v) => Ok(Value::Decimal256(v.clone())),
        Value::Utf8(sym) => Ok(Value::Utf8(require_mapped_symbol(*sym, symbol_map)?)),
        Value::Binary(v) => Ok(Value::Binary(v.clone())),
        Value::Date32(v) => Ok(Value::Date32(*v)),
        Value::Date64(v) => Ok(Value::Date64(*v)),
        Value::Time32(v) => Ok(Value::Time32(*v)),
        Value::Time64(v) => Ok(Value::Time64(*v)),
        Value::Timestamp(v) => Ok(Value::Timestamp(*v)),
        Value::Duration(v) => Ok(Value::Duration(*v)),
        Value::IntervalYearMonth(v) => Ok(Value::IntervalYearMonth(*v)),
        Value::IntervalDayTime { days, milliseconds } => Ok(Value::IntervalDayTime {
            days: *days,
            milliseconds: *milliseconds,
        }),
        Value::IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        } => Ok(Value::IntervalMonthDayNano {
            months: *months,
            days: *days,
            nanoseconds: *nanoseconds,
        }),
        Value::List(items) => Ok(Value::List(remap_optional_values(
            items.as_slice(),
            value_map,
        )?)),
        Value::Struct(items) => Ok(Value::Struct(remap_optional_values(
            items.as_slice(),
            value_map,
        )?)),
        Value::Map { keys, values } => Ok(Value::Map {
            keys: remap_optional_values(keys.as_slice(), value_map)?,
            values: remap_optional_values(values.as_slice(), value_map)?,
        }),
    }
}

fn remap_optional_values(
    items: &[Option<ValueId>],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<ValueId>>> {
    let mut out = Vec::with_capacity(items.len());
    for &item in items {
        match item {
            Some(id) => {
                let Some(&mapped) = value_map.get(id.0 as usize) else {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                };
                out.push(Some(mapped));
            }
            None => out.push(None),
        }
    }
    Ok(out)
}

pub(crate) fn remap_typed_value(
    tv: TypedValue,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<TypedValue> {
    let data_type = require_mapped_data_type(tv.data_type, type_map)?;
    let value = match tv.value {
        Some(id) => {
            let Some(&mapped) = value_map.get(id.0 as usize) else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            Some(mapped)
        }
        None => None,
    };
    Ok(TypedValue { data_type, value })
}

fn import_fragment_sources(
    graph: &mut PlanGraph,
    sources: &[SourceDefinition],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<SourceId>> {
    let mut map = Vec::with_capacity(sources.len());
    for source in sources {
        let def = SourceDefinition {
            key: SourceKey {
                format: require_mapped_symbol(source.key.format, symbol_map)?,
                identifier: require_mapped_symbol(source.key.identifier, symbol_map)?,
            },
            schema: remap_schema(&source.schema, symbol_map, type_map)?,
            capabilities: source.capabilities,
        };
        map.push(graph.add_source(def)?);
    }
    Ok(map)
}

fn import_fragment_snapshots(
    graph: &mut PlanGraph,
    snapshots: &[SnapshotDefinition],
    symbol_map: &[SymbolId],
    source_map: &[SourceId],
) -> PlanResult<Vec<SnapshotId>> {
    let mut map = Vec::with_capacity(snapshots.len());
    for snapshot in snapshots {
        let Some(&source) = source_map.get(snapshot.source.0 as usize) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let def = SnapshotDefinition {
            source,
            key: SnapshotKey {
                version: require_mapped_symbol(snapshot.key.version, symbol_map)?,
            },
            metadata: snapshot.metadata,
        };
        map.push(graph.add_snapshot(def)?);
    }
    Ok(map)
}

fn import_fragment_functions(
    graph: &mut PlanGraph,
    functions: &[FunctionDefinition],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<FunctionId>> {
    let mut map = Vec::with_capacity(functions.len());
    for func in functions {
        let def = FunctionDefinition {
            key: FunctionKey {
                name: require_mapped_symbol(func.key.name, symbol_map)?,
                version: func.key.version,
            },
            primitive: FunctionPrimitiveKey {
                name: require_mapped_symbol(func.primitive.name, symbol_map)?,
                version: func.primitive.version,
            },
            kind: func.kind,
            options: func.options,
        };
        map.push(graph.resources_mut().add_function(def)?);
    }
    Ok(map)
}

fn remap_symbol_list(symbols: &[SymbolId], symbol_map: &[SymbolId]) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(symbols.len());
    for &sym in symbols {
        out.push(require_mapped_symbol(sym, symbol_map)?);
    }
    Ok(out)
}

fn remap_symbol_pairs(
    pairs: &[(SymbolId, SymbolId)],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<(SymbolId, SymbolId)>> {
    let mut out = Vec::with_capacity(pairs.len());
    for &(a, b) in pairs {
        out.push((
            require_mapped_symbol(a, symbol_map)?,
            require_mapped_symbol(b, symbol_map)?,
        ));
    }
    Ok(out)
}

fn remap_source_options(
    options: &[SourceOption],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<SourceOption>> {
    let mut out = Vec::with_capacity(options.len());
    for opt in options {
        out.push(SourceOption {
            key: require_mapped_symbol(opt.key, symbol_map)?,
            value: require_mapped_symbol(opt.value, symbol_map)?,
        });
    }
    Ok(out)
}

fn require_mapped_expr(
    map: &[Option<ExpressionId>],
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(&Some(mapped)) = map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse { origin });
    };
    Ok(mapped)
}

fn remap_expr_list(
    ids: &[ExpressionId],
    map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(require_mapped_expr(map, id, origin)?);
    }
    Ok(out)
}

fn remap_opt_expr(
    id: Option<ExpressionId>,
    map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match id {
        Some(id) => Ok(Some(require_mapped_expr(map, id, origin)?)),
        None => Ok(None),
    }
}

fn remap_opt_symbol_list(
    symbols: &[Option<SymbolId>],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<Option<SymbolId>>> {
    let mut out = Vec::with_capacity(symbols.len());
    for &opt in symbols {
        let mapped = match opt {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(mapped);
    }
    Ok(out)
}

fn remap_call_args_full(
    args: &[CallArgument],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    for arg in args {
        let name = match arg.name {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(CallArgument {
            name,
            expression: require_mapped_expr(expr_map, arg.expression, origin)?,
        });
    }
    Ok(out)
}

fn remap_sort_orders_full(
    orders: &[SortOrderExpr],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpr {
            expression: require_mapped_expr(expr_map, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

fn remap_window_boundary_full(
    boundary: WindowFrameBoundary,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBoundary::UnboundedPreceding),
        WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
        WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBoundary::UnboundedFollowing),
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
            require_mapped_expr(expr_map, id, origin)?,
        )),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
            require_mapped_expr(expr_map, id, origin)?,
        )),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(require_mapped_expr(
            expr_map, id, origin,
        )?)),
    }
}

fn remap_window_spec_full(
    spec: &WindowSpec,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowSpec> {
    match spec {
        WindowSpec::Named(sym) => Ok(WindowSpec::Named(require_mapped_symbol(*sym, symbol_map)?)),
        WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            let frame = match frame {
                Some(f) => Some(WindowFrame {
                    kind: f.kind,
                    lower: remap_window_boundary_full(f.lower, expr_map, origin)?,
                    upper: remap_window_boundary_full(f.upper, expr_map, origin)?,
                }),
                None => None,
            };
            Ok(WindowSpec::Inline {
                cluster_by: remap_expr_list(cluster_by.as_slice(), expr_map, origin)?,
                partition_by: remap_expr_list(partition_by.as_slice(), expr_map, origin)?,
                order_by: remap_sort_orders_full(order_by.as_slice(), expr_map, origin)?,
                frame,
            })
        }
    }
}

fn remap_case_branches_full(
    branches: &[(ExpressionId, ExpressionId)],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(branches.len());
    for &(w, t) in branches {
        out.push((
            require_mapped_expr(expr_map, w, origin)?,
            require_mapped_expr(expr_map, t, origin)?,
        ));
    }
    Ok(out)
}

fn remap_lambda_params_full(
    params: &[LambdaParam],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<LambdaParam>> {
    let mut out = Vec::with_capacity(params.len());
    for p in params {
        let field = match &p.field {
            Deferred::Ready(f) => Deferred::Ready(remap_field(f, symbol_map, type_map)?),
            Deferred::Pending(_) => Deferred::pending(),
        };
        out.push(LambdaParam {
            name: remap_symbol_list(p.name.as_slice(), symbol_map)?,
            id: p.id,
            field,
        });
    }
    Ok(out)
}

fn remap_grouping_sets_full(
    sets: &[Vec<ExpressionId>],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    for set in sets {
        out.push(remap_expr_list(set.as_slice(), expr_map, origin)?);
    }
    Ok(out)
}

fn require_mapped_function(
    function_map: &[FunctionId],
    id: FunctionId,
    origin: Origin,
) -> PlanResult<FunctionId> {
    let idx = id.0 as usize;
    if idx >= function_map.len() {
        return Err(PlanError::InvalidResponse { origin });
    }
    Ok(function_map[idx])
}

fn require_mapped_source(
    source_map: &[SourceId],
    id: SourceId,
    origin: Origin,
) -> PlanResult<SourceId> {
    let idx = id.0 as usize;
    if idx >= source_map.len() {
        return Err(PlanError::InvalidResponse { origin });
    }
    Ok(source_map[idx])
}

fn require_mapped_snapshot(
    snapshot_map: &[SnapshotId],
    id: SnapshotId,
    origin: Origin,
) -> PlanResult<SnapshotId> {
    let idx = id.0 as usize;
    if idx >= snapshot_map.len() {
        return Err(PlanError::InvalidResponse { origin });
    }
    Ok(snapshot_map[idx])
}

fn remap_opt_metadata(
    metadata: &Option<Metadata>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Metadata>> {
    match metadata {
        Some(m) => Ok(Some(remap_metadata(m, symbol_map)?)),
        None => Ok(None),
    }
}

fn import_function_call(
    graph: &mut PlanGraph,
    call: &FunctionCall,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    function_map: &[FunctionId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<FunctionCall> {
    let site = graph.allocate_site_id()?;
    let function = match &call.function {
        Deferred::Ready(id) => Deferred::Ready(require_mapped_function(function_map, *id, origin)?),
        Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
            name: remap_symbol_list(syntax.name.as_slice(), symbol_map)?,
            inline_id: syntax.inline_id,
            inline_is_aggregate: syntax.inline_is_aggregate,
            is_distinct: syntax.is_distinct,
            is_user_defined: syntax.is_user_defined,
            is_internal: syntax.is_internal,
            ignore_nulls: syntax.ignore_nulls,
            filter: remap_opt_expr(syntax.filter, expr_map, origin)?,
            order_by: remap_sort_orders_full(syntax.order_by.as_slice(), expr_map, origin)?,
            capabilities: syntax.capabilities,
        }),
    };
    let argument_constants =
        remap_opt_typed_values_full(call.argument_constants.as_slice(), type_map, value_map)?;
    Ok(FunctionCall {
        site,
        function,
        arguments: remap_call_args_full(call.arguments.as_slice(), symbol_map, expr_map, origin)?,
        argument_constants,
        is_distinct: call.is_distinct,
        ignore_nulls: call.ignore_nulls,
        filter: remap_opt_expr(call.filter, expr_map, origin)?,
        order_by: remap_sort_orders_full(call.order_by.as_slice(), expr_map, origin)?,
    })
}

fn remap_opt_typed_value_full(
    opt: &Option<TypedValue>,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Option<TypedValue>> {
    match opt {
        Some(tv) => Ok(Some(remap_typed_value(*tv, type_map, value_map)?)),
        None => Ok(None),
    }
}

fn remap_opt_typed_values_full(
    values: &[Option<TypedValue>],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        out.push(remap_opt_typed_value_full(&values[i], type_map, value_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_grouping_set_expr(
    grouping: &GroupingSetExpr,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<GroupingSetExpr> {
    match grouping {
        GroupingSetExpr::Rollup(items) => Ok(GroupingSetExpr::Rollup(remap_expr_list(
            items.as_slice(),
            expr_map,
            origin,
        )?)),
        GroupingSetExpr::Cube(items) => Ok(GroupingSetExpr::Cube(remap_expr_list(
            items.as_slice(),
            expr_map,
            origin,
        )?)),
        GroupingSetExpr::GroupingSets(sets) => Ok(GroupingSetExpr::GroupingSets(
            remap_grouping_sets_full(sets.as_slice(), expr_map, origin)?,
        )),
    }
}

#[expect(clippy::too_many_arguments)]
fn import_expression(
    graph: &mut PlanGraph,
    expr: &Expression,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    function_map: &[FunctionId],
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
    fallback_origin: Origin,
) -> PlanResult<Expression> {
    let origin = if expr.origin.id.is_some() {
        expr.origin
    } else {
        fallback_origin
    };
    match &expr.kind {
        ExpressionKind::Literal(tv) => Ok(Expression::new(
            ExpressionKind::Literal(remap_typed_value(*tv, type_map, value_map)?),
            origin,
        )),
        ExpressionKind::Column(col) => match col {
            sail_plan_core::graph::ColumnReference::Unresolved(u) => Ok(Expression::new(
                ExpressionKind::Column(sail_plan_core::graph::ColumnReference::Unresolved(
                    UnresolvedColumn {
                        qualifier: remap_symbol_list(u.qualifier.as_slice(), symbol_map)?,
                        name: require_mapped_symbol(u.name, symbol_map)?,
                        plan_id: u.plan_id,
                        is_metadata_column: u.is_metadata_column,
                        resolved_index: u.resolved_index,
                    },
                )),
                origin,
            )),
            other => Ok(Expression::new(
                ExpressionKind::Column(other.clone()),
                origin,
            )),
        },
        ExpressionKind::OuterReference { attribute } => Ok(Expression::new(
            ExpressionKind::OuterReference {
                attribute: *attribute,
            },
            origin,
        )),
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => Ok(Expression::new(
            ExpressionKind::Unary {
                operator: *operator,
                expression: require_mapped_expr(expr_map, *child, origin)?,
            },
            origin,
        )),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => Ok(Expression::new(
            ExpressionKind::Binary {
                operator: *operator,
                left: require_mapped_expr(expr_map, *left, origin)?,
                right: require_mapped_expr(expr_map, *right, origin)?,
            },
            origin,
        )),
        ExpressionKind::Cast(cast) => Ok(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: require_mapped_expr(expr_map, cast.expression, origin)?,
                target_type: require_mapped_data_type(cast.target_type, type_map)?,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            origin,
        )),
        ExpressionKind::Case(case) => Ok(Expression::new(
            ExpressionKind::Case(CaseExpression {
                operand: remap_opt_expr(case.operand, expr_map, origin)?,
                when_then: remap_case_branches_full(case.when_then.as_slice(), expr_map, origin)?,
                else_expr: remap_opt_expr(case.else_expr, expr_map, origin)?,
            }),
            origin,
        )),
        ExpressionKind::InList(in_list) => Ok(Expression::new(
            ExpressionKind::InList(InListExpression {
                expression: require_mapped_expr(expr_map, in_list.expression, origin)?,
                list: remap_expr_list(in_list.list.as_slice(), expr_map, origin)?,
                negated: in_list.negated,
            }),
            origin,
        )),
        ExpressionKind::Like(like) => Ok(Expression::new(
            ExpressionKind::Like(LikeExpression {
                expression: require_mapped_expr(expr_map, like.expression, origin)?,
                pattern: require_mapped_expr(expr_map, like.pattern, origin)?,
                negated: like.negated,
                escape_char: like.escape_char,
                case_insensitive: like.case_insensitive,
                is_similar_to: like.is_similar_to,
            }),
            origin,
        )),
        ExpressionKind::GetStructField(get) => Ok(Expression::new(
            ExpressionKind::GetStructField(GetStructField {
                expression: require_mapped_expr(expr_map, get.expression, origin)?,
                field_index: get.field_index,
                field_name: require_mapped_symbol(get.field_name, symbol_map)?,
            }),
            origin,
        )),
        ExpressionKind::ExtractValue { child, extraction } => Ok(Expression::new(
            ExpressionKind::ExtractValue {
                child: require_mapped_expr(expr_map, *child, origin)?,
                extraction: require_mapped_expr(expr_map, *extraction, origin)?,
            },
            origin,
        )),
        ExpressionKind::UpdateFields(update) => Ok(Expression::new(
            ExpressionKind::UpdateFields(UpdateFields {
                struct_expr: require_mapped_expr(expr_map, update.struct_expr, origin)?,
                field_path: remap_symbol_list(update.field_path.as_slice(), symbol_map)?,
                value_expr: remap_opt_expr(update.value_expr, expr_map, origin)?,
            }),
            origin,
        )),
        ExpressionKind::FunctionCall(call) => Ok(Expression::new(
            ExpressionKind::FunctionCall(import_function_call(
                graph,
                call,
                symbol_map,
                type_map,
                value_map,
                function_map,
                expr_map,
                origin,
            )?),
            origin,
        )),
        ExpressionKind::Window(window) => Ok(Expression::new(
            ExpressionKind::Window(WindowExpression {
                function: require_mapped_expr(expr_map, window.function, origin)?,
                spec: remap_window_spec_full(&window.spec, symbol_map, expr_map, origin)?,
            }),
            origin,
        )),
        ExpressionKind::Lambda(lambda) => Ok(Expression::new(
            ExpressionKind::Lambda(LambdaExpression {
                parameters: remap_lambda_params_full(
                    lambda.parameters.as_slice(),
                    symbol_map,
                    type_map,
                )?,
                body: require_mapped_expr(expr_map, lambda.body, origin)?,
            }),
            origin,
        )),
        ExpressionKind::LambdaVariable { name, id } => Ok(Expression::new(
            ExpressionKind::LambdaVariable {
                name: remap_symbol_list(name.as_slice(), symbol_map)?,
                id: *id,
            },
            origin,
        )),
        ExpressionKind::GroupingSet(grouping) => Ok(Expression::new(
            ExpressionKind::GroupingSet(remap_grouping_set_expr(grouping, expr_map, origin)?),
            origin,
        )),
        ExpressionKind::ScalarSubquery { subquery } => Ok(Expression::new(
            ExpressionKind::ScalarSubquery {
                subquery: require_mapped_relation(relation_map, *subquery, origin)?,
            },
            origin,
        )),
        ExpressionKind::Exists { subquery, negated } => Ok(Expression::new(
            ExpressionKind::Exists {
                subquery: require_mapped_relation(relation_map, *subquery, origin)?,
                negated: *negated,
            },
            origin,
        )),
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => Ok(Expression::new(
            ExpressionKind::InSubquery {
                expression: require_mapped_expr(expr_map, *child, origin)?,
                subquery: require_mapped_relation(relation_map, *subquery, origin)?,
                negated: *negated,
            },
            origin,
        )),
        ExpressionKind::Wildcard { qualifier } => Ok(Expression::new(
            ExpressionKind::Wildcard {
                qualifier: remap_symbol_list(qualifier.as_slice(), symbol_map)?,
            },
            origin,
        )),
        ExpressionKind::TableArgument { relation } => Ok(Expression::new(
            ExpressionKind::TableArgument {
                relation: require_mapped_relation(relation_map, *relation, origin)?,
            },
            origin,
        )),
        ExpressionKind::Alias(alias) => Ok(Expression::new(
            ExpressionKind::Alias(AliasSyntax {
                expression: require_mapped_expr(expr_map, alias.expression, origin)?,
                name: require_mapped_symbol(alias.name, symbol_map)?,
                metadata: remap_opt_metadata(&alias.metadata, symbol_map)?,
            }),
            origin,
        )),
        ExpressionKind::MultiAlias(alias) => Ok(Expression::new(
            ExpressionKind::MultiAlias(MultiAliasSyntax {
                expression: require_mapped_expr(expr_map, alias.expression, origin)?,
                names: remap_symbol_list(alias.names.as_slice(), symbol_map)?,
                metadata: remap_opt_metadata(&alias.metadata, symbol_map)?,
            }),
            origin,
        )),
        ExpressionKind::Between(between) => Ok(Expression::new(
            ExpressionKind::Between(BetweenSyntax {
                expression: require_mapped_expr(expr_map, between.expression, origin)?,
                low: require_mapped_expr(expr_map, between.low, origin)?,
                high: require_mapped_expr(expr_map, between.high, origin)?,
                negated: between.negated,
            }),
            origin,
        )),
        ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values,
            negated,
        } => Ok(Expression::new(
            ExpressionKind::SubqueryRef {
                plan_id: *plan_id,
                kind: *kind,
                in_values: remap_expr_list(in_values.as_slice(), expr_map, origin)?,
                negated: *negated,
            },
            origin,
        )),
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => Ok(Expression::new(
            ExpressionKind::UnresolvedRegex {
                pattern: require_mapped_symbol(*pattern, symbol_map)?,
                plan_id: *plan_id,
            },
            origin,
        )),
        ExpressionKind::Placeholder { name } => Ok(Expression::new(
            ExpressionKind::Placeholder {
                name: require_mapped_symbol(*name, symbol_map)?,
            },
            origin,
        )),
        ExpressionKind::ArgumentSlot(index) => Ok(Expression::new(
            ExpressionKind::ArgumentSlot(*index),
            origin,
        )),
        ExpressionKind::DefaultColumnValue => {
            Ok(Expression::new(ExpressionKind::DefaultColumnValue, origin))
        }
        ExpressionKind::IdentifierClause { expression: child } => Ok(Expression::new(
            ExpressionKind::IdentifierClause {
                expression: require_mapped_expr(expr_map, *child, origin)?,
            },
            origin,
        )),
        ExpressionKind::UnresolvedTemporal { kind, value } => Ok(Expression::new(
            ExpressionKind::UnresolvedTemporal {
                kind: *kind,
                value: require_mapped_symbol(*value, symbol_map)?,
            },
            origin,
        )),
        ExpressionKind::SortOrder(order) => Ok(Expression::new(
            ExpressionKind::SortOrder(SortOrderExpr {
                expression: require_mapped_expr(expr_map, order.expression, origin)?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            }),
            origin,
        )),
    }
}

fn remap_select_items_full(
    items: &[SelectItem],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(remap_select_item_full(item, symbol_map, expr_map, origin)?);
    }
    Ok(out)
}

fn remap_select_item_full(
    item: &SelectItem,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let alias = match alias {
                Some(sym) => Some(require_mapped_symbol(*sym, symbol_map)?),
                None => None,
            };
            let metadata = match metadata {
                Some(m) => Some(remap_metadata(m, symbol_map)?),
                None => None,
            };
            Ok(SelectItem::Expression {
                expression: require_mapped_expr(expr_map, *expression, origin)?,
                alias,
                metadata,
            })
        }
        SelectItem::Wildcard {
            qualifier,
            plan_id,
            options,
        } => Ok(SelectItem::Wildcard {
            qualifier: remap_symbol_list(qualifier.as_slice(), symbol_map)?,
            plan_id: *plan_id,
            options: remap_wildcard_options_full(options, symbol_map, expr_map, origin)?,
        }),
        SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
            pattern: require_mapped_symbol(*pattern, symbol_map)?,
            plan_id: *plan_id,
        }),
    }
}

fn remap_opt_symbol(
    sym: Option<SymbolId>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<SymbolId>> {
    match sym {
        Some(sym) => Ok(Some(require_mapped_symbol(sym, symbol_map)?)),
        None => Ok(None),
    }
}

fn remap_optional_symbol_vec(
    cols: &Option<Vec<SymbolId>>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Vec<SymbolId>>> {
    match cols {
        Some(cols) => Ok(Some(remap_symbol_list(cols.as_slice(), symbol_map)?)),
        None => Ok(None),
    }
}

fn remap_opt_wildcard_replaces_full(
    replaces: &Option<Vec<WildcardReplaceColumn>>,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<Vec<WildcardReplaceColumn>>> {
    match replaces {
        Some(replaces) => Ok(Some(remap_wildcard_replaces_full(
            replaces.as_slice(),
            symbol_map,
            expr_map,
            origin,
        )?)),
        None => Ok(None),
    }
}

fn remap_opt_symbol_pairs(
    renames: &Option<Vec<(SymbolId, SymbolId)>>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Vec<(SymbolId, SymbolId)>>> {
    match renames {
        Some(renames) => Ok(Some(remap_symbol_pairs(renames.as_slice(), symbol_map)?)),
        None => Ok(None),
    }
}

fn remap_wildcard_options_full(
    options: &WildcardOptions,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WildcardOptions> {
    let ilike_pattern = remap_opt_symbol(options.ilike_pattern, symbol_map)?;
    let exclude_columns = remap_optional_symbol_vec(&options.exclude_columns, symbol_map)?;
    let except_columns = remap_optional_symbol_vec(&options.except_columns, symbol_map)?;
    let replace_columns =
        remap_opt_wildcard_replaces_full(&options.replace_columns, symbol_map, expr_map, origin)?;
    let rename_columns = remap_opt_symbol_pairs(&options.rename_columns, symbol_map)?;
    Ok(WildcardOptions {
        ilike_pattern,
        exclude_columns,
        except_columns,
        replace_columns,
        rename_columns,
    })
}

fn remap_wildcard_replaces_full(
    replaces: &[WildcardReplaceColumn],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<WildcardReplaceColumn>> {
    let mut out = Vec::with_capacity(replaces.len());
    for r in replaces {
        out.push(WildcardReplaceColumn {
            expression: require_mapped_expr(expr_map, r.expression, origin)?,
            column_name: require_mapped_symbol(r.column_name, symbol_map)?,
            as_keyword: r.as_keyword,
        });
    }
    Ok(out)
}

fn remap_join_keys_full(
    keys: &[JoinKeyPair],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    for pair in keys {
        out.push(JoinKeyPair {
            left: require_mapped_expr(expr_map, pair.left, origin)?,
            right: require_mapped_expr(expr_map, pair.right, origin)?,
            null_safe: pair.null_safe,
        });
    }
    Ok(out)
}

fn remap_window_items_full(
    items: &[WindowItem],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(WindowItem {
            expression: require_mapped_expr(expr_map, item.expression, origin)?,
            alias: require_mapped_symbol(item.alias, symbol_map)?,
        });
    }
    Ok(out)
}

fn remap_value_rows_full(
    rows: &[Vec<ExpressionId>],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(remap_expr_list(row.as_slice(), expr_map, origin)?);
    }
    Ok(out)
}

fn remap_pushed_filters_full(
    filters: &[PushedFilter],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<PushedFilter>> {
    let mut out = Vec::with_capacity(filters.len());
    for f in filters {
        out.push(PushedFilter {
            expression: require_mapped_expr(expr_map, f.expression, origin)?,
            exact: f.exact,
        });
    }
    Ok(out)
}

fn remap_replacements_full(
    replacements: &[ValueReplacement],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<ValueReplacement>> {
    let mut out = Vec::with_capacity(replacements.len());
    for r in replacements {
        out.push(ValueReplacement {
            old_value: remap_typed_value(r.old_value, type_map, value_map)?,
            new_value: remap_typed_value(r.new_value, type_map, value_map)?,
        });
    }
    Ok(out)
}

fn remap_pivot_values_full(
    values: &[PivotValueSyntax],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<PivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        let alias = match v.alias {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(PivotValueSyntax {
            values: remap_expr_list(v.values.as_slice(), expr_map, origin)?,
            alias,
        });
    }
    Ok(out)
}

fn remap_unpivot_values_full(
    values: &[UnpivotValueSyntax],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<UnpivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        let alias = match v.alias {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(UnpivotValueSyntax {
            columns: remap_expr_list(v.columns.as_slice(), expr_map, origin)?,
            alias,
        });
    }
    Ok(out)
}

fn remap_sample_fractions_full(
    fractions: &[SampleFraction],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<SampleFraction>> {
    let mut out = Vec::with_capacity(fractions.len());
    for f in fractions {
        out.push(SampleFraction {
            stratum: remap_typed_value(f.stratum, type_map, value_map)?,
            fraction_bits: f.fraction_bits,
        });
    }
    Ok(out)
}

fn remap_ctes_full(
    ctes: &[(SymbolId, RelationId)],
    symbol_map: &[SymbolId],
    relation_map: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, RelationId)>> {
    let mut out = Vec::with_capacity(ctes.len());
    for &(name, rel) in ctes {
        out.push((
            require_mapped_symbol(name, symbol_map)?,
            require_mapped_relation(relation_map, rel, origin)?,
        ));
    }
    Ok(out)
}

fn remap_named_params_full(
    named: &[(SymbolId, ExpressionId)],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
    let mut out = Vec::with_capacity(named.len());
    for &(name, expr) in named {
        out.push((
            require_mapped_symbol(name, symbol_map)?,
            require_mapped_expr(expr_map, expr, origin)?,
        ));
    }
    Ok(out)
}

fn remap_named_windows_full(
    windows: &[(SymbolId, WindowSpec)],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, WindowSpec)>> {
    let mut out = Vec::with_capacity(windows.len());
    for (name, spec) in windows {
        out.push((
            require_mapped_symbol(*name, symbol_map)?,
            remap_window_spec_full(spec, symbol_map, expr_map, origin)?,
        ));
    }
    Ok(out)
}

fn import_surface_op(
    graph: &mut PlanGraph,
    op: &SurfaceRelationOp,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SurfaceRelationOp> {
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column_names: remap_symbol_list(column_names.as_slice(), symbol_map)?,
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: require_mapped_relation(relation_map, *input, origin)?,
                renames: remap_symbol_pairs(renames.as_slice(), symbol_map)?,
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_expr_list(columns.as_slice(), expr_map, origin)?,
            column_names: remap_symbol_list(column_names.as_slice(), symbol_map)?,
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: require_mapped_relation(relation_map, *input, origin)?,
            aliases: remap_expr_list(aliases.as_slice(), expr_map, origin)?,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: require_mapped_relation(relation_map, *input, origin)?,
            target_schema: remap_schema(target_schema, symbol_map, type_map)?,
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
            values: remap_expr_list(values.as_slice(), expr_map, origin)?,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
            min_non_nulls: *min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
            replacements: remap_replacements_full(replacements.as_slice(), type_map, value_map)?,
        }),
        SurfaceRelationOp::Pivot(pivot) => {
            let grouping = match &pivot.grouping {
                Some(g) => Some(remap_expr_list(g.as_slice(), expr_map, origin)?),
                None => None,
            };
            let site = graph.allocate_site_id()?;
            Ok(SurfaceRelationOp::Pivot(PivotSyntax {
                site,
                input: require_mapped_relation(relation_map, pivot.input, origin)?,
                grouping,
                aggregate: remap_expr_list(pivot.aggregate.as_slice(), expr_map, origin)?,
                columns: remap_expr_list(pivot.columns.as_slice(), expr_map, origin)?,
                values: remap_pivot_values_full(
                    pivot.values.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
                resolved: Deferred::pending(),
            }))
        }
        SurfaceRelationOp::Unpivot(unpivot) => {
            let ids = match &unpivot.ids {
                Some(ids) => Some(remap_expr_list(ids.as_slice(), expr_map, origin)?),
                None => None,
            };
            let values = match &unpivot.values {
                Some(v) => Some(remap_unpivot_values_full(
                    v.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?),
                None => None,
            };
            Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
                input: require_mapped_relation(relation_map, unpivot.input, origin)?,
                ids,
                values,
                variable_column_name: require_mapped_symbol(
                    unpivot.variable_column_name,
                    symbol_map,
                )?,
                value_column_names: remap_symbol_list(
                    unpivot.value_column_names.as_slice(),
                    symbol_map,
                )?,
                include_nulls: unpivot.include_nulls,
            }))
        }
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => {
            let method = match method {
                TableSampleMethod::Percent(e) => {
                    TableSampleMethod::Percent(require_mapped_expr(expr_map, *e, origin)?)
                }
                TableSampleMethod::Rows(e) => {
                    TableSampleMethod::Rows(require_mapped_expr(expr_map, *e, origin)?)
                }
                TableSampleMethod::Bucket {
                    numerator,
                    denominator,
                } => TableSampleMethod::Bucket {
                    numerator: *numerator,
                    denominator: *denominator,
                },
            };
            Ok(SurfaceRelationOp::TableSample {
                input: require_mapped_relation(relation_map, *input, origin)?,
                method,
                seed: *seed,
            })
        }
        SurfaceRelationOp::StatSummary { input, statistics } => {
            Ok(SurfaceRelationOp::StatSummary {
                input: require_mapped_relation(relation_map, *input, origin)?,
                statistics: remap_symbol_list(statistics.as_slice(), symbol_map)?,
            })
        }
        SurfaceRelationOp::StatDescribe { input, columns } => Ok(SurfaceRelationOp::StatDescribe {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
        }),
        SurfaceRelationOp::StatCrosstab {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: require_mapped_symbol(*left_column, symbol_map)?,
            right_column: require_mapped_symbol(*right_column, symbol_map)?,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: require_mapped_symbol(*left_column, symbol_map)?,
            right_column: require_mapped_symbol(*right_column, symbol_map)?,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: require_mapped_symbol(*left_column, symbol_map)?,
            right_column: require_mapped_symbol(*right_column, symbol_map)?,
            method: require_mapped_symbol(*method, symbol_map)?,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column: require_mapped_expr(expr_map, *column, origin)?,
            fractions: remap_sample_fractions_full(fractions.as_slice(), type_map, value_map)?,
            seed: *seed,
        }),
        SurfaceRelationOp::LateralView {
            input,
            function,
            arguments,
            table_alias,
            column_aliases,
            outer,
        } => {
            let input = match input {
                Some(id) => Some(require_mapped_relation(relation_map, *id, origin)?),
                None => None,
            };
            let column_aliases = match column_aliases {
                Some(cols) => Some(remap_symbol_list(cols.as_slice(), symbol_map)?),
                None => None,
            };
            Ok(SurfaceRelationOp::LateralView {
                input,
                function: remap_symbol_list(function.as_slice(), symbol_map)?,
                arguments: remap_call_args_full(
                    arguments.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
                table_alias: remap_symbol_list(table_alias.as_slice(), symbol_map)?,
                column_aliases,
                outer: *outer,
            })
        }
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column_names: remap_symbol_list(column_names.as_slice(), symbol_map)?,
            all_columns_as_keys: *all_columns_as_keys,
            within_watermark: *within_watermark,
        }),
    }
}

fn remap_source_syntax(
    syntax: &SourceSyntax,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SourceSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => Ok(SourceSyntax::NamedTable {
            name: remap_symbol_list(name.as_slice(), symbol_map)?,
            options: remap_source_options(options.as_slice(), symbol_map)?,
        }),
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates,
            is_streaming,
        } => {
            let format = match format {
                Some(s) => Some(require_mapped_symbol(*s, symbol_map)?),
                None => None,
            };
            let schema = match schema {
                Some(s) => Some(remap_schema(s, symbol_map, type_map)?),
                None => None,
            };
            Ok(SourceSyntax::DataSource {
                format,
                schema,
                paths: remap_symbol_list(paths.as_slice(), symbol_map)?,
                options: remap_source_options(options.as_slice(), symbol_map)?,
                predicates: remap_expr_list(predicates.as_slice(), expr_map, origin)?,
                is_streaming: *is_streaming,
            })
        }
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
        } => Ok(SourceSyntax::TableFunction {
            name: remap_symbol_list(name.as_slice(), symbol_map)?,
            arguments: remap_call_args_full(arguments.as_slice(), symbol_map, expr_map, origin)?,
            options: remap_source_options(options.as_slice(), symbol_map)?,
        }),
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => Ok(SourceSyntax::DynamicTable {
            name_expression: require_mapped_expr(expr_map, *name_expression, origin)?,
            options: remap_source_options(options.as_slice(), symbol_map)?,
        }),
    }
}

fn remap_snapshot_selector(
    selector: &SnapshotSelector,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SnapshotSelector> {
    match selector {
        SnapshotSelector::Latest => Ok(SnapshotSelector::Latest),
        SnapshotSelector::Version(v) => Ok(SnapshotSelector::Version(*v)),
        SnapshotSelector::VersionExpression(e) => Ok(SnapshotSelector::VersionExpression(
            require_mapped_expr(expr_map, *e, origin)?,
        )),
        SnapshotSelector::TimestampMicroseconds(ts) => {
            Ok(SnapshotSelector::TimestampMicroseconds(*ts))
        }
        SnapshotSelector::TimestampExpression(e) => Ok(SnapshotSelector::TimestampExpression(
            require_mapped_expr(expr_map, *e, origin)?,
        )),
        SnapshotSelector::BranchOrTag(s) => Ok(SnapshotSelector::BranchOrTag(
            require_mapped_symbol(*s, symbol_map)?,
        )),
    }
}

fn import_scan_relation(
    graph: &mut PlanGraph,
    scan: &Scan,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    source_map: &[SourceId],
    snapshot_map: &[SnapshotId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Scan> {
    let site = graph.allocate_site_id()?;
    let source = match &scan.source {
        Deferred::Ready(id) => Deferred::Ready(require_mapped_source(source_map, *id, origin)?),
        Deferred::Pending(syntax) => Deferred::Pending(remap_source_syntax(
            syntax, symbol_map, type_map, expr_map, origin,
        )?),
    };
    let snapshot = match &scan.snapshot {
        Deferred::Ready(None) => Deferred::Ready(None),
        Deferred::Ready(Some(id)) => {
            Deferred::Ready(Some(require_mapped_snapshot(snapshot_map, *id, origin)?))
        }
        Deferred::Pending(selector) => Deferred::Pending(remap_snapshot_selector(
            selector, symbol_map, expr_map, origin,
        )?),
    };
    let read = match &scan.read {
        Deferred::Pending(_) => Deferred::pending(),
        Deferred::Ready(read) => Deferred::Ready(ScanRead {
            projection: read.projection.clone(),
            pushed_filters: remap_pushed_filters_full(
                read.pushed_filters.as_slice(),
                expr_map,
                origin,
            )?,
            partition_count: read.partition_count,
        }),
    };
    Ok(Scan {
        site,
        source,
        snapshot,
        read,
    })
}

fn remap_join_condition_deferred(
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Deferred<JoinCondition, JoinCriteriaSyntax>> {
    match condition {
        Deferred::Pending(JoinCriteriaSyntax::Natural) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::Natural))
        }
        Deferred::Pending(JoinCriteriaSyntax::None) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::None))
        }
        Deferred::Pending(JoinCriteriaSyntax::Using(names)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::Using(remap_symbol_list(names.as_slice(), symbol_map)?),
        )),
        Deferred::Pending(JoinCriteriaSyntax::On(e)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::On(require_mapped_expr(expr_map, *e, origin)?),
        )),
        Deferred::Ready(c) => Ok(Deferred::Ready(JoinCondition {
            equi_keys: remap_join_keys_full(c.equi_keys.as_slice(), expr_map, origin)?,
            filter: remap_opt_expr(c.filter, expr_map, origin)?,
            null_aware: c.null_aware,
        })),
    }
}

fn remap_repartition_kind(
    kind: &RepartitionKind,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<RepartitionKind> {
    match kind {
        RepartitionKind::RoundRobin => Ok(RepartitionKind::RoundRobin),
        RepartitionKind::Coalesce => Ok(RepartitionKind::Coalesce),
        RepartitionKind::Hash(exprs) => Ok(RepartitionKind::Hash(remap_expr_list(
            exprs.as_slice(),
            expr_map,
            origin,
        )?)),
    }
}

#[expect(clippy::too_many_arguments)]
fn import_relation(
    graph: &mut PlanGraph,
    relation: &Relation,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    source_map: &[SourceId],
    snapshot_map: &[SnapshotId],
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
    fallback_origin: Origin,
) -> PlanResult<Relation> {
    let origin = if relation.origin.id.is_some() {
        relation.origin
    } else {
        fallback_origin
    };
    match &relation.kind {
        RelationKind::Scan(scan) => Ok(Relation::new(
            RelationKind::Scan(import_scan_relation(
                graph,
                scan,
                symbol_map,
                type_map,
                source_map,
                snapshot_map,
                expr_map,
                origin,
            )?),
            origin,
        )),
        RelationKind::Project(project) => Ok(Relation::new(
            RelationKind::Project(Project {
                input: require_mapped_relation(relation_map, project.input, origin)?,
                items: remap_select_items_full(
                    project.items.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::Filter(filter) => Ok(Relation::new(
            RelationKind::Filter(Filter {
                input: require_mapped_relation(relation_map, filter.input, origin)?,
                predicate: require_mapped_expr(expr_map, filter.predicate, origin)?,
            }),
            origin,
        )),
        RelationKind::Join(join) => Ok(Relation::new(
            RelationKind::Join(Join {
                left: require_mapped_relation(relation_map, join.left, origin)?,
                right: require_mapped_relation(relation_map, join.right, origin)?,
                kind: join.kind,
                condition: remap_join_condition_deferred(
                    &join.condition,
                    symbol_map,
                    expr_map,
                    origin,
                )?,
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            }),
            origin,
        )),
        RelationKind::Aggregate(agg) => Ok(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: require_mapped_relation(relation_map, agg.input, origin)?,
                grouping: remap_expr_list(agg.grouping.as_slice(), expr_map, origin)?,
                aggregates: remap_expr_list(agg.aggregates.as_slice(), expr_map, origin)?,
                aggregate_aliases: remap_opt_symbol_list(
                    agg.aggregate_aliases.as_slice(),
                    symbol_map,
                )?,
                having: remap_opt_expr(agg.having, expr_map, origin)?,
                with_grouping_expressions: agg.with_grouping_expressions,
                mode: agg.mode,
                slot_mapping: None,
            }),
            origin,
        )),
        RelationKind::Window(window) => Ok(Relation::new(
            RelationKind::Window(WindowRelation {
                input: require_mapped_relation(relation_map, window.input, origin)?,
                items: remap_window_items_full(
                    window.items.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::Sort(sort) => Ok(Relation::new(
            RelationKind::Sort(Sort {
                input: require_mapped_relation(relation_map, sort.input, origin)?,
                order: remap_sort_orders_full(sort.order.as_slice(), expr_map, origin)?,
                is_global: sort.is_global,
                fetch: sort.fetch,
            }),
            origin,
        )),
        RelationKind::Limit(limit) => Ok(Relation::new(
            RelationKind::Limit(Limit {
                input: require_mapped_relation(relation_map, limit.input, origin)?,
                skip: remap_opt_expr(limit.skip, expr_map, origin)?,
                fetch: remap_opt_expr(limit.fetch, expr_map, origin)?,
                resolved_skip: limit.resolved_skip,
                resolved_fetch: limit.resolved_fetch,
            }),
            origin,
        )),
        RelationKind::Distinct(distinct) => {
            let on_exprs = match &distinct.on_exprs {
                Some(exprs) => Some(remap_expr_list(exprs.as_slice(), expr_map, origin)?),
                None => None,
            };
            Ok(Relation::new(
                RelationKind::Distinct(sail_plan_core::graph::Distinct {
                    input: require_mapped_relation(relation_map, distinct.input, origin)?,
                    on_exprs,
                }),
                origin,
            ))
        }
        RelationKind::SetOperation(op) => Ok(Relation::new(
            RelationKind::SetOperation(SetOperation {
                left: require_mapped_relation(relation_map, op.left, origin)?,
                right: require_mapped_relation(relation_map, op.right, origin)?,
                kind: op.kind,
                is_all: op.is_all,
                by_name: op.by_name,
                allow_missing_columns: op.allow_missing_columns,
            }),
            origin,
        )),
        RelationKind::Values(values) => Ok(Relation::new(
            RelationKind::Values(Values {
                rows: remap_value_rows_full(values.rows.as_slice(), expr_map, origin)?,
            }),
            origin,
        )),
        RelationKind::Range(range) => Ok(Relation::new(RelationKind::Range(*range), origin)),
        RelationKind::LocalRelation(local) => {
            let site = graph.allocate_site_id()?;
            Ok(Relation::new(
                RelationKind::LocalRelation(sail_plan_core::graph::LocalRelation {
                    site,
                    binding_id: require_mapped_symbol(local.binding_id, symbol_map)?,
                }),
                origin,
            ))
        }
        RelationKind::Empty(empty) => Ok(Relation::new(RelationKind::Empty(*empty), origin)),
        RelationKind::Generate(generate) => {
            let qualifier = match generate.qualifier {
                Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
                None => None,
            };
            Ok(Relation::new(
                RelationKind::Generate(Generate {
                    input: require_mapped_relation(relation_map, generate.input, origin)?,
                    generator: require_mapped_expr(expr_map, generate.generator, origin)?,
                    outer: generate.outer,
                    qualifier,
                    column_names: remap_symbol_list(generate.column_names.as_slice(), symbol_map)?,
                }),
                origin,
            ))
        }
        RelationKind::LateralJoin(join) => Ok(Relation::new(
            RelationKind::LateralJoin(LateralJoin {
                left: require_mapped_relation(relation_map, join.left, origin)?,
                right: require_mapped_relation(relation_map, join.right, origin)?,
                kind: join.kind,
                condition: remap_opt_expr(join.condition, expr_map, origin)?,
            }),
            origin,
        )),
        RelationKind::Repartition(rep) => Ok(Relation::new(
            RelationKind::Repartition(Repartition {
                input: require_mapped_relation(relation_map, rep.input, origin)?,
                kind: remap_repartition_kind(&rep.kind, expr_map, origin)?,
                num_partitions: rep.num_partitions,
            }),
            origin,
        )),
        RelationKind::Sample(sample) => Ok(Relation::new(
            RelationKind::Sample(Sample {
                input: require_mapped_relation(relation_map, sample.input, origin)?,
                lower_bound_bits: sample.lower_bound_bits,
                upper_bound_bits: sample.upper_bound_bits,
                with_replacement: sample.with_replacement,
                seed: sample.seed,
                deterministic_order: sample.deterministic_order,
            }),
            origin,
        )),
        RelationKind::Tail(tail) => Ok(Relation::new(
            RelationKind::Tail(Tail {
                input: require_mapped_relation(relation_map, tail.input, origin)?,
                limit: require_mapped_expr(expr_map, tail.limit, origin)?,
                resolved_limit: tail.resolved_limit,
            }),
            origin,
        )),
        RelationKind::MonotonicId(node) => Ok(Relation::new(
            RelationKind::MonotonicId(MonotonicId {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: require_mapped_symbol(node.column_name, symbol_map)?,
            }),
            origin,
        )),
        RelationKind::SparkPartitionId(node) => Ok(Relation::new(
            RelationKind::SparkPartitionId(SparkPartitionId {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: require_mapped_symbol(node.column_name, symbol_map)?,
            }),
            origin,
        )),
        RelationKind::SeededRandom(node) => Ok(Relation::new(
            RelationKind::SeededRandom(SeededRandom {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: require_mapped_symbol(node.column_name, symbol_map)?,
                seed: node.seed,
            }),
            origin,
        )),
        RelationKind::SchemaPivot(node) => Ok(Relation::new(
            RelationKind::SchemaPivot(SchemaPivot {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                names: remap_symbol_list(node.names.as_slice(), symbol_map)?,
                values: remap_symbol_list(node.values.as_slice(), symbol_map)?,
            }),
            origin,
        )),
        RelationKind::Extension(ext) => {
            let site = graph.allocate_site_id()?;
            Ok(Relation::new(
                RelationKind::Extension(RelationExtension {
                    site,
                    kind: require_mapped_symbol(ext.kind, symbol_map)?,
                    payload_id: ext.payload_id,
                    inputs: remap_relation_ids(ext.inputs.as_slice(), relation_map, origin)?,
                    effect: ext.effect,
                }),
                origin,
            ))
        }
        RelationKind::SubqueryAlias(alias) => Ok(Relation::new(
            RelationKind::SubqueryAlias(SubqueryAlias {
                input: require_mapped_relation(relation_map, alias.input, origin)?,
                alias: require_mapped_symbol(alias.alias, symbol_map)?,
                qualifier: remap_symbol_list(alias.qualifier.as_slice(), symbol_map)?,
                columns: remap_symbol_list(alias.columns.as_slice(), symbol_map)?,
            }),
            origin,
        )),
        RelationKind::WithCtes(with_ctes) => Ok(Relation::new(
            RelationKind::WithCtes(WithCtes {
                input: require_mapped_relation(relation_map, with_ctes.input, origin)?,
                recursive: with_ctes.recursive,
                ctes: remap_ctes_full(with_ctes.ctes.as_slice(), symbol_map, relation_map, origin)?,
            }),
            origin,
        )),
        RelationKind::WithRelations(with_relations) => Ok(Relation::new(
            RelationKind::WithRelations(WithRelations {
                root: require_mapped_relation(relation_map, with_relations.root, origin)?,
                references: remap_with_rel_ids(
                    with_relations.references.as_slice(),
                    relation_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::WithParameters(params) => Ok(Relation::new(
            RelationKind::WithParameters(WithParameters {
                input: require_mapped_relation(relation_map, params.input, origin)?,
                positional: remap_expr_list(params.positional.as_slice(), expr_map, origin)?,
                named: remap_named_params_full(
                    params.named.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::NamedWindows(windows) => Ok(Relation::new(
            RelationKind::NamedWindows(NamedWindows {
                input: require_mapped_relation(relation_map, windows.input, origin)?,
                windows: remap_named_windows_full(
                    windows.windows.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::PlanIdScope(scope) => Ok(Relation::new(
            RelationKind::PlanIdScope(PlanIdScope {
                input: require_mapped_relation(relation_map, scope.input, origin)?,
                plan_id: scope.plan_id,
            }),
            origin,
        )),
        RelationKind::Hint(hint) => Ok(Relation::new(
            RelationKind::Hint(Hint {
                input: require_mapped_relation(relation_map, hint.input, origin)?,
                name: require_mapped_symbol(hint.name, symbol_map)?,
                parameters: remap_expr_list(hint.parameters.as_slice(), expr_map, origin)?,
            }),
            origin,
        )),
        RelationKind::SurfaceOp(op) => Ok(Relation::new(
            RelationKind::SurfaceOp(import_surface_op(
                graph,
                op,
                symbol_map,
                type_map,
                value_map,
                relation_map,
                expr_map,
                origin,
            )?),
            origin,
        )),
        RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => Err(PlanError::InvalidResponse { origin }),
    }
}

fn import_external_schema(
    graph: &mut PlanGraph,
    description: &ExternalSchemaDescription,
) -> PlanResult<Schema> {
    let symbol_map = remap_symbol_table(graph, &description.symbols)?;
    let type_map = remap_data_type_table(
        graph,
        description.data_types.as_slice(),
        symbol_map.as_slice(),
    )?;
    remap_schema(
        &description.schema,
        symbol_map.as_slice(),
        type_map.as_slice(),
    )
}

fn import_external_source(
    graph: &mut PlanGraph,
    description: &ExternalSourceDescription,
) -> PlanResult<(SourceId, Option<SnapshotId>, Schema)> {
    let symbol_map = remap_symbol_table(graph, &description.symbols)?;
    let type_map = remap_data_type_table(
        graph,
        description.data_types.as_slice(),
        symbol_map.as_slice(),
    )?;

    let key_format = require_mapped_symbol(description.key_format, symbol_map.as_slice())?;
    let key_identifier = require_mapped_symbol(description.key_identifier, symbol_map.as_slice())?;
    let schema = remap_schema(
        &description.schema,
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;

    let source_id = graph.add_source(SourceDefinition {
        key: SourceKey {
            format: key_format,
            identifier: key_identifier,
        },
        schema: schema.clone(),
        capabilities: description.capabilities,
    })?;

    let snapshot_id = match description.snapshot_version {
        Some(version) => {
            let version = require_mapped_symbol(version, symbol_map.as_slice())?;
            let snapshot_id = graph.add_snapshot(SnapshotDefinition {
                source: source_id,
                key: SnapshotKey { version },
                metadata: SnapshotMetadata {
                    row_count_exact: description.snapshot_row_count_exact,
                },
            })?;
            Some(snapshot_id)
        }
        None => None,
    };

    Ok((source_id, snapshot_id, schema))
}

pub(crate) fn remap_symbol_table(
    graph: &mut PlanGraph,
    symbols: &SymbolTable,
) -> PlanResult<Vec<SymbolId>> {
    let mut symbol_map = Vec::with_capacity(symbols.len());
    for i in 0..symbols.len() {
        let Some(text) = symbols.get(SymbolId(i as u32)) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let mapped = graph.intern_symbol(text)?;
        symbol_map.push(mapped);
    }
    Ok(symbol_map)
}

pub(crate) fn remap_data_type_table(
    graph: &mut PlanGraph,
    data_types: &[DataType],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map = Vec::with_capacity(data_types.len());
    for data_type in data_types {
        let remapped = remap_data_type(data_type, symbol_map, type_map.as_slice())?;
        let id = graph.add_data_type(remapped)?;
        type_map.push(id);
    }
    Ok(type_map)
}

pub(crate) fn require_mapped_symbol(id: SymbolId, symbol_map: &[SymbolId]) -> PlanResult<SymbolId> {
    let Some(&mapped) = symbol_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    Ok(mapped)
}

pub(crate) fn require_mapped_data_type(
    id: DataTypeId,
    type_map: &[DataTypeId],
) -> PlanResult<DataTypeId> {
    let Some(&mapped) = type_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    Ok(mapped)
}

pub(crate) fn remap_schema(
    schema: &Schema,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Schema> {
    let fields = remap_fields(schema.fields.as_slice(), symbol_map, type_map)?;
    let metadata = remap_metadata(&schema.metadata, symbol_map)?;
    Ok(Schema { fields, metadata })
}

fn remap_fields(
    fields: &[Field],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Field>> {
    let mut remapped = Vec::with_capacity(fields.len());
    for field in fields {
        remapped.push(remap_field(field, symbol_map, type_map)?);
    }
    Ok(remapped)
}

pub(crate) fn remap_field(
    field: &Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Field> {
    Ok(Field {
        name: require_mapped_symbol(field.name, symbol_map)?,
        data_type: require_mapped_data_type(field.data_type, type_map)?,
        nullable: field.nullable,
        metadata: remap_metadata(&field.metadata, symbol_map)?,
    })
}

fn remap_union_fields(
    fields: &[UnionField],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<UnionField>> {
    let mut remapped = Vec::with_capacity(fields.len());
    for union_field in fields {
        let field = remap_field(&union_field.field, symbol_map, type_map)?;
        remapped.push(UnionField {
            tag: union_field.tag,
            field,
        });
    }
    Ok(remapped)
}

fn remap_metadata(metadata: &Metadata, symbol_map: &[SymbolId]) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    for entry in &metadata.entries {
        entries.push(MetadataEntry {
            key: require_mapped_symbol(entry.key, symbol_map)?,
            value: require_mapped_symbol(entry.value, symbol_map)?,
        });
    }
    Ok(Metadata { entries })
}

fn remap_data_type(
    data_type: &DataType,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<DataType> {
    match data_type {
        DataType::Null => Ok(DataType::Null),
        DataType::Boolean => Ok(DataType::Boolean),
        DataType::Int8 => Ok(DataType::Int8),
        DataType::Int16 => Ok(DataType::Int16),
        DataType::Int32 => Ok(DataType::Int32),
        DataType::Int64 => Ok(DataType::Int64),
        DataType::UInt8 => Ok(DataType::UInt8),
        DataType::UInt16 => Ok(DataType::UInt16),
        DataType::UInt32 => Ok(DataType::UInt32),
        DataType::UInt64 => Ok(DataType::UInt64),
        DataType::Float16 => Ok(DataType::Float16),
        DataType::Float32 => Ok(DataType::Float32),
        DataType::Float64 => Ok(DataType::Float64),
        DataType::Decimal128 { precision, scale } => Ok(DataType::Decimal128 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal256 { precision, scale } => Ok(DataType::Decimal256 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Utf8 => Ok(DataType::Utf8),
        DataType::LargeUtf8 => Ok(DataType::LargeUtf8),
        DataType::Utf8View => Ok(DataType::Utf8View),
        DataType::Binary => Ok(DataType::Binary),
        DataType::LargeBinary => Ok(DataType::LargeBinary),
        DataType::BinaryView => Ok(DataType::BinaryView),
        DataType::FixedSizeBinary { size } => Ok(DataType::FixedSizeBinary { size: *size }),
        DataType::Date32 => Ok(DataType::Date32),
        DataType::Date64 => Ok(DataType::Date64),
        DataType::Time32 { unit } => Ok(DataType::Time32 { unit: *unit }),
        DataType::Time64 { unit } => Ok(DataType::Time64 { unit: *unit }),
        DataType::Timestamp { unit, zone } => {
            let zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(symbol) => {
                    TimestampZone::Named(require_mapped_symbol(*symbol, symbol_map)?)
                }
            };
            Ok(DataType::Timestamp { unit: *unit, zone })
        }
        DataType::Duration { unit } => Ok(DataType::Duration { unit: *unit }),
        DataType::Interval { unit } => Ok(DataType::Interval { unit: *unit }),
        DataType::List { item } => Ok(DataType::List {
            item: remap_field(item, symbol_map, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field(item, symbol_map, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field(item, symbol_map, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_fields(fields.as_slice(), symbol_map, type_map)?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: require_mapped_symbol(*entry_name, symbol_map)?,
            key: remap_field(key, symbol_map, type_map)?,
            value: remap_field(value, symbol_map, type_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields(fields.as_slice(), symbol_map, type_map)?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: require_mapped_data_type(*key, type_map)?,
            value: require_mapped_data_type(*value, type_map)?,
        }),
    }
}
