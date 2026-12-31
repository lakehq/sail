// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CatalogCommand, ColumnPath, Command, CommandEffects, CommandId, CommandKind,
    CommandPhysicalRequirements, CommandResultContract, CreateTable, CreateTableMode, DataTypeId,
    Deferred, DynamicExpression, DynamicExpressionRole, DynamicExpressionStatus, ExpressionScope,
    Insert, InsertMode, ObjectName, Origin, PartitionColumn, PartitionSpec, PathTarget, PlanGraph,
    RelationId, RelationSchema, ReplaceOn, ReplaceUsing, ReplaceWhere, Schema, SchemaBinding,
    ScopeInput, SiteId, SymbolId, TableContents, TableDefinition, TableFileFormat, WriteCommand,
    WriteDistribution, WriteExistencePolicy, WriteSortRequirement, WriteTarget,
};
use sail_plan_macro::rule;

use crate::analysis::source::fragment::import_plan_graph_fragment;
use crate::analysis::source::helpers::{
    remap_data_type_table, remap_schema, remap_symbol_list, remap_symbol_table,
    require_mapped_symbol,
};
use crate::analysis::source::types::{
    CommandAnalysisEntry, CommandResolutionAction, ExternalCommandAnalysis,
    ExternalDynamicExpression, ExternalInsertMode, ExternalSchemaBinding,
};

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

pub(crate) fn append_dynamic_expressions(
    dest: &mut Vec<DynamicExpression>,
    mut added: Vec<DynamicExpression>,
) {
    dest.append(&mut added);
}

pub(crate) fn import_external_dynamic_expressions(
    graph: &mut PlanGraph,
    ext_exprs: &[ExternalDynamicExpression],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DynamicExpression>> {
    let mut out = Vec::with_capacity(ext_exprs.len());
    let mut i = 0usize;
    while i < ext_exprs.len() {
        out.push(import_dynamic_expression(graph, &ext_exprs[i], symbol_map)?);
        i += 1;
    }
    Ok(out)
}

pub(crate) fn apply_external_insert_mode(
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

pub(crate) fn import_external_schema_bindings(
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

pub(crate) fn remap_physical_requirements(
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
            WriteDistribution::HashPartitioned(remap_symbol_list(cols.as_slice(), symbol_map)?)
        }
    };
    Ok(CommandPhysicalRequirements {
        required_ordering: ordering,
        required_distribution: distribution,
        publication: req.publication,
        extra_effects: req.extra_effects,
    })
}

fn remap_optional_symbol(
    symbol: Option<SymbolId>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<SymbolId>> {
    match symbol {
        Some(sym) => Ok(Some(require_mapped_symbol(sym, symbol_map)?)),
        None => Ok(None),
    }
}

fn rewrite_insert_to_create_table(
    graph: &mut PlanGraph,
    command_id: CommandId,
    name: &[SymbolId],
    mode: CreateTableMode,
    external: bool,
    location: Option<SymbolId>,
    file_format: Option<SymbolId>,
    symbol_map: &[SymbolId],
) -> PlanResult<()> {
    let mapped_name = remap_symbol_list(name, symbol_map)?;
    let mapped_loc = remap_optional_symbol(location, symbol_map)?;
    let mapped_fmt = remap_optional_symbol(file_format, symbol_map)?
        .map(|format| TableFileFormat::General { format });
    let Some(cmd) = graph.command_mut(command_id) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    if let CommandKind::Write(WriteCommand::Insert(insert)) = &cmd.kind {
        let mut partition_by = Vec::with_capacity(insert.input.options.partitioning_columns.len());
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
            let mut cols = Vec::with_capacity(insert.input.options.clustering_columns.len());
            let mut ci = 0usize;
            while ci < insert.input.options.clustering_columns.len() {
                cols.push(ColumnPath::new(vec![
                    insert.input.options.clustering_columns[ci],
                ]));
                ci += 1;
            }
            Some(cols)
        };
        let definition = TableDefinition {
            external,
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
            mode,
            contents,
            empty_result: true,
            allow_format_path_write: false,
        }));
    }
    Ok(())
}

fn rewrite_create_table_to_path_insert(
    graph: &mut PlanGraph,
    command_id: CommandId,
    format: SymbolId,
    path: SymbolId,
    mode: &InsertMode,
    existence: WriteExistencePolicy,
    symbol_map: &[SymbolId],
) -> PlanResult<()> {
    let mapped_fmt = require_mapped_symbol(format, symbol_map)?;
    let mapped_path = require_mapped_symbol(path, symbol_map)?;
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
            existence,
            is_sql_insert: false,
            resolve_format_path: false,
        }));
    }
    Ok(())
}

pub(crate) fn apply_command_resolution_action(
    graph: &mut PlanGraph,
    command_id: CommandId,
    action: &CommandResolutionAction,
    symbol_map: &[SymbolId],
) -> PlanResult<()> {
    match action {
        CommandResolutionAction::Keep | CommandResolutionAction::Skip => Ok(()),
        CommandResolutionAction::QualifyInsertTarget(name_syms) => {
            let mapped = remap_symbol_list(name_syms.as_slice(), symbol_map)?;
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
        } => rewrite_insert_to_create_table(
            graph,
            command_id,
            name.as_slice(),
            *mode,
            *external,
            *location,
            *file_format,
            symbol_map,
        ),
        CommandResolutionAction::RewriteCreateTableToPathInsert {
            format,
            path,
            mode,
            existence,
        } => rewrite_create_table_to_path_insert(
            graph, command_id, *format, *path, mode, *existence, symbol_map,
        ),
    }
}

fn import_command_analyses(
    graph: &mut PlanGraph,
    entries: &[CommandAnalysisEntry],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < entries.len() {
        import_command_analysis(graph, &entries[i])?;
        i += 1;
    }
    Ok(())
}

fn remap_optional_command_symbols(
    graph: &mut PlanGraph,
    analysis: &ExternalCommandAnalysis,
) -> PlanResult<Vec<SymbolId>> {
    if command_analysis_has_symbols(analysis) {
        remap_symbol_table(graph, &analysis.symbols)
    } else {
        Ok(Vec::new())
    }
}

fn remap_optional_command_data_types(
    graph: &mut PlanGraph,
    analysis: &ExternalCommandAnalysis,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    if command_analysis_needs_types(analysis) {
        remap_data_type_table(graph, analysis.data_types.as_slice(), symbol_map)
    } else {
        Ok(Vec::new())
    }
}

fn import_optional_schema_bindings(
    graph: &mut PlanGraph,
    bindings: Option<&Vec<ExternalSchemaBinding>>,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Option<Vec<SchemaBinding>>> {
    match bindings {
        Some(ext_bindings) => Ok(Some(import_external_schema_bindings(
            graph,
            ext_bindings.as_slice(),
            symbol_map,
            type_map,
        )?)),
        None => Ok(None),
    }
}

fn build_optional_evolved_target_binding(
    graph: &mut PlanGraph,
    target_override: Option<&(RelationId, Schema)>,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Option<SchemaBinding>> {
    match target_override {
        Some((_, target_schema)) => Ok(Some(build_evolved_target_binding(
            graph,
            target_schema,
            symbol_map,
            type_map,
        )?)),
        None => Ok(None),
    }
}

fn remap_optional_schema(
    schema: Option<&Schema>,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Option<Schema>> {
    match schema {
        Some(ext_schema) => Ok(Some(remap_schema(ext_schema, symbol_map, type_map)?)),
        None => Ok(None),
    }
}

fn apply_optional_external_insert_mode(
    graph: &mut PlanGraph,
    command_id: CommandId,
    mode_override: Option<&ExternalInsertMode>,
    symbol_map: &[SymbolId],
) -> PlanResult<()> {
    match mode_override {
        Some(mode) => apply_external_insert_mode(graph, command_id, mode, symbol_map),
        None => Ok(()),
    }
}

fn remap_optional_physical_requirements(
    requirements: Option<&CommandPhysicalRequirements>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<CommandPhysicalRequirements>> {
    match requirements {
        Some(req) => Ok(Some(remap_physical_requirements(req, symbol_map)?)),
        None => Ok(None),
    }
}

fn import_command_analysis(graph: &mut PlanGraph, entry: &CommandAnalysisEntry) -> PlanResult<()> {
    verify_command_analysis_site(graph, entry.command, entry.site)?;
    let analysis = &entry.analysis;
    let symbol_map = remap_optional_command_symbols(graph, analysis)?;
    let type_map = remap_optional_command_data_types(graph, analysis, symbol_map.as_slice())?;
    let imported_bindings = import_optional_schema_bindings(
        graph,
        analysis.schema_bindings.as_ref(),
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;
    let evolved_binding = build_optional_evolved_target_binding(
        graph,
        analysis.target_relation_schema_override.as_ref(),
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;
    let imported_schema = remap_optional_schema(
        analysis.schema.as_ref(),
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;
    apply_optional_external_insert_mode(
        graph,
        entry.command,
        analysis.insert_mode_override.as_deref(),
        symbol_map.as_slice(),
    )?;
    let imported_dynamic = import_external_dynamic_expressions(
        graph,
        analysis.dynamic_expressions.as_slice(),
        symbol_map.as_slice(),
    )?;
    let imported_inputs =
        import_extra_executable_inputs(graph, analysis.extra_executable_inputs.as_slice())?;
    let imported_requirements = remap_optional_physical_requirements(
        analysis.physical_requirements.as_ref(),
        symbol_map.as_slice(),
    )?;

    let Some(cmd) = graph.command_mut(entry.command) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    apply_command_analysis_bindings(
        cmd,
        imported_bindings,
        evolved_binding,
        imported_schema,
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

fn import_dynamic_expression(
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

fn remap_scope_input_symbols(input: ScopeInput, symbol_map: &[SymbolId]) -> PlanResult<ScopeInput> {
    match input {
        ScopeInput::Relation(relation_id) => Ok(ScopeInput::Relation(relation_id)),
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
            let mapped = remap_symbol_list(columns.as_slice(), symbol_map)?;
            Ok(InsertMode::ReplaceUsing(ReplaceUsing { columns: mapped }))
        }
    }
}

fn import_extra_executable_inputs(
    graph: &mut PlanGraph,
    fragments: &[PlanGraph],
) -> PlanResult<Vec<RelationId>> {
    let mut imported = Vec::with_capacity(fragments.len());
    let mut i = 0usize;
    while i < fragments.len() {
        let relation_id = import_plan_graph_fragment(graph, &fragments[i], Origin::none())?;
        imported.push(relation_id);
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
    cmd: &mut Command,
    imported_bindings: Option<Vec<SchemaBinding>>,
    evolved_binding: Option<SchemaBinding>,
    imported_schema: Option<Schema>,
    imported_requirements: Option<CommandPhysicalRequirements>,
) {
    if let Some(bindings) = imported_bindings {
        cmd.schema_bindings = bindings;
    }
    if let Some(binding) = evolved_binding {
        let binding_idx = cmd.schema_bindings.len() as u32;
        cmd.schema_bindings.push(binding);
        set_merge_target_schema_binding(&mut cmd.kind, binding_idx);
    }
    if let Some(schema) = imported_schema {
        cmd.schema = Deferred::Ready(schema);
    }
    if let Some(req) = imported_requirements {
        cmd.physical_requirements = req;
    }
}

fn set_merge_target_schema_binding(kind: &mut CommandKind, binding_idx: u32) {
    if let CommandKind::Write(write) = kind
        && let WriteCommand::Merge(merge) = write
    {
        merge.target_schema_binding = Some(binding_idx);
    }
}

fn apply_command_analysis_outcomes(
    cmd: &mut Command,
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

fn append_command_executable_inputs(cmd: &mut Command, imported_inputs: &[RelationId]) {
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
