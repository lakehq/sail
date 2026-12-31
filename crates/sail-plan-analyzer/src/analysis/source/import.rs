// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::remap::{GraphIdMaps, is_leaf_relation_kind, remap_relation_kind};
use sail_plan_core::graph::{
    Command, CommandId, CommandPhysicalRequirements, Deferred, DynamicExpression, Expression,
    ExpressionId, ExpressionKind, ExpressionScope, ExpressionUseContext, JoinCriteriaSyntax,
    Origin, PlanGraph, Relation, RelationExtension, RelationId, RelationKind, RelationSchema,
    Schema, SchemaBinding, SelectItem, SiteId, SnapshotDefinition, SnapshotId, SnapshotKey,
    SnapshotMetadata, SourceDefinition, SourceId, SourceKey, SourceSyntax, SubqueryAlias, SymbolId,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, rewrite_expression,
    rewrite_relations, rewrite_relations_without_compact, set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::analysis::command::{
    CommandExpressionRewriter, apply_insert_default_fragments, reachable_commands_with_expressions,
    rewrite_command_expressions,
};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;
use crate::analysis::source::command::{
    append_dynamic_expressions, apply_command_resolution_action, apply_external_insert_mode,
    import_external_dynamic_expressions, import_external_schema_bindings,
    remap_physical_requirements,
};
use crate::analysis::source::fragment::import_plan_graph_fragment;
use crate::analysis::source::helpers::{
    remap_data_type_table, remap_schema, remap_symbol_table, require_mapped_symbol,
};
use crate::analysis::source::types::{
    CommandResolutionAction, ExternalInsertMode, ExternalSchemaDescription,
    ExternalSourceDescription, ExternalViewDescription, ResolvedSourceEntry, ResolvedSourcePayload,
};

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

fn import_resolved_table_source(
    graph: &mut PlanGraph,
    entry: &ResolvedSourceEntry,
    description: &ExternalSourceDescription,
) -> PlanResult<()> {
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

fn require_view_scan_origin_and_qualifier(
    graph: &PlanGraph,
    relation_id: RelationId,
    site: SiteId,
) -> PlanResult<(Origin, Vec<SymbolId>)> {
    let Some(relation) = graph.relation(relation_id) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    match &relation.kind {
        RelationKind::Scan(scan) if scan.site == site => {
            let mut qualifier = Vec::new();
            if let Deferred::Pending(SourceSyntax::NamedTable { name, .. }) = &scan.source
                && name.len() > 1
            {
                let prefix_len = name.len() - 1;
                let mut qi = 0usize;
                while qi < prefix_len {
                    qualifier.push(name[qi]);
                    qi += 1;
                }
            }
            Ok((relation.origin, qualifier))
        }
        _ => Err(PlanError::InvalidResponse {
            origin: relation.origin,
        }),
    }
}

fn wrap_imported_view_alias(
    graph: &mut PlanGraph,
    view: &ExternalViewDescription,
    imported_root: RelationId,
    qualifier: Vec<SymbolId>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some(alias_sym) = view.alias else {
        return Ok(imported_root);
    };
    let alias_text = view.fragment.require_symbol_owned(alias_sym, origin)?;
    let mapped_alias = graph.intern_symbol_owned(alias_text)?;
    let mapped_columns =
        remap_view_column_names(graph, &view.fragment, view.column_names.as_slice(), origin)?;
    graph.add_relation_detached(Relation::new(
        RelationKind::SubqueryAlias(SubqueryAlias {
            input: imported_root,
            alias: mapped_alias,
            qualifier,
            columns: mapped_columns,
        }),
        origin,
    ))
}

fn import_resolved_view_source(
    graph: &mut PlanGraph,
    entry: &ResolvedSourceEntry,
    view: &ExternalViewDescription,
    view_replacements: &mut Vec<(RelationId, RelationId)>,
) -> PlanResult<()> {
    let Some(relation_id) = entry.relation else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let (origin, qualifier) =
        require_view_scan_origin_and_qualifier(graph, relation_id, entry.site)?;
    let imported_root = import_plan_graph_fragment(graph, &view.fragment, origin)?;
    let wrapped = wrap_imported_view_alias(graph, view, imported_root, qualifier, origin)?;
    view_replacements.push((relation_id, wrapped));
    Ok(())
}

fn import_resolved_schema_relation(
    graph: &mut PlanGraph,
    relation_id: RelationId,
    description: &ExternalSchemaDescription,
    schema: Schema,
) -> PlanResult<()> {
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
            volatile: description.volatile,
        });
    } else if let RelationKind::Extension(ext) = &mut relation.kind {
        ext.volatile = ext.volatile || description.volatile;
    }
    relation.schema = Deferred::Ready(relation_schema);
    Ok(())
}

fn schema_description_needs_symbol_map(description: &ExternalSchemaDescription) -> bool {
    let has_req_symbols = match &description.physical_requirements {
        Some(req) => req.has_symbols(),
        None => false,
    };
    let has_non_trivial_action = !matches!(
        description.action,
        CommandResolutionAction::Keep | CommandResolutionAction::Skip
    );
    !description.schema_bindings.is_empty()
        || !description.dynamic_expressions.is_empty()
        || description.insert_mode_override.is_some()
        || has_req_symbols
        || has_non_trivial_action
}

fn remap_schema_description_symbols(
    graph: &mut PlanGraph,
    description: &ExternalSchemaDescription,
) -> PlanResult<Vec<SymbolId>> {
    if schema_description_needs_symbol_map(description) {
        remap_symbol_table(graph, &description.symbols)
    } else {
        Ok(Vec::new())
    }
}

fn import_schema_description_bindings(
    graph: &mut PlanGraph,
    description: &ExternalSchemaDescription,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<SchemaBinding>> {
    if description.schema_bindings.is_empty() {
        return Ok(Vec::new());
    }
    let type_map = remap_data_type_table(graph, description.data_types.as_slice(), symbol_map)?;
    import_external_schema_bindings(
        graph,
        description.schema_bindings.as_slice(),
        symbol_map,
        type_map.as_slice(),
    )
}

fn apply_schema_description_insert_mode(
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

fn remap_schema_description_requirements(
    requirements: Option<&CommandPhysicalRequirements>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<CommandPhysicalRequirements>> {
    match requirements {
        Some(req) => Ok(Some(remap_physical_requirements(req, symbol_map)?)),
        None => Ok(None),
    }
}

fn is_command_rewrite_action(action: &CommandResolutionAction) -> bool {
    matches!(
        action,
        CommandResolutionAction::RewriteCreateTableToPathInsert { .. }
            | CommandResolutionAction::RewriteInsertToCreateTable { .. }
    )
}

fn apply_resolved_command_schema_fields(
    command: &mut Command,
    description: &ExternalSchemaDescription,
    schema: Schema,
    bindings: Vec<SchemaBinding>,
    imported_dynamic: Vec<DynamicExpression>,
    imported_requirements: Option<CommandPhysicalRequirements>,
) {
    command.schema = Deferred::Ready(schema);
    if let Some(result) = description.result {
        command.result = Deferred::Ready(result);
    }
    command.schema_bindings = bindings;
    append_dynamic_expressions(&mut command.dynamic_expressions, imported_dynamic);
    command.defer_command_expressions = description.defer_command_expressions;
    command.effects = Deferred::Ready(description.effects);
    command.skipped =
        description.skipped || matches!(description.action, CommandResolutionAction::Skip);
    if let Some(exec_inputs) = &description.executable_inputs {
        command.executable_inputs = Deferred::Ready(exec_inputs.clone());
    }
    command.requires_driver_handle = description.requires_driver_handle;
    if let Some(req) = imported_requirements {
        command.physical_requirements = req;
    }
}

fn import_resolved_command_schema(
    graph: &mut PlanGraph,
    command_id: CommandId,
    description: &ExternalSchemaDescription,
    schema: Schema,
) -> PlanResult<()> {
    let symbol_map = remap_schema_description_symbols(graph, description)?;
    let bindings = import_schema_description_bindings(graph, description, symbol_map.as_slice())?;
    apply_command_resolution_action(
        graph,
        command_id,
        &description.action,
        symbol_map.as_slice(),
    )?;
    apply_schema_description_insert_mode(
        graph,
        command_id,
        description.insert_mode_override.as_deref(),
        symbol_map.as_slice(),
    )?;
    let imported_dynamic = import_external_dynamic_expressions(
        graph,
        description.dynamic_expressions.as_slice(),
        symbol_map.as_slice(),
    )?;
    let imported_requirements = remap_schema_description_requirements(
        description.physical_requirements.as_ref(),
        symbol_map.as_slice(),
    )?;
    let Some(command) = graph.command_mut(command_id) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    if is_command_rewrite_action(&description.action) {
        command.schema = Deferred::pending();
        return Ok(());
    }
    apply_resolved_command_schema_fields(
        command,
        description,
        schema,
        bindings,
        imported_dynamic,
        imported_requirements,
    );
    if let Some(slot_defaults) = &description.insert_defaults {
        apply_insert_default_fragments(graph, command_id, slot_defaults.as_slice())?;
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
            import_resolved_table_source(graph, entry, description)
        }
        ResolvedSourcePayload::View(view) => {
            import_resolved_view_source(graph, entry, view, view_replacements)
        }
        ResolvedSourcePayload::Schema(description) => {
            let schema = import_external_schema(graph, description)?;
            if let Some(relation_id) = entry.relation {
                import_resolved_schema_relation(graph, relation_id, description, schema)
            } else if let Some(command_id) = entry.command {
                import_resolved_command_schema(graph, command_id, description, schema)
            } else {
                Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                })
            }
        }
    }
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
        primary_key: description.primary_key.clone(),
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

fn rewrite_commands_for_views(
    graph: &mut PlanGraph,
    cmd_ids: &[CommandId],
    mapped_relations: &[Option<RelationId>],
) -> PlanResult<()> {
    let mut cmd_rewriter = RemapViewCommandExprRewriter { mapped_relations };
    let mut i = 0usize;
    while i < cmd_ids.len() {
        rewrite_command_expressions(graph, cmd_ids[i], &mut cmd_rewriter)?;
        i += 1;
    }
    Ok(())
}

fn scan_relation_site(graph: &PlanGraph, relation_id: RelationId) -> Option<SiteId> {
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

struct RemapViewCommandExprRewriter<'a> {
    mapped_relations: &'a [Option<RelationId>],
}

impl CommandExpressionRewriter for RemapViewCommandExprRewriter<'_> {
    fn rewrite_expression(
        &mut self,
        graph: &mut PlanGraph,
        _command_id: CommandId,
        expr: ExpressionId,
        _scope: &ExpressionScope,
        _context: ExpressionUseContext,
    ) -> PlanResult<ExpressionId> {
        remap_view_subquery_expr(graph, expr, self.mapped_relations)
    }
}

struct RemapViewSubqueryExprRewriter {
    mapped_relations: Vec<Option<RelationId>>,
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
        if let Some(subquery) = expression.kind.as_scalar_subquery() {
            let remapped = remap_view_relation_id(self.mapped_relations.as_slice(), subquery);
            return graph.add_expression(Expression::new(
                ExpressionKind::ScalarSubquery { subquery: remapped },
                origin,
            ));
        }
        if let Some((subquery, negated)) = expression.kind.as_exists() {
            let remapped = remap_view_relation_id(self.mapped_relations.as_slice(), subquery);
            return graph.add_expression(Expression::new(
                ExpressionKind::Exists {
                    subquery: remapped,
                    negated,
                },
                origin,
            ));
        }
        if let Some((expr_child, subquery, negated)) = expression.kind.as_in_subquery() {
            let remapped_expression = require_mapped_expression(mapped, expr_child, origin)?;
            let remapped = remap_view_relation_id(self.mapped_relations.as_slice(), subquery);
            return graph.add_expression(Expression::new(
                ExpressionKind::InSubquery {
                    expression: remapped_expression,
                    subquery: remapped,
                    negated,
                },
                origin,
            ));
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

fn remap_view_relation_id(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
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
        mapped_relations: mapped.to_vec(),
    };
    rewrite_expression(graph, expr_id, true, &mut rewriter)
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
    items: &[SelectItem],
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
                let remapped_expression = remap_view_subquery_expr(graph, *expression, mapped)?;
                out.push(SelectItem::Expression {
                    expression: remapped_expression,
                    alias: *alias,
                    metadata: metadata.clone(),
                });
            }
            other => out.push(other.clone()),
        }
    }
    Ok(out)
}

/// Remaps direct child `RelationId`s and subquery `RelationId`s inside expressions using `mapped`.
fn remap_relation_inputs_only(
    graph: &mut PlanGraph,
    id: RelationId,
    relation: Relation,
    mapped: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let origin = relation.origin;
    if is_leaf_relation_kind(&relation.kind) {
        return Ok(id);
    }
    let mut kind =
        remap_relation_kind(&relation.kind, GraphIdMaps::relations_only(mapped), origin)?;
    remap_view_subquery_expressions_in_relation(graph, &mut kind, mapped)?;
    graph.add_relation_detached(Relation {
        kind,
        schema: relation.schema,
        origin,
    })
}

fn remap_view_subquery_expressions_in_relation(
    graph: &mut PlanGraph,
    kind: &mut RelationKind,
    mapped: &[Option<RelationId>],
) -> PlanResult<()> {
    match kind {
        RelationKind::Project(node) => {
            node.items = remap_view_subquery_select_items(graph, node.items.as_slice(), mapped)?;
        }
        RelationKind::Filter(node) => {
            node.predicate = remap_view_subquery_expr(graph, node.predicate, mapped)?;
        }
        RelationKind::Join(node) => match &mut node.condition {
            Deferred::Pending(JoinCriteriaSyntax::On(expr)) => {
                *expr = remap_view_subquery_expr(graph, *expr, mapped)?;
            }
            Deferred::Ready(cond) => {
                if let Some(f) = cond.filter {
                    cond.filter = Some(remap_view_subquery_expr(graph, f, mapped)?);
                }
            }
            Deferred::Pending(_) => {}
        },
        RelationKind::Aggregate(node) => {
            node.grouping = remap_view_subquery_expr_list(graph, node.grouping.as_slice(), mapped)?;
            node.aggregates =
                remap_view_subquery_expr_list(graph, node.aggregates.as_slice(), mapped)?;
            if let Some(h) = node.having {
                node.having = Some(remap_view_subquery_expr(graph, h, mapped)?);
            }
        }
        _ => {}
    }
    Ok(())
}
