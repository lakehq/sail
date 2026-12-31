// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::prelude::SessionContext;
use datafusion_common::DataFusionError;
use sail_catalog::command;
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{DropTemporaryViewOptions, DropViewOptions};
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_catalog::utils::quote_name_if_needed;
use sail_common_datafusion::catalog::{
    LakehouseOperation, TableKind, TemporaryViewPlan, TemporaryViewSource,
    UnifiedViewCapturedSource,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::{
    ExternalSchemaDescription, ExternalViewDescription, ImportResolvedSources, ResolvedSourceEntry,
    ResolvedSourcePayload,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{
    AlterViewOperation, CatalogCommand, CommandEffects, Deferred, ExpressionId, ExpressionKind,
    Metadata, MetadataEntry, Origin, PlanGraph, PlanRoot, Project, Relation, RelationId,
    RelationKind, SelectItem, SiteId, SnapshotSelector, SourceOption, SourceSyntax, SubqueryAlias,
};
use sail_plan_core::rule::Rule;

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    CatalogLookupState, PendingTempViewCapture, PlanningOperation, StoredUnifiedView,
    parse_multipart_identifier,
};
use crate::services::command::catalog::catalog_builder;
use crate::services::command::write::lake_source_for_format;
use crate::services::command::{
    bool_result_schema, build_schema_description, name_parts, optional_name_parts,
    optional_symbol_string, symbol_string, symbol_strings,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    origins: &OriginMap,
    site: u32,
    scope_id: u32,
    cmd: &CatalogCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    match cmd {
        CatalogCommand::ListViews(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ListViews {
                    database: optional_name_parts(graph, c.database.as_ref())?,
                    pattern: optional_symbol_string(graph, c.pattern)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::CreateView(c) => {
            if relation_contains_with_relations(graph, c.input) {
                let view_name = name_parts(graph, &c.view)?.join(".");
                return Err(PlanServiceError::DataFusion(DataFusionError::Plan(
                    format!(
                        "Cannot create view {view_name} that references a temporary relation parameter"
                    ),
                )));
            }
            let schema = bool_result_schema();
            let mut desc =
                build_schema_description(&schema, None, CommandEffects::catalog_only(), true)?;
            desc.executable_inputs = Some(Vec::new());
            Ok(desc)
        }
        CatalogCommand::DropView(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::DropView {
                    view: name_parts(graph, &c.view)?,
                    options: DropViewOptions {
                        if_exists: c.if_exists,
                    },
                },
                CommandEffects::catalog_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::AlterView(c) => match &c.operation {
            AlterViewOperation::RenameView { name } => {
                let (schema, effects, builder) = catalog_builder(
                    context,
                    command::CatalogCommand::RenameView {
                        view: name_parts(graph, &c.view)?,
                        destination: name_parts(graph, name)?,
                        if_exists: c.if_exists,
                        case_sensitive: op.config.case_sensitive,
                    },
                    CommandEffects::catalog_only(),
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                build_schema_description(&schema, None, effects, req)
            }
            AlterViewOperation::Unknown => Err(PlanServiceError::Unsupported(
                "ALTER VIEW is not yet supported in unified planner".to_string(),
            )),
        },
        CatalogCommand::CreateTemporaryView(c) => {
            let manager = context.extension::<CatalogManager>()?;
            let source = match graph.relation(c.input).map(|r| &r.kind) {
                Some(RelationKind::Scan(scan)) => match &scan.source {
                    Deferred::Pending(SourceSyntax::DataSource {
                        format, options, ..
                    }) => format
                        .and_then(|s| graph.symbols().get(s).map(ToString::to_string))
                        .map(|fmt| TemporaryViewSource {
                            format: fmt,
                            options: options
                                .iter()
                                .filter_map(|opt| {
                                    Some((
                                        graph.symbols().get(opt.key)?.to_string(),
                                        graph.symbols().get(opt.value)?.to_string(),
                                    ))
                                })
                                .collect(),
                        }),
                    _ => None,
                },
                _ => None,
            };
            let mut captured_sources = Vec::new();
            let stored_view = prepare_temp_view_graph(
                op,
                manager.as_ref(),
                graph,
                origins,
                c.input,
                c.is_global,
                &mut captured_sources,
            )
            .await?;
            op.catalog_state.pin_pending_temp_view(
                SiteId(site),
                PendingTempViewCapture {
                    stored_view,
                    captured_sources,
                    source,
                },
            );
            let schema = bool_result_schema();
            let mut desc =
                build_schema_description(&schema, None, CommandEffects::session_only(), true)?;
            desc.executable_inputs = Some(Vec::new());
            Ok(desc)
        }
        CatalogCommand::DropTemporaryView(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::DropTemporaryView {
                    view: symbol_string(graph, c.view)?,
                    is_global: c.is_global,
                    options: DropTemporaryViewOptions {
                        if_exists: c.if_exists,
                    },
                },
                CommandEffects::session_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        _ => Err(PlanServiceError::InvalidInput(
            "unexpected catalog command in view service".to_string(),
        )),
    }
}

pub(crate) fn relation_contains_with_relations(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        if matches!(rel.kind, RelationKind::WithRelations(_)) {
            return true;
        }
        rel.kind.push_inputs(&mut stack);
        let mut exprs = Vec::new();
        rel.kind.push_root_expressions(&mut exprs);
        let mut visited_exprs = vec![false; graph.expressions().len()];
        while let Some(eid) = exprs.pop() {
            let eidx = eid.0 as usize;
            if eidx >= visited_exprs.len() || visited_exprs[eidx] {
                continue;
            }
            visited_exprs[eidx] = true;
            if let Some(expr) = graph.expression(eid) {
                expr.push_subquery_relations(&mut stack);
                expr.push_children(&mut exprs);
            }
        }
    }
    false
}

/// Extracts `input` from `source_graph` into a reusable portable `PlanGraph` with captured
/// host-owned resources, expanding references to existing temporary views via `PlanGraph`
/// fragment import and qualifying base catalog tables so subsequent `USE <db>` or view
/// replacements preserve Spark view semantics.
async fn prepare_temp_view_graph(
    op: &mut PlanningOperation,
    manager: &CatalogManager,
    source_graph: &PlanGraph,
    origins: &OriginMap,
    input: RelationId,
    is_global: bool,
    captured: &mut Vec<UnifiedViewCapturedSource>,
) -> PlanServiceResult<StoredUnifiedView> {
    // Fast path for the common single-view wrapper (`SELECT ... FROM prev_view` or direct table
    // view read): append the wrapper relation directly onto a clone of the inner view `PlanGraph`
    // in O(wrapper) time rather than re-importing the entire inner graph into a tiny outer graph.
    if let Some(fast) = try_prepare_wrapped_temp_view_graph(
        op,
        manager,
        source_graph,
        origins,
        input,
        is_global,
        captured,
    )
    .await?
    {
        return Ok(fast);
    }

    let context = &op.context;
    let config = &op.config;
    let mut graph = source_graph
        .extract_relation_subgraph(input)
        .map_err(PlanBackendError::from)?;
    let mut view_catalog = CatalogLookupState::new();
    let initial_resources = op.catalog_state.export_captured_resources_for_graph(&graph);
    view_catalog.import_captured_resources_into_graph(0, &initial_resources, &mut graph)?;

    let mut sampled_inputs = HashSet::new();
    for relation in graph.relations() {
        if let RelationKind::Sample(sample) = &relation.kind {
            sampled_inputs.insert(sample.input);
        }
    }

    let mut view_entries: Vec<ResolvedSourceEntry> = Vec::new();
    let relation_count = graph.relations().len();
    for idx in 0..relation_count {
        let relation_id = RelationId(idx as u32);
        let scan_snapshot = match graph.relation(relation_id).map(|r| &r.kind) {
            Some(RelationKind::Scan(scan)) => match &scan.source {
                Deferred::Pending(syntax) => {
                    Some((scan.site, scan.snapshot.clone(), syntax.clone()))
                }
                Deferred::Ready(_) => None,
            },
            _ => None,
        };
        let Some((site, snapshot, syntax)) = scan_snapshot else {
            continue;
        };

        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                let parts: Vec<String> = name
                    .iter()
                    .filter_map(|&s| graph.symbols().get(s).map(ToString::to_string))
                    .collect();
                let opt_pairs: Vec<(String, String)> = options
                    .iter()
                    .filter_map(|opt| {
                        Some((
                            graph.symbols().get(opt.key)?.to_string(),
                            graph.symbols().get(opt.value)?.to_string(),
                        ))
                    })
                    .collect();
                let is_latest = matches!(snapshot, Deferred::Pending(SnapshotSelector::Latest));
                let is_sampled = sampled_inputs.contains(&relation_id);

                if is_latest
                    && !is_sampled
                    && opt_pairs.is_empty()
                    && let Some(status) = {
                        if let Some((cached, _)) = op.catalog_state.get_cached(&parts, false) {
                            if matches!(
                                cached.kind,
                                TableKind::TemporaryView { .. }
                                    | TableKind::GlobalTemporaryView { .. }
                            ) {
                                Some(cached.clone())
                            } else {
                                None
                            }
                        } else if let Ok(Some(view)) = manager.find_temporary_view(&parts).await {
                            op.catalog_state.insert_cached(
                                parts.clone(),
                                (view.clone(), None),
                                false,
                            );
                            Some(view)
                        } else {
                            None
                        }
                    }
                {
                    let stored = match status.kind {
                        TableKind::TemporaryView {
                            plan:
                                TemporaryViewPlan::Unified {
                                    definition,
                                    captured_sources,
                                    ..
                                },
                            ..
                        }
                        | TableKind::GlobalTemporaryView {
                            plan:
                                TemporaryViewPlan::Unified {
                                    definition,
                                    captured_sources,
                                    ..
                                },
                            ..
                        } => definition
                            .downcast_ref::<StoredUnifiedView>()
                            .cloned()
                            .map(|v| (v, captured_sources)),
                        _ => None,
                    };
                    if let Some((inner_view, inner_sources)) = stored {
                        for mut src in inner_sources {
                            if is_global
                                && src.session_catalog.is_none()
                                && let Some(cat_name) =
                                    src.table_name.as_ref().and_then(|n| n.first())
                                && let Ok(Some(provider)) =
                                    manager.session_local_catalog_provider(cat_name)
                            {
                                src.session_catalog =
                                    Some(Arc::new(provider) as Arc<dyn Any + Send + Sync>);
                            }
                            captured.push(src);
                        }
                        let mut inner_graph = (*inner_view.graph).clone();
                        view_catalog.import_captured_resources_into_graph(
                            0,
                            &inner_view.resources,
                            &mut inner_graph,
                        )?;
                        if let PlanRoot::Relation(inner_root) = inner_graph.root()
                            && let Some(RelationKind::SubqueryAlias(sub)) =
                                inner_graph.relation(inner_root).map(|r| &r.kind)
                        {
                            let unwrapped = sub.input;
                            inner_graph
                                .set_relation_root(unwrapped)
                                .map_err(PlanBackendError::from)?;
                        }
                        let leaf = parts.last().map(String::as_str).unwrap_or("view");
                        let leaf_sym = inner_graph
                            .intern_symbol(leaf)
                            .map_err(PlanBackendError::from)?;
                        view_entries.push(ResolvedSourceEntry {
                            relation: Some(relation_id),
                            command: None,
                            site,
                            payload: ResolvedSourcePayload::View(ExternalViewDescription {
                                fragment: Box::new(inner_graph),
                                alias: Some(leaf_sym),
                                column_names: Vec::new(),
                                view_identity: None,
                            }),
                        });
                        continue;
                    }
                }

                let is_pinned = !is_latest || has_time_travel_option_pairs(&opt_pairs);
                if let [fmt_part, path_part] = parts.as_slice()
                    && let Ok(registry) = context.extension::<DataSourceRegistry>()
                    && registry
                        .get_lake_source(&fmt_part.to_ascii_lowercase())
                        .is_ok()
                {
                    if !is_pinned
                        && !has_cdf_option_pairs(&opt_pairs)
                        && let Some(src) = capture_live_lake_path_source(
                            context,
                            config,
                            fmt_part,
                            std::slice::from_ref(path_part),
                            &opt_pairs,
                        )
                        .await
                    {
                        captured.push(src);
                    }
                } else {
                    let fqn_opt = op
                        .eval_context
                        .qualify_object_name(&parts)
                        .or_else(|| manager.resolve_fully_qualified_object_name(&parts).ok());
                    let lookup_parts = fqn_opt.as_deref().unwrap_or(parts.as_slice());
                    let table_status = match manager.get_table_or_view(lookup_parts).await {
                        Ok(status) => Some(status),
                        Err(
                            CatalogError::NotFound(_, _)
                            | CatalogError::NotSupported(_)
                            | CatalogError::InvalidNamespace(_)
                            | CatalogError::InvalidArgument(_),
                        ) => None,
                        Err(err) => return Err(err.into()),
                    };
                    if let Some(status) = table_status
                        && let Some(fqn) = fqn_opt
                    {
                        let lake_selects_version = match &status.kind {
                            TableKind::Table { format, .. } => {
                                lake_source_for_format(context, &format.to_ascii_lowercase())
                                    .is_some_and(|src| src.selects_table_version(&opt_pairs))
                            }
                            _ => false,
                        };
                        let effective_pinned = !is_latest || lake_selects_version;
                        let pinned_local_target = if effective_pinned
                            && let TableKind::Table {
                                format,
                                location: Some(loc),
                                properties,
                                ..
                            } = &status.kind
                            && lake_source_for_format(context, &format.to_ascii_lowercase())
                                .is_some()
                            && !properties.iter().any(|(k, v)| {
                                (k.eq_ignore_ascii_case("delta.feature.catalogManaged")
                                    || k.eq_ignore_ascii_case("delta.feature.catalogOwned")
                                    || k.eq_ignore_ascii_case("delta.feature.catalogOwned-preview"))
                                    && v.trim().eq_ignore_ascii_case("supported")
                            })
                            && !manager
                                .catalog_vended_credentials_enabled(
                                    fqn.first().map(String::as_str).unwrap_or(""),
                                )
                                .unwrap_or(false)
                        {
                            Some((format.to_ascii_lowercase(), loc.clone()))
                        } else {
                            None
                        };
                        if let Some((fmt, loc)) = pinned_local_target {
                            let fmt_sym =
                                graph.intern_symbol(&fmt).map_err(PlanBackendError::from)?;
                            let loc_sym =
                                graph.intern_symbol(&loc).map_err(PlanBackendError::from)?;
                            if let Some(relation) = graph.relation_mut(relation_id)
                                && let RelationKind::Scan(ref mut scan) = relation.kind
                            {
                                scan.source = Deferred::Pending(SourceSyntax::DataSource {
                                    format: Some(fmt_sym),
                                    schema: None,
                                    paths: vec![loc_sym],
                                    options,
                                    predicates: Vec::new(),
                                    is_streaming: false,
                                });
                            }
                        } else {
                            if parts.len() <= 2 {
                                let fqn_syms = fqn
                                    .iter()
                                    .map(|p| graph.intern_symbol(p))
                                    .collect::<Result<Vec<_>, _>>()
                                    .map_err(PlanBackendError::from)?;
                                if let Some(relation) = graph.relation_mut(relation_id)
                                    && let RelationKind::Scan(ref mut scan) = relation.kind
                                    && let Deferred::Pending(SourceSyntax::NamedTable {
                                        ref mut name,
                                        ..
                                    }) = scan.source
                                {
                                    *name = fqn_syms;
                                }
                            }
                            if !effective_pinned
                                && !has_cdf_option_pairs(&opt_pairs)
                                && let Some(src) = capture_live_catalog_table_source(
                                    context, config, manager, &fqn, None, &opt_pairs, is_global,
                                )
                                .await?
                            {
                                captured.push(src);
                            }
                        }
                    }
                }
            }
            SourceSyntax::DataSource {
                format: fmt_sym,
                paths: path_syms,
                options,
                ..
            } => {
                let format = fmt_sym
                    .and_then(|s| graph.symbols().get(s).map(ToString::to_string))
                    .unwrap_or_else(|| config.default_table_file_format.clone())
                    .to_ascii_lowercase();
                let opt_pairs: Vec<(String, String)> = options
                    .iter()
                    .filter_map(|opt| {
                        Some((
                            graph.symbols().get(opt.key)?.to_string(),
                            graph.symbols().get(opt.value)?.to_string(),
                        ))
                    })
                    .collect();
                let is_pinned = has_time_travel_option_pairs(&opt_pairs);
                let mut paths: Vec<String> = path_syms
                    .iter()
                    .filter_map(|&s| graph.symbols().get(s).map(ToString::to_string))
                    .collect();
                if paths.is_empty()
                    && let Some((_, p)) = opt_pairs
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                {
                    paths.push(p.clone());
                }
                if lake_source_for_format(&op.context, &format)
                    .is_some_and(|source| source.resolves_single_path_as_table())
                    && let [path] = paths.as_slice()
                    && !path.contains(['/', '\\'])
                    && !is_url_like(path)
                    && let Ok(name_parts) = parse_multipart_identifier(path)
                {
                    let fqn_opt = op
                        .eval_context
                        .qualify_object_name(&name_parts)
                        .or_else(|| {
                            manager
                                .resolve_fully_qualified_object_name(&name_parts)
                                .ok()
                        });
                    let lookup_parts = fqn_opt.as_deref().unwrap_or(name_parts.as_slice());
                    let table_exists = match manager.get_table_or_view(lookup_parts).await {
                        Ok(_) => true,
                        Err(
                            CatalogError::NotFound(_, _)
                            | CatalogError::NotSupported(_)
                            | CatalogError::InvalidNamespace(_)
                            | CatalogError::InvalidArgument(_),
                        ) => false,
                        Err(err) => return Err(err.into()),
                    };
                    if table_exists && let Some(fqn) = fqn_opt {
                        let mut remaining_opts = opt_pairs.clone();
                        if name_parts.len() <= 2 {
                            let qualified = fqn
                                .iter()
                                .map(|part| quote_name_if_needed(part))
                                .collect::<Vec<_>>()
                                .join(".");
                            remaining_opts.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
                            let qualified_sym = graph
                                .intern_symbol(&qualified)
                                .map_err(PlanBackendError::from)?;
                            let source_options: Vec<SourceOption> = remaining_opts
                                .iter()
                                .map(|(k, v)| {
                                    Ok(SourceOption {
                                        key: graph.intern_symbol(k)?,
                                        value: graph.intern_symbol(v)?,
                                    })
                                })
                                .collect::<Result<Vec<_>, PlanError>>()
                                .map_err(PlanBackendError::from)?;
                            if let Some(relation) = graph.relation_mut(relation_id)
                                && let RelationKind::Scan(ref mut scan) = relation.kind
                                && let Deferred::Pending(SourceSyntax::DataSource {
                                    ref mut paths,
                                    ref mut options,
                                    ..
                                }) = scan.source
                            {
                                *paths = vec![qualified_sym];
                                *options = source_options;
                            }
                        }
                        if !is_pinned
                            && !has_cdf_option_pairs(&remaining_opts)
                            && let Some(src) = capture_live_catalog_table_source(
                                context,
                                config,
                                manager,
                                &fqn,
                                Some(format.clone()),
                                &remaining_opts,
                                is_global,
                            )
                            .await?
                        {
                            captured.push(src);
                        }
                    }
                } else if !is_pinned && !has_cdf_option_pairs(&opt_pairs) && !paths.is_empty() {
                    let non_path_opts: Vec<(String, String)> = opt_pairs
                        .iter()
                        .filter(|(k, _)| !k.eq_ignore_ascii_case("path"))
                        .cloned()
                        .collect();
                    if let Some(src) = capture_live_lake_path_source(
                        context,
                        config,
                        &format,
                        &paths,
                        &non_path_opts,
                    )
                    .await
                    {
                        captured.push(src);
                    }
                }
            }
            _ => {}
        }
    }

    let graph = if !view_entries.is_empty() {
        let imported = ImportResolvedSources {
            resolved: view_entries,
        }
        .apply(graph)
        .map_err(PlanBackendError::from)?;
        imported.compact().map_err(PlanBackendError::from)?
    } else {
        graph
    };
    let resources = view_catalog.export_captured_resources_for_graph(&graph);
    Ok(StoredUnifiedView {
        graph: Arc::new(graph),
        resources,
        origins: origins.clone(),
    })
}

async fn try_prepare_wrapped_temp_view_graph(
    op: &PlanningOperation,
    manager: &CatalogManager,
    source_graph: &PlanGraph,
    origins: &OriginMap,
    input: RelationId,
    is_global: bool,
    captured: &mut Vec<UnifiedViewCapturedSource>,
) -> PlanServiceResult<Option<StoredUnifiedView>> {
    let (scan_rel_id, project_items) = match source_graph.relation(input).map(|r| &r.kind) {
        Some(RelationKind::Scan(_)) => (input, None),
        Some(RelationKind::Project(project)) => {
            let all_simple = project.items.iter().all(|item| match item {
                SelectItem::Expression { expression, .. } => {
                    !has_simple_graph_expression_subquery(source_graph, *expression)
                }
                _ => false,
            });
            if !all_simple {
                return Ok(None);
            }
            if !matches!(
                source_graph.relation(project.input).map(|r| &r.kind),
                Some(RelationKind::Scan(_))
            ) {
                return Ok(None);
            }
            (project.input, Some(project.items.clone()))
        }
        _ => return Ok(None),
    };
    let Some(RelationKind::Scan(scan)) = source_graph.relation(scan_rel_id).map(|r| &r.kind) else {
        return Ok(None);
    };
    if !matches!(scan.snapshot, Deferred::Pending(SnapshotSelector::Latest)) {
        return Ok(None);
    }
    let Deferred::Pending(SourceSyntax::NamedTable { name, options }) = &scan.source else {
        return Ok(None);
    };
    if !options.is_empty() {
        return Ok(None);
    }
    let parts = symbol_strings(source_graph, name)?;
    let Ok(Some(status)) = manager.find_temporary_view(&parts).await else {
        return Ok(None);
    };
    let stored = match status.kind {
        TableKind::TemporaryView {
            plan:
                TemporaryViewPlan::Unified {
                    definition,
                    captured_sources,
                    ..
                },
            ..
        }
        | TableKind::GlobalTemporaryView {
            plan:
                TemporaryViewPlan::Unified {
                    definition,
                    captured_sources,
                    ..
                },
            ..
        } => definition
            .downcast_ref::<StoredUnifiedView>()
            .cloned()
            .map(|v| (v, captured_sources)),
        _ => None,
    };
    let Some((inner_view, inner_sources)) = stored else {
        return Ok(None);
    };
    for mut src in inner_sources {
        if is_global
            && src.session_catalog.is_none()
            && let Some(cat_name) = src.table_name.as_ref().and_then(|n| n.first())
            && let Ok(Some(provider)) = manager.session_local_catalog_provider(cat_name)
        {
            src.session_catalog = Some(Arc::new(provider) as Arc<dyn Any + Send + Sync>);
        }
        captured.push(src);
    }

    let mut view_catalog = CatalogLookupState::new();
    let mut final_graph = (*inner_view.graph).clone();
    view_catalog.import_captured_resources_into_graph(
        0,
        &inner_view.resources,
        &mut final_graph,
    )?;
    let PlanRoot::Relation(mut inner_root) = final_graph.root() else {
        return Ok(None);
    };
    if let Some(RelationKind::SubqueryAlias(sub)) =
        final_graph.relation(inner_root).map(|r| &r.kind)
    {
        inner_root = sub.input;
    }
    let leaf = parts.last().map(String::as_str).unwrap_or("view");
    let leaf_sym = final_graph
        .intern_symbol(leaf)
        .map_err(PlanBackendError::from)?;
    let aliased_root = final_graph
        .add_relation_detached(Relation::new(
            RelationKind::SubqueryAlias(SubqueryAlias {
                input: inner_root,
                alias: leaf_sym,
                qualifier: Vec::new(),
                columns: Vec::new(),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;

    if let Some(items) = project_items {
        let mut expr_roots = Vec::with_capacity(items.len());
        let mut item_meta = Vec::with_capacity(items.len());
        for item in &items {
            let SelectItem::Expression {
                expression,
                alias,
                metadata,
            } = item
            else {
                return Ok(None);
            };
            expr_roots.push(*expression);
            let alias_str = alias.map(|s| symbol_string(source_graph, s)).transpose()?;
            let meta_pairs: Option<Vec<(String, String)>> = match metadata {
                Some(m) => {
                    let mut pairs = Vec::with_capacity(m.entries.len());
                    for entry in &m.entries {
                        pairs.push((
                            symbol_string(source_graph, entry.key)?,
                            symbol_string(source_graph, entry.value)?,
                        ));
                    }
                    Some(pairs)
                }
                None => None,
            };
            item_meta.push((alias_str, meta_pairs));
        }
        let frag = source_graph
            .extract_expression_fragment(&expr_roots, None, Vec::new())
            .map_err(PlanBackendError::from)?;
        let frag_resources = op
            .catalog_state
            .export_captured_resources_for_graph(source_graph);
        let imported = final_graph
            .import_expression_fragment(&frag, &[], None)
            .map_err(PlanBackendError::from)?;
        if !frag_resources.is_empty() {
            view_catalog.import_captured_resources_into_graph(
                0,
                &frag_resources,
                &mut final_graph,
            )?;
        }
        let mut projected_items = Vec::with_capacity(imported.len());
        for (expression, (alias_str, meta_pairs)) in imported.into_iter().zip(item_meta) {
            let alias = alias_str
                .map(|s| final_graph.intern_symbol(&s))
                .transpose()
                .map_err(PlanBackendError::from)?;
            let metadata = match meta_pairs {
                Some(pairs) => {
                    let mut entries = Vec::with_capacity(pairs.len());
                    for (k, v) in pairs {
                        entries.push(MetadataEntry {
                            key: final_graph
                                .intern_symbol(&k)
                                .map_err(PlanBackendError::from)?,
                            value: final_graph
                                .intern_symbol(&v)
                                .map_err(PlanBackendError::from)?,
                        });
                    }
                    Some(Metadata { entries })
                }
                None => None,
            };
            projected_items.push(SelectItem::Expression {
                expression,
                alias,
                metadata,
            });
        }
        let proj_id = final_graph
            .add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: aliased_root,
                    items: projected_items,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        final_graph
            .set_relation_root(proj_id)
            .map_err(PlanBackendError::from)?;
    } else {
        final_graph
            .set_relation_root(aliased_root)
            .map_err(PlanBackendError::from)?;
    }

    let resources = view_catalog.export_captured_resources_for_graph(&final_graph);
    Ok(Some(StoredUnifiedView {
        graph: Arc::new(final_graph),
        resources,
        origins: origins.clone(),
    }))
}

async fn capture_live_catalog_table_source(
    context: &SessionContext,
    config: &ServicePlanConfig,
    manager: &CatalogManager,
    fqn: &[String],
    format_required: Option<String>,
    options: &[(String, String)],
    is_global: bool,
) -> PlanServiceResult<Option<UnifiedViewCapturedSource>> {
    let request = ResolveLakehouseTableRequest {
        catalog_table: fqn.to_vec(),
        operation: LakehouseOperation::Read,
        requested_format: None,
        options: Vec::new(),
    };
    let (status, resolved) = match manager
        .get_catalog_lakehouse_table_or_view(fqn, request)
        .await
    {
        Ok(res) => res,
        Err(
            CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::UnsupportedCapability(_)
            | CatalogError::InvalidNamespace(_)
            | CatalogError::InvalidArgument(_),
        ) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let TableKind::Table {
        columns,
        location,
        format,
        partition_by,
        sort_by,
        bucket_by,
        properties,
        ..
    } = status.kind
    else {
        return Ok(None);
    };
    let format = format.to_ascii_lowercase();
    let Ok(registry) = context.extension::<DataSourceRegistry>() else {
        return Ok(None);
    };
    let Ok(data_source) = registry.get_data_source(&format) else {
        return Ok(None);
    };
    let catalog_schema = Schema::new(
        columns
            .iter()
            .map(|column| column.field())
            .collect::<Vec<_>>(),
    );
    let lakehouse_table = if let Some(resolved) = resolved {
        let catalog_table = resolved.execution.catalog_table.clone();
        Some(
            begin_table_access_and_install_credentials(
                context,
                &catalog_table,
                None,
                resolved.execution,
                TableAccessPurpose::DataRead,
                resolved.initial_credentials,
            )
            .await?,
        )
    } else {
        None
    };
    let source_info = SourceInfo {
        paths: location.into_iter().collect(),
        lakehouse_table,
        schema: Some(catalog_schema.clone()),
        constraints: Default::default(),
        partition_by: partition_by.into_iter().map(|p| p.column).collect(),
        bucket_by: bucket_by.map(Into::into),
        sort_order: sort_by.into_iter().map(Into::into).collect(),
        options: vec![
            OptionLayer::TablePropertyList { items: properties },
            OptionLayer::OptionList {
                items: options.to_vec(),
            },
        ],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let schema = match data_source
        .create_source(&context.state(), source_info)
        .await
    {
        Ok(provider) => provider.schema(),
        Err(_) => Arc::new(catalog_schema),
    };
    let session_catalog = if is_global
        && let Some(catalog_name) = fqn.first()
        && let Ok(Some(provider)) = manager.session_local_catalog_provider(catalog_name)
    {
        Some(Arc::new(provider) as Arc<dyn Any + Send + Sync>)
    } else {
        None
    };
    Ok(Some(UnifiedViewCapturedSource {
        table_name: Some(fqn.to_vec()),
        format_required,
        paths: Vec::new(),
        options: options.to_vec(),
        schema,
        read_case_sensitive: config.case_sensitive,
        session_catalog,
    }))
}

async fn capture_live_lake_path_source(
    context: &SessionContext,
    config: &ServicePlanConfig,
    format: &str,
    paths: &[String],
    options: &[(String, String)],
) -> Option<UnifiedViewCapturedSource> {
    let registry = context.extension::<DataSourceRegistry>().ok()?;
    let format_lower = format.to_ascii_lowercase();
    if registry.get_lake_source(&format_lower).is_err() {
        return None;
    }
    let data_source = registry.get_data_source(&format_lower).ok()?;
    let source_info = SourceInfo {
        paths: paths.to_vec(),
        lakehouse_table: None,
        schema: None,
        constraints: Default::default(),
        partition_by: Vec::new(),
        bucket_by: None,
        sort_order: Vec::new(),
        options: vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let provider = data_source
        .create_source(&context.state(), source_info)
        .await
        .ok()?;
    Some(UnifiedViewCapturedSource {
        table_name: None,
        format_required: Some(format_lower),
        paths: paths.to_vec(),
        options: options.to_vec(),
        schema: provider.schema(),
        read_case_sensitive: config.case_sensitive,
        session_catalog: None,
    })
}

fn has_time_travel_option_pairs(options: &[(String, String)]) -> bool {
    options.iter().any(|(k, v)| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "versionasof" | "version_as_of" | "timestampasof" | "timestamp_as_of"
        ) && !v.trim().is_empty()
    })
}

fn has_cdf_option_pairs(options: &[(String, String)]) -> bool {
    options.iter().any(|(k, v)| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "readchangefeed" | "read_change_feed"
        ) && matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1")
    })
}

fn is_url_like(path: &str) -> bool {
    path.split_once("://").is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    })
}

fn has_simple_graph_expression_subquery(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}
