// SPDX-License-Identifier: Apache-2.0

pub(crate) mod normalize;
pub(crate) mod path;
pub(crate) mod publish;
pub(crate) mod sink;
pub(crate) mod table;

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
pub(crate) use normalize::find_option_ci;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus, TableKind};
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{LakeWriteRequirementsRequest, WriteOutputKind};
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, ExternalCommandAnalysis, ExternalInsertMode, ExternalSchemaBinding,
    ExternalSchemaDescription, InsertTargetClassificationError, InsertTargetDisposition,
    InsertTargetFacts, classify_insert_target, has_default_column_value,
    has_replace_matching_command_options,
};
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_from_arrow};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    ColumnMapping, CommandEffects, CommandId, CommandResultContract, Deferred, Insert, InsertMode,
    PlanGraph, RelationId, RelationKind, SiteId, SourceSyntax, WriteExistencePolicy, WriteSaveMode,
    WriteTarget,
};
use sail_plan_engine::runtime::CommandPrepareResponse;
pub(crate) use sink::{
    DeferredWriteBuilder, PlannedInsertMode, PreparedPathWrite, PreparedTableDataWrite,
    PreparedTablePublication, PreparedWritePlan, TableDataSemantics,
    build_streaming_writer_metadata_only, filter_create_table_properties,
    parse_cluster_by_identifiers, validate_write_options_before_create,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::convert_table_file_format;
use crate::services::command::write::constraint::{
    build_analyzed_dynamic_table_exprs_with_input, build_check_constraint_dynamic_expressions,
    collect_column_status_default_expressions, collect_table_dynamic_expressions_with_options,
};
use crate::services::command::write::input::{
    align_delta_save_as_table_input, align_input_to_table_columns, compute_insert_default_fragments,
};
use crate::services::command::write::insert::normalize::{
    build_analyzed_replace_on, build_analyzed_replace_where, disambiguate_replace_on_condition,
    has_replace_matching_options, normalize_insert_options, resolve_dataframe_sink_mode,
};
use crate::services::command::write::insert::sink::save_mode_to_sink_mode;
use crate::services::command::write::partition::{
    ResolvedInsertPartitions, convert_partition_transform, evaluate_analyzed_insert_partitions,
    resolve_insert_partition_clause, validate_insert_partition_literals,
};
use crate::services::command::write::target::{
    WritableTargetLookup, find_writable_table_or_lake_relation, infer_lake_path_metadata,
    infer_lake_path_metadata_with_ctx, merge_refreshed_target_columns,
    resolve_write_lakehouse_table,
};
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, has_expression_subquery, is_lakehouse_format, lake_source_for_format,
    lake_write_capabilities,
};
use crate::services::command::{
    build_schema_description_with_contract, command_options, name_parts, noop_prepare_response,
    optional_symbol_string, symbol_strings,
};
use crate::services::replace_matching::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};

fn write_save_mode_to_save_mode(mode: WriteSaveMode) -> SaveMode {
    match mode {
        WriteSaveMode::Append => SaveMode::Append,
        WriteSaveMode::Overwrite => SaveMode::Overwrite,
        WriteSaveMode::ErrorIfExists => SaveMode::ErrorIfExists,
        WriteSaveMode::IgnoreIfExists => SaveMode::IgnoreIfExists,
    }
}

struct ResolvedInsertTargetMeta {
    format: String,
    columns: Vec<TableColumnStatus>,
    schema: Option<Arc<arrow_schema::Schema>>,
    partition_by: Vec<CatalogPartitionField>,
    partition_columns: Vec<String>,
    live_properties: Vec<(String, String)>,
    has_existing_target: bool,
    is_temp_view: bool,
    unwritable_reason: Option<String>,
    not_found_error: Option<String>,
}

async fn resolve_insert_target_meta(
    op: &PlanningOperation,
    format_hint: Option<&str>,
    table_parts: &[String],
    allow_format_path: bool,
    sql_insert: bool,
) -> PlanServiceResult<ResolvedInsertTargetMeta> {
    let context = &op.context;
    let config = &op.config;
    let state = context.state();

    if allow_format_path && let [format_part, path_part] = table_parts {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            if let Some((cols, parts, props)) =
                infer_lake_path_metadata(context, &state, config, &format, path_part).await
            {
                let schema = (!cols.is_empty()).then(|| {
                    Arc::new(arrow_schema::Schema::new(
                        cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                    ))
                });
                let partition_columns = parts.iter().map(|p| p.column.clone()).collect();
                return Ok(ResolvedInsertTargetMeta {
                    format,
                    columns: cols,
                    schema,
                    partition_by: parts,
                    partition_columns,
                    live_properties: props,
                    has_existing_target: true,
                    is_temp_view: false,
                    unwritable_reason: None,
                    not_found_error: None,
                });
            }
            return Ok(ResolvedInsertTargetMeta {
                format,
                columns: Vec::new(),
                schema: None,
                partition_by: Vec::new(),
                partition_columns: Vec::new(),
                live_properties: Vec::new(),
                has_existing_target: false,
                is_temp_view: false,
                unwritable_reason: None,
                not_found_error: None,
            });
        }
    }

    let mut unwritable_reason = None;
    let mut not_found_error = None;
    if let Ok(manager) = context.extension::<CatalogManager>() {
        match find_writable_table_or_lake_relation(
            context,
            manager.as_ref(),
            table_parts,
            sql_insert,
        )
        .await?
        {
            WritableTargetLookup::Found {
                status,
                effective_parts,
                ..
            } => match status.kind {
                TableKind::Table {
                    columns,
                    location: Some(loc),
                    format,
                    partition_by,
                    properties,
                    ..
                } => {
                    let fmt = format.to_ascii_lowercase();
                    let lakehouse_table =
                        resolve_write_lakehouse_table(context, manager.as_ref(), &effective_parts)
                            .await?;
                    let (cols, parts, live_props) =
                        if let Some((refreshed_cols, refreshed_parts, refreshed_props)) =
                            infer_lake_path_metadata_with_ctx(
                                context,
                                &state,
                                config,
                                &fmt,
                                &loc,
                                lakehouse_table,
                                &properties,
                            )
                            .await
                        {
                            let mut merged_props = properties.clone();
                            merged_props.extend(refreshed_props);
                            let cols = if refreshed_cols.is_empty() {
                                columns
                            } else {
                                merge_refreshed_target_columns(
                                    refreshed_cols,
                                    &columns,
                                    config.case_sensitive,
                                )
                            };
                            let parts = if refreshed_parts.is_empty() {
                                partition_by
                            } else {
                                refreshed_parts
                            };
                            (cols, parts, merged_props)
                        } else {
                            (columns, partition_by, properties)
                        };
                    let schema = (!cols.is_empty()).then(|| {
                        Arc::new(arrow_schema::Schema::new(
                            cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                        ))
                    });
                    let partition_columns = parts.iter().map(|p| p.column.clone()).collect();
                    return Ok(ResolvedInsertTargetMeta {
                        format: fmt,
                        columns: cols,
                        schema,
                        partition_by: parts,
                        partition_columns,
                        live_properties: live_props,
                        has_existing_target: true,
                        is_temp_view: false,
                        unwritable_reason: None,
                        not_found_error: None,
                    });
                }
                TableKind::TemporaryView {
                    columns, source, ..
                }
                | TableKind::GlobalTemporaryView {
                    columns, source, ..
                } => {
                    if let Some(src) = source {
                        let has_path = src
                            .options
                            .iter()
                            .any(|(k, _)| k.eq_ignore_ascii_case("path"));
                        if !has_path {
                            unwritable_reason =
                                Some("temporary view source has no path option".to_string());
                        } else {
                            let fmt = src.format.to_ascii_lowercase();
                            let schema = (!columns.is_empty()).then(|| {
                                Arc::new(arrow_schema::Schema::new(
                                    columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
                                ))
                            });
                            return Ok(ResolvedInsertTargetMeta {
                                format: fmt,
                                columns,
                                schema,
                                partition_by: Vec::new(),
                                partition_columns: Vec::new(),
                                live_properties: Vec::new(),
                                has_existing_target: true,
                                is_temp_view: true,
                                unwritable_reason: None,
                                not_found_error: None,
                            });
                        }
                    } else {
                        unwritable_reason =
                            Some("target table does not have a writable location".to_string());
                    }
                    return Ok(ResolvedInsertTargetMeta {
                        format: format_hint.map(str::to_ascii_lowercase).unwrap_or_else(|| {
                            config.default_table_file_format.to_ascii_lowercase()
                        }),
                        columns: Vec::new(),
                        schema: None,
                        partition_by: Vec::new(),
                        partition_columns: Vec::new(),
                        live_properties: Vec::new(),
                        has_existing_target: false,
                        is_temp_view: true,
                        unwritable_reason,
                        not_found_error: None,
                    });
                }
                _ => {
                    unwritable_reason =
                        Some("target table does not have a writable location".to_string());
                }
            },
            WritableTargetLookup::NotFound(error) => {
                not_found_error = Some(error.to_string());
            }
        }
    }

    Ok(ResolvedInsertTargetMeta {
        format: format_hint
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| config.default_table_file_format.to_ascii_lowercase()),
        columns: Vec::new(),
        schema: None,
        partition_by: Vec::new(),
        partition_columns: Vec::new(),
        live_properties: Vec::new(),
        has_existing_target: false,
        is_temp_view: false,
        unwritable_reason,
        not_found_error,
    })
}

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    _command_id: CommandId,
    site: u32,
    _scope_id: u32,
    cmd: &Insert,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let schema = Arc::new(arrow_schema::Schema::empty());
    let source_alias = extract_source_qualifier_in_graph(graph, cmd.input.relation);
    op.catalog_state
        .insert_command_source_alias(SiteId(site), source_alias);

    validate_insert_partition_literals(graph, &cmd.partition.items)?;

    match &cmd.target {
        WriteTarget::Path(path) if path.is_directory_insert => {
            if path.location.is_none() {
                return Err(PlanServiceError::InvalidInput(
                    "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                ));
            }
            build_schema_description_with_contract(
                &schema,
                Some(CommandResultContract::empty()),
                None,
                CommandEffects::data_only(),
                true,
            )
        }
        WriteTarget::Path(_) | WriteTarget::Sink(_) => {
            resolve_path_or_sink_insert(op, graph, site, cmd, &schema).await
        }
        WriteTarget::Table(name) => {
            let table_parts = name_parts(graph, name)?;
            resolve_table_insert(op, graph, site, cmd, &table_parts, &schema).await
        }
    }
}

async fn resolve_path_or_sink_insert(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Insert,
    output_schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let options = command_options(graph, &cmd.input.options.options)?;
    let clustering_columns = symbol_strings(graph, &cmd.input.options.clustering_columns)?;
    let _ = parse_cluster_by_identifiers(&clustering_columns)?;
    let (path, provider_sym, is_sink) = match &cmd.target {
        WriteTarget::Path(p) => (
            optional_symbol_string(graph, p.location)?.unwrap_or_default(),
            p.provider.or(cmd.input.options.provider),
            false,
        ),
        WriteTarget::Sink(s) => {
            let opt_path = find_option_ci(&options, &["path", "location"])
                .map(str::to_string)
                .unwrap_or_default();
            (opt_path, s.provider.or(cmd.input.options.provider), true)
        }
        WriteTarget::Table(_) => unreachable!(),
    };
    let format = optional_symbol_string(graph, provider_sym)?
        .unwrap_or_else(|| op.config.default_table_file_format.clone())
        .to_ascii_lowercase();
    let save_mode = match (&cmd.mode, cmd.existence) {
        (_, WriteExistencePolicy::Default) => None,
        (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
        (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
        (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
        _ => Some(SaveMode::Append),
    };
    let base_sink_mode = save_mode_to_sink_mode(save_mode.as_ref());
    let is_overwrite = matches!(base_sink_mode, SinkMode::Overwrite);
    let overwrite_schema = find_option_ci(&options, &["overwriteSchema", "overwrite_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let caps = lake_write_capabilities(&op.context, &format);
    let has_selective = has_replace_matching_options(&options)
        || find_option_ci(&options, &["replaceWhere", "replace_where"]).is_some();
    let should_infer = (caps.replace_on || caps.replace_using || caps.in_place_table_replace)
        && (!path.is_empty())
        && if !is_sink {
            has_selective
                || (!overwrite_schema
                    && matches!(base_sink_mode, SinkMode::Append | SinkMode::Overwrite))
        } else {
            has_selective
        };
    let state = op.context.state();
    let inferred = if should_infer {
        infer_lake_path_metadata(&op.context, &state, &op.config, &format, &path).await
    } else {
        None
    };
    let (target_cols, target_schema, target_parts, live_props, has_existing_target) =
        if let Some((cols, parts, props)) = inferred {
            let schema = (!cols.is_empty()).then(|| {
                Arc::new(arrow_schema::Schema::new(
                    cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                ))
            });
            (
                cols,
                schema,
                parts.into_iter().map(|p| p.column).collect::<Vec<_>>(),
                props,
                true,
            )
        } else {
            let part_cols: Vec<String> = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .filter_map(|t| convert_partition_transform(graph, t).ok().map(|p| p.column))
                .collect();
            (Vec::new(), None, part_cols, Vec::new(), false)
        };
    let merge_schema = find_option_ci(&options, &["mergeSchema", "merge_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));

    let mut desc = build_schema_description_with_contract(
        output_schema,
        Some(CommandResultContract::empty()),
        target_schema.as_deref(),
        CommandEffects::data_only(),
        true,
    )?;

    validate_write_options_before_create(
        &op.context,
        &op.context.state(),
        &op.config,
        &format,
        &live_props,
        &options,
        false,
    )?;

    let normalized = normalize_insert_options(
        op,
        graph,
        cmd,
        is_overwrite,
        true,
        has_existing_target,
        caps.replace_on,
        &mut desc.symbols,
    )?;

    let mut defer_exprs = false;
    let mut deferred_replace_where_target_alias = None;
    if let Some(ref alias) = normalized.target_alias {
        if let Some(binding) = desc.schema_bindings.first_mut() {
            binding.qualifier = Some(desc.symbols.intern(alias).map_err(PlanBackendError::from)?);
        } else {
            deferred_replace_where_target_alias = Some(alias.clone());
            defer_exprs = true;
        }
    }
    if matches!(
        normalized.insert_mode_override,
        Some(ExternalInsertMode::ReplaceOn { .. })
    ) || (desc.schema_bindings.is_empty()
        && (matches!(
            cmd.mode,
            InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_)
        ) || matches!(
            normalized.insert_mode_override,
            Some(ExternalInsertMode::ReplaceWhere { .. })
        )))
    {
        defer_exprs = true;
    }

    let mut deferred_check_constraints = Vec::new();
    let lake_source_opt = lake_source_for_format(&op.context, &format);
    if let Some(ref ts) = target_schema
        && !overwrite_schema
        && let Some(ref lake_source) = lake_source_opt
    {
        let (dynamic_exprs, physical_reqs) = collect_table_dynamic_expressions_with_options(
            op,
            lake_source.as_ref(),
            ts,
            &live_props,
            &options,
            0,
            &mut desc.symbols,
        )
        .await?;
        desc.dynamic_expressions = dynamic_exprs;
        desc.physical_requirements = Some(physical_reqs);
        let extra_defaults = collect_column_status_default_expressions(
            op,
            &target_cols,
            &desc.dynamic_expressions,
            &mut desc.symbols,
        )?;
        desc.dynamic_expressions.extend(extra_defaults);
    } else if caps.check_constraints
        && let Some(ref lake_source) = lake_source_opt
    {
        let req = lake_source
            .write_requirements(
                &op.context.state(),
                LakeWriteRequirementsRequest {
                    table_properties: live_props,
                    write_options: options.clone(),
                    schema: Arc::new(arrow_schema::Schema::empty()),
                    kind: WriteOutputKind::Insert,
                    is_replace: false,
                },
            )
            .await?;
        desc.physical_requirements = Some(
            crate::services::command::write::physical_requirements_from_lake(
                &req,
                &mut desc.symbols,
            )?,
        );
        deferred_check_constraints = req.check_constraints;
    }

    desc.insert_mode_override = normalized.insert_mode_override.map(Box::new);
    desc.defer_command_expressions = defer_exprs;

    op.catalog_state.pin_pre_analyzed_write(
        SiteId(site),
        Arc::new(PreAnalyzedWriteMetadata {
            replace_using: normalized.replace_using_columns,
            normalized_overwrite_mode: normalized.normalized_overwrite_mode,
            partition_columns: target_parts,
            deferred_replace_where_target_alias,
            deferred_check_constraints,
            overwrite_schema,
            merge_schema,
            has_selective_overwrite: has_selective,
            ..PreAnalyzedWriteMetadata::default()
        }),
    );
    Ok(desc)
}

async fn resolve_table_insert(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Insert,
    table_parts: &[String],
    output_schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let options = command_options(graph, &cmd.input.options.options)?;
    let clustering_columns = symbol_strings(graph, &cmd.input.options.clustering_columns)?;
    let _ = parse_cluster_by_identifiers(&clustering_columns)?;
    let requested_format = optional_symbol_string(graph, cmd.input.options.provider)?;
    let mut qualified_parts = table_parts.to_vec();
    let mut table_action = CommandResolutionAction::Keep;
    let mut effects = CommandEffects::data_only();
    let mut existing_in_place_overwrite = false;

    // Scheduled snapshot qualification and existence resolution for `saveAsTable`, delegating
    // the semantic classification decision to portable `sail-plan-analyzer`.
    if let WriteExistencePolicy::TableSave { save_mode } = cmd.existence {
        let (has_catalog_manager, is_path_table, existing_table) =
            if let Ok(manager) = op.context.extension::<CatalogManager>() {
                let is_path_table = manager.delta_table_path(table_parts).await?.is_some()
                    || (table_parts.len() == 2
                        && op
                            .context
                            .extension::<DataSourceRegistry>()
                            .ok()
                            .and_then(|reg| {
                                reg.get_lake_source(&table_parts[0].to_ascii_lowercase())
                                    .ok()
                            })
                            .is_some());
                let existing_table = if is_path_table {
                    None
                } else {
                    if let Some(fqn) =
                        op.eval_context
                            .qualify_object_name(table_parts)
                            .or_else(|| {
                                manager
                                    .resolve_fully_qualified_object_name(table_parts)
                                    .ok()
                            })
                    {
                        qualified_parts = fqn;
                    }
                    match manager.get_table(&qualified_parts).await {
                        Ok(status) => Some(status),
                        Err(CatalogError::NotFound(_, _)) => None,
                        Err(err) => return Err(err.into()),
                    }
                };
                (true, is_path_table, existing_table)
            } else {
                (false, false, None)
            };
        existing_in_place_overwrite = matches!(save_mode, Some(WriteSaveMode::Overwrite))
            && existing_table.as_ref().is_some_and(|status| {
                let TableKind::Table {
                    location: Some(_),
                    format: existing_fmt,
                    ..
                } = &status.kind
                else {
                    return false;
                };
                let caps = lake_write_capabilities(&op.context, existing_fmt);
                caps.in_place_table_replace
                    && requested_format
                        .as_deref()
                        .is_none_or(|req| req.eq_ignore_ascii_case(existing_fmt))
            });
        let fmt = requested_format
            .as_deref()
            .unwrap_or(&op.config.default_table_file_format)
            .to_ascii_lowercase();
        let fmt_caps = lake_write_capabilities(&op.context, &fmt);
        let explicit_path = find_option_ci(&options, &["path"]).map(str::to_string);
        let disposition = classify_insert_target(
            cmd,
            InsertTargetFacts {
                has_catalog_manager,
                is_path_table,
                target_exists: existing_table.is_some(),
                existing_in_place_overwrite,
                supports_replace_on_or_using: fmt_caps.replace_on || fmt_caps.replace_using,
                has_replace_matching_options: has_replace_matching_command_options(
                    graph.symbols(),
                    cmd.input.options.options.as_slice(),
                ),
                has_explicit_path_option: explicit_path.is_some(),
            },
        )
        .map_err(|err| match err {
            InsertTargetClassificationError::CreateReplaceIncompatibleReplaceOnOrUsing => {
                PlanServiceError::InvalidInput(
                    "[DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine create or replace table with replaceUsing or replaceOn"
                        .to_string(),
                )
            }
        })?;
        match disposition {
            InsertTargetDisposition::Skip {
                effects: skip_effects,
            } => {
                let mut desc = build_schema_description_with_contract(
                    output_schema,
                    Some(CommandResultContract::empty()),
                    None,
                    skip_effects,
                    false,
                )?;
                desc.action = CommandResolutionAction::Skip;
                desc.skipped = true;
                desc.executable_inputs = Some(Vec::new());
                return Ok(desc);
            }
            InsertTargetDisposition::RewriteToCreateTable {
                mode: create_mode,
                external,
                effects: create_effects,
            } => {
                let mut desc = build_schema_description_with_contract(
                    output_schema,
                    Some(CommandResultContract::empty()),
                    None,
                    create_effects,
                    true,
                )?;
                let mut name_syms = Vec::with_capacity(qualified_parts.len());
                for part in &qualified_parts {
                    name_syms.push(desc.symbols.intern(part).map_err(PlanBackendError::from)?);
                }
                let location = explicit_path
                    .as_deref()
                    .map(|p| desc.symbols.intern(p).map_err(PlanBackendError::from))
                    .transpose()?;
                let file_format = requested_format
                    .as_deref()
                    .map(|f| desc.symbols.intern(f).map_err(PlanBackendError::from))
                    .transpose()?;
                desc.action = CommandResolutionAction::RewriteInsertToCreateTable {
                    name: name_syms,
                    mode: create_mode,
                    external,
                    location,
                    file_format,
                };
                return Ok(desc);
            }
            InsertTargetDisposition::KeepInsert {
                effects: keep_effects,
            } => {
                effects = keep_effects;
            }
        }
    }

    let is_v1_insert_into = !cmd.is_sql_insert
        && !matches!(cmd.existence, WriteExistencePolicy::TableSave { .. })
        && matches!(cmd.input.mapping, ColumnMapping::ByPosition)
        && matches!(cmd.mode, InsertMode::Append | InsertMode::Overwrite);
    let is_format_path = qualified_parts.len() == 2
        && op
            .context
            .extension::<DataSourceRegistry>()
            .ok()
            .is_some_and(|reg| {
                reg.get_data_source(&qualified_parts[0].to_ascii_lowercase())
                    .is_ok()
            });

    let target_meta = resolve_insert_target_meta(
        op,
        requested_format.as_deref(),
        &qualified_parts,
        true,
        cmd.is_sql_insert || is_v1_insert_into,
    )
    .await?;
    if cmd.is_sql_insert && target_meta.is_temp_view && !cmd.partition.items.is_empty() {
        return Err(PlanServiceError::Unsupported(
            "PARTITION for writes to temporary views".to_string(),
        ));
    }
    if matches!(cmd.existence, WriteExistencePolicy::RequireExisting) && !is_format_path {
        if let Some(reason) = target_meta.unwritable_reason.as_deref() {
            return Err(PlanServiceError::InvalidInput(reason.to_string()));
        }
        if !target_meta.has_existing_target
            && let Some(err_msg) = target_meta.not_found_error.as_deref()
        {
            return Err(PlanServiceError::InvalidInput(err_msg.to_string()));
        }
    }
    let caps = lake_write_capabilities(&op.context, &target_meta.format);
    if target_meta.has_existing_target || is_format_path {
        validate_write_options_before_create(
            &op.context,
            &op.context.state(),
            &op.config,
            &target_meta.format,
            &target_meta.live_properties,
            &options,
            existing_in_place_overwrite,
        )?;
    }

    let insert_defaults = if cmd.is_sql_insert && has_default_column_value(graph) {
        compute_insert_default_fragments(op, graph, &qualified_parts, cmd).await?
    } else {
        None
    };

    let mut desc = build_schema_description_with_contract(
        output_schema,
        Some(CommandResultContract::empty()),
        target_meta.schema.as_deref(),
        effects,
        true,
    )?;

    if qualified_parts != table_parts {
        let mut syms = Vec::with_capacity(qualified_parts.len());
        for part in &qualified_parts {
            syms.push(desc.symbols.intern(part).map_err(PlanBackendError::from)?);
        }
        table_action = CommandResolutionAction::QualifyInsertTarget(syms);
    }
    desc.action = table_action;
    desc.insert_defaults = insert_defaults;

    let overwrite_schema = find_option_ci(&options, &["overwriteSchema", "overwrite_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let merge_schema = find_option_ci(&options, &["mergeSchema", "merge_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let has_selective_overwrite = has_replace_matching_options(&options)
        || find_option_ci(&options, &["replaceWhere", "replace_where"]).is_some();
    let mut normalized_overwrite_mode = None;
    let mut replace_using_columns = None;
    let mut defer_exprs = false;
    let mut deferred_replace_where_target_alias = None;

    if cmd.is_sql_insert {
        match &cmd.mode {
            InsertMode::ReplaceOn(replace) => {
                if has_expression_subquery(graph, replace.condition) {
                    return Err(PlanServiceError::InvalidInput(
                        "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                            .to_string(),
                    ));
                }
                if target_meta.has_existing_target && !caps.replace_on {
                    return Err(PlanServiceError::InvalidInput(
                        "REPLACE ON requires a Delta table".to_string(),
                    ));
                }
                defer_exprs = true;
            }
            InsertMode::ReplaceUsing(replace) => {
                if target_meta.has_existing_target && !caps.replace_using {
                    return Err(PlanServiceError::InvalidInput(
                        "REPLACE USING requires a Delta table".to_string(),
                    ));
                }
                replace_using_columns = Some(symbol_strings(graph, &replace.columns)?);
            }
            InsertMode::ReplaceWhere(_) => {
                if desc.schema_bindings.is_empty() {
                    defer_exprs = true;
                }
            }
            InsertMode::Append | InsertMode::Overwrite | InsertMode::OverwritePartitions => {}
        }
    } else {
        let is_table_save_overwrite = matches!(
            cmd.existence,
            WriteExistencePolicy::TableSave {
                save_mode: Some(WriteSaveMode::Overwrite)
            }
        );
        let is_table_save_append = matches!(
            cmd.existence,
            WriteExistencePolicy::TableSave {
                save_mode: Some(WriteSaveMode::Append)
            }
        );
        let skip_option_norm = is_table_save_overwrite
            && overwrite_schema
            && find_option_ci(&options, &["replaceWhere", "replace_where"]).is_none()
            && !has_replace_matching_options(&options);
        if !skip_option_norm {
            let is_overwrite = match cmd.existence {
                WriteExistencePolicy::TableSave { save_mode } => {
                    matches!(save_mode, Some(WriteSaveMode::Overwrite))
                }
                _ => matches!(cmd.mode, InsertMode::Overwrite),
            };
            let honor_replace_where =
                is_format_path || (!is_v1_insert_into && !is_table_save_append);
            let norm = normalize_insert_options(
                op,
                graph,
                cmd,
                is_overwrite,
                honor_replace_where,
                target_meta.has_existing_target,
                caps.replace_on,
                &mut desc.symbols,
            )?;
            if let Some(ref alias) = norm.target_alias {
                if let Some(binding) = desc.schema_bindings.first_mut() {
                    binding.qualifier =
                        Some(desc.symbols.intern(alias).map_err(PlanBackendError::from)?);
                } else {
                    deferred_replace_where_target_alias = Some(alias.clone());
                    defer_exprs = true;
                }
            }
            if matches!(
                norm.insert_mode_override,
                Some(ExternalInsertMode::ReplaceOn { .. })
            ) || (desc.schema_bindings.is_empty()
                && (matches!(
                    cmd.mode,
                    InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_)
                ) || matches!(
                    norm.insert_mode_override,
                    Some(ExternalInsertMode::ReplaceWhere { .. })
                )))
            {
                defer_exprs = true;
            }
            desc.insert_mode_override = norm.insert_mode_override.map(Box::new);
            normalized_overwrite_mode = norm.normalized_overwrite_mode;
            replace_using_columns = norm.replace_using_columns;
        }
    }

    let mut deferred_check_constraints = Vec::new();
    let skip_checks_for_overwrite_schema = overwrite_schema
        && matches!(
            cmd.existence,
            WriteExistencePolicy::TableSave {
                save_mode: Some(WriteSaveMode::Overwrite)
            }
        );
    let lake_source_opt = lake_source_for_format(&op.context, &target_meta.format);
    if let Some(ref ts) = target_meta.schema
        && !skip_checks_for_overwrite_schema
    {
        if let Some(ref lake_source) = lake_source_opt {
            let (dynamic_exprs, physical_reqs) = collect_table_dynamic_expressions_with_options(
                op,
                lake_source.as_ref(),
                ts,
                &target_meta.live_properties,
                &options,
                0,
                &mut desc.symbols,
            )
            .await?;
            desc.dynamic_expressions = dynamic_exprs;
            desc.physical_requirements = Some(physical_reqs);
        }
        let extra_defaults = collect_column_status_default_expressions(
            op,
            &target_meta.columns,
            &desc.dynamic_expressions,
            &mut desc.symbols,
        )?;
        desc.dynamic_expressions.extend(extra_defaults);
    } else if caps.check_constraints
        && let Some(ref lake_source) = lake_source_opt
    {
        let req = lake_source
            .write_requirements(
                &op.context.state(),
                LakeWriteRequirementsRequest {
                    table_properties: target_meta.live_properties.clone(),
                    write_options: options.clone(),
                    schema: Arc::new(arrow_schema::Schema::empty()),
                    kind: WriteOutputKind::Insert,
                    is_replace: false,
                },
            )
            .await?;
        deferred_check_constraints = req.check_constraints;
    }

    desc.defer_command_expressions = defer_exprs;

    op.catalog_state.pin_pre_analyzed_write(
        SiteId(site),
        Arc::new(PreAnalyzedWriteMetadata {
            replace_using: replace_using_columns,
            normalized_overwrite_mode,
            partition_columns: target_meta.partition_columns,
            deferred_replace_where_target_alias,
            deferred_check_constraints,
            overwrite_schema,
            merge_schema,
            has_selective_overwrite,
            target_format: target_meta.format,
            target_columns: target_meta.columns,
            target_partition_by: target_meta.partition_by,
            target_properties: target_meta.live_properties,
            has_existing_target: target_meta.has_existing_target,
            is_temp_view: target_meta.is_temp_view,
            is_format_path,
            ..PreAnalyzedWriteMetadata::default()
        }),
    );

    Ok(desc)
}

/// Scheduled post-input semantic analysis for `Insert`: disambiguates `REPLACE ON` against the
/// resolved input and target schemas inside the authoritative `PlanGraph`, evaluates static
/// partition constants, builds analyzed `REPLACE WHERE`, generated column, default, and check
/// constraint expressions, and pins `PreAnalyzedWriteMetadata` before `PhysicalPlan`.
pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    _scope_id: u32,
    round: u8,
    cmd: &Insert,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let Some(command) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let mut pre = op
        .catalog_state
        .pre_analyzed_write(SiteId(site))
        .map(|arc| (*arc).clone())
        .unwrap_or_default();

    let input_rel_schema = graph.relation_schema(cmd.input.relation).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing input relation schema for INSERT".to_string())
    })?;
    let raw_input_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        input_rel_schema,
    )?);

    // Initial analysis pass (round == 0): disambiguate deferred `REPLACE ON`, attach fallback
    // `schema_bindings[0]` when targeting a new path with `targetAlias` or provider check
    // constraints, and schedule the follow-up pass.
    if round == 0
        && (command.defer_command_expressions || !pre.deferred_check_constraints.is_empty())
    {
        let mut analysis = ExternalCommandAnalysis::done();
        let mut needs_reanalysis = false;

        if (command.schema_bindings.is_empty()
            && (pre.deferred_replace_where_target_alias.is_some()
                || matches!(
                    cmd.mode,
                    InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_)
                )))
            || !pre.deferred_check_constraints.is_empty()
        {
            let portable_schema = schema_from_arrow(
                &mut analysis.symbols,
                &mut analysis.data_types,
                raw_input_schema.as_ref(),
            )?;
            let qualifier = pre
                .deferred_replace_where_target_alias
                .as_deref()
                .map(|a| analysis.symbols.intern(a).map_err(PlanBackendError::from))
                .transpose()?;
            analysis.schema_bindings = Some(vec![ExternalSchemaBinding {
                schema: portable_schema,
                qualifier,
                plan_id: None,
            }]);
            if !pre.deferred_check_constraints.is_empty() {
                let check_only_fields: Vec<Arc<arrow_schema::Field>> = raw_input_schema
                    .fields()
                    .iter()
                    .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
                    .collect();
                let check_only_schema = Arc::new(arrow_schema::Schema::new(check_only_fields));
                analysis.dynamic_expressions = build_check_constraint_dynamic_expressions(
                    op,
                    &check_only_schema,
                    &pre.deferred_check_constraints,
                    0,
                    &mut analysis.symbols,
                )?;
            }
            pre.deferred_check_constraints.clear();
            needs_reanalysis = true;
        }

        if let InsertMode::ReplaceOn(replace) = &cmd.mode {
            let target_arrow = match command.schema_bindings.first() {
                Some(b) => Arc::new(relation_schema_to_arrow(
                    graph.symbols(),
                    graph.data_types(),
                    &b.schema,
                )?),
                None => Arc::clone(&raw_input_schema),
            };
            let target_alias = optional_symbol_string(graph, replace.target_alias)?;
            let source_alias = op
                .catalog_state
                .command_source_alias(SiteId(site))
                .or_else(|| extract_source_qualifier_in_graph(graph, cmd.input.relation));
            let disambiguated = disambiguate_replace_on_condition(
                op.plan_context(),
                graph,
                replace.condition,
                target_arrow.as_ref(),
                raw_input_schema.as_ref(),
                target_alias.as_deref(),
                source_alias.as_deref(),
                op.config.case_sensitive,
            )?;
            let cond_source_sym = match optional_symbol_string(graph, replace.condition_source)? {
                Some(s) => Some(
                    analysis
                        .symbols
                        .intern(&s)
                        .map_err(PlanBackendError::from)?,
                ),
                None => None,
            };
            let target_alias_sym = match target_alias.as_deref() {
                Some(a) => Some(analysis.symbols.intern(a).map_err(PlanBackendError::from)?),
                None => None,
            };
            analysis.insert_mode_override = Some(Box::new(ExternalInsertMode::ReplaceOn {
                condition: disambiguated,
                condition_source: cond_source_sym,
                target_alias: target_alias_sym,
            }));
            needs_reanalysis = true;
        }

        if command.defer_command_expressions {
            analysis.defer_command_expressions = Some(false);
            needs_reanalysis = true;
        }
        if needs_reanalysis {
            op.catalog_state
                .pin_pre_analyzed_write(SiteId(site), Arc::new(pre));
            analysis.needs_reanalysis = true;
            return Ok(analysis);
        }
    }

    // Final round: all static and dynamic command expressions have been resolved and type-checked
    // in the authoritative `PlanGraph`. Materialize typed pre-analyzed write expressions.
    pre.static_partitions = evaluate_analyzed_insert_partitions(op, graph, &cmd.partition.items)?;

    let (generated_pairs, check_constraints, default_exprs) =
        build_analyzed_dynamic_table_exprs_with_input(
            op,
            graph,
            command_id,
            0,
            &pre.partition_columns,
            Some(raw_input_schema.as_ref()),
        )?;
    pre.generated_exprs = generated_pairs.into_iter().collect();
    pre.check_constraints = check_constraints;
    pre.default_exprs = default_exprs;

    let target_rel_schema = command
        .schema_bindings
        .first()
        .map(|b| &b.schema)
        .unwrap_or(input_rel_schema);
    let target_arrow = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        target_rel_schema,
    )?);

    match &cmd.mode {
        InsertMode::ReplaceWhere(replace) => {
            let cond_src = optional_symbol_string(graph, replace.condition_source)?;
            let built = build_analyzed_replace_where(
                op,
                graph,
                replace.condition,
                target_rel_schema,
                &target_arrow,
                "OVERWRITE",
            )?;
            pre.replace_where = Some((built, cond_src));
        }
        InsertMode::ReplaceOn(replace) => {
            let by_name = if cmd.is_sql_insert {
                matches!(cmd.input.mapping, ColumnMapping::ByName)
            } else {
                !matches!(cmd.input.mapping, ColumnMapping::ByPosition)
            };
            let cond_src = optional_symbol_string(graph, replace.condition_source)?;
            let analyzed_ro = build_analyzed_replace_on(
                op,
                graph,
                replace.condition,
                cond_src,
                target_rel_schema,
                &target_arrow,
                input_rel_schema,
                &raw_input_schema,
                by_name,
            )?;
            pre.replace_on = Some(analyzed_ro);
        }
        InsertMode::ReplaceUsing(replace) => {
            pre.replace_using = Some(symbol_strings(graph, &replace.columns)?);
        }
        InsertMode::Append | InsertMode::Overwrite | InsertMode::OverwritePartitions => {}
    }

    if matches!(cmd.target, WriteTarget::Table(_)) {
        if let Some(binding) = command.schema_bindings.first()
            && !pre.merge_schema
            && !pre.overwrite_schema
            && cmd.is_sql_insert
            && cmd.partition.items.is_empty()
            && pre.generated_exprs.is_empty()
            && pre.default_exprs.is_empty()
        {
            let target_fields: Vec<sail_plan_core::graph::Field> = binding
                .schema
                .attributes
                .iter()
                .map(|a| a.field.clone())
                .collect();
            let input_fields: Vec<sail_plan_core::graph::Field> = input_rel_schema
                .attributes
                .iter()
                .map(|a| a.field.clone())
                .collect();
            let _portable_mapping = sail_plan_analyzer::analysis::resolve_column_mapping(
                graph.symbols(),
                &cmd.input.mapping,
                target_fields.as_slice(),
                input_fields.as_slice(),
                &[],
                op.config.case_sensitive,
                true,
            );
        }
        validate_insert_table_semantics(op, graph, cmd, &raw_input_schema, &pre)?;
    }

    op.catalog_state
        .pin_pre_analyzed_write(SiteId(site), Arc::new(pre));
    Ok(ExternalCommandAnalysis::done())
}

fn build_sql_planned_insert_mode(
    graph: &PlanGraph,
    cmd: &Insert,
) -> PlanServiceResult<PlannedInsertMode> {
    Ok(match &cmd.mode {
        InsertMode::Append => match &cmd.input.mapping {
            ColumnMapping::ByPosition => PlannedInsertMode::InsertByPosition { overwrite: false },
            ColumnMapping::ByName => PlannedInsertMode::InsertByName { overwrite: false },
            ColumnMapping::ByColumns(cols) => PlannedInsertMode::InsertByColumns {
                columns: symbol_strings(graph, cols)?,
                overwrite: false,
            },
        },
        InsertMode::Overwrite | InsertMode::OverwritePartitions => match &cmd.input.mapping {
            ColumnMapping::ByPosition => PlannedInsertMode::InsertByPosition { overwrite: true },
            ColumnMapping::ByName => PlannedInsertMode::InsertByName { overwrite: true },
            ColumnMapping::ByColumns(cols) => PlannedInsertMode::InsertByColumns {
                columns: symbol_strings(graph, cols)?,
                overwrite: true,
            },
        },
        InsertMode::ReplaceWhere(_) => PlannedInsertMode::Replace,
        InsertMode::ReplaceOn(_) => PlannedInsertMode::ReplaceOn {
            by_name: matches!(cmd.input.mapping, ColumnMapping::ByName),
        },
        InsertMode::ReplaceUsing(replace) => PlannedInsertMode::ReplaceUsing {
            columns: symbol_strings(graph, &replace.columns)?,
            by_name: matches!(cmd.input.mapping, ColumnMapping::ByName),
        },
    })
}

fn validate_insert_table_semantics(
    op: &PlanningOperation,
    graph: &PlanGraph,
    cmd: &Insert,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    pre: &PreAnalyzedWriteMetadata,
) -> PlanServiceResult<()> {
    if !pre.has_existing_target || pre.target_columns.is_empty() {
        return Ok(());
    }
    let context = &op.context;
    let config = &op.config;
    let state = context.state();
    let format = &pre.target_format;
    let format_caps = lake_write_capabilities(context, format);
    let dummy_input: Arc<dyn ExecutionPlan> =
        Arc::new(EmptyExec::new(Arc::clone(raw_input_schema)));

    if cmd.is_sql_insert {
        if pre.is_temp_view && !pre.static_partitions.is_empty() {
            return Err(PlanServiceError::Unsupported(
                "PARTITION for writes to temporary views".to_string(),
            ));
        }
        let mode = build_sql_planned_insert_mode(graph, cmd)?;
        let is_listing_table = !pre.is_format_path
            && context
                .extension::<DataSourceRegistry>()
                .ok()
                .and_then(|reg| reg.get_data_source(format).ok())
                .is_some_and(|ds| ds.supports_registered_partitions());
        let resolved_parts = resolve_insert_partition_clause(
            context,
            config,
            &pre.static_partitions,
            format,
            &pre.target_columns,
            &pre.target_partition_by,
            is_listing_table,
        )?;
        let (input, effective_cols) =
            if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
                if !format_caps.replace_using {
                    return Err(PlanServiceError::InvalidInput(
                        "REPLACE USING requires a Delta table".to_string(),
                    ));
                }
                let rm_ctx = ReplaceMatchingContext {
                    session_ctx: context,
                    state: &state,
                    config,
                    format,
                    target_columns: &pre.target_columns,
                    table_properties: &pre.target_properties,
                    partition_by: &pre.target_partition_by,
                    columns,
                    by_name: *by_name,
                    sql_insert: true,
                    merge_schema: false,
                };
                prepare_replace_matching_input(&rm_ctx, dummy_input)?
            } else {
                (dummy_input, pre.target_columns.clone())
            };
        let extra_tail = pre
            .replace_on
            .as_ref()
            .map(|ro| ro.originals.as_slice())
            .unwrap_or(&[]);
        let (aligned, _) = align_input_to_table_columns(
            context,
            config,
            input,
            &effective_cols,
            &mode,
            &resolved_parts,
            format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            extra_tail,
            pre,
        )?;
        if let PlannedInsertMode::ReplaceUsing {
            columns,
            by_name: true,
        } = &mode
        {
            let _ = capture_replace_using_source_keys_aligned(
                columns,
                raw_input_schema.as_ref(),
                aligned.schema().as_ref(),
                config.case_sensitive,
            )?;
        }
        return Ok(());
    }

    let clustering_columns = symbol_strings(graph, &cmd.input.options.clustering_columns)?;
    let has_selective = pre.has_selective_overwrite
        || pre.replace_where.is_some()
        || pre.replace_on.is_some()
        || pre.replace_using.is_some();

    if let WriteExistencePolicy::TableSave { save_mode } = cmd.existence {
        let _ = parse_cluster_by_identifiers(&clustering_columns)?;
        if matches!(save_mode, Some(WriteSaveMode::Overwrite)) && format_caps.in_place_table_replace
        {
            if pre.overwrite_schema && !has_selective {
                return Ok(());
            }
            let (effective_sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
                SinkMode::Overwrite,
                pre,
                raw_input_schema.as_ref(),
                true,
                config.case_sensitive,
            );
            let (pre_input, effective_cols) =
                if let SinkMode::OverwriteUsing { columns, .. } = &effective_sink_mode {
                    let rm_ctx = ReplaceMatchingContext {
                        session_ctx: context,
                        state: &state,
                        config,
                        format,
                        target_columns: &pre.target_columns,
                        table_properties: &pre.target_properties,
                        partition_by: &pre.target_partition_by,
                        columns,
                        by_name: true,
                        sql_insert: false,
                        merge_schema: pre.merge_schema,
                    };
                    prepare_replace_matching_input(&rm_ctx, dummy_input)?
                } else {
                    (dummy_input, pre.target_columns.clone())
                };
            let (aligned, _) = align_delta_save_as_table_input(
                context,
                config,
                pre_input,
                &effective_cols,
                pre.merge_schema,
                pre.replace_where.is_some(),
                &replace_on_originals,
                pre,
            )?;
            if let SinkMode::OverwriteUsing {
                columns,
                case_sensitive,
                ..
            } = &effective_sink_mode
            {
                let _ = capture_replace_using_source_keys_aligned(
                    columns,
                    raw_input_schema.as_ref(),
                    aligned.schema().as_ref(),
                    *case_sensitive,
                )?;
            }
        } else if matches!(save_mode, Some(WriteSaveMode::Append))
            && format_caps.staged_table_replace
            && !pre.merge_schema
        {
            let empty_parts = ResolvedInsertPartitions {
                static_values: Vec::new(),
            };
            let _ = align_input_to_table_columns(
                context,
                config,
                dummy_input,
                &pre.target_columns,
                &PlannedInsertMode::InsertByName { overwrite: false },
                &empty_parts,
                format,
                config.case_sensitive,
                config.ansi_mode,
                &config.session_timezone,
                &[],
                pre,
            )?;
        }
        return Ok(());
    }

    if pre.is_format_path {
        return Ok(());
    }

    let is_positional_insert = matches!(cmd.input.mapping, ColumnMapping::ByPosition)
        && matches!(
            cmd.mode,
            InsertMode::Append
                | InsertMode::Overwrite
                | InsertMode::ReplaceOn(_)
                | InsertMode::ReplaceUsing(_)
        );
    let base_sink_mode = match cmd.mode {
        InsertMode::Append => SinkMode::Append,
        InsertMode::OverwritePartitions => SinkMode::OverwritePartitions,
        _ => SinkMode::Overwrite,
    };
    let (sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
        base_sink_mode,
        pre,
        raw_input_schema.as_ref(),
        !is_positional_insert,
        config.case_sensitive,
    );
    let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
        let rm_ctx = ReplaceMatchingContext {
            session_ctx: context,
            state: &state,
            config,
            format,
            target_columns: &pre.target_columns,
            table_properties: &pre.target_properties,
            partition_by: &pre.target_partition_by,
            columns,
            by_name: !is_positional_insert,
            sql_insert: false,
            merge_schema: pre.merge_schema,
        };
        prepare_replace_matching_input(&rm_ctx, dummy_input)?
    } else {
        (dummy_input, pre.target_columns.clone())
    };
    let empty_parts = ResolvedInsertPartitions {
        static_values: Vec::new(),
    };
    if is_positional_insert {
        let _ = align_input_to_table_columns(
            context,
            config,
            pre_input,
            &effective_cols,
            &PlannedInsertMode::InsertByPosition { overwrite: false },
            &empty_parts,
            format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &replace_on_originals,
            pre,
        )?;
    } else if format_caps.in_place_table_replace {
        let _ = align_delta_save_as_table_input(
            context,
            config,
            pre_input,
            &effective_cols,
            pre.merge_schema,
            pre.replace_where.is_some(),
            &replace_on_originals,
            pre,
        )?;
    } else if is_lakehouse_format(context, format) {
        let _ = align_input_to_table_columns(
            context,
            config,
            pre_input,
            &effective_cols,
            &PlannedInsertMode::InsertByName { overwrite: false },
            &empty_parts,
            format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &replace_on_originals,
            pre,
        )?;
    } else if align_input_to_table_columns(
        context,
        config,
        Arc::clone(&pre_input),
        &effective_cols,
        &PlannedInsertMode::InsertByName { overwrite: false },
        &empty_parts,
        format,
        config.case_sensitive,
        config.ansi_mode,
        &config.session_timezone,
        &replace_on_originals,
        pre,
    )
    .is_err()
    {
        let _ = align_input_to_table_columns(
            context,
            config,
            pre_input,
            &effective_cols,
            &PlannedInsertMode::InsertByPosition { overwrite: false },
            &empty_parts,
            format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &replace_on_originals,
            pre,
        )?;
    }
    Ok(())
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    _command_id: CommandId,
    site: u32,
    scope_id: u32,
    _for_explain: bool,
    cmd: &Insert,
) -> PlanServiceResult<CommandPrepareResponse> {
    let pre_analyzed = op
        .catalog_state
        .pre_analyzed_write(SiteId(site))
        .unwrap_or_else(|| Arc::new(PreAnalyzedWriteMetadata::default()));

    let plan = match &cmd.target {
        WriteTarget::Path(path_target) if path_target.is_directory_insert => {
            let Some(location) = optional_symbol_string(graph, path_target.location)? else {
                return Err(PlanServiceError::InvalidInput(
                    "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                ));
            };
            let format = convert_table_file_format(
                graph,
                path_target.file_format.as_ref(),
                &op.config.default_table_file_format,
            )?;
            PreparedWritePlan::Path(PreparedPathWrite {
                path: location,
                is_sink: false,
                format,
                base_sink_mode: SinkMode::Overwrite,
                options: command_options(graph, &cmd.input.options.options)?,
                partition_by: Vec::new(),
                clustering_columns: Vec::new(),
                sql_insert: true,
                is_directory_insert: true,
            })
        }
        WriteTarget::Path(path_target) => {
            let location = optional_symbol_string(graph, path_target.location)?.unwrap_or_default();
            let save_mode = match (&cmd.mode, cmd.existence) {
                (_, WriteExistencePolicy::Default) => None,
                (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
                (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
                (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
                _ => Some(SaveMode::Append),
            };
            let format =
                optional_symbol_string(graph, path_target.provider.or(cmd.input.options.provider))?
                    .unwrap_or_else(|| op.config.default_table_file_format.clone())
                    .to_ascii_lowercase();
            let partition_by = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            PreparedWritePlan::Path(PreparedPathWrite {
                path: location,
                is_sink: false,
                format,
                base_sink_mode: save_mode_to_sink_mode(save_mode.as_ref()),
                options: command_options(graph, &cmd.input.options.options)?,
                partition_by,
                clustering_columns: symbol_strings(graph, &cmd.input.options.clustering_columns)?,
                sql_insert: false,
                is_directory_insert: false,
            })
        }
        WriteTarget::Sink(sink_target) => {
            let options = command_options(graph, &cmd.input.options.options)?;
            let path = find_option_ci(&options, &["path", "location"])
                .map(str::to_string)
                .unwrap_or_default();
            let save_mode = match (&cmd.mode, cmd.existence) {
                (_, WriteExistencePolicy::Default) => None,
                (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
                (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
                (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
                _ => Some(SaveMode::Append),
            };
            let format =
                optional_symbol_string(graph, sink_target.provider.or(cmd.input.options.provider))?
                    .unwrap_or_else(|| op.config.default_table_file_format.clone())
                    .to_ascii_lowercase();
            let partition_by = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            PreparedWritePlan::Path(PreparedPathWrite {
                path,
                is_sink: true,
                format,
                base_sink_mode: save_mode_to_sink_mode(save_mode.as_ref()),
                options,
                partition_by,
                clustering_columns: symbol_strings(graph, &cmd.input.options.clustering_columns)?,
                sql_insert: false,
                is_directory_insert: false,
            })
        }
        WriteTarget::Table(name) if cmd.is_sql_insert => {
            let table_parts = name_parts(graph, name)?;
            let planned_mode = build_sql_planned_insert_mode(graph, cmd)?;
            PreparedWritePlan::TableData(PreparedTableDataWrite {
                table: table_parts,
                mode: planned_mode,
                base_sink_mode: SinkMode::Append,
                semantics: TableDataSemantics::SqlInsert,
                partition_by: Vec::new(),
                clustering_columns: Vec::new(),
                options: Vec::new(),
                table_properties: Vec::new(),
                defer_until_execute: false,
            })
        }
        WriteTarget::Table(name) => {
            let table_parts = name_parts(graph, name)?;
            let partition_by = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            let clustering_columns = symbol_strings(graph, &cmd.input.options.clustering_columns)?;
            let options = command_options(graph, &cmd.input.options.options)?;
            let table_properties = command_options(graph, &cmd.input.options.table_properties)?;

            match cmd.existence {
                WriteExistencePolicy::TableSave { save_mode } => {
                    let sm = save_mode.map(write_save_mode_to_save_mode);
                    PreparedWritePlan::TableData(PreparedTableDataWrite {
                        table: table_parts,
                        mode: PlannedInsertMode::InsertByName {
                            overwrite: matches!(sm, Some(SaveMode::Overwrite)),
                        },
                        base_sink_mode: save_mode_to_sink_mode(sm.as_ref()),
                        semantics: TableDataSemantics::ExistingTableSave { save_mode: sm },
                        partition_by,
                        clustering_columns,
                        options,
                        table_properties,
                        defer_until_execute: true,
                    })
                }
                _ if matches!(cmd.input.mapping, ColumnMapping::ByPosition)
                    && matches!(
                        cmd.mode,
                        InsertMode::Append
                            | InsertMode::Overwrite
                            | InsertMode::ReplaceOn(_)
                            | InsertMode::ReplaceUsing(_)
                    ) =>
                {
                    let base_sink_mode = match cmd.mode {
                        InsertMode::Append => SinkMode::Append,
                        _ => SinkMode::Overwrite,
                    };
                    PreparedWritePlan::TableData(PreparedTableDataWrite {
                        table: table_parts,
                        mode: PlannedInsertMode::InsertByPosition {
                            overwrite: !matches!(cmd.mode, InsertMode::Append),
                        },
                        base_sink_mode,
                        semantics: TableDataSemantics::PositionalInsert,
                        partition_by,
                        clustering_columns,
                        options,
                        table_properties,
                        defer_until_execute: false,
                    })
                }
                _ => {
                    let base_sink_mode = match &cmd.mode {
                        InsertMode::Append => SinkMode::Append,
                        InsertMode::OverwritePartitions => SinkMode::OverwritePartitions,
                        InsertMode::Overwrite
                        | InsertMode::ReplaceWhere(_)
                        | InsertMode::ReplaceOn(_)
                        | InsertMode::ReplaceUsing(_) => SinkMode::Overwrite,
                    };
                    PreparedWritePlan::TableData(PreparedTableDataWrite {
                        table: table_parts,
                        mode: PlannedInsertMode::InsertByName {
                            overwrite: !matches!(cmd.mode, InsertMode::Append),
                        },
                        base_sink_mode,
                        semantics: TableDataSemantics::NameAlignedWrite,
                        partition_by,
                        clustering_columns,
                        options,
                        table_properties,
                        defer_until_execute: false,
                    })
                }
            }
        }
    };

    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
        plan,
        pre_analyzed,
        config: op.config.clone(),
        context: op.context.clone(),
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

fn extract_source_qualifier_in_graph(graph: &PlanGraph, start: RelationId) -> Option<String> {
    let mut cur = start;
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return None;
        }
        visited[idx] = true;
        let rel = graph.relation(cur)?;
        match &rel.kind {
            RelationKind::WithRelations(w) => cur = w.root,
            RelationKind::SubqueryAlias(s) => {
                return graph.symbols().get(s.alias).map(ToString::to_string);
            }
            RelationKind::Scan(scan) => {
                return match &scan.source {
                    Deferred::Pending(SourceSyntax::NamedTable { name, .. }) => name
                        .last()
                        .and_then(|s| graph.symbols().get(*s).map(ToString::to_string)),
                    Deferred::Ready(src_id) => graph.resources().source(*src_id).and_then(|s| {
                        let ident = graph.symbols().get(s.key.identifier)?;
                        ident.rsplit('.').next().map(ToString::to_string)
                    }),
                    _ => None,
                };
            }
            RelationKind::Project(p) => cur = p.input,
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::Sort(s) => cur = s.input,
            RelationKind::Limit(l) => cur = l.input,
            RelationKind::Tail(t) => cur = t.input,
            RelationKind::Distinct(d) => cur = d.input,
            RelationKind::Sample(s) => cur = s.input,
            RelationKind::Hint(h) => cur = h.input,
            RelationKind::Repartition(r) => cur = r.input,
            RelationKind::PlanIdScope(p) => cur = p.input,
            RelationKind::WithCtes(w) => cur = w.input,
            RelationKind::WithParameters(w) => cur = w.input,
            RelationKind::NamedWindows(w) => cur = w.input,
            _ => return None,
        }
    }
}
