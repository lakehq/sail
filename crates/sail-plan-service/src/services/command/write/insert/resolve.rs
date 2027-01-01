// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseOperation, TableColumnStatus, TableKind,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{LakeWriteRequirementsRequest, WriteOutputKind};
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, ExternalInsertMode, ExternalSchemaDescription,
    InsertTargetClassificationError, InsertTargetDisposition, InsertTargetFacts,
    classify_insert_target, has_default_column_value, has_replace_matching_command_options,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    ColumnMapping, CommandEffects, CommandId, CommandResultContract, Insert, InsertMode, PlanGraph,
    SiteId, WriteExistencePolicy, WriteSaveMode, WriteTarget,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::constraint::{
    collect_column_status_default_expressions, collect_table_dynamic_expressions_with_options,
};
use crate::services::command::write::input::compute_insert_default_fragments;
use crate::services::command::write::insert::helpers::extract_source_qualifier_in_graph;
use crate::services::command::write::insert::normalize::{
    NormalizedInsertOptions, find_option_ci, has_replace_matching_options,
    normalize_insert_options, parse_replace_on_expression, parse_replace_using_columns,
};
use crate::services::command::write::insert::sink::{
    CachedWriteTableTarget, parse_cluster_by_identifiers, save_mode_to_sink_mode,
    validate_write_options_before_create,
};
use crate::services::command::write::partition::{
    convert_partition_transform, validate_insert_partition_literals,
};
use crate::services::command::write::target::{
    WritableTargetLookup, find_writable_table_or_lake_relation, infer_lake_path_metadata,
    infer_lake_path_metadata_with_ctx, merge_refreshed_target_columns,
    resolve_write_lakehouse_table,
};
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, has_expression_subquery, lake_source_for_format,
    lake_write_capabilities, physical_requirements_from_lake,
};
use crate::services::command::{
    build_schema_description_with_contract, command_options, name_parts, optional_symbol_string,
    symbol_strings,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    _command_id: CommandId,
    site: u32,
    _scope_id: u32,
    cmd: &Insert,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let schema = Arc::new(Schema::empty());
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
    output_schema: &Arc<Schema>,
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
                Arc::new(Schema::new(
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

    let skip_existing_option_conflicts = has_existing_target
        && matches!(
            base_sink_mode,
            SinkMode::IgnoreIfExists | SinkMode::ErrorIfExists
        );
    let normalized = if skip_existing_option_conflicts {
        if let Some(raw_cols) = find_option_ci(&options, &["replaceUsing", "replace_using"]) {
            let _ = parse_replace_using_columns(op, raw_cols)?;
        }
        if let Some(raw_on) = find_option_ci(&options, &["replaceOn", "replace_on"]) {
            let _ = parse_replace_on_expression(op, raw_on)?;
        }
        NormalizedInsertOptions {
            insert_mode_override: None,
            target_alias: None,
            normalized_overwrite_mode: None,
            replace_using_columns: None,
        }
    } else {
        validate_write_options_before_create(
            &op.context,
            &op.context.state(),
            &op.config,
            &format,
            &live_props,
            &options,
            false,
        )?;

        normalize_insert_options(
            op,
            graph,
            cmd,
            is_overwrite,
            true,
            has_existing_target,
            caps.replace_on,
            &mut desc.symbols,
        )?
    };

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
                    schema: Arc::new(Schema::empty()),
                    kind: WriteOutputKind::Insert,
                    is_replace: false,
                },
            )
            .await?;
        desc.physical_requirements =
            Some(physical_requirements_from_lake(&req, &mut desc.symbols)?);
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
    output_schema: &Arc<Schema>,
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
                let format_matches_path = requested_format.as_deref().is_none_or(|req| {
                    table_parts
                        .first()
                        .is_some_and(|p| req.eq_ignore_ascii_case(p))
                });
                let is_path_table = format_matches_path
                    && (manager.delta_table_path(table_parts).await?.is_some()
                        || (table_parts.len() == 2
                            && op
                                .context
                                .extension::<DataSourceRegistry>()
                                .ok()
                                .and_then(|reg| {
                                    reg.get_lake_source(&table_parts[0].to_ascii_lowercase())
                                        .ok()
                                })
                                .is_some()));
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
        if !is_path_table
            && existing_table.is_none()
            && matches!(save_mode, Some(WriteSaveMode::Overwrite))
            && has_replace_matching_options(&options)
        {
            let formatted = table_parts
                .iter()
                .map(|part| format!("`{}`", part.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            return Err(PlanServiceError::InvalidInput(format!(
                "[TABLE_OR_VIEW_NOT_FOUND] The table or view {formatted} cannot be found"
            )));
        }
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
                op.catalog_state.mark_save_as_table_v1(SiteId(site));
                if matches!(save_mode, Some(WriteSaveMode::Append)) {
                    op.catalog_state.mark_save_as_table_append(SiteId(site));
                }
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
        site,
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
        if !target_meta.has_existing_target && target_meta.not_found_error.is_some() {
            let name = qualified_parts.join(".");
            return Err(PlanServiceError::Catalog(CatalogError::NotFound(
                CatalogObject::Table,
                format!("[TABLE_OR_VIEW_NOT_FOUND] The table or view `{name}` cannot be found"),
            )));
        }
    }
    let caps = lake_write_capabilities(&op.context, &target_meta.format);
    let is_delta_layout = target_meta.format.eq_ignore_ascii_case("delta")
        && find_option_ci(&options, &["dataChange", "data_change"])
            .is_some_and(|v| v.eq_ignore_ascii_case("false"));
    if is_format_path
        && target_meta.format.eq_ignore_ascii_case("delta")
        && let [_, path_part] = qualified_parts.as_slice()
        && let Some(requested_path) = find_option_ci(&options, &["path"])
        && requested_path.trim_end_matches('/') != path_part.trim_end_matches('/')
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_AMBIGUOUS_PATHS_IN_CREATE_TABLE] Cannot specify conflicting paths `{path_part}` and `{requested_path}`"
        )));
    }
    if target_meta.has_existing_target || is_format_path || is_delta_layout {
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
    if is_delta_layout
        && !target_meta.has_existing_target
        && matches!(cmd.existence, WriteExistencePolicy::TableSave { .. })
    {
        return Err(PlanServiceError::InvalidInput(
            "[DELTA_DATA_CHANGE_FALSE] Cannot create a Delta table with dataChange=false"
                .to_string(),
        ));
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
        if is_delta_layout && is_table_save_overwrite && overwrite_schema {
            let is_dynamic_overwrite = find_option_ci(
                &options,
                &["partitionOverwriteMode", "partition_overwrite_mode"],
            )
            .map(|v| v.eq_ignore_ascii_case("dynamic"))
            .unwrap_or(op.config.dynamic_partition_overwrite);
            if is_dynamic_overwrite
                && (!cmd.partition.is_empty() || !target_meta.partition_columns.is_empty())
            {
                return Err(PlanServiceError::InvalidInput(
                    "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode".to_string(),
                ));
            }
        }
        if is_delta_layout
            && let Some(rw_sql) = find_option_ci(&options, &["replaceWhere", "replace_where"])
        {
            match &cmd.mode {
                InsertMode::ReplaceWhere(_) => {
                    return Err(PlanServiceError::InvalidInput(
                        "[DELTA_REPLACE_WHERE_IN_OVERWRITE] Cannot combine replaceWhere with overwrite by filter"
                            .to_string(),
                    ));
                }
                InsertMode::OverwritePartitions => {
                    if !target_meta.partition_columns.is_empty() {
                        return Err(PlanServiceError::InvalidInput(
                            "[DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot combine dynamic partition overwrite with replaceWhere"
                                .to_string(),
                        ));
                    }
                    // Delta Spark ignores dynamic mode on unpartitioned tables and checks replaceWhere.
                    let frontend = op.require_sql_frontend()?;
                    let mut child_catalog = op.catalog_state.clone();
                    let frag = frontend
                        .translate_sql_expr(rw_sql, op.plan_context(), &mut child_catalog)
                        .map_err(|e| {
                            PlanServiceError::InvalidInput(format!("invalid replaceWhere: {e}"))
                        })?;
                    let src_sym = desc
                        .symbols
                        .intern(rw_sql)
                        .map_err(PlanBackendError::from)?;
                    desc.insert_mode_override = Some(Box::new(ExternalInsertMode::ReplaceWhere {
                        condition: frag,
                        condition_source: Some(src_sym),
                    }));
                }
                _ => {}
            }
        }
        let session_dynamic_delta_insert = is_delta_layout
            && is_v1_insert_into
            && matches!(cmd.mode, InsertMode::Overwrite)
            && op.config.dynamic_partition_overwrite
            && !target_meta.partition_columns.is_empty();
        if session_dynamic_delta_insert {
            if find_option_ci(&options, &["replaceWhere", "replace_where"]).is_some() {
                return Err(PlanServiceError::InvalidInput(
                    "[DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot combine dynamic partition overwrite with replaceWhere"
                        .to_string(),
                ));
            }
            normalized_overwrite_mode = Some(SinkMode::OverwritePartitions);
        } else if !skip_option_norm && desc.insert_mode_override.is_none() {
            let is_overwrite = match cmd.existence {
                WriteExistencePolicy::TableSave { save_mode } => {
                    matches!(save_mode, Some(WriteSaveMode::Overwrite))
                }
                _ => matches!(cmd.mode, InsertMode::Overwrite),
            };
            let honor_replace_where = is_format_path
                || (is_delta_layout && is_v1_insert_into)
                || (!is_v1_insert_into && !is_table_save_append);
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
                    schema: Arc::new(Schema::empty()),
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

struct ResolvedInsertTargetMeta {
    format: String,
    columns: Vec<TableColumnStatus>,
    schema: Option<Arc<Schema>>,
    partition_by: Vec<CatalogPartitionField>,
    partition_columns: Vec<String>,
    live_properties: Vec<(String, String)>,
    has_existing_target: bool,
    is_temp_view: bool,
    unwritable_reason: Option<String>,
    not_found_error: Option<String>,
}

async fn resolve_insert_target_meta(
    op: &mut PlanningOperation,
    site: u32,
    format_hint: Option<&str>,
    table_parts: &[String],
    allow_format_path: bool,
    sql_insert: bool,
) -> PlanServiceResult<ResolvedInsertTargetMeta> {
    let context = op.context.clone();
    let config = op.config.clone();
    let state = context.state();

    if allow_format_path && let [format_part, path_part] = table_parts {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            if let Some((cols, parts, props)) =
                infer_lake_path_metadata(&context, &state, &config, &format, path_part).await
            {
                let schema = (!cols.is_empty()).then(|| {
                    Arc::new(Schema::new(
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
        let temp_view_hit = if sql_insert || table_parts.len() == 1 {
            manager
                .find_ddl_temporary_view(table_parts, config.case_sensitive)
                .await?
        } else {
            None
        };
        let fqn = op
            .eval_context
            .qualify_object_name(table_parts)
            .or_else(|| {
                manager
                    .resolve_fully_qualified_object_name(table_parts)
                    .ok()
            })
            .unwrap_or_else(|| table_parts.to_vec());
        let cached_entry = if temp_view_hit.is_some() {
            None
        } else if let Some(entry) = op.catalog_state.get_cached(&fqn, !sql_insert) {
            Some(entry.clone())
        } else if sql_insert {
            op.catalog_state.get_cached(&fqn, true).cloned()
        } else {
            None
        };
        let lookup_result = if let Some(tv_status) = temp_view_hit {
            Ok((tv_status, None, table_parts.to_vec(), Vec::new()))
        } else if let Some((status, resolved)) = cached_entry {
            Ok((status, resolved, fqn.clone(), Vec::new()))
        } else {
            let request = ResolveLakehouseTableRequest {
                catalog_table: fqn.clone(),
                operation: LakehouseOperation::Write,
                requested_format: None,
                options: Vec::new(),
            };
            let primary = if sql_insert {
                manager
                    .get_catalog_lakehouse_table_or_view(&fqn, request)
                    .await
            } else {
                manager
                    .get_lakehouse_table(&fqn, request)
                    .await
                    .map(|(status, resolved)| (status, Some(resolved)))
            };
            match primary {
                Ok((status, resolved)) => {
                    op.catalog_state.insert_cached(
                        fqn.clone(),
                        (status.clone(), resolved.clone()),
                        false,
                    );
                    if matches!(status.kind, TableKind::Table { .. }) {
                        op.catalog_state.insert_cached(
                            fqn.clone(),
                            (status.clone(), resolved.clone()),
                            true,
                        );
                    }
                    Ok((status, resolved, fqn.clone(), Vec::new()))
                }
                Err(CatalogError::NotSupported(msg))
                    if msg.contains("cannot be read or written as a table") =>
                {
                    return Err(CatalogError::NotSupported(msg).into());
                }
                Err(_) => match find_writable_table_or_lake_relation(
                    &context,
                    manager.as_ref(),
                    table_parts,
                    sql_insert,
                )
                .await?
                {
                    WritableTargetLookup::Found {
                        status,
                        effective_parts,
                        options,
                    } => Ok((*status, None, effective_parts, options)),
                    WritableTargetLookup::NotFound(error) => Err(error),
                },
            }
        };
        match lookup_result {
            Ok((status, resolved, effective_parts, lake_relation_options)) => {
                let status_clone = status.clone();
                match status.kind {
                    TableKind::Table {
                        columns,
                        location: Some(loc),
                        format,
                        partition_by,
                        properties,
                        ..
                    } => {
                        let fmt = format.to_ascii_lowercase();
                        let lakehouse_table = if let Some(resolved) = resolved {
                            let catalog_table = resolved.execution.catalog_table.clone();
                            let write_exec =
                                resolved.execution.for_operation(LakehouseOperation::Write);
                            Some(
                                begin_table_access_and_install_credentials(
                                    &context,
                                    &catalog_table,
                                    None,
                                    write_exec,
                                    TableAccessPurpose::DataWrite,
                                    resolved.initial_credentials,
                                )
                                .await?,
                            )
                        } else {
                            resolve_write_lakehouse_table(
                                &context,
                                manager.as_ref(),
                                &effective_parts,
                            )
                            .await?
                        };
                        op.catalog_state.pin_insert_target(
                            SiteId(site),
                            CachedWriteTableTarget {
                                status: status_clone,
                                lakehouse_table: lakehouse_table.clone(),
                                effective_parts: effective_parts.clone(),
                                lake_relation_options,
                            },
                        );
                        let (cols, parts, live_props) =
                            if let Some((refreshed_cols, refreshed_parts, refreshed_props)) =
                                infer_lake_path_metadata_with_ctx(
                                    &context,
                                    &state,
                                    &config,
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
                            Arc::new(Schema::new(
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
                            let view_path = src
                                .options
                                .iter()
                                .rev()
                                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                                .map(|(_, v)| v.clone());
                            if let Some(loc) = view_path {
                                let fmt = src.format.to_ascii_lowercase();
                                let (cols, parts, live_props) = if let Some((
                                    refreshed_cols,
                                    refreshed_parts,
                                    refreshed_props,
                                )) =
                                    infer_lake_path_metadata_with_ctx(
                                        &context,
                                        &state,
                                        &config,
                                        &fmt,
                                        &loc,
                                        None,
                                        &[],
                                    )
                                    .await
                                {
                                    let cols = if refreshed_cols.is_empty() {
                                        columns
                                    } else {
                                        merge_refreshed_target_columns(
                                            refreshed_cols,
                                            &columns,
                                            config.case_sensitive,
                                        )
                                    };
                                    (cols, refreshed_parts, refreshed_props)
                                } else {
                                    (columns, Vec::new(), Vec::new())
                                };
                                let schema = (!cols.is_empty()).then(|| {
                                    Arc::new(Schema::new(
                                        cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                                    ))
                                });
                                let partition_columns =
                                    parts.iter().map(|p| p.column.clone()).collect();
                                return Ok(ResolvedInsertTargetMeta {
                                    format: fmt,
                                    columns: cols,
                                    schema,
                                    partition_by: parts,
                                    partition_columns,
                                    live_properties: live_props,
                                    has_existing_target: true,
                                    is_temp_view: true,
                                    unwritable_reason: None,
                                    not_found_error: None,
                                });
                            } else {
                                unwritable_reason =
                                    Some("temporary view source has no path option".to_string());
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
                }
            }
            Err(error) => {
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
