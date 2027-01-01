// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    DataFusionError, Result as DataFusionResult, exec_datafusion_err, plan_datafusion_err,
};
use sail_catalog::command::{self, staged_lake_source_create_table_info};
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::lakehouse::{
    DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget, LakehouseCapability,
    LakehouseCreateRequest, ResolveLakehouseTableRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions};
use sail_catalog::storage_credentials::{
    install_create_plan_storage_credentials, install_replacement_storage_credentials,
};
use sail_common::table::{CreateTableMode, SaveMode, has_path_or_location};
use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
    TableAccessCleanup, TableAccessCleanupGuard, TableKind, TableReplacement,
};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, SinkMode, TableDefinitionReplace,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{LakeSourceCreateTableColumn, WriteOutputKind};
use sail_common_datafusion::session::job::AccessCleanupExec;

use crate::config::ServicePlanConfig;
use crate::services::command::catalog::table::create::resolve_create_or_replace_location;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::delta_overwrite::{
    align_delta_overwrite_structs, datafusion_err_to_retry_validation_error,
    has_delta_txn_retry_options, validate_delta_v1_full_overwrite,
};
use crate::services::command::write::input::align_delta_save_as_table_input;
use crate::services::command::write::insert::normalize::find_option_ci;
use crate::services::command::write::insert::path::resolve_partition_columns_against_schema;
use crate::services::command::write::insert::sink::{
    PreparedTablePublication, StreamingWriterRequest, build_catalog_file_commit,
    build_streaming_writer, filter_create_table_properties, normalize_cluster_by_paths,
    validate_write_options_before_create,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata_with_ctx, resolve_write_lakehouse_table,
};
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_lakehouse_format, lake_output_schema, lake_write_capabilities,
};

/// Executes unified table creation or replacement with initial query data publication (CTAS,
/// RTAS, `WriteTo.create/replace/createOrReplace`, and rewritten `saveAsTable`).
pub(crate) async fn execute_table_publication(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTablePublication,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    let definition = plan.definition;
    let manager = task_ctx.extension::<CatalogManager>()?;
    let initial_format = definition
        .file_format
        .as_deref()
        .unwrap_or(&config.default_table_file_format)
        .to_ascii_lowercase();
    if let Some(delta_path) = manager
        .delta_table_path(&table_parts)
        .await
        .map_err(|e| plan_datafusion_err!("{e}"))?
    {
        let sink_mode = match definition.mode {
            CreateTableMode::Create => SinkMode::ErrorIfExists,
            CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
            CreateTableMode::Replace | CreateTableMode::CreateOrReplace => SinkMode::Overwrite,
        };
        let path_format = table_parts
            .first()
            .map(|part| part.to_ascii_lowercase())
            .unwrap_or(initial_format);
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format: path_format,
                path: delta_path.to_string(),
                mode: sink_mode,
                table_properties: definition.properties,
                options: definition.options,
                partition_by: definition.partition_by,
                lakehouse_table: None,
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by: None,
                metadata_only: false,
                catalog_commit: None,
                snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                delta_retry_validation_error: None,
            },
        )
        .await;
    }

    // Check existing table or view conflicts before resolving managed locations or writing files.
    let existing_table = match manager.get_table(&table_parts).await {
        Ok(status) => Some(status),
        Err(CatalogError::NotFound(_, _)) => None,
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    let format = if let Some(explicit) = definition.file_format.as_deref() {
        explicit.to_ascii_lowercase()
    } else if definition.mode.is_replace()
        && let Some(TableKind::Table { format, .. }) = existing_table.as_ref().map(|t| &t.kind)
        && !format.is_empty()
    {
        format.to_ascii_lowercase()
    } else {
        config.default_table_file_format.to_ascii_lowercase()
    };
    let format_caps = lake_write_capabilities(context, &format);

    let mut raw_properties = definition.properties;
    let mut explicit_location = definition
        .location
        .clone()
        .or_else(|| find_option_ci(&definition.options, &["path"]).map(str::to_string));
    if let Some(index) = raw_properties.iter().position(|(k, _)| k == "location") {
        let (_, loc) = raw_properties.remove(index);
        if is_lakehouse_format(context, &format) {
            explicit_location.get_or_insert(loc);
        }
    }
    if explicit_location
        .as_ref()
        .is_some_and(|path| path.trim().is_empty())
    {
        return Err(DataFusionError::Plan(
            "table path cannot be empty".to_string(),
        ));
    }
    let registered_file_create = !plan.from_append
        && !is_lakehouse_format(context, &format)
        && context
            .extension::<DataSourceRegistry>()
            .ok()
            .and_then(|r| r.get_data_source(&format).ok())
            .is_some_and(|ds| ds.supports_registered_partitions())
        && manager
            .resolve_fully_qualified_object_name(&table_parts)
            .ok()
            .and_then(|fqn| manager.tracks_file_partitions(&fqn).ok())
            .unwrap_or(false);
    if let Some(existing) = existing_table.as_ref() {
        if definition.mode == CreateTableMode::CreateIfNotExists {
            let empty_schema = if plan.empty_result {
                Arc::new(arrow_schema::Schema::empty())
            } else {
                lake_output_schema(context, &format, WriteOutputKind::CreateTableAsSelect)
            };
            return Ok(Arc::new(EmptyExec::new(empty_schema)));
        }
        if registered_file_create && definition.mode == CreateTableMode::Create {
            return Err(DataFusionError::External(Box::new(
                CatalogError::AlreadyExists(CatalogObject::Table, existing.name.clone()),
            )));
        }
        if definition.mode.is_replace()
            && !format_caps.in_place_table_replace
            && !format_caps.staged_table_replace
            && let Some(requested) = explicit_location.as_deref()
            && let TableKind::Table {
                location: Some(existing_loc),
                ..
            } = &existing.kind
            && !crate::services::command::catalog::table::create::same_write_location(
                context,
                &format,
                requested,
                existing_loc,
            )
            .map_err(|e| DataFusionError::Plan(e.to_string()))?
        {
            return Err(DataFusionError::NotImplemented(
                "relocating an existing table during replacement".to_string(),
            ));
        }
    } else {
        if definition.mode == CreateTableMode::CreateIfNotExists {
            match manager.get_view(&table_parts).await {
                Ok(_) => {
                    let empty_schema = if plan.empty_result {
                        Arc::new(arrow_schema::Schema::empty())
                    } else {
                        lake_output_schema(context, &format, WriteOutputKind::CreateTableAsSelect)
                    };
                    return Ok(Arc::new(EmptyExec::new(empty_schema)));
                }
                Err(CatalogError::NotFound(_, _) | CatalogError::NotSupported(_)) => {}
                Err(err) => return Err(DataFusionError::External(Box::new(err))),
            }
        }
        if registered_file_create && definition.mode == CreateTableMode::Create {
            match manager.get_view(&table_parts).await {
                Ok(view) => {
                    return Err(DataFusionError::External(Box::new(
                        CatalogError::AlreadyExists(CatalogObject::View, view.name),
                    )));
                }
                Err(CatalogError::NotFound(_, _) | CatalogError::NotSupported(_)) => {}
                Err(err) => return Err(DataFusionError::External(Box::new(err))),
            }
        }
        if definition.mode == CreateTableMode::Replace {
            let formatted = table_parts
                .iter()
                .map(|part| format!("`{}`", part.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            return Err(DataFusionError::Plan(format!(
                "[TABLE_OR_VIEW_NOT_FOUND] The table or view {formatted} cannot be found"
            )));
        }
    }

    let location = resolve_create_or_replace_location(
        context,
        manager.as_ref(),
        config,
        &table_parts,
        explicit_location.as_deref(),
        definition.mode.is_replace(),
    )
    .await
    .map_err(|e| plan_datafusion_err!("{e}"))?;

    let is_iceberg = format.eq_ignore_ascii_case("iceberg");
    let is_delta = format.eq_ignore_ascii_case("delta");
    let schema = input.schema();
    let columns: Vec<CreateTableColumnOptions> = schema
        .fields()
        .iter()
        .map(|f| {
            let field = if is_iceberg || is_delta {
                sail_common_datafusion::schema::nullable_query_field(f)
            } else {
                f.as_ref().clone()
            };
            CreateTableColumnOptions {
                metadata: field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }
        })
        .collect();

    let partition_by = resolve_partition_columns_against_schema(
        definition.partition_by,
        schema.as_ref(),
        config.case_sensitive,
    )?;
    let cluster_by = normalize_cluster_by_paths(definition.cluster_by)?;

    let mut properties =
        filter_create_table_properties(context, &format, raw_properties, &definition.options);
    if format_caps.staged_table_replace
        && let Some(comment) = definition.comment.as_ref()
    {
        properties.retain(|(k, _)| k != "comment");
        properties.push(("comment".to_string(), comment.clone()));
    }
    let mut pub_options = definition.options;
    if definition.location.is_some() {
        pub_options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
    }
    validate_write_options_before_create(
        context,
        state,
        config,
        &format,
        &properties,
        &pub_options,
        definition.mode.is_replace() && !plan.from_v1_save,
    )?;

    if definition.mode == CreateTableMode::CreateIfNotExists {
        match manager.get_table(&table_parts).await {
            Ok(_) => {
                let empty_schema = if plan.empty_result {
                    Arc::new(Schema::empty())
                } else {
                    lake_output_schema(context, &format, WriteOutputKind::CreateTableAsSelect)
                };
                return Ok(Arc::new(EmptyExec::new(empty_schema)));
            }
            Err(CatalogError::NotFound(_, _)) => {}
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        }
    }

    let create_options = CreateTableOptions {
        columns,
        comment: definition.comment.clone(),
        constraints: Vec::new(),
        location: Some(location.clone()),
        format: format.clone(),
        partition_by: partition_by.clone(),
        sort_by: definition.sort_by.clone(),
        bucket_by: definition.bucket_by.clone(),
        cluster_by: cluster_by.clone(),
        mode: definition.mode,
        properties: properties.clone(),
        is_external: if plan.empty_result {
            definition.external || explicit_location.is_some()
        } else {
            definition.external
                || explicit_location.is_some()
                || has_path_or_location(definition.location.as_deref(), &pub_options)
        },
        is_write_precondition: true,
    };

    let mut access_cleanups = TableAccessCleanupGuard::default();

    let planned_create = if !definition.mode.is_replace()
        && let Ok(fqn) = manager.resolve_fully_qualified_object_name(&table_parts)
    {
        match manager
            .plan_lakehouse_create(
                &fqn,
                LakehouseCreateRequest {
                    catalog_table: fqn.clone(),
                    options: create_options.clone(),
                },
            )
            .await
        {
            Ok(mut create_plan) => {
                if let Some(cleanup) =
                    install_create_plan_storage_credentials(context, &fqn, &mut create_plan)
                        .await
                        .map_err(|e| exec_datafusion_err!("{e}"))?
                {
                    access_cleanups.push(cleanup);
                }
                Some((fqn, create_plan))
            }
            Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => None,
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        }
    } else {
        None
    };

    if format_caps.staged_table_replace {
        let is_iceberg_rest = planned_create.as_ref().is_some_and(|(_, cp)| {
            matches!(
                cp.table.execution.commit,
                CommitAuthority::IcebergRestCommit
            )
        }) || (definition.mode.is_replace()
            && manager
                .resolve_fully_qualified_object_name(&table_parts)
                .ok()
                .and_then(|fqn| {
                    let cat = fqn.first()?;
                    manager.catalog_capabilities(cat).ok()
                })
                .is_some_and(|caps| {
                    caps.contains(&LakehouseCapability::CatalogManagedCreate)
                        && caps.contains(&LakehouseCapability::CredentialVending)
                }));
        let supports_catalog_managed_ctas = planned_create.as_ref().is_some_and(|(_, cp)| {
            let cat = &cp.table.execution.catalog_provider_id.0;
            manager.catalog_capabilities(cat).ok().is_some_and(|caps| {
                if is_iceberg_rest {
                    manager
                        .catalog_vended_credentials_enabled(cat)
                        .unwrap_or(false)
                        && caps.contains(&LakehouseCapability::CredentialVending)
                        && caps.contains(&LakehouseCapability::CatalogManagedCreate)
                } else {
                    caps.contains(&LakehouseCapability::CatalogManagedCreate)
                }
            })
        });
        let supports_staged_ctas = if !definition.mode.is_replace()
            && supports_catalog_managed_ctas
            && is_iceberg
            && is_iceberg_rest
        {
            let layers = vec![
                OptionLayer::TablePropertyList {
                    items: properties.clone(),
                },
                OptionLayer::OptionList {
                    items: pub_options.clone(),
                },
            ];
            context
                .extension::<DataSourceRegistry>()
                .ok()
                .and_then(|r| r.get_lake_source_if_supported(&format).ok().flatten())
                .map(|ls| ls.supports_staged_ctas(state, &layers))
                .transpose()?
                .unwrap_or(false)
        } else {
            false
        };
        let stage_iceberg_write = is_iceberg
            && (definition.mode.is_replace()
                || (supports_catalog_managed_ctas
                    && create_options.bucket_by.is_none()
                    && (!is_iceberg_rest || supports_staged_ctas)));
        if stage_iceberg_write {
            let mut stage_options = create_options.clone();
            if !definition.mode.is_replace() {
                stage_options.mode =
                    if !is_iceberg_rest && definition.mode == CreateTableMode::CreateIfNotExists {
                        CreateTableMode::CreateIfNotExists
                    } else {
                        CreateTableMode::Create
                    };
            }
            if existing_table.is_none() && explicit_location.is_none() && is_iceberg_rest {
                stage_options.location = None;
            }
            let allow_none = !definition.mode.is_replace()
                || (is_iceberg_rest
                    && existing_table.is_none()
                    && definition.mode == CreateTableMode::CreateOrReplace);
            let staged_result = stage_iceberg_table_replacement(
                context,
                manager.as_ref(),
                &table_parts,
                stage_options,
                definition.mode.is_replace(),
                allow_none,
            )
            .await;
            let staged_opt = match staged_result {
                Ok(opt) => opt,
                Err(err)
                    if definition.mode == CreateTableMode::CreateIfNotExists
                        && is_already_exists_error(&err) =>
                {
                    match manager.get_table(&table_parts).await {
                        Ok(_) => {
                            let empty_schema = if plan.empty_result {
                                Arc::new(Schema::empty())
                            } else {
                                lake_output_schema(
                                    context,
                                    &format,
                                    WriteOutputKind::CreateTableAsSelect,
                                )
                            };
                            return Ok(Arc::new(EmptyExec::new(empty_schema)));
                        }
                        Err(CatalogError::NotFound(_, _)) => return Err(err),
                        Err(e) => return Err(DataFusionError::External(Box::new(e))),
                    }
                }
                Err(err) => return Err(err),
            };
            if let Some((replacement, lakehouse_table, out_path, cleanup)) = staged_opt {
                if let Some(c) = cleanup {
                    access_cleanups.push(c);
                }
                let save_mode = if plan.from_append {
                    SaveMode::Append
                } else {
                    match definition.mode {
                        CreateTableMode::Create => SaveMode::ErrorIfExists,
                        CreateTableMode::CreateIfNotExists => SaveMode::IgnoreIfExists,
                        CreateTableMode::Replace | CreateTableMode::CreateOrReplace => {
                            SaveMode::Overwrite
                        }
                    }
                };
                let writer = build_streaming_writer(
                    context,
                    state,
                    config,
                    StreamingWriterRequest {
                        input,
                        format,
                        path: out_path,
                        mode: SinkMode::ReplaceTable {
                            replacement: Box::new(replacement),
                            mode: save_mode,
                            replace_metadata: definition.mode.is_replace(),
                            case_sensitive: config.case_sensitive,
                        },
                        table_properties: properties,
                        options: pub_options,
                        partition_by,
                        lakehouse_table,
                        sql_insert: false,
                        identity_columns_to_track: Vec::new(),
                        overwrite_static_partition: Vec::new(),
                        cluster_by,
                        metadata_only: false,
                        catalog_commit: None,
                        snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                        delta_retry_validation_error: None,
                    },
                )
                .await?;
                return Ok(wrap_with_access_cleanups(writer, access_cleanups));
            }
        }
    }

    if format_caps.in_place_table_replace && definition.mode.is_replace() {
        let has_delta_ratified_commits = is_delta
            && manager
                .resolve_fully_qualified_object_name(&table_parts)
                .ok()
                .and_then(|fqn| {
                    manager
                        .has_lakehouse_capability(&fqn, LakehouseCapability::DeltaRatifiedCommits)
                        .ok()
                })
                .unwrap_or(false);
        if has_delta_ratified_commits
            && let Some((out_path, lakehouse_table, replacement)) =
                try_prepare_delta_in_place_replace(
                    manager.as_ref(),
                    &table_parts,
                    &format,
                    &create_options,
                    &properties,
                )
                .await?
        {
            let writer = build_streaming_writer(
                context,
                state,
                config,
                StreamingWriterRequest {
                    input,
                    format,
                    path: out_path,
                    mode: SinkMode::ReplaceTableDefinition(Box::new(replacement)),
                    table_properties: properties,
                    options: pub_options,
                    partition_by,
                    lakehouse_table: Some(lakehouse_table),
                    sql_insert: false,
                    identity_columns_to_track: Vec::new(),
                    overwrite_static_partition: Vec::new(),
                    cluster_by,
                    metadata_only: false,
                    catalog_commit: None,
                    snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                    delta_retry_validation_error: None,
                },
            )
            .await?;
            return Ok(wrap_with_access_cleanups(writer, access_cleanups));
        }
        if is_delta && !has_delta_ratified_commits {
            let mut stage_options = create_options.clone();
            if let Some(requested) = &explicit_location {
                stage_options.location = Some(requested.clone());
            } else if !stage_options.is_external
                && let Some(existing_loc) = existing_table.as_ref().and_then(|status| {
                    if let TableKind::Table { location, .. } = &status.kind {
                        location.clone()
                    } else {
                        None
                    }
                })
            {
                stage_options.location = Some(existing_loc);
            }
            let Some((replacement, lakehouse_table, out_path, cleanup)) =
                stage_iceberg_table_replacement(
                    context,
                    manager.as_ref(),
                    &table_parts,
                    stage_options,
                    true,
                    true,
                )
                .await?
            else {
                return Err(DataFusionError::External(Box::new(
                    CatalogError::UnsupportedCapability(
                        "atomic Delta table replacement".to_string(),
                    ),
                )));
            };
            if let Some(c) = cleanup {
                access_cleanups.push(c);
            }
            if plan.from_v1_save
                && config.dynamic_partition_overwrite
                && find_option_ci(
                    &pub_options,
                    &["partitionOverwriteMode", "partition_overwrite_mode"],
                )
                .is_none()
            {
                pub_options.push(("partitionOverwriteMode".to_string(), "dynamic".to_string()));
            }
            let replace_metadata = !plan.from_v1_save;
            let sink_mode = SinkMode::ReplaceTable {
                replacement: Box::new(replacement),
                mode: SaveMode::Overwrite,
                replace_metadata,
                case_sensitive: config.case_sensitive,
            };
            let mut effective_input = input;
            let mut identity_to_track = Vec::new();
            let mut retry_validation_error = pre_analyzed.delta_retry_validation_error.clone();
            if plan.from_v1_save && retry_validation_error.is_none() {
                let is_retry = has_delta_txn_retry_options(&pub_options);
                let original_input = is_retry.then(|| Arc::clone(&effective_input));
                let overwrite_schema =
                    find_option_ci(&pub_options, &["overwriteSchema", "overwrite_schema"])
                        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                let merge_schema = find_option_ci(&pub_options, &["mergeSchema", "merge_schema"])
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                let is_dynamic_overwrite = find_option_ci(
                    &pub_options,
                    &["partitionOverwriteMode", "partition_overwrite_mode"],
                )
                .map(|v| v.eq_ignore_ascii_case("dynamic"))
                .unwrap_or(config.dynamic_partition_overwrite);
                let prepared: DataFusionResult<(Arc<dyn ExecutionPlan>, Vec<String>)> = async {
                    if overwrite_schema && is_dynamic_overwrite && !partition_by.is_empty() {
                        return Err(plan_datafusion_err!(
                            "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode"
                        ));
                    }
                    let mut cur_input = effective_input;
                    let mut tracked = Vec::new();
                    if let Some((inferred_cols, inferred_parts, inferred_props)) =
                        infer_lake_path_metadata_with_ctx(
                            context,
                            state,
                            config,
                            &format,
                            &out_path,
                            lakehouse_table.clone(),
                            &properties,
                        )
                        .await
                        && !inferred_cols.is_empty()
                    {
                        if overwrite_schema {
                            let prop_dynamic = inferred_props
                                .iter()
                                .rev()
                                .find(|(k, _)| {
                                    k.eq_ignore_ascii_case("partitionOverwriteMode")
                                        || k.eq_ignore_ascii_case("partition_overwrite_mode")
                                })
                                .map(|(_, v)| v.eq_ignore_ascii_case("dynamic"))
                                .unwrap_or(is_dynamic_overwrite);
                            if prop_dynamic
                                && (!partition_by.is_empty() || !inferred_parts.is_empty())
                            {
                                return Err(plan_datafusion_err!(
                                    "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode"
                                ));
                            }
                        } else {
                            let original_schema = cur_input.schema();
                            validate_delta_v1_full_overwrite(
                                context,
                                original_schema.as_ref(),
                                &inferred_cols,
                                &inferred_props,
                                &pre_analyzed.check_constraints,
                                merge_schema,
                            )?;
                            let defaults_enabled = inferred_props.iter().any(|(k, v)| {
                                k.eq_ignore_ascii_case("delta.feature.allowColumnDefaults")
                                    && v.eq_ignore_ascii_case("supported")
                            });
                            let has_col_exprs = inferred_cols.iter().any(|c| {
                                c.generated_always_as.is_some()
                                    || c.identity.is_some()
                                    || (defaults_enabled && c.default.is_some())
                            });
                            if has_col_exprs || !pre_analyzed.check_constraints.is_empty() {
                                let (aligned, id_tracked) = align_delta_save_as_table_input(
                                    context,
                                    config,
                                    cur_input,
                                    &inferred_cols,
                                    merge_schema,
                                    false,
                                    &[],
                                    pre_analyzed,
                                )?;
                                cur_input = aligned;
                                tracked = id_tracked;
                            }
                            cur_input = align_delta_overwrite_structs(
                                config,
                                cur_input,
                                &inferred_cols,
                                merge_schema,
                            )?;
                        }
                        cur_input = enforce_delta_write_constraints(
                            DeltaConstraintEnforcementContext {
                                context,
                                config,
                                state,
                                format: &format,
                                path: &out_path,
                                sink_mode: &sink_mode,
                                table_props: &inferred_props,
                                lakehouse_table: lakehouse_table.clone(),
                            },
                            cur_input,
                            pre_analyzed,
                        )
                        .await?;
                    }
                    Ok((cur_input, tracked))
                }
                .await;
                match (prepared, original_input) {
                    (Ok((cur_input, tracked)), _) => {
                        effective_input = cur_input;
                        identity_to_track = tracked;
                    }
                    (Err(err), Some(orig)) => {
                        retry_validation_error =
                            Some(datafusion_err_to_retry_validation_error(err)?);
                        effective_input = orig;
                        identity_to_track = Vec::new();
                    }
                    (Err(err), None) => return Err(err),
                }
            }
            let writer = build_streaming_writer(
                context,
                state,
                config,
                StreamingWriterRequest {
                    input: effective_input,
                    format,
                    path: out_path,
                    mode: sink_mode,
                    table_properties: properties,
                    options: pub_options,
                    partition_by,
                    lakehouse_table,
                    sql_insert: false,
                    identity_columns_to_track: identity_to_track,
                    overwrite_static_partition: Vec::new(),
                    cluster_by,
                    metadata_only: false,
                    catalog_commit: None,
                    snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                    delta_retry_validation_error: retry_validation_error,
                },
            )
            .await?;
            return Ok(wrap_with_access_cleanups(writer, access_cleanups));
        }
    }

    let planned_create = if planned_create.is_some() {
        planned_create
    } else if let Ok(fqn) = manager.resolve_fully_qualified_object_name(&table_parts) {
        match manager
            .plan_lakehouse_create(
                &fqn,
                LakehouseCreateRequest {
                    catalog_table: fqn.clone(),
                    options: create_options.clone(),
                },
            )
            .await
        {
            Ok(mut create_plan) => {
                if let Some(cleanup) =
                    install_create_plan_storage_credentials(context, &fqn, &mut create_plan)
                        .await
                        .map_err(|e| exec_datafusion_err!("{e}"))?
                {
                    access_cleanups.push(cleanup);
                }
                Some((fqn, create_plan))
            }
            Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => None,
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        }
    } else {
        None
    };

    if is_lakehouse_format(context, &format)
        && let Some((_, ref create_plan)) = planned_create
        && let Some(staged) = create_plan.staged.as_deref().cloned()
    {
        let mut staged_create_options = create_options.clone();
        if let Some(loc) = create_plan.table.status.location.clone() {
            staged_create_options.location = Some(loc);
        }
        staged_create_options.properties = staged.properties.clone();
        let out_path = staged_create_options
            .location
            .clone()
            .unwrap_or_else(|| location.clone());
        let lakehouse_exec = create_plan
            .table
            .execution
            .for_operation(LakehouseOperation::Create);
        let staged_info = staged_lake_source_create_table_info(
            &staged_create_options,
            definition.mode.is_replace() && !plan.from_v1_save,
            create_plan.table.execution.clone(),
            &staged,
        )
        .map_err(|e| plan_datafusion_err!("{e}"))?;
        let writer = build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format,
                path: out_path,
                mode: SinkMode::CreateStagedTable {
                    info: Box::new(staged_info),
                    ignore_if_exists: definition.mode == CreateTableMode::CreateIfNotExists,
                },
                table_properties: staged.properties,
                options: pub_options,
                partition_by,
                lakehouse_table: Some(lakehouse_exec),
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by,
                metadata_only: false,
                catalog_commit: None,
                snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                delta_retry_validation_error: None,
            },
        )
        .await?;
        return Ok(wrap_with_access_cleanups(writer, access_cleanups));
    }

    let defer_file_table = registered_file_create
        && (definition.mode.is_replace()
            || planned_create.as_ref().is_none_or(|(_, create_plan)| {
                !manager
                    .catalog_vended_credentials_enabled(
                        &create_plan.table.execution.catalog_provider_id.0,
                    )
                    .unwrap_or(false)
            })
            || create_options.location.as_ref().is_some_and(|path| {
                url::Url::parse(path).map_or(true, |url| {
                    !matches!(
                        url.scheme().to_ascii_lowercase().as_str(),
                        "s3" | "s3a" | "s3n"
                    )
                })
            }));
    if defer_file_table {
        let existing = existing_table.is_some();
        let mut deferred_create = create_options.clone();
        if matches!(definition.mode, CreateTableMode::CreateIfNotExists) {
            deferred_create.mode = CreateTableMode::Create;
        }
        let replace_table_json = serde_json::to_string(&deferred_create).map_err(|e| {
            DataFusionError::Internal(format!("failed to serialize table creation options: {e}"))
        })?;
        let sink_mode = match definition.mode {
            CreateTableMode::Create | CreateTableMode::CreateIfNotExists => SinkMode::ErrorIfExists,
            CreateTableMode::Replace | CreateTableMode::CreateOrReplace => SinkMode::Overwrite,
        };
        let catalog_commit = build_catalog_file_commit(
            context,
            manager.as_ref(),
            &table_parts,
            &format,
            &location,
            &partition_by,
            existing,
            Vec::new(),
            Some(replace_table_json),
        )?;
        let lakehouse_table = if existing {
            resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
        } else {
            planned_create.as_ref().map(|(_, create_plan)| {
                create_plan
                    .table
                    .execution
                    .for_operation(LakehouseOperation::Write)
            })
        };
        let writer = build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format,
                path: location,
                mode: sink_mode,
                table_properties: properties,
                options: pub_options,
                partition_by,
                lakehouse_table,
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by,
                metadata_only: false,
                catalog_commit,
                snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                delta_retry_validation_error: None,
            },
        )
        .await?;
        return Ok(wrap_with_access_cleanups(writer, access_cleanups));
    }

    let mut create_options = create_options;
    let mut create_or_replace_new_iceberg = false;
    if is_iceberg
        && existing_table.is_none()
        && create_options.mode == CreateTableMode::CreateOrReplace
    {
        create_options.mode = CreateTableMode::Create;
        create_or_replace_new_iceberg = true;
    }
    let out_path = if let Some((_, ref create_plan)) = planned_create
        && let Some(planned_loc) = create_plan.table.status.location.clone()
        && create_options.location.as_deref() != Some(planned_loc.as_str())
    {
        create_options.location = Some(planned_loc.clone());
        planned_loc
    } else {
        location
    };
    let create_cmd = command::CatalogCommand::CreateTable {
        table: table_parts.clone(),
        options: create_options.clone(),
    };
    let out_format = format;
    let out_parts = partition_by;
    let out_props = properties.clone();
    let lakehouse_table = if let Some((_, ref create_plan)) = planned_create {
        let operation = if existing_table.is_none() {
            LakehouseOperation::Create
        } else {
            LakehouseOperation::Write
        };
        Some(create_plan.table.execution.for_operation(operation))
    } else if existing_table.is_some() {
        resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
    } else {
        None
    };
    let out_caps = lake_write_capabilities(context, &out_format);
    let sink_mode = if create_or_replace_new_iceberg {
        SinkMode::ErrorIfExists
    } else if out_caps.in_place_table_replace
        && (definition.mode.is_replace() || definition.comment.is_some())
    {
        SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
            columns: create_options
                .columns
                .iter()
                .map(LakeSourceCreateTableColumn::from)
                .collect(),
            comment: definition.comment,
            properties: properties.clone(),
            partition_by: out_parts.clone(),
            replace_metadata: true,
            existing_catalog_schema: None,
        }))
    } else if definition.mode.is_replace() {
        SinkMode::Overwrite
    } else {
        SinkMode::Append
    };
    let catalog_commit = build_catalog_file_commit(
        context,
        manager.as_ref(),
        &table_parts,
        &out_format,
        &out_path,
        &out_parts,
        true,
        Vec::new(),
        None,
    )?;
    let writer = build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input,
            format: out_format,
            path: out_path,
            mode: sink_mode,
            table_properties: out_props,
            options: pub_options,
            partition_by: out_parts,
            lakehouse_table,
            sql_insert: false,
            identity_columns_to_track: Vec::new(),
            overwrite_static_partition: Vec::new(),
            cluster_by,
            metadata_only: false,
            catalog_commit,
            snapshot_pins: pre_analyzed.snapshot_pins.clone(),
            delta_retry_validation_error: None,
        },
    )
    .await?;
    let precondition_schema = create_cmd
        .schema(context)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let precondition: Arc<dyn ExecutionPlan> = Arc::new(
        sail_physical_plan::catalog_command::CatalogCommandExec::new(
            create_cmd,
            precondition_schema,
        ),
    );
    let barrier: Arc<dyn ExecutionPlan> = Arc::new(sail_physical_plan::barrier::BarrierExec::new(
        vec![precondition],
        writer,
    ));
    Ok(wrap_with_access_cleanups(barrier, access_cleanups))
}

async fn try_prepare_delta_in_place_replace(
    manager: &CatalogManager,
    table_parts: &[String],
    format: &str,
    create_options: &CreateTableOptions,
    replace_properties: &[(String, String)],
) -> DataFusionResult<Option<(String, LakehouseExecutionContext, TableDefinitionReplace)>> {
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .map_err(|e| plan_datafusion_err!("{e}"))?;
    let status = match manager.get_table(&fqn).await {
        Ok(status) => status,
        Err(CatalogError::NotFound(_, _)) => return Ok(None),
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    let resolved = match manager
        .resolve_lakehouse_table(
            &fqn,
            ResolveLakehouseTableRequest {
                catalog_table: fqn.clone(),
                operation: LakehouseOperation::Write,
                requested_format: Some(LakehouseFormat::from_format_name(format)),
                options: Vec::new(),
            },
        )
        .await
    {
        Ok(resolved) => resolved,
        Err(
            CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::UnsupportedCapability(_)
            | CatalogError::InvalidNamespace(_),
        ) => return Ok(None),
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    let Some(plan) = manager
        .prepare_delta_in_place_replace(
            &fqn,
            DeltaInPlaceReplaceRequest {
                catalog_table: fqn.clone(),
                options: create_options.clone(),
                existing: Some(ExistingDeltaReplaceTarget {
                    status: Box::new(status),
                    execution: Box::new(resolved.execution),
                }),
            },
        )
        .await
        .map_err(|e| plan_datafusion_err!("{e}"))?
    else {
        return Ok(None);
    };
    let replacement = TableDefinitionReplace {
        columns: create_options
            .columns
            .iter()
            .map(LakeSourceCreateTableColumn::from)
            .collect(),
        comment: create_options.comment.clone(),
        properties: replace_properties.to_vec(),
        partition_by: create_options.partition_by.clone(),
        replace_metadata: true,
        existing_catalog_schema: plan.existing_catalog_schema,
    };
    Ok(Some((plan.location, plan.execution, replacement)))
}

fn wrap_with_access_cleanups(
    plan: Arc<dyn ExecutionPlan>,
    mut guard: TableAccessCleanupGuard,
) -> Arc<dyn ExecutionPlan> {
    let cleanups = guard.take();
    if cleanups.is_empty() {
        plan
    } else {
        Arc::new(AccessCleanupExec::new(plan, cleanups))
    }
}

fn is_already_exists_error(err: &DataFusionError) -> bool {
    match err {
        DataFusionError::External(ext) => ext
            .downcast_ref::<CatalogError>()
            .is_some_and(|ce| matches!(ce, CatalogError::AlreadyExists(_, _))),
        _ => err.to_string().contains("already exists"),
    }
}

type StagedReplacementResult = (
    TableReplacement,
    Option<LakehouseExecutionContext>,
    String,
    Option<TableAccessCleanup>,
);

async fn stage_iceberg_table_replacement(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
    create_options: CreateTableOptions,
    is_replace: bool,
    allow_none: bool,
) -> DataFusionResult<Option<StagedReplacementResult>> {
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .map_err(|e| plan_datafusion_err!("{e}"))?;
    let mut staged = match manager.stage_table_replacement(&fqn, create_options).await {
        Ok(Some(staged)) => staged,
        Ok(None) if allow_none => return Ok(None),
        Ok(None) => {
            return Err(DataFusionError::External(Box::new(
                CatalogError::UnsupportedCapability("atomic Iceberg table replacement".to_string()),
            )));
        }
        Err(CatalogError::UnsupportedCapability(_)) if !is_replace => return Ok(None),
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    let cleanup = install_replacement_storage_credentials(session_ctx, &fqn, &mut staged)
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    let replacement = staged.replacement;
    let lakehouse_table = replacement.authority.execution().cloned();
    let out_path = replacement.location.clone();
    Ok(Some((replacement, lakehouse_table, out_path, cleanup)))
}
