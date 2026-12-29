// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::{DataFusionError, ScalarValue};
use sail_catalog::manager::CatalogManager;
use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus, TableKind};
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::partition_write::format_partition_scalar_value;

use crate::config::ServicePlanConfig;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::constraint::enforce_delta_write_constraints;
use crate::services::command::write::input::{
    align_delta_save_as_table_input, align_input_to_table_columns,
};
use crate::services::command::write::insert::normalize::{
    find_option_ci, has_replace_matching_options, resolve_dataframe_sink_mode,
    resolve_insert_overwrite_mode_from_analyzed,
};
use crate::services::command::write::insert::path::align_delta_path_input_case_insensitive;
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, PreparedTableDataWrite, TableDataSemantics, build_streaming_writer,
    build_streaming_writer_full, build_streaming_writer_with_cluster,
    build_streaming_writer_with_identities, parse_cluster_by_identifiers,
    validate_write_options_before_create,
};
use crate::services::command::write::partition::{
    ResolvedInsertPartitions, resolve_insert_partition_clause,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata, infer_lake_path_metadata_with_ctx, merge_refreshed_target_columns,
    resolve_writable_table_or_lake_relation, resolve_write_lakehouse_table,
};

/// Executes a data write targeting an existing catalog table, temporary view source, or
/// format-qualified path using pre-analyzed write metadata and zero runtime re-parsing.
pub(crate) async fn execute_table_data_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    match plan.semantics {
        TableDataSemantics::SqlInsert => {
            execute_sql_insert_table(context, config, task_ctx, state, input, plan, pre_analyzed)
                .await
        }
        TableDataSemantics::PositionalInsert => {
            execute_positional_insert_table(
                context,
                config,
                task_ctx,
                state,
                input,
                plan,
                pre_analyzed,
            )
            .await
        }
        TableDataSemantics::NameAlignedWrite => {
            execute_name_aligned_table_write(
                context,
                config,
                task_ctx,
                state,
                input,
                plan,
                pre_analyzed,
            )
            .await
        }
        TableDataSemantics::ExistingTableSave { ref save_mode } => {
            let save_mode = save_mode.clone();
            execute_existing_table_save(
                context,
                config,
                task_ctx,
                state,
                input,
                plan,
                save_mode,
                pre_analyzed,
            )
            .await
        }
    }
}

async fn execute_sql_insert_table(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    let mode = plan.mode;
    let overwrite = matches!(
        &mode,
        PlannedInsertMode::InsertByPosition { overwrite: true }
            | PlannedInsertMode::InsertByName { overwrite: true }
            | PlannedInsertMode::InsertByColumns {
                overwrite: true,
                ..
            }
    );

    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            let raw_input_schema = input.schema();
            let inferred =
                infer_lake_path_metadata(context, state, config, &format, path_part).await;
            let format_caps =
                crate::services::command::write::lake_write_capabilities(context, &format);
            let pre_replace_on = if matches!(&mode, PlannedInsertMode::ReplaceOn { .. }) {
                if !format_caps.replace_on {
                    return Err(DataFusionError::Plan(
                        "REPLACE ON requires a Delta table".to_string(),
                    ));
                }
                let ro = pre_analyzed.replace_on.as_ref().ok_or_else(|| {
                    DataFusionError::Plan("missing pre-analyzed REPLACE ON condition".to_string())
                })?;
                Some((
                    SinkMode::OverwriteOn {
                        condition: Box::new(
                            sail_common_datafusion::logical_expr::ExprWithSource::new(
                                ro.expr.clone(),
                                ro.source.clone(),
                            ),
                        ),
                        case_sensitive: config.case_sensitive,
                        predicate_columns: ro.originals.len(),
                    },
                    ro.originals.clone(),
                ))
            } else {
                None
            };
            let extra_tail = pre_replace_on
                .as_ref()
                .map(|(_, orig)| orig.as_slice())
                .unwrap_or(&[]);
            let (aligned_input, partition_by, table_props, identity_to_track, resolved_parts) =
                if let Some((target_columns, part_by, props)) = inferred {
                    let resolved_parts = resolve_insert_partition_clause(
                        context,
                        config,
                        &pre_analyzed.static_partitions,
                        &format,
                        &target_columns,
                        &part_by,
                        false,
                    )?;
                    let (input, target_columns) = if format_caps.replace_using
                        && let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode
                    {
                        let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                            session_ctx: context,
                            state,
                            config,
                            format: &format,
                            target_columns: &target_columns,
                            table_properties: &props,
                            partition_by: &part_by,
                            columns,
                            by_name: *by_name,
                            sql_insert: true,
                            merge_schema: false,
                        };
                        crate::services::replace_matching::prepare_replace_matching_input(
                            &rm_ctx, input,
                        )?
                    } else {
                        (input, target_columns)
                    };
                    let (aligned, tracked) = align_input_to_table_columns(
                        context,
                        config,
                        input,
                        &target_columns,
                        &mode,
                        &resolved_parts,
                        &format,
                        config.case_sensitive,
                        config.ansi_mode,
                        &config.session_timezone,
                        extra_tail,
                        pre_analyzed,
                    )?;
                    (aligned, part_by, props, tracked, resolved_parts)
                } else {
                    (
                        input,
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                        ResolvedInsertPartitions {
                            static_values: Vec::new(),
                        },
                    )
                };
            let sink_mode = if let Some((sm, _)) = pre_replace_on {
                sm
            } else if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
                if !format_caps.replace_using {
                    return Err(DataFusionError::Plan(
                        "REPLACE USING requires a Delta table".to_string(),
                    ));
                }
                let source_keys = if *by_name {
                    crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                        columns,
                        raw_input_schema.as_ref(),
                        aligned_input.schema().as_ref(),
                        config.case_sensitive,
                    )?
                } else {
                    Vec::new()
                };
                SinkMode::OverwriteUsing {
                    columns: columns.clone(),
                    case_sensitive: config.case_sensitive,
                    source_keys,
                }
            } else {
                resolve_insert_overwrite_mode_from_analyzed(
                    config,
                    overwrite,
                    pre_analyzed.replace_where.as_ref(),
                    &resolved_parts,
                )
            };
            let aligned_input = enforce_delta_write_constraints(
                context,
                config,
                state,
                aligned_input,
                &format,
                path_part,
                &sink_mode,
                &table_props,
                &[],
                None,
                pre_analyzed,
            )
            .await?;
            return build_streaming_writer_with_identities(
                context,
                state,
                config,
                aligned_input,
                format,
                path_part.clone(),
                sink_mode,
                table_props,
                Vec::new(),
                partition_by,
                None,
                true,
                identity_to_track,
            )
            .await;
        }
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let (status, effective_table_parts, lake_relation_options) =
        resolve_writable_table_or_lake_relation(context, manager.as_ref(), &table_parts, true)
            .await?;
    if matches!(
        status.kind,
        TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }
    ) && !pre_analyzed.static_partitions.is_empty()
    {
        return Err(DataFusionError::NotImplemented(
            "PARTITION for writes to temporary views".to_string(),
        ));
    }
    let (format, path, mut target_columns, mut partition_by, table_props, mut extra_options) =
        match status.kind {
            TableKind::Table {
                columns,
                location: Some(loc),
                format,
                partition_by,
                properties,
                ..
            } => (
                format.to_ascii_lowercase(),
                loc,
                columns,
                partition_by,
                properties,
                Vec::new(),
            ),
            TableKind::TemporaryView {
                columns,
                source: Some(src),
                ..
            }
            | TableKind::GlobalTemporaryView {
                columns,
                source: Some(src),
                ..
            } => {
                let path = src
                    .options
                    .iter()
                    .rev()
                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                    .map(|(_, v)| v.clone())
                    .ok_or_else(|| {
                        DataFusionError::Plan(
                            "temporary view source has no path option".to_string(),
                        )
                    })?;
                (
                    src.format.to_ascii_lowercase(),
                    path,
                    columns,
                    Vec::new(),
                    Vec::new(),
                    src.options,
                )
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "target table does not have a writable location".to_string(),
                ));
            }
        };
    extra_options.extend(lake_relation_options);
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), &effective_table_parts).await;
    if let Some((refreshed_cols, refreshed_parts, _)) = infer_lake_path_metadata_with_ctx(
        context,
        state,
        config,
        &format,
        &path,
        lakehouse_table.clone(),
        &table_props,
    )
    .await
    {
        if !refreshed_cols.is_empty() {
            target_columns = merge_refreshed_target_columns(
                refreshed_cols,
                &target_columns,
                config.case_sensitive,
            );
        }
        if !refreshed_parts.is_empty() {
            partition_by = refreshed_parts;
        }
    } else if target_columns.is_empty()
        && let Ok(registry) = context.extension::<DataSourceRegistry>()
        && let Ok(ds) = registry.get_data_source(&format)
        && let Ok(Some((inferred_schema, inferred_parts))) = ds
            .infer_file_table_schema(
                state,
                SourceInfo {
                    paths: vec![path.clone()],
                    lakehouse_table: lakehouse_table.clone(),
                    schema: None,
                    constraints: Default::default(),
                    partition_by: Vec::new(),
                    bucket_by: None,
                    sort_order: Vec::new(),
                    options: Vec::new(),
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                },
            )
            .await
    {
        target_columns = inferred_schema
            .fields()
            .iter()
            .map(|field| TableColumnStatus {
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
                is_partition: inferred_parts
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(field.name())),
                is_bucket: false,
                is_cluster: false,
            })
            .collect();
        if partition_by.is_empty() && !inferred_parts.is_empty() {
            partition_by =
                sail_common_datafusion::catalog::identity_partition_fields(&inferred_parts);
        }
    }

    let raw_input_schema = input.schema();
    let format_caps = crate::services::command::write::lake_write_capabilities(context, &format);
    let pre_replace_on = if matches!(&mode, PlannedInsertMode::ReplaceOn { .. }) {
        if !format_caps.replace_on {
            return Err(DataFusionError::Plan(
                "REPLACE ON requires a Delta table".to_string(),
            ));
        }
        let ro = pre_analyzed.replace_on.as_ref().ok_or_else(|| {
            DataFusionError::Plan("missing pre-analyzed REPLACE ON condition".to_string())
        })?;
        Some((
            SinkMode::OverwriteOn {
                condition: Box::new(sail_common_datafusion::logical_expr::ExprWithSource::new(
                    ro.expr.clone(),
                    ro.source.clone(),
                )),
                case_sensitive: config.case_sensitive,
                predicate_columns: ro.originals.len(),
            },
            ro.originals.clone(),
        ))
    } else {
        None
    };
    let extra_tail = pre_replace_on
        .as_ref()
        .map(|(_, orig)| orig.as_slice())
        .unwrap_or(&[]);
    let is_listing_table = context
        .extension::<DataSourceRegistry>()
        .ok()
        .and_then(|reg| reg.get_data_source(&format).ok())
        .is_some_and(|ds| ds.supports_registered_partitions());
    let resolved_parts = resolve_insert_partition_clause(
        context,
        config,
        &pre_analyzed.static_partitions,
        &format,
        &target_columns,
        &partition_by,
        is_listing_table,
    )?;
    let (input, target_columns) = if format_caps.replace_using
        && let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode
    {
        let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
            session_ctx: context,
            state,
            config,
            format: &format,
            target_columns: &target_columns,
            table_properties: &table_props,
            partition_by: &partition_by,
            columns,
            by_name: *by_name,
            sql_insert: true,
            merge_schema: false,
        };
        crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
    } else {
        (input, target_columns)
    };
    let (aligned_input, identity_to_track) = align_input_to_table_columns(
        context,
        config,
        input,
        &target_columns,
        &mode,
        &resolved_parts,
        &format,
        config.case_sensitive,
        config.ansi_mode,
        &config.session_timezone,
        extra_tail,
        pre_analyzed,
    )?;
    let (sink_mode, overwrite_static_partition) = if let Some((sm, _)) = pre_replace_on {
        (sm, Vec::new())
    } else if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
        if !format_caps.replace_using {
            return Err(DataFusionError::Plan(
                "REPLACE USING requires a Delta table".to_string(),
            ));
        }
        let source_keys = if *by_name {
            crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                columns,
                raw_input_schema.as_ref(),
                aligned_input.schema().as_ref(),
                config.case_sensitive,
            )?
        } else {
            Vec::new()
        };
        (
            SinkMode::OverwriteUsing {
                columns: columns.clone(),
                case_sensitive: config.case_sensitive,
                source_keys,
            },
            Vec::new(),
        )
    } else if is_listing_table {
        resolve_listing_insert_overwrite_mode(
            config,
            overwrite,
            &pre_analyzed.static_partitions,
            &resolved_parts,
            &target_columns,
            &partition_by,
        )?
    } else {
        let sm = resolve_insert_overwrite_mode_from_analyzed(
            config,
            overwrite,
            pre_analyzed.replace_where.as_ref(),
            &resolved_parts,
        );
        (sm, Vec::new())
    };
    let aligned_input = enforce_delta_write_constraints(
        context,
        config,
        state,
        aligned_input,
        &format,
        &path,
        &sink_mode,
        &table_props,
        &extra_options,
        lakehouse_table.clone(),
        pre_analyzed,
    )
    .await?;
    build_streaming_writer_full(
        context,
        state,
        config,
        aligned_input,
        format,
        path,
        sink_mode,
        table_props,
        extra_options,
        partition_by,
        lakehouse_table,
        true,
        identity_to_track,
        overwrite_static_partition,
        None,
    )
    .await
}

async fn execute_positional_insert_table(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            return execute_format_path_table_write(
                context,
                config,
                state,
                input,
                format,
                path_part.clone(),
                plan.base_sink_mode,
                plan.partition_by,
                plan.options,
                true,
                pre_analyzed,
            )
            .await;
        }
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let (status, effective_table_parts, lake_relation_options) =
        resolve_writable_table_or_lake_relation(context, manager.as_ref(), &table_parts, true)
            .await?;
    let mut effective_options = plan.options;
    effective_options.extend(lake_relation_options);
    let (format, path, target_columns, table_parts_cols, table_props) = match status.kind {
        TableKind::Table {
            columns,
            location: Some(loc),
            format,
            partition_by,
            properties,
            ..
        } => (
            format.to_ascii_lowercase(),
            loc,
            columns,
            partition_by,
            properties,
        ),
        TableKind::TemporaryView {
            columns,
            source: Some(src),
            ..
        }
        | TableKind::GlobalTemporaryView {
            columns,
            source: Some(src),
            ..
        } => {
            let path = src
                .options
                .iter()
                .rev()
                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                .map(|(_, v)| v.clone())
                .ok_or_else(|| {
                    DataFusionError::Plan("temporary view source has no path option".to_string())
                })?;
            effective_options.extend(src.options);
            (
                src.format.to_ascii_lowercase(),
                path,
                columns,
                Vec::new(),
                Vec::new(),
            )
        }
        _ => {
            return Err(DataFusionError::Plan(
                "table does not have a writable location".to_string(),
            ));
        }
    };
    let insert_base_mode = match plan.base_sink_mode {
        SinkMode::ErrorIfExists | SinkMode::IgnoreIfExists => SinkMode::Append,
        other => other,
    };
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), &effective_table_parts).await;
    let (target_columns, live_table_props) = if let Some((refreshed_cols, _, refreshed_props)) =
        infer_lake_path_metadata_with_ctx(
            context,
            state,
            config,
            &format,
            &path,
            lakehouse_table.clone(),
            &table_props,
        )
        .await
    {
        let mut merged_props = table_props.clone();
        merged_props.extend(refreshed_props);
        let cols = if refreshed_cols.is_empty() {
            target_columns
        } else {
            merge_refreshed_target_columns(refreshed_cols, &target_columns, config.case_sensitive)
        };
        (cols, merged_props)
    } else {
        (target_columns, table_props.clone())
    };
    let raw_input_schema = input.schema();
    let insert_overwrite_options: Vec<(String, String)> = effective_options
        .iter()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("replaceWhere") && !k.eq_ignore_ascii_case("replace_where")
        })
        .cloned()
        .collect();
    let (sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
        insert_base_mode,
        pre_analyzed,
        raw_input_schema.as_ref(),
        false,
        config.case_sensitive,
    );
    let merge_schema = find_option_ci(&insert_overwrite_options, &["mergeSchema", "merge_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let format_caps = crate::services::command::write::lake_write_capabilities(context, &format);
    let (input, target_columns) = if format_caps.replace_using
        && let SinkMode::OverwriteUsing { columns, .. } = &sink_mode
    {
        let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
            session_ctx: context,
            state,
            config,
            format: &format,
            target_columns: &target_columns,
            table_properties: &live_table_props,
            partition_by: &table_parts_cols,
            columns,
            by_name: false,
            sql_insert: false,
            merge_schema,
        };
        crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
    } else {
        (input, target_columns)
    };
    let empty_parts = ResolvedInsertPartitions {
        static_values: Vec::new(),
    };
    let (aligned, identity_to_track) = align_input_to_table_columns(
        context,
        config,
        input,
        &target_columns,
        &PlannedInsertMode::InsertByPosition { overwrite: false },
        &empty_parts,
        &format,
        config.case_sensitive,
        config.ansi_mode,
        &config.session_timezone,
        &replace_on_originals,
        pre_analyzed,
    )?;
    let aligned = enforce_delta_write_constraints(
        context,
        config,
        state,
        aligned,
        &format,
        &path,
        &sink_mode,
        &table_props,
        &insert_overwrite_options,
        lakehouse_table.clone(),
        pre_analyzed,
    )
    .await?;
    build_streaming_writer_with_identities(
        context,
        state,
        config,
        aligned,
        format,
        path,
        sink_mode,
        table_props,
        insert_overwrite_options,
        table_parts_cols,
        lakehouse_table,
        true,
        identity_to_track,
    )
    .await
}

async fn execute_name_aligned_table_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            let raw_input_schema = input.schema();
            let (sink_mode, _) = resolve_dataframe_sink_mode(
                plan.base_sink_mode,
                pre_analyzed,
                raw_input_schema.as_ref(),
                true,
                config.case_sensitive,
            );
            return build_streaming_writer(
                context,
                state,
                config,
                input,
                format,
                path_part.clone(),
                sink_mode,
                plan.table_properties,
                plan.options,
                plan.partition_by,
                None,
                false,
            )
            .await;
        }
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let (status, effective_table_parts, lake_relation_options) =
        resolve_writable_table_or_lake_relation(context, manager.as_ref(), &table_parts, false)
            .await?;
    let mut effective_options = plan.options;
    effective_options.extend(lake_relation_options);
    let (format, path, target_columns, table_parts_cols, table_props) = match status.kind {
        TableKind::Table {
            columns,
            location: Some(loc),
            format,
            partition_by,
            properties,
            ..
        } => (
            format.to_ascii_lowercase(),
            loc,
            columns,
            partition_by,
            properties,
        ),
        TableKind::TemporaryView {
            columns,
            source: Some(src),
            ..
        }
        | TableKind::GlobalTemporaryView {
            columns,
            source: Some(src),
            ..
        } => {
            let path = src
                .options
                .iter()
                .rev()
                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                .map(|(_, v)| v.clone())
                .ok_or_else(|| {
                    DataFusionError::Plan("temporary view source has no path option".to_string())
                })?;
            effective_options.extend(src.options);
            (
                src.format.to_ascii_lowercase(),
                path,
                columns,
                Vec::new(),
                Vec::new(),
            )
        }
        _ => {
            return Err(DataFusionError::Plan(
                "target table does not have a writable location".to_string(),
            ));
        }
    };
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), &effective_table_parts).await;
    let target_columns = if let Some((refreshed_cols, _, _)) = infer_lake_path_metadata_with_ctx(
        context,
        state,
        config,
        &format,
        &path,
        lakehouse_table.clone(),
        &table_props,
    )
    .await
    {
        if refreshed_cols.is_empty() {
            target_columns
        } else {
            merge_refreshed_target_columns(refreshed_cols, &target_columns, config.case_sensitive)
        }
    } else {
        target_columns
    };
    let raw_input_schema = input.schema();
    let (sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
        plan.base_sink_mode,
        pre_analyzed,
        raw_input_schema.as_ref(),
        true,
        config.case_sensitive,
    );
    let empty_parts = ResolvedInsertPartitions {
        static_values: Vec::new(),
    };
    let format_caps = crate::services::command::write::lake_write_capabilities(context, &format);
    let in_place_merge_schema = format_caps.in_place_table_replace
        && find_option_ci(&effective_options, &["mergeSchema", "merge_schema"])
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let (aligned, identity_to_track) = if in_place_merge_schema {
        align_delta_save_as_table_input(
            context,
            config,
            input,
            &target_columns,
            true,
            false,
            &replace_on_originals,
            pre_analyzed,
        )?
    } else if crate::services::command::write::is_lakehouse_format(context, &format) {
        align_input_to_table_columns(
            context,
            config,
            input,
            &target_columns,
            &PlannedInsertMode::InsertByName { overwrite: false },
            &empty_parts,
            &format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &replace_on_originals,
            pre_analyzed,
        )?
    } else {
        match align_input_to_table_columns(
            context,
            config,
            Arc::clone(&input),
            &target_columns,
            &PlannedInsertMode::InsertByName { overwrite: false },
            &empty_parts,
            &format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &replace_on_originals,
            pre_analyzed,
        ) {
            Ok(res) => res,
            Err(_) => align_input_to_table_columns(
                context,
                config,
                input,
                &target_columns,
                &PlannedInsertMode::InsertByPosition { overwrite: false },
                &empty_parts,
                &format,
                config.case_sensitive,
                config.ansi_mode,
                &config.session_timezone,
                &replace_on_originals,
                pre_analyzed,
            )?,
        }
    };
    let aligned = enforce_delta_write_constraints(
        context,
        config,
        state,
        aligned,
        &format,
        &path,
        &sink_mode,
        &table_props,
        &effective_options,
        lakehouse_table.clone(),
        pre_analyzed,
    )
    .await?;
    build_streaming_writer_with_identities(
        context,
        state,
        config,
        aligned,
        format,
        path,
        sink_mode,
        table_props,
        effective_options,
        table_parts_cols,
        lakehouse_table,
        false,
        identity_to_track,
    )
    .await
}

async fn execute_existing_table_save(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    save_mode: Option<SaveMode>,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            return execute_format_path_table_write(
                context,
                config,
                state,
                input,
                format,
                path_part.clone(),
                plan.base_sink_mode,
                plan.partition_by,
                plan.options,
                false,
                pre_analyzed,
            )
            .await;
        }
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let existing_table = manager.get_table(&table_parts).await.ok();
    if matches!(save_mode, Some(SaveMode::IgnoreIfExists)) && existing_table.is_some() {
        return Ok(Arc::new(EmptyExec::new(Arc::new(
            arrow_schema::Schema::empty(),
        ))));
    }
    let Some(status) = existing_table.as_ref() else {
        return Err(DataFusionError::Plan(format!(
            "target table {} does not exist",
            table_parts.join(".")
        )));
    };
    let TableKind::Table {
        columns: existing_cols,
        location: Some(existing_loc),
        format: existing_fmt,
        partition_by: existing_parts,
        properties: existing_props,
        ..
    } = &status.kind
    else {
        return Err(DataFusionError::Plan(
            "target table does not have a writable location".to_string(),
        ));
    };

    let existing_fmt_lower = existing_fmt.to_ascii_lowercase();
    let existing_caps =
        crate::services::command::write::lake_write_capabilities(context, &existing_fmt_lower);
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts).await;

    if matches!(save_mode, Some(SaveMode::Overwrite)) && existing_caps.in_place_table_replace {
        validate_write_options_before_create(
            context,
            state,
            config,
            &existing_fmt_lower,
            existing_props,
            &plan.options,
            false,
        )?;
        let (live_cols, live_parts, live_props) =
            if let Some((refreshed_cols, refreshed_parts, refreshed_props)) =
                infer_lake_path_metadata_with_ctx(
                    context,
                    state,
                    config,
                    &existing_fmt_lower,
                    existing_loc,
                    lakehouse_table.clone(),
                    existing_props,
                )
                .await
            {
                let mut merged_props = existing_props.clone();
                merged_props.extend(refreshed_props);
                (
                    if refreshed_cols.is_empty() {
                        existing_cols.clone()
                    } else {
                        refreshed_cols
                    },
                    if refreshed_parts.is_empty() {
                        existing_parts.clone()
                    } else {
                        refreshed_parts
                    },
                    merged_props,
                )
            } else {
                (
                    existing_cols.clone(),
                    existing_parts.clone(),
                    existing_props.clone(),
                )
            };
        let overwrite_schema =
            find_option_ci(&plan.options, &["overwriteSchema", "overwrite_schema"])
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let merge_schema = find_option_ci(&plan.options, &["mergeSchema", "merge_schema"])
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let has_replace_where =
            find_option_ci(&plan.options, &["replaceWhere", "replace_where"]).is_some();
        let raw_input_schema = input.schema();
        let (mut effective_sink_mode, replace_on_originals) = if overwrite_schema
            && !has_replace_where
            && !has_replace_matching_options(&plan.options)
        {
            (SinkMode::Overwrite, Vec::new())
        } else {
            resolve_dataframe_sink_mode(
                SinkMode::Overwrite,
                pre_analyzed,
                raw_input_schema.as_ref(),
                true,
                config.case_sensitive,
            )
        };
        let (aligned_input, identity_to_track) = if overwrite_schema
            && !has_replace_where
            && !has_replace_matching_options(&plan.options)
        {
            (input, Vec::new())
        } else {
            let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } =
                &effective_sink_mode
            {
                let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                    session_ctx: context,
                    state,
                    config,
                    format: &existing_fmt_lower,
                    target_columns: &live_cols,
                    table_properties: &live_props,
                    partition_by: &live_parts,
                    columns,
                    by_name: true,
                    sql_insert: false,
                    merge_schema,
                };
                crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
            } else {
                (input, live_cols)
            };
            let (aligned, tracked) = align_delta_save_as_table_input(
                context,
                config,
                pre_input,
                &effective_cols,
                merge_schema,
                has_replace_where,
                &replace_on_originals,
                pre_analyzed,
            )?;
            if let SinkMode::OverwriteUsing {
                columns,
                case_sensitive,
                source_keys,
            } = &mut effective_sink_mode
            {
                *source_keys =
                    crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                        columns,
                        raw_input_schema.as_ref(),
                        aligned.schema().as_ref(),
                        *case_sensitive,
                    )?;
            }
            (aligned, tracked)
        };
        let out_parts = if plan.partition_by.is_empty() {
            live_parts
        } else {
            plan.partition_by
        };
        let aligned_input = enforce_delta_write_constraints(
            context,
            config,
            state,
            aligned_input,
            &existing_fmt_lower,
            existing_loc,
            &effective_sink_mode,
            existing_props,
            &plan.options,
            lakehouse_table.clone(),
            pre_analyzed,
        )
        .await?;
        let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
        return build_streaming_writer_full(
            context,
            state,
            config,
            aligned_input,
            existing_fmt_lower,
            existing_loc.clone(),
            effective_sink_mode,
            existing_props.clone(),
            plan.options,
            out_parts,
            lakehouse_table,
            false,
            identity_to_track,
            Vec::new(),
            write_cluster_by,
        )
        .await;
    }

    // Existing-table Append (preserving provider validation, Iceberg by-name alignment, and
    // Delta constraint enforcement).
    validate_write_options_before_create(
        context,
        state,
        config,
        &existing_fmt_lower,
        existing_props,
        &plan.options,
        false,
    )?;
    let iceberg_merge_schema = find_option_ci(&plan.options, &["mergeSchema", "merge_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let input = if matches!(save_mode, Some(SaveMode::Append))
        && existing_caps.staged_table_replace
        && !iceberg_merge_schema
        && !existing_cols.is_empty()
    {
        let target_cols = if let Some((refreshed_cols, _, _)) = infer_lake_path_metadata_with_ctx(
            context,
            state,
            config,
            &existing_fmt_lower,
            existing_loc,
            lakehouse_table.clone(),
            existing_props,
        )
        .await
        {
            if refreshed_cols.is_empty() {
                existing_cols.clone()
            } else {
                merge_refreshed_target_columns(refreshed_cols, existing_cols, config.case_sensitive)
            }
        } else {
            existing_cols.clone()
        };
        let empty_parts = ResolvedInsertPartitions {
            static_values: Vec::new(),
        };
        let (aligned, _) = align_input_to_table_columns(
            context,
            config,
            input,
            &target_cols,
            &PlannedInsertMode::InsertByName { overwrite: false },
            &empty_parts,
            &existing_fmt_lower,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &[],
            pre_analyzed,
        )?;
        aligned
    } else {
        input
    };
    let save_options: Vec<(String, String)> = plan
        .options
        .into_iter()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("replaceWhere") && !k.eq_ignore_ascii_case("replace_where")
        })
        .collect();
    let effective_sink_mode = match plan.base_sink_mode {
        SinkMode::ErrorIfExists => SinkMode::Append,
        other => other,
    };
    let input = enforce_delta_write_constraints(
        context,
        config,
        state,
        input,
        &existing_fmt_lower,
        existing_loc,
        &effective_sink_mode,
        existing_props,
        &save_options,
        lakehouse_table.clone(),
        pre_analyzed,
    )
    .await?;
    let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
    build_streaming_writer_with_cluster(
        context,
        state,
        config,
        input,
        existing_fmt_lower,
        existing_loc.clone(),
        effective_sink_mode,
        existing_props.clone(),
        save_options,
        existing_parts.clone(),
        lakehouse_table,
        false,
        write_cluster_by,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn execute_format_path_table_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path_part: String,
    base_sink_mode: SinkMode,
    partition_by: Vec<CatalogPartitionField>,
    options: Vec<(String, String)>,
    is_insert: bool,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let raw_input_schema = input.schema();
    let format_caps = crate::services::command::write::lake_write_capabilities(context, &format);
    let inferred = if is_insert
        || ((format_caps.replace_on || format_caps.replace_using)
            && (has_replace_matching_options(&options)
                || find_option_ci(&options, &["replaceWhere", "replace_where"]).is_some()))
    {
        infer_lake_path_metadata(context, state, config, &format, &path_part).await
    } else {
        None
    };
    let (mut sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
        base_sink_mode,
        pre_analyzed,
        raw_input_schema.as_ref(),
        !is_insert,
        config.case_sensitive,
    );
    let merge_schema = find_option_ci(&options, &["mergeSchema", "merge_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let (aligned_input, effective_part_by, table_props, identity_to_track) = if is_insert
        && let Some((target_columns, part_by, props)) = inferred
    {
        let (pre_input, effective_cols) =
            if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
                let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                    session_ctx: context,
                    state,
                    config,
                    format: &format,
                    target_columns: &target_columns,
                    table_properties: &props,
                    partition_by: &part_by,
                    columns,
                    by_name: false,
                    sql_insert: false,
                    merge_schema,
                };
                crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
            } else {
                (input, target_columns)
            };
        let empty_parts = ResolvedInsertPartitions {
            static_values: Vec::new(),
        };
        let (aligned, tracked) = align_input_to_table_columns(
            context,
            config,
            pre_input,
            &effective_cols,
            &PlannedInsertMode::InsertByPosition { overwrite: false },
            &empty_parts,
            &format,
            config.case_sensitive,
            config.ansi_mode,
            &config.session_timezone,
            &replace_on_originals,
            pre_analyzed,
        )?;
        (
            aligned,
            if partition_by.is_empty() {
                part_by
            } else {
                partition_by
            },
            props,
            tracked,
        )
    } else if let Some((target_columns, part_by, props)) = inferred {
        if matches!(
            sink_mode,
            SinkMode::OverwriteOn { .. } | SinkMode::OverwriteUsing { .. }
        ) {
            let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } =
                &sink_mode
            {
                let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                    session_ctx: context,
                    state,
                    config,
                    format: &format,
                    target_columns: &target_columns,
                    table_properties: &props,
                    partition_by: &part_by,
                    columns,
                    by_name: true,
                    sql_insert: false,
                    merge_schema,
                };
                crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
            } else {
                (input, target_columns)
            };
            let (aligned, tracked) = align_delta_save_as_table_input(
                context,
                config,
                pre_input,
                &effective_cols,
                merge_schema,
                true,
                &replace_on_originals,
                pre_analyzed,
            )?;
            if let SinkMode::OverwriteUsing {
                columns,
                case_sensitive,
                source_keys,
            } = &mut sink_mode
            {
                *source_keys =
                    crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                        columns,
                        raw_input_schema.as_ref(),
                        aligned.schema().as_ref(),
                        *case_sensitive,
                    )?;
            }
            (aligned, part_by, props, tracked)
        } else {
            let aligned = align_delta_path_input_case_insensitive(
                input,
                &target_columns,
                &replace_on_originals,
            )?;
            (aligned, partition_by, Vec::new(), Vec::new())
        }
    } else {
        (input, partition_by, Vec::new(), Vec::new())
    };
    let aligned_input = enforce_delta_write_constraints(
        context,
        config,
        state,
        aligned_input,
        &format,
        &path_part,
        &sink_mode,
        &table_props,
        &options,
        None,
        pre_analyzed,
    )
    .await?;
    build_streaming_writer_with_identities(
        context,
        state,
        config,
        aligned_input,
        format,
        path_part,
        sink_mode,
        table_props,
        options,
        effective_part_by,
        None,
        is_insert,
        identity_to_track,
    )
    .await
}

fn resolve_listing_insert_overwrite_mode(
    config: &ServicePlanConfig,
    overwrite: bool,
    partition: &[(String, Option<ScalarValue>)],
    resolved_partitions: &ResolvedInsertPartitions,
    target_columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
) -> datafusion_common::Result<(SinkMode, Vec<(String, String)>)> {
    if !overwrite {
        return Ok((SinkMode::Append, Vec::new()));
    }
    let has_dynamic = partition.iter().any(|(_, v)| v.is_none());
    if has_dynamic
        || (partition.is_empty() && config.dynamic_partition_overwrite && !partition_by.is_empty())
    {
        return Ok((SinkMode::OverwritePartitions, Vec::new()));
    }
    let mut overwrite_static_partition = Vec::new();
    for (col_idx, _, scalar) in &resolved_partitions.static_values {
        let target_field = target_columns[*col_idx].field();
        let formatted = format_partition_scalar_value(
            &target_field,
            scalar,
            Some(&config.session_timezone),
            config.ansi_mode,
        )?;
        overwrite_static_partition.push((target_field.name().clone(), formatted));
    }
    if config.dynamic_partition_overwrite
        && !partition_by.is_empty()
        && overwrite_static_partition.len() < partition_by.len()
    {
        return Ok((SinkMode::OverwritePartitions, Vec::new()));
    }
    Ok((SinkMode::Overwrite, overwrite_static_partition))
}
