// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    DataFusionError, Result as DataFusionResult, not_impl_err, plan_datafusion_err, plan_err,
};
use sail_catalog::manager::CatalogManager;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, TableColumnStatus, TableKind, identity_partition_fields,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_data_source::listing::partition_write::format_partition_scalar_value;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::input::{InputAlignmentContext, align_input_to_table_columns};
use crate::services::command::write::insert::normalize::resolve_insert_overwrite_mode_from_analyzed;
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, PreparedTableDataWrite, StreamingWriterRequest, build_catalog_file_commit,
    build_streaming_writer,
};
use crate::services::command::write::partition::{
    ResolvedInsertPartitions, resolve_insert_partition_clause,
};
use crate::services::command::write::replace::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata, infer_lake_path_metadata_pinned, merge_refreshed_target_columns,
    resolve_writable_table_or_lake_relation, resolve_write_lakehouse_table,
};
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};

pub(crate) async fn execute_sql_insert_table(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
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
            let format_caps = lake_write_capabilities(context, &format);
            let pre_replace_on = if matches!(&mode, PlannedInsertMode::ReplaceOn { .. }) {
                if !format_caps.replace_on {
                    return plan_err!("REPLACE ON requires a Delta table");
                }
                let ro = pre_analyzed.replace_on.as_ref().ok_or_else(|| {
                    plan_datafusion_err!("missing pre-analyzed REPLACE ON condition")
                })?;
                Some((
                    SinkMode::OverwriteOn {
                        condition: Box::new(ExprWithSource::new(
                            ro.expression.clone(),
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
                        let rm_ctx = ReplaceMatchingContext {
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
                        prepare_replace_matching_input(&rm_ctx, input)?
                    } else {
                        (input, target_columns)
                    };
                    let align_ctx = InputAlignmentContext {
                        context,
                        config,
                        target_columns: &target_columns,
                        mode: &mode,
                        resolved_partitions: &resolved_parts,
                        format: &format,
                        case_sensitive: config.case_sensitive,
                        ansi_mode: config.ansi_mode,
                        session_timezone: &config.session_timezone,
                        extra_tail_columns: extra_tail,
                        pre_analyzed,
                    };
                    let (aligned, tracked) = align_input_to_table_columns(&align_ctx, input)?;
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
                    return plan_err!("REPLACE USING requires a Delta table");
                }
                let source_keys = if *by_name {
                    capture_replace_using_source_keys_aligned(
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
                DeltaConstraintEnforcementContext {
                    context,
                    config,
                    state,
                    format: &format,
                    path: path_part,
                    sink_mode: &sink_mode,
                    table_props: &table_props,
                    lakehouse_table: None,
                },
                aligned_input,
                pre_analyzed,
            )
            .await?;
            return build_streaming_writer(
                context,
                state,
                config,
                StreamingWriterRequest {
                    input: aligned_input,
                    format,
                    path: path_part.clone(),
                    mode: sink_mode,
                    table_properties: table_props,
                    options: Vec::new(),
                    partition_by,
                    lakehouse_table: None,
                    sql_insert: true,
                    identity_columns_to_track: identity_to_track,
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
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let (status, effective_table_parts, lake_relation_options, cached_lakehouse) =
        if let Some(cached) = plan.cached_target {
            (
                cached.status,
                cached.effective_parts,
                cached.lake_relation_options,
                Some(cached.lakehouse_table),
            )
        } else {
            let (status, effective_table_parts, lake_relation_options) =
                resolve_writable_table_or_lake_relation(
                    context,
                    manager.as_ref(),
                    &table_parts,
                    true,
                )
                .await?;
            (status, effective_table_parts, lake_relation_options, None)
        };
    if matches!(
        status.kind,
        TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }
    ) && !pre_analyzed.static_partitions.is_empty()
    {
        return not_impl_err!("PARTITION for writes to temporary views");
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
            } => {
                if let Ok(registry) = context.extension::<DataSourceRegistry>() {
                    registry.get_data_source(&format)?;
                }
                (
                    format.to_ascii_lowercase(),
                    loc,
                    columns,
                    partition_by,
                    properties,
                    Vec::new(),
                )
            }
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
                        plan_datafusion_err!("temporary view source has no path option")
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
                return plan_err!("target table does not have a writable location");
            }
        };
    extra_options.extend(lake_relation_options);
    let lakehouse_table = match cached_lakehouse {
        Some(cached) => cached,
        None => resolve_write_lakehouse_table(context, manager.as_ref(), &effective_table_parts)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
    };
    if let Some((refreshed_cols, refreshed_parts, _)) = infer_lake_path_metadata_pinned(
        context,
        state,
        config,
        &format,
        &path,
        lakehouse_table.clone(),
        &table_props,
        pre_analyzed.snapshot_pins.clone(),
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
            partition_by = identity_partition_fields(&inferred_parts);
        }
    }

    let raw_input_schema = input.schema();
    let format_caps = lake_write_capabilities(context, &format);
    let pre_replace_on = if matches!(&mode, PlannedInsertMode::ReplaceOn { .. }) {
        if !format_caps.replace_on {
            return plan_err!("REPLACE ON requires a Delta table");
        }
        let ro = pre_analyzed
            .replace_on
            .as_ref()
            .ok_or_else(|| plan_datafusion_err!("missing pre-analyzed REPLACE ON condition"))?;
        Some((
            SinkMode::OverwriteOn {
                condition: Box::new(ExprWithSource::new(
                    ro.expression.clone(),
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
        let rm_ctx = ReplaceMatchingContext {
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
        prepare_replace_matching_input(&rm_ctx, input)?
    } else {
        (input, target_columns)
    };
    let align_ctx = InputAlignmentContext {
        context,
        config,
        target_columns: &target_columns,
        mode: &mode,
        resolved_partitions: &resolved_parts,
        format: &format,
        case_sensitive: config.case_sensitive,
        ansi_mode: config.ansi_mode,
        session_timezone: &config.session_timezone,
        extra_tail_columns: extra_tail,
        pre_analyzed,
    };
    let (aligned_input, identity_to_track) = align_input_to_table_columns(&align_ctx, input)?;
    let (sink_mode, overwrite_static_partition) = if let Some((sm, _)) = pre_replace_on {
        (sm, Vec::new())
    } else if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
        if !format_caps.replace_using {
            return plan_err!("REPLACE USING requires a Delta table");
        }
        let source_keys = if *by_name {
            capture_replace_using_source_keys_aligned(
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
            &resolved_parts,
            &target_columns,
            &partition_by,
            &table_props,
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
        DeltaConstraintEnforcementContext {
            context,
            config,
            state,
            format: &format,
            path: &path,
            sink_mode: &sink_mode,
            table_props: &table_props,
            lakehouse_table: lakehouse_table.clone(),
        },
        aligned_input,
        pre_analyzed,
    )
    .await?;
    let mut static_partition_filter = vec![None; partition_by.len()];
    for (col_idx, _, scalar) in &resolved_parts.static_values {
        let target_field = target_columns[*col_idx].field();
        if let Some(pos) = partition_by.iter().position(|p| {
            if config.case_sensitive {
                p.column == target_field.name().as_str()
            } else {
                p.column.eq_ignore_ascii_case(target_field.name())
            }
        }) {
            let formatted = format_partition_scalar_value(
                &target_field,
                scalar,
                Some(&config.session_timezone),
                config.ansi_mode,
            )?;
            static_partition_filter[pos] = Some(formatted);
        }
    }
    let catalog_commit = build_catalog_file_commit(
        context,
        manager.as_ref(),
        &effective_table_parts,
        &format,
        &path,
        &partition_by,
        true,
        static_partition_filter,
        None,
    )?;
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input: aligned_input,
            format,
            path,
            mode: sink_mode,
            table_properties: table_props,
            options: extra_options,
            partition_by,
            lakehouse_table,
            sql_insert: true,
            identity_columns_to_track: identity_to_track,
            overwrite_static_partition,
            cluster_by: None,
            metadata_only: false,
            catalog_commit,
            snapshot_pins: pre_analyzed.snapshot_pins.clone(),
            delta_retry_validation_error: None,
        },
    )
    .await
}

pub(crate) fn table_property_listing_overwrite_mode(
    table_props: &[(String, String)],
) -> DataFusionResult<Option<bool>> {
    let mut last_value: Option<&str> = None;
    for (key, value) in table_props {
        if key.eq_ignore_ascii_case("option.partitionOverwriteMode")
            || key.eq_ignore_ascii_case("option.partition_overwrite_mode")
        {
            last_value = Some(value.as_str());
        }
    }
    match last_value.map(str::trim) {
        None => Ok(None),
        Some(value) if value.eq_ignore_ascii_case("dynamic") => Ok(Some(true)),
        Some(value) if value.eq_ignore_ascii_case("static") => Ok(Some(false)),
        Some(other) => plan_err!("Invalid partitionOverwriteMode: {other}"),
    }
}

fn resolve_listing_insert_overwrite_mode(
    config: &ServicePlanConfig,
    overwrite: bool,
    resolved_partitions: &ResolvedInsertPartitions,
    target_columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
    table_props: &[(String, String)],
) -> DataFusionResult<(SinkMode, Vec<(String, String)>)> {
    if !overwrite {
        return Ok((SinkMode::Append, Vec::new()));
    }
    let dynamic_overwrite = table_property_listing_overwrite_mode(table_props)?
        .unwrap_or(config.dynamic_partition_overwrite);
    let mut overwrite_static_partition = Vec::new();
    for part in partition_by {
        let Some((col_idx, _, scalar)) =
            resolved_partitions
                .static_values
                .iter()
                .find(|(col_idx, _, _)| {
                    let name = target_columns[*col_idx].name.as_str();
                    if config.case_sensitive {
                        name == part.column
                    } else {
                        spark_case_insensitive_name_eq(name, &part.column)
                    }
                })
        else {
            continue;
        };
        let target_field = target_columns[*col_idx].field();
        let formatted = format_partition_scalar_value(
            &target_field,
            scalar,
            Some(&config.session_timezone),
            config.ansi_mode,
        )?;
        overwrite_static_partition.push((target_field.name().clone(), formatted));
    }
    if dynamic_overwrite
        && !partition_by.is_empty()
        && overwrite_static_partition.len() < partition_by.len()
    {
        return Ok((SinkMode::OverwritePartitions, Vec::new()));
    }
    Ok((SinkMode::Overwrite, overwrite_static_partition))
}
