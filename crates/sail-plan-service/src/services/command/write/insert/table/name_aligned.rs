// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    DataFusionError, Result as DataFusionResult, plan_datafusion_err, plan_err,
};
use sail_catalog::manager::CatalogManager;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::input::{
    InputAlignmentContext, align_delta_save_as_table_input, align_input_to_table_columns,
};
use crate::services::command::write::insert::normalize::resolve_dataframe_sink_mode;
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, PreparedTableDataWrite, StreamingWriterRequest, build_catalog_file_commit,
    build_streaming_writer,
};
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::target::{
    infer_lake_path_metadata, infer_lake_path_metadata_pinned, merge_refreshed_target_columns,
    resolve_writable_table_or_lake_relation, resolve_write_lakehouse_table,
};
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_lakehouse_format, lake_write_capabilities,
};

pub(crate) async fn execute_name_aligned_table_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            let raw_input_schema = input.schema();
            let (sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
                plan.base_sink_mode,
                pre_analyzed,
                raw_input_schema.as_ref(),
                true,
                config.case_sensitive,
            );
            let inferred =
                infer_lake_path_metadata(context, state, config, &format, path_part).await;
            let (aligned_input, effective_parts, effective_props) =
                if let Some((target_columns, part_by, props)) = inferred {
                    let empty_parts = ResolvedInsertPartitions {
                        static_values: Vec::new(),
                    };
                    let by_name_mode = PlannedInsertMode::InsertByName { overwrite: false };
                    let align_ctx = InputAlignmentContext {
                        context,
                        config,
                        target_columns: &target_columns,
                        mode: &by_name_mode,
                        resolved_partitions: &empty_parts,
                        format: &format,
                        case_sensitive: config.case_sensitive,
                        ansi_mode: config.ansi_mode,
                        session_timezone: &config.session_timezone,
                        extra_tail_columns: &replace_on_originals,
                        pre_analyzed,
                    };
                    let (aligned, _) = align_input_to_table_columns(&align_ctx, input)?;
                    (
                        aligned,
                        if plan.partition_by.is_empty() {
                            part_by
                        } else {
                            plan.partition_by
                        },
                        if plan.table_properties.is_empty() {
                            props
                        } else {
                            plan.table_properties
                        },
                    )
                } else {
                    (input, plan.partition_by, plan.table_properties)
                };
            return build_streaming_writer(
                context,
                state,
                config,
                StreamingWriterRequest {
                    input: aligned_input,
                    format,
                    path: path_part.clone(),
                    mode: sink_mode,
                    table_properties: effective_props,
                    options: plan.options,
                    partition_by: effective_parts,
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
                    false,
                )
                .await?;
            (status, effective_table_parts, lake_relation_options, None)
        };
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
                .ok_or_else(|| plan_datafusion_err!("temporary view source has no path option"))?;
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
            return plan_err!("target table does not have a writable location");
        }
    };
    if !is_lakehouse_format(context, &format) && !plan.partition_by.is_empty() {
        let same_partitioning = plan.partition_by.len() == table_parts_cols.len()
            && plan.partition_by.iter().zip(table_parts_cols.iter()).all(
                |(requested, existing)| {
                    let names_match = if config.case_sensitive {
                        requested.column == existing.column
                    } else {
                        spark_case_insensitive_name_eq(&requested.column, &existing.column)
                    };
                    names_match && requested.transform == existing.transform
                },
            );
        if !same_partitioning {
            return plan_err!(
                "cannot specify a different partitioning when writing to an existing table"
            );
        }
    }
    let lakehouse_table = match cached_lakehouse {
        Some(cached) => cached,
        None => resolve_write_lakehouse_table(context, manager.as_ref(), &effective_table_parts)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
    };
    let target_columns = if let Some((refreshed_cols, _, _)) = infer_lake_path_metadata_pinned(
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
    let format_caps = lake_write_capabilities(context, &format);
    let in_place_merge_schema = format_caps.in_place_table_replace && pre_analyzed.merge_schema;
    let by_name_mode = PlannedInsertMode::InsertByName { overwrite: false };
    let by_pos_mode = PlannedInsertMode::InsertByPosition { overwrite: false };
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
    } else if is_lakehouse_format(context, &format) {
        let align_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &target_columns,
            mode: &by_name_mode,
            resolved_partitions: &empty_parts,
            format: &format,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: &replace_on_originals,
            pre_analyzed,
        };
        align_input_to_table_columns(&align_ctx, input)?
    } else {
        let by_name_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &target_columns,
            mode: &by_name_mode,
            resolved_partitions: &empty_parts,
            format: &format,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: &replace_on_originals,
            pre_analyzed,
        };
        match align_input_to_table_columns(&by_name_ctx, Arc::clone(&input)) {
            Ok(res) => res,
            Err(_) => {
                let by_pos_ctx = InputAlignmentContext {
                    mode: &by_pos_mode,
                    ..by_name_ctx
                };
                align_input_to_table_columns(&by_pos_ctx, input)?
            }
        }
    };
    let aligned = enforce_delta_write_constraints(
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
        aligned,
        pre_analyzed,
    )
    .await?;
    let catalog_commit = build_catalog_file_commit(
        context,
        manager.as_ref(),
        &effective_table_parts,
        &format,
        &path,
        &table_parts_cols,
        true,
        Vec::new(),
        None,
    )?;
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input: aligned,
            format,
            path,
            mode: sink_mode,
            table_properties: table_props,
            options: effective_options,
            partition_by: table_parts_cols,
            lakehouse_table,
            sql_insert: false,
            identity_columns_to_track: identity_to_track,
            overwrite_static_partition: Vec::new(),
            cluster_by: None,
            metadata_only: false,
            catalog_commit,
            snapshot_pins: pre_analyzed.snapshot_pins.clone(),
            delta_retry_validation_error: None,
        },
    )
    .await
}
