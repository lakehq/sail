// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::{DataFusionError, Result as DataFusionResult, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode};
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
    PlannedInsertMode, PreparedTableDataWrite, StreamingWriterRequest, build_streaming_writer,
    parse_cluster_by_identifiers, validate_write_options_before_create,
};
use crate::services::command::write::insert::table::format_path::{
    FormatPathWriteRequest, execute_format_path_table_write,
};
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::replace::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata_with_ctx, merge_refreshed_target_columns,
    resolve_write_lakehouse_table,
};
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};

pub(crate) async fn execute_existing_table_save(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    save_mode: Option<SaveMode>,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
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
                FormatPathWriteRequest {
                    input,
                    format,
                    path_part: path_part.clone(),
                    base_sink_mode: plan.base_sink_mode,
                    partition_by: plan.partition_by,
                    options: plan.options,
                    is_insert: false,
                },
                pre_analyzed,
            )
            .await;
        }
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let existing_table = match manager.get_table(&table_parts).await {
        Ok(status) => Some(status),
        Err(CatalogError::NotFound(_, _)) => None,
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    if matches!(save_mode, Some(SaveMode::IgnoreIfExists)) && existing_table.is_some() {
        return Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))));
    }
    let Some(status) = existing_table.as_ref() else {
        return plan_err!("target table {} does not exist", table_parts.join("."));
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
        return plan_err!("target table does not have a writable location");
    };

    let existing_format_lowercase = existing_fmt.to_ascii_lowercase();
    let existing_caps = lake_write_capabilities(context, &existing_format_lowercase);
    let lakehouse_table = resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    if matches!(save_mode, Some(SaveMode::Overwrite)) && existing_caps.in_place_table_replace {
        validate_write_options_before_create(
            context,
            state,
            config,
            &existing_format_lowercase,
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
                    &existing_format_lowercase,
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
        let overwrite_schema = pre_analyzed.overwrite_schema;
        let merge_schema = pre_analyzed.merge_schema;
        let has_selective_overwrite = pre_analyzed.has_selective_overwrite
            || pre_analyzed.replace_where.is_some()
            || pre_analyzed.replace_on.is_some()
            || pre_analyzed.replace_using.is_some();
        let raw_input_schema = input.schema();
        let (mut effective_sink_mode, replace_on_originals) =
            if overwrite_schema && !has_selective_overwrite {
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
        let (aligned_input, identity_to_track) = if overwrite_schema && !has_selective_overwrite {
            (input, Vec::new())
        } else {
            let (pre_input, effective_cols) =
                if let SinkMode::OverwriteUsing { columns, .. } = &effective_sink_mode {
                    let rm_ctx = ReplaceMatchingContext {
                        session_ctx: context,
                        state,
                        config,
                        format: &existing_format_lowercase,
                        target_columns: &live_cols,
                        table_properties: &live_props,
                        partition_by: &live_parts,
                        columns,
                        by_name: true,
                        sql_insert: false,
                        merge_schema,
                    };
                    prepare_replace_matching_input(&rm_ctx, input)?
                } else {
                    (input, live_cols)
                };
            let (aligned, tracked) = align_delta_save_as_table_input(
                context,
                config,
                pre_input,
                &effective_cols,
                merge_schema,
                pre_analyzed.replace_where.is_some(),
                &replace_on_originals,
                pre_analyzed,
            )?;
            if let SinkMode::OverwriteUsing {
                columns,
                case_sensitive,
                source_keys,
            } = &mut effective_sink_mode
            {
                *source_keys = capture_replace_using_source_keys_aligned(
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
            DeltaConstraintEnforcementContext {
                context,
                config,
                state,
                format: &existing_format_lowercase,
                path: existing_loc,
                sink_mode: &effective_sink_mode,
                table_props: existing_props,
                lakehouse_table: lakehouse_table.clone(),
            },
            aligned_input,
            pre_analyzed,
        )
        .await?;
        let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input: aligned_input,
                format: existing_format_lowercase,
                path: existing_loc.clone(),
                mode: effective_sink_mode,
                table_properties: existing_props.clone(),
                options: plan.options,
                partition_by: out_parts,
                lakehouse_table,
                sql_insert: false,
                identity_columns_to_track: identity_to_track,
                overwrite_static_partition: Vec::new(),
                cluster_by: write_cluster_by,
                metadata_only: false,
            },
        )
        .await;
    }

    // Existing-table Append (preserving provider validation, Iceberg by-name alignment, and
    // Delta constraint enforcement).
    validate_write_options_before_create(
        context,
        state,
        config,
        &existing_format_lowercase,
        existing_props,
        &plan.options,
        false,
    )?;
    let iceberg_merge_schema = pre_analyzed.merge_schema;
    let input = if matches!(save_mode, Some(SaveMode::Append))
        && existing_caps.staged_table_replace
        && !iceberg_merge_schema
        && !existing_cols.is_empty()
    {
        let target_cols = if let Some((refreshed_cols, _, _)) = infer_lake_path_metadata_with_ctx(
            context,
            state,
            config,
            &existing_format_lowercase,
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
        let by_name_mode = PlannedInsertMode::InsertByName { overwrite: false };
        let align_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &target_cols,
            mode: &by_name_mode,
            resolved_partitions: &empty_parts,
            format: &existing_format_lowercase,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: &[],
            pre_analyzed,
        };
        let (aligned, _) = align_input_to_table_columns(&align_ctx, input)?;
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
        DeltaConstraintEnforcementContext {
            context,
            config,
            state,
            format: &existing_format_lowercase,
            path: existing_loc,
            sink_mode: &effective_sink_mode,
            table_props: existing_props,
            lakehouse_table: lakehouse_table.clone(),
        },
        input,
        pre_analyzed,
    )
    .await?;
    let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input,
            format: existing_format_lowercase,
            path: existing_loc.clone(),
            mode: effective_sink_mode,
            table_properties: existing_props.clone(),
            options: save_options,
            partition_by: existing_parts.clone(),
            lakehouse_table,
            sql_insert: false,
            identity_columns_to_track: Vec::new(),
            overwrite_static_partition: Vec::new(),
            cluster_by: write_cluster_by,
            metadata_only: false,
        },
    )
    .await
}
