// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::Result as DataFusionResult;
use sail_common_datafusion::catalog::CatalogPartitionField;
use sail_common_datafusion::datasource::SinkMode;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::input::{
    InputAlignmentContext, align_delta_save_as_table_input, align_input_to_table_columns,
};
use crate::services::command::write::insert::normalize::resolve_dataframe_sink_mode;
use crate::services::command::write::insert::path::align_delta_path_input_case_insensitive;
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, StreamingWriterRequest, build_streaming_writer,
};
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::replace::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};
use crate::services::command::write::target::infer_lake_path_metadata;
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};

pub(crate) struct FormatPathWriteRequest {
    pub input: Arc<dyn ExecutionPlan>,
    pub format: String,
    pub path_part: String,
    pub base_sink_mode: SinkMode,
    pub partition_by: Vec<CatalogPartitionField>,
    pub options: Vec<(String, String)>,
    pub is_insert: bool,
}

pub(crate) async fn execute_format_path_table_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    state: &SessionState,
    request: FormatPathWriteRequest,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let FormatPathWriteRequest {
        input,
        format,
        path_part,
        base_sink_mode,
        partition_by,
        options,
        is_insert,
    } = request;
    let raw_input_schema = input.schema();
    let format_caps = lake_write_capabilities(context, &format);
    let has_selective_overwrite = pre_analyzed.has_selective_overwrite
        || pre_analyzed.replace_where.is_some()
        || pre_analyzed.replace_on.is_some()
        || pre_analyzed.replace_using.is_some();
    let inferred = if is_insert
        || ((format_caps.replace_on || format_caps.replace_using) && has_selective_overwrite)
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
    let merge_schema = pre_analyzed.merge_schema;
    let (aligned_input, effective_part_by, table_props, identity_to_track) =
        if is_insert && let Some((target_columns, part_by, props)) = inferred {
            let (pre_input, effective_cols) =
                if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
                    let rm_ctx = ReplaceMatchingContext {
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
                    prepare_replace_matching_input(&rm_ctx, input)?
                } else {
                    (input, target_columns)
                };
            let empty_parts = ResolvedInsertPartitions {
                static_values: Vec::new(),
            };
            let align_mode = PlannedInsertMode::InsertByPosition { overwrite: false };
            let align_ctx = InputAlignmentContext {
                context,
                config,
                target_columns: &effective_cols,
                mode: &align_mode,
                resolved_partitions: &empty_parts,
                format: &format,
                case_sensitive: config.case_sensitive,
                ansi_mode: config.ansi_mode,
                session_timezone: &config.session_timezone,
                extra_tail_columns: &replace_on_originals,
                pre_analyzed,
            };
            let (aligned, tracked) = align_input_to_table_columns(&align_ctx, pre_input)?;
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
                let (pre_input, effective_cols) =
                    if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
                        let rm_ctx = ReplaceMatchingContext {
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
                        prepare_replace_matching_input(&rm_ctx, input)?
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
                    *source_keys = capture_replace_using_source_keys_aligned(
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
        DeltaConstraintEnforcementContext {
            context,
            config,
            state,
            format: &format,
            path: &path_part,
            sink_mode: &sink_mode,
            table_props: &table_props,
            lakehouse_table: None,
        },
        aligned_input,
        pre_analyzed,
    )
    .await?;
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input: aligned_input,
            format,
            path: path_part,
            mode: sink_mode,
            table_properties: table_props,
            options,
            partition_by: effective_part_by,
            lakehouse_table: None,
            sql_insert: is_insert,
            identity_columns_to_track: identity_to_track,
            overwrite_static_partition: Vec::new(),
            cluster_by: None,
            metadata_only: false,
            catalog_commit: None,
            snapshot_pins: pre_analyzed.snapshot_pins.clone(),
            delta_retry_validation_error: None,
        },
    )
    .await
}
