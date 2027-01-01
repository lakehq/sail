// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    DataFusionError, Result as DataFusionResult, plan_datafusion_err, plan_err,
};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::input::{InputAlignmentContext, align_input_to_table_columns};
use crate::services::command::write::insert::normalize::resolve_dataframe_sink_mode;
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, PreparedTableDataWrite, StreamingWriterRequest, build_streaming_writer,
};
use crate::services::command::write::insert::table::format_path::{
    FormatPathWriteRequest, execute_format_path_table_write,
};
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::replace::{
    ReplaceMatchingContext, prepare_replace_matching_input,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata_with_ctx, merge_refreshed_target_columns,
    resolve_writable_table_or_lake_relation, resolve_write_lakehouse_table,
};
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};

pub(crate) async fn execute_positional_insert_table(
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
                    is_insert: true,
                },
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
            return plan_err!("table does not have a writable location");
        }
    };
    let insert_base_mode = match plan.base_sink_mode {
        SinkMode::ErrorIfExists | SinkMode::IgnoreIfExists => SinkMode::Append,
        other => other,
    };
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), &effective_table_parts)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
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
    let merge_schema = pre_analyzed.merge_schema;
    let format_caps = lake_write_capabilities(context, &format);
    let (input, target_columns) = if format_caps.replace_using
        && let SinkMode::OverwriteUsing { columns, .. } = &sink_mode
    {
        let rm_ctx = ReplaceMatchingContext {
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
        target_columns: &target_columns,
        mode: &align_mode,
        resolved_partitions: &empty_parts,
        format: &format,
        case_sensitive: config.case_sensitive,
        ansi_mode: config.ansi_mode,
        session_timezone: &config.session_timezone,
        extra_tail_columns: &replace_on_originals,
        pre_analyzed,
    };
    let (aligned, identity_to_track) = align_input_to_table_columns(&align_ctx, input)?;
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
            options: insert_overwrite_options,
            partition_by: table_parts_cols,
            lakehouse_table,
            sql_insert: true,
            identity_columns_to_track: identity_to_track,
            overwrite_static_partition: Vec::new(),
            cluster_by: None,
            metadata_only: false,
        },
    )
    .await
}
