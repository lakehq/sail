// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::Result as DataFusionResult;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::datasource::SinkMode;
use sail_common_datafusion::streaming::event::schema::is_flow_event_schema;
use sail_physical_plan::streaming::source_adapter::StreamSourceAdapterExec;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::input::{
    DeltaSelectiveOverwriteContext, align_delta_save_as_table_input,
    prepare_delta_selective_overwrite_input,
};
use crate::services::command::write::insert::normalize::resolve_dataframe_sink_mode;
use crate::services::command::write::insert::sink::{
    PreparedPathWrite, StreamingWriterRequest, build_streaming_writer, parse_cluster_by_identifiers,
};
use crate::services::command::write::target::infer_lake_path_metadata;
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};

/// Executes a path or sink write using pre-analyzed write metadata and streaming physical
/// alignment without option re-parsing or nested expression compilation.
pub(crate) async fn execute_path_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedPathWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if plan.is_directory_insert {
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format: plan.format,
                path: plan.path,
                mode: plan.base_sink_mode,
                table_properties: Vec::new(),
                options: plan.options,
                partition_by: plan.partition_by,
                lakehouse_table: None,
                sql_insert: plan.sql_insert,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by: None,
                metadata_only: false,
            },
        )
        .await;
    }

    let raw_input_schema = input.schema();
    let merge_schema = pre_analyzed.merge_schema;
    let overwrite_schema = pre_analyzed.overwrite_schema;
    let has_selective_overwrite = pre_analyzed.has_selective_overwrite
        || pre_analyzed.replace_where.is_some()
        || pre_analyzed.replace_on.is_some()
        || pre_analyzed.replace_using.is_some();
    let caps = lake_write_capabilities(context, &plan.format);
    let should_infer = (caps.replace_on || caps.replace_using || caps.in_place_table_replace)
        && if !plan.is_sink {
            has_selective_overwrite
                || (!overwrite_schema
                    && matches!(plan.base_sink_mode, SinkMode::Append | SinkMode::Overwrite))
        } else {
            !plan.path.is_empty() && has_selective_overwrite
        };
    let inferred = if should_infer {
        infer_lake_path_metadata(context, state, config, &plan.format, &plan.path).await
    } else {
        None
    };
    let inferred_cols = inferred.as_ref().map(|(cols, _, _)| cols.clone());
    let inferred_parts = inferred
        .as_ref()
        .map(|(_, parts, _)| parts.clone())
        .unwrap_or_default();
    let inferred_props = inferred
        .as_ref()
        .map(|(_, _, props)| props.clone())
        .unwrap_or_default();

    let (mut sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
        plan.base_sink_mode,
        pre_analyzed,
        raw_input_schema.as_ref(),
        true,
        config.case_sensitive,
    );

    let input = if let Some(target_columns) = inferred_cols.as_deref()
        && matches!(
            sink_mode,
            SinkMode::OverwriteOn { .. } | SinkMode::OverwriteUsing { .. }
        )
        && !overwrite_schema
    {
        let selective_ctx = DeltaSelectiveOverwriteContext {
            context,
            config,
            state,
            format: &plan.format,
            target_columns,
            table_properties: &inferred_props,
            partition_by: &inferred_parts,
            raw_input_schema: &raw_input_schema,
            merge_schema,
            replace_on_originals: &replace_on_originals,
            pre_analyzed,
        };
        prepare_delta_selective_overwrite_input(&selective_ctx, input, &mut sink_mode)?
    } else if !plan.is_sink
        && let Some(target_columns) = inferred_cols.as_deref()
        && !overwrite_schema
        && target_columns
            .iter()
            .any(|c| c.generated_always_as.is_some())
    {
        let (aligned, _) = align_delta_save_as_table_input(
            context,
            config,
            input,
            target_columns,
            merge_schema,
            has_selective_overwrite,
            &replace_on_originals,
            pre_analyzed,
        )?;
        aligned
    } else if let Some(target_columns) = inferred_cols.as_deref()
        && (plan.is_sink || has_selective_overwrite)
    {
        align_delta_path_input_case_insensitive(input, target_columns, &replace_on_originals)?
    } else {
        input
    };

    let input = if !plan.is_sink || !plan.path.is_empty() {
        enforce_delta_write_constraints(
            DeltaConstraintEnforcementContext {
                context,
                config,
                state,
                format: &plan.format,
                path: &plan.path,
                sink_mode: &sink_mode,
                table_props: &[],
                lakehouse_table: None,
            },
            input,
            pre_analyzed,
        )
        .await?
    } else {
        input
    };

    let input = if plan.format.eq_ignore_ascii_case("console")
        && !is_flow_event_schema(input.schema().as_ref())
    {
        Arc::new(StreamSourceAdapterExec::new(input)) as Arc<dyn ExecutionPlan>
    } else {
        input
    };

    let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input,
            format: plan.format,
            path: plan.path,
            mode: sink_mode,
            table_properties: Vec::new(),
            options: plan.options,
            partition_by: plan.partition_by,
            lakehouse_table: None,
            sql_insert: true,
            identity_columns_to_track: Vec::new(),
            overwrite_static_partition: Vec::new(),
            cluster_by: write_cluster_by,
            metadata_only: false,
        },
    )
    .await
}

pub(crate) fn align_delta_path_input_case_insensitive(
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    extra_tail_columns: &[(usize, String)],
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if target_columns.is_empty() && extra_tail_columns.is_empty() {
        return Ok(input);
    }
    let input_schema = input.schema();
    let mut changed = !extra_tail_columns.is_empty();
    let mut exprs = Vec::with_capacity(input_schema.fields().len() + extra_tail_columns.len());
    for (idx, field) in input_schema.fields().iter().enumerate() {
        let target_name = target_columns
            .iter()
            .find(|tc| spark_case_insensitive_name_eq(&tc.name, field.name()))
            .map(|tc| tc.name.clone())
            .unwrap_or_else(|| field.name().clone());
        if target_name != *field.name() {
            changed = true;
        }
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(field.name(), idx)),
            target_name,
        ));
    }
    for (raw_idx, orig_name) in extra_tail_columns {
        let f = input_schema.field(*raw_idx);
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), *raw_idx)),
            orig_name.clone(),
        ));
    }
    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
}
