// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{Result as DataFusionResult, plan_err};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, PartitionTransform, TableColumnStatus,
};
use sail_common_datafusion::datasource::SinkMode;
use sail_common_datafusion::streaming::event::schema::is_flow_event_schema;
use sail_physical_plan::streaming::source_adapter::StreamSourceAdapterExec;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::delta_overwrite::{
    align_delta_overwrite_structs, datafusion_err_to_retry_validation_error,
    has_delta_txn_retry_options, validate_delta_v1_full_overwrite,
};
use crate::services::command::write::input::{
    DeltaSelectiveOverwriteContext, align_delta_save_as_table_input,
    align_delta_save_as_table_input_with_cast, prepare_delta_selective_overwrite_input,
};
use crate::services::command::write::insert::normalize::resolve_dataframe_sink_mode;
use crate::services::command::write::insert::sink::{
    PreparedPathWrite, StreamingWriterRequest, build_streaming_writer, parse_cluster_by_identifiers,
};
use crate::services::command::write::target::infer_lake_path_metadata;
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};

pub(crate) fn resolve_partition_columns_against_schema(
    partition_by: Vec<CatalogPartitionField>,
    schema: &arrow_schema::Schema,
    case_sensitive: bool,
) -> DataFusionResult<Vec<CatalogPartitionField>> {
    let names_match = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut resolved_fields = Vec::with_capacity(partition_by.len());
    let mut seen: Vec<(String, Option<PartitionTransform>)> =
        Vec::with_capacity(partition_by.len());
    for mut field in partition_by {
        if case_sensitive {
            if let Some(col) = schema.fields().iter().find(|f| f.name() == &field.column) {
                field.column = col.name().clone();
            }
        } else {
            let mut matches = schema
                .fields()
                .iter()
                .filter(|f| spark_case_insensitive_name_eq(f.name(), &field.column));
            if let Some(first) = matches.next() {
                if matches.next().is_some() {
                    return plan_err!("ambiguous partition column '{}'", field.column);
                }
                field.column = first.name().clone();
            }
        }
        if seen.iter().any(|(existing, transform)| {
            names_match(existing, &field.column) && transform == &field.transform
        }) {
            return plan_err!("duplicate partition column '{}'", field.column);
        }
        seen.push((field.column.clone(), field.transform));
        resolved_fields.push(field);
    }
    Ok(resolved_fields)
}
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
                catalog_commit: None,
                snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                delta_retry_validation_error: None,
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

    let is_delta_layout = plan.format.eq_ignore_ascii_case("delta")
        && plan
            .options
            .iter()
            .rev()
            .find(|(k, _)| {
                k.eq_ignore_ascii_case("dataChange") || k.eq_ignore_ascii_case("data_change")
            })
            .is_some_and(|(_, v)| v.eq_ignore_ascii_case("false"));
    let resolved_partition_by: Vec<CatalogPartitionField> =
        resolve_partition_columns_against_schema(
            plan.partition_by,
            raw_input_schema.as_ref(),
            config.case_sensitive,
        )?;

    let is_delta_full_overwrite = !plan.is_sink
        && plan.format.eq_ignore_ascii_case("delta")
        && matches!(sink_mode, SinkMode::Overwrite)
        && !has_selective_overwrite
        && !overwrite_schema
        && inferred_cols.as_ref().is_some_and(|cols| !cols.is_empty());
    let is_retry = is_delta_full_overwrite && has_delta_txn_retry_options(&plan.options);
    let original_input = is_retry.then(|| Arc::clone(&input));
    let mut retry_validation_error = pre_analyzed.delta_retry_validation_error.clone();
    let mut identity_to_track = Vec::new();

    let prepared: DataFusionResult<(Arc<dyn ExecutionPlan>, Vec<String>)> = async {
        let mut cur_input = input;
        let mut tracked = Vec::new();
        if retry_validation_error.is_some() {
            return Ok((cur_input, tracked));
        }
        if let Some(target_columns) = inferred_cols.as_deref()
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
            cur_input =
                prepare_delta_selective_overwrite_input(&selective_ctx, cur_input, &mut sink_mode)?;
        } else if is_delta_full_overwrite && let Some(target_columns) = inferred_cols.as_deref() {
            validate_delta_v1_full_overwrite(
                context,
                raw_input_schema.as_ref(),
                target_columns,
                &inferred_props,
                &pre_analyzed.check_constraints,
                merge_schema,
            )?;
            let defaults_enabled = inferred_props.iter().any(|(k, v)| {
                k.eq_ignore_ascii_case("delta.feature.allowColumnDefaults")
                    && v.eq_ignore_ascii_case("supported")
            });
            let has_col_exprs = target_columns.iter().any(|c| {
                c.generated_always_as.is_some()
                    || c.identity.is_some()
                    || (defaults_enabled && c.default.is_some())
            });
            if has_col_exprs || !pre_analyzed.check_constraints.is_empty() {
                let (aligned, id_tracked) = align_delta_save_as_table_input(
                    context,
                    config,
                    cur_input,
                    target_columns,
                    merge_schema,
                    false,
                    &replace_on_originals,
                    pre_analyzed,
                )?;
                cur_input = aligned;
                tracked = id_tracked;
            }
            cur_input =
                align_delta_overwrite_structs(config, cur_input, target_columns, merge_schema)?;
        } else if !plan.is_sink
            && let Some(target_columns) = inferred_cols.as_deref()
            && !overwrite_schema
            && (target_columns.iter().any(|c| {
                c.generated_always_as.is_some() || c.identity.is_some() || c.default.is_some()
            }) || (!merge_schema
                && (target_columns.iter().any(|c| !c.nullable)
                    || !pre_analyzed.check_constraints.is_empty())))
        {
            let (aligned, id_tracked) = align_delta_save_as_table_input_with_cast(
                context,
                config,
                cur_input,
                target_columns,
                merge_schema,
                has_selective_overwrite,
                !merge_schema && !has_selective_overwrite,
                &replace_on_originals,
                pre_analyzed,
            )?;
            cur_input = aligned;
            tracked = id_tracked;
        } else if let Some(target_columns) = inferred_cols.as_deref()
            && (plan.is_sink || has_selective_overwrite || (is_delta_layout && !overwrite_schema))
        {
            cur_input = align_delta_path_input_case_insensitive(
                cur_input,
                target_columns,
                &replace_on_originals,
            )?;
        }

        if !plan.is_sink || !plan.path.is_empty() {
            cur_input = enforce_delta_write_constraints(
                DeltaConstraintEnforcementContext {
                    context,
                    config,
                    state,
                    format: &plan.format,
                    path: &plan.path,
                    sink_mode: &sink_mode,
                    table_props: &inferred_props,
                    lakehouse_table: None,
                },
                cur_input,
                pre_analyzed,
            )
            .await?;
        }
        Ok((cur_input, tracked))
    }
    .await;

    let input = match (prepared, original_input) {
        (Ok((cur_input, tracked)), _) => {
            identity_to_track = tracked;
            cur_input
        }
        (Err(err), Some(orig)) => {
            retry_validation_error = Some(datafusion_err_to_retry_validation_error(err)?);
            orig
        }
        (Err(err), None) => return Err(err),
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
            partition_by: resolved_partition_by,
            lakehouse_table: None,
            sql_insert: true,
            identity_columns_to_track: identity_to_track,
            overwrite_static_partition: Vec::new(),
            cluster_by: write_cluster_by,
            metadata_only: false,
            catalog_commit: None,
            snapshot_pins: pre_analyzed.snapshot_pins.clone(),
            delta_retry_validation_error: retry_validation_error,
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
