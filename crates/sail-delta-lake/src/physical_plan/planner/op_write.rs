// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, ScalarValue, ToDFSchema};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{LexRequirement, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::logical_expr::ExprWithSource;

use super::context::PlannerContext;
use super::metadata_predicate::{build_metadata_filter, predicate_requires_stats};
use super::utils::{
    LogReplayOptions, align_schemas_for_union, build_log_replay_pipeline_with_options,
    build_standard_write_layers, prepare_delta_writer_input,
};
use crate::datasource::{DeltaScanConfig, RowTrackingScanColumns};
use crate::physical_plan::{
    DeltaCommitExec, DeltaDiscoveryExec, DeltaRemoveActionsExec, DeltaScanByAddsExec,
    DeltaWriterExec, DeltaWriterExecOptions,
};
use crate::spec::{DeltaOperation, SaveMode, WriteOverwriteScope};
use crate::table::DeltaSnapshot;

pub async fn build_write_plan(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    sink_mode: PhysicalSinkMode,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    match sink_mode.clone() {
        PhysicalSinkMode::OverwriteIf { condition, source } => {
            let condition = condition.ok_or_else(|| {
                DataFusionError::Plan(
                    "missing overwrite-if logical condition while building Delta plan".to_string(),
                )
            })?;
            build_overwrite_if_plan(ctx, input, *condition, source, sort_order).await
        }
        _ => build_standard_plan(ctx, input, sink_mode, sort_order).await,
    }
}

async fn build_standard_plan(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    sink_mode: PhysicalSinkMode,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    match sink_mode {
        PhysicalSinkMode::Overwrite => build_full_overwrite_plan(ctx, input, sort_order).await,
        other => {
            let input_schema = input.schema();
            build_standard_write_layers(ctx, input, &other, sort_order, input_schema)
        }
    }
}

async fn build_full_overwrite_plan(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();

    let plan = prepare_delta_writer_input(input, ctx.partition_columns(), sort_order)?;

    let writer_schema = plan.schema();
    let write_context =
        ctx.prepare_write_context(&input_schema, &PhysicalSinkMode::Overwrite, None)?;
    let writer: Arc<dyn ExecutionPlan> = Arc::new(DeltaWriterExec::new(
        plan,
        ctx.table_url().clone(),
        ctx.writer_options()?
            .with_generation_expressions(ctx.generation_expressions().clone())
            .with_identity_columns(ctx.identity_columns().clone()),
        ctx.metadata_configuration().clone(),
        ctx.partition_columns().to_vec(),
        PhysicalSinkMode::Overwrite,
        ctx.table_exists(),
        writer_schema,
        write_context.clone(),
    )?);

    // For existing tables, build a remove plan from the active file set and union it with the
    // writer's Add actions, so the commit is self-contained and executor-friendly.
    let commit_input: Arc<dyn ExecutionPlan> = if ctx.table_exists() {
        let table = ctx.open_table().await?;
        let snapshot_state = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        let version = snapshot_state.version();
        let partition_columns = snapshot_state.metadata().partition_columns().clone();

        let meta_scan: Arc<dyn ExecutionPlan> = build_log_replay_pipeline_with_options(
            ctx,
            &snapshot_state,
            LogReplayOptions::default(),
        )
        .await?;

        let all_adds: Arc<dyn ExecutionPlan> = Arc::new(DeltaDiscoveryExec::new(
            meta_scan,
            ctx.table_url().clone(),
            version,
            partition_columns,
            true, // partition_scan
        )?);
        let remove_plan: Arc<dyn ExecutionPlan> = Arc::new(DeltaRemoveActionsExec::try_new(
            all_adds,
            Some(snapshot_state.physical_partition_columns()),
        )?);

        UnionExec::try_new(vec![writer, remove_plan])?
    } else {
        writer
    };

    Ok(Arc::new(
        DeltaCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(commit_input)),
            ctx.table_url().clone(),
            ctx.partition_columns().to_vec(),
            ctx.table_exists(),
            input_schema,
            PhysicalSinkMode::Overwrite,
            ctx.options().user_metadata.clone(),
            write_context.commit_context.clone(),
            ctx.lakehouse_table().cloned(),
        )
        .with_output(ctx.config().output)
        .with_table_replacement(ctx.config().table_replacement.clone()),
    ))
}

async fn build_overwrite_if_plan(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    condition: ExprWithSource,
    source: Option<String>,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table = ctx.open_table().await?;
    let snapshot_state = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    let version = snapshot_state.version();
    let table_schema = snapshot_state
        .input_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_columns = snapshot_state.metadata().partition_columns().clone();
    let table_df_schema = table_schema
        .clone()
        .to_dfschema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let condition_expr = condition.expr.clone();
    let partition_only = !predicate_requires_stats(&condition_expr, &partition_columns);
    if !ctx.options().data_change && !partition_only {
        return datafusion::common::plan_err!(
            "[DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET] 'replaceWhere' cannot be used with data filters when 'dataChange' is set to false"
        );
    }
    let physical_condition = ctx
        .session()
        .create_physical_expr(condition_expr.clone().is_not_true(), &table_df_schema)?;
    let predicate_source = source.or(condition.source);

    let input_schema = input.schema();
    let tracking =
        RowTrackingScanColumns::rewrite_columns_for_write(&snapshot_state, input_schema.fields())?;
    let old_data_plan = build_old_data_plan(
        ctx,
        condition_expr.clone(),
        physical_condition.clone(),
        &tracking,
        true, // No rows survive in a fully replaced partition.
        &snapshot_state,
        table_schema.clone(),
    )
    .await?;

    let write_cdf =
        ctx.options().data_change && crate::change_data_feed::enabled(snapshot_state.metadata());
    let single_stream_cdf = write_cdf && !ctx.config().identity_columns_to_track.is_empty();
    let operation_override = Some(DeltaOperation::Write {
        mode: SaveMode::Overwrite,
        partition_by: if ctx.partition_columns().is_empty() {
            None
        } else {
            Some(ctx.partition_columns().to_vec())
        },
        predicate: predicate_source.clone(),
        overwrite_scope: Some(WriteOverwriteScope::Partial),
    });
    let mut writer_options = DeltaWriterExecOptions::try_from(ctx.options().clone())?
        .with_generation_expressions(ctx.generation_expressions().clone())
        .with_identity_columns(ctx.identity_columns().clone());
    writer_options.change_data_row_tags = single_stream_cdf;
    let write_context = ctx.prepare_write_context_for_snapshot(
        Some(&snapshot_state),
        &input_schema,
        &PhysicalSinkMode::OverwriteIf {
            condition: None,
            source: predicate_source.clone(),
        },
        operation_override,
        single_stream_cdf,
    )?;
    let target_schema = write_context.final_schema_ref()?;
    let case_sensitive = ctx
        .session()
        .config()
        .get_extension::<sail_common_datafusion::session::config::SessionConfigService>()
        .map(|service| service.get_option("spark.sql.caseSensitive"))
        .transpose()?
        .flatten()
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));

    writer_options.materialized_row_tracking_columns = tracking.clone();
    let (aligned_new, aligned_old) = align_schemas_for_union(
        ctx.session(),
        with_new_row_defaults(Arc::clone(&input), &tracking)?,
        old_data_plan,
        target_schema.as_ref(),
        case_sensitive,
    )?;
    let union_plan = if single_stream_cdf {
        use sail_common_datafusion::datasource::RowLevelOperationType;

        use super::change_data::{tag_row_operation, validate_change_data_input};
        validate_change_data_input(&aligned_new)?;
        let deleted = build_old_data_plan(
            ctx,
            condition_expr.clone(),
            ctx.session()
                .create_physical_expr(condition_expr.clone().is_true(), &table_df_schema)?,
            &None,
            false, // CDC needs deleted rows even when whole partitions are replaced.
            &snapshot_state,
            table_schema.clone(),
        )
        .await?;
        let (_, deleted) = align_schemas_for_union(
            ctx.session(),
            aligned_new.clone(),
            with_new_row_defaults(deleted, &tracking)?,
            target_schema.as_ref(),
            case_sensitive,
        )?;
        UnionExec::try_new(vec![
            tag_row_operation(aligned_new, RowLevelOperationType::Insert)?,
            tag_row_operation(aligned_old, RowLevelOperationType::Copy)?,
            tag_row_operation(deleted, RowLevelOperationType::MatchedDelete)?,
        ])?
    } else {
        UnionExec::try_new(vec![aligned_new, aligned_old])?
    };
    let union_plan = prepare_delta_writer_input(union_plan, ctx.partition_columns(), sort_order)?;

    let change_data_writer = if write_cdf && !single_stream_cdf {
        let deleted = build_old_data_plan(
            ctx,
            condition_expr.clone(),
            ctx.session()
                .create_physical_expr(condition_expr.clone().is_true(), &table_df_schema)?,
            &None,
            false, // CDC needs deleted rows even when whole partitions are replaced.
            &snapshot_state,
            table_schema.clone(),
        )
        .await?;
        let deleted = super::change_data::tag_change_rows(deleted, &table_schema, "delete")?;
        let inserted = datafusion::physical_plan::execution_plan::reset_plan_states(input.clone())?;
        let inserted = super::change_data::tag_change_rows(inserted, &input_schema, "insert")?;
        let (inserted, deleted) = align_schemas_for_union(
            ctx.session(),
            inserted,
            deleted,
            target_schema.as_ref(),
            case_sensitive,
        )?;
        let changes = UnionExec::try_new(vec![inserted, deleted])?;
        Some(super::change_data::build_change_data_writer(
            ctx,
            changes,
            writer_options.clone(),
            &write_context,
            &partition_columns,
        )?)
    } else {
        None
    };
    let writer = Arc::new(DeltaWriterExec::new(
        Arc::clone(&union_plan),
        ctx.table_url().clone(),
        writer_options,
        ctx.metadata_configuration().clone(),
        ctx.partition_columns().to_vec(),
        PhysicalSinkMode::OverwriteIf {
            condition: None,
            source: predicate_source.clone(),
        },
        ctx.table_exists(),
        union_plan.schema(),
        write_context.clone(),
    )?);

    let log_replay_options = LogReplayOptions {
        // `DeltaRemoveActionsExec` decodes Add.stats to report numTouchedRows, including
        // for partition-only overwrites where data-skipping itself does not need stats_json.
        include_stats_json: true,
        ..Default::default()
    };
    let meta_scan: Arc<dyn ExecutionPlan> =
        build_log_replay_pipeline_with_options(ctx, &snapshot_state, log_replay_options).await?;
    let meta_scan: Arc<dyn ExecutionPlan> = build_metadata_filter(
        ctx.session(),
        meta_scan,
        &snapshot_state,
        snapshot_state.schema(),
        condition_expr.clone(),
    )?;

    let find_files_plan: Arc<dyn ExecutionPlan> = Arc::new(DeltaDiscoveryExec::new(
        meta_scan,
        ctx.table_url().clone(),
        version,
        partition_columns.clone(),
        partition_only,
    )?);
    let remove_plan = Arc::new(DeltaRemoveActionsExec::try_new(
        find_files_plan,
        Some(snapshot_state.physical_partition_columns()),
    )?);

    let mut actions: Vec<Arc<dyn ExecutionPlan>> = vec![writer, remove_plan];
    actions.extend(change_data_writer);
    let union_actions = UnionExec::try_new(actions)?;

    Ok(Arc::new(
        DeltaCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(union_actions)),
            ctx.table_url().clone(),
            ctx.partition_columns().to_vec(),
            ctx.table_exists(),
            input_schema,
            PhysicalSinkMode::OverwriteIf {
                condition: None,
                source: predicate_source,
            },
            ctx.options().user_metadata.clone(),
            write_context.commit_context.clone(),
            ctx.lakehouse_table().cloned(),
        )
        .with_output(ctx.config().output),
    ))
}

/// New rows get their ID and version from the file's Add action at commit.
fn with_new_row_defaults(
    input: Arc<dyn ExecutionPlan>,
    tracking: &Option<(String, String)>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some((id, version)) = tracking else {
        return Ok(input);
    };
    let mut expressions = input
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            (
                Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>,
                f.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    expressions.extend([id, version].map(|name| {
        (
            Arc::new(Literal::new(ScalarValue::Int64(None))) as Arc<dyn PhysicalExpr>,
            name.clone(),
        )
    }));
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

async fn build_old_data_plan(
    ctx: &PlannerContext<'_>,
    condition_expr: Expr,
    condition: Arc<dyn PhysicalExpr>,
    tracking: &Option<(String, String)>,
    skip_partition_only: bool,
    snapshot_state: &DeltaSnapshot,
    table_schema: SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let version = snapshot_state.version();
    let partition_only = !predicate_requires_stats(&condition_expr, ctx.partition_columns());
    let log_replay_options = LogReplayOptions {
        include_stats_json: !partition_only,
        ..Default::default()
    };
    let meta_scan: Arc<dyn ExecutionPlan> =
        build_log_replay_pipeline_with_options(ctx, snapshot_state, log_replay_options).await?;
    let meta_scan: Arc<dyn ExecutionPlan> = build_metadata_filter(
        ctx.session(),
        meta_scan,
        snapshot_state,
        snapshot_state.schema(),
        condition_expr.clone(),
    )?;

    let find_files_exec: Arc<dyn ExecutionPlan> = Arc::new(DeltaDiscoveryExec::new(
        meta_scan,
        ctx.table_url().clone(),
        version,
        ctx.partition_columns().to_vec(),
        partition_only && skip_partition_only,
    )?);

    // Spread Add actions across partitions so `DeltaScanByAddsExec` can scan files in parallel.
    // TODO(adaptive-partitioning): Keep this aligned with `scan_planner.rs`.
    // Plan: switch from fixed `target_partitions` + round-robin to size-driven partition count
    // first, then size-aware distribution to avoid oversharding and worker skew.
    let target_partitions = ctx.session().config().target_partitions().max(1);
    let find_files_exec: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        find_files_exec,
        Partitioning::RoundRobinBatch(target_partitions),
    )?);

    let mut scan_config = DeltaScanConfig::default();
    let scan_schema = scan_config.enable_row_tracking(snapshot_state, &table_schema, tracking);
    let scan_exec = Arc::new(DeltaScanByAddsExec::new(
        Arc::clone(&find_files_exec),
        ctx.table_url().clone(),
        snapshot_state.metadata().id().to_string(),
        version,
        table_schema.clone(),
        scan_schema,
        scan_config,
        None,
        None,
        None,
        snapshot_state.load_config().catalog_managed_commits.clone(),
    ));

    use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
    let condition =
        sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory {}
            .create(table_schema, scan_exec.schema())?
            .rewrite(condition)?;
    let filter_exec = Arc::new(FilterExec::try_new(condition, scan_exec)?);

    Ok(filter_exec)
}
