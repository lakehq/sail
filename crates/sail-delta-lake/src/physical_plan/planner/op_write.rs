// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, ToDFSchema};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{LexRequirement, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::logical_expr::ExprWithSource;

use super::context::PlannerContext;
use super::metadata_predicate::{build_metadata_filter, predicate_requires_stats};
use super::utils::{
    LogReplayOptions, align_plan_to_target_schema, build_log_replay_pipeline_with_options,
    build_standard_write_layers, prepare_delta_writer_input,
};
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
        DeltaWriterExecOptions::from(ctx.options().clone())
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
        .with_output(ctx.config().output),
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
    let old_input_schema = snapshot_state
        .input_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_columns = snapshot_state.metadata().partition_columns().clone();
    let condition_expr = condition.expr.clone();
    let predicate_source = source.or(condition.source);

    let input_schema = input.schema();
    let single_stream_cdf = crate::change_data_feed::enabled(snapshot_state.metadata())
        && !ctx.config().identity_columns_to_track.is_empty();
    let operation_override = Some(DeltaOperation::Write {
        mode: SaveMode::Overwrite,
        partition_by: if partition_columns.is_empty() {
            None
        } else {
            Some(partition_columns.clone())
        },
        predicate: predicate_source.clone(),
        overwrite_scope: Some(WriteOverwriteScope::Partial),
    });
    let mut writer_options = DeltaWriterExecOptions::from(ctx.options().clone())
        .with_generation_expressions(ctx.generation_expressions().clone())
        .with_identity_columns(ctx.identity_columns().clone());
    writer_options.change_data_row_tags = single_stream_cdf;

    // Prepare the write context against the incoming write schema FIRST so `mergeSchema` /
    // `enableTypeWidening` and column-mapping annotations produce the authoritative evolved
    // target schema before compiling predicates, scanning existing files, or aligning unions.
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

    let logical_kernel = write_context
        .logical_kernel_for_mapping
        .as_ref()
        .unwrap_or(&write_context.final_schema);
    let raw_evolved_arrow = datafusion::arrow::datatypes::Schema::try_from(logical_kernel)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let evolved_table_schema = crate::schema::arrow_schema_reorder_partitions(
        &raw_evolved_arrow,
        &partition_columns,
        false,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let evolved_df_schema = evolved_table_schema
        .clone()
        .to_dfschema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let config_options = Arc::clone(ctx.session().config().options());
    let session_tz = sail_common_datafusion::session::time_zone::session_time_zone(&config_options)
        .map(Arc::<str>::from);

    let physical_condition = ctx
        .session()
        .create_physical_expr(condition_expr.clone().is_not_true(), &evolved_df_schema)?;

    let old_data_plan = build_old_data_plan(
        ctx,
        condition_expr.clone(),
        physical_condition,
        true, // No rows survive in a fully replaced partition.
        &snapshot_state,
        old_input_schema.clone(),
        evolved_table_schema.clone(),
        &partition_columns,
    )
    .await?;

    let aligned_new = align_plan_to_target_schema(
        Arc::clone(&input),
        &evolved_table_schema,
        session_tz.clone(),
        Arc::clone(&config_options),
    )?;
    let aligned_old = align_plan_to_target_schema(
        old_data_plan,
        &evolved_table_schema,
        session_tz.clone(),
        Arc::clone(&config_options),
    )?;

    let union_plan = if single_stream_cdf {
        use sail_common_datafusion::datasource::RowLevelOperationType;

        use super::change_data::{tag_row_operation, validate_change_data_input};
        validate_change_data_input(&aligned_new)?;
        let deleted = build_old_data_plan(
            ctx,
            condition_expr.clone(),
            ctx.session()
                .create_physical_expr(condition_expr.clone().is_true(), &evolved_df_schema)?,
            false, // CDC needs deleted rows even when whole partitions are replaced.
            &snapshot_state,
            old_input_schema.clone(),
            evolved_table_schema.clone(),
            &partition_columns,
        )
        .await?;
        let deleted = align_plan_to_target_schema(
            deleted,
            &evolved_table_schema,
            session_tz.clone(),
            Arc::clone(&config_options),
        )?;
        UnionExec::try_new(vec![
            tag_row_operation(aligned_new, RowLevelOperationType::Insert)?,
            tag_row_operation(aligned_old, RowLevelOperationType::Copy)?,
            tag_row_operation(deleted, RowLevelOperationType::MatchedDelete)?,
        ])?
    } else {
        UnionExec::try_new(vec![aligned_new, aligned_old])?
    };
    let union_plan = prepare_delta_writer_input(union_plan, &partition_columns, sort_order)?;

    let change_data_writer = if crate::change_data_feed::enabled(snapshot_state.metadata())
        && !single_stream_cdf
    {
        let deleted = build_old_data_plan(
            ctx,
            condition_expr.clone(),
            ctx.session()
                .create_physical_expr(condition_expr.clone().is_true(), &evolved_df_schema)?,
            false, // CDC needs deleted rows even when whole partitions are replaced.
            &snapshot_state,
            old_input_schema,
            evolved_table_schema.clone(),
            &partition_columns,
        )
        .await?;
        let deleted = align_plan_to_target_schema(
            deleted,
            &evolved_table_schema,
            session_tz.clone(),
            Arc::clone(&config_options),
        )?;
        let deleted =
            super::change_data::tag_change_rows(deleted, &evolved_table_schema, "delete")?;
        let inserted = datafusion::physical_plan::execution_plan::reset_plan_states(input.clone())?;
        let inserted = align_plan_to_target_schema(
            inserted,
            &evolved_table_schema,
            session_tz,
            config_options,
        )?;
        let inserted =
            super::change_data::tag_change_rows(inserted, &evolved_table_schema, "insert")?;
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
        partition_columns.clone(),
        PhysicalSinkMode::OverwriteIf {
            condition: None,
            source: predicate_source.clone(),
        },
        ctx.table_exists(),
        union_plan.schema(),
        write_context.clone(),
    )?);

    let partition_only = !predicate_requires_stats(&condition_expr, &partition_columns);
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
        &evolved_table_schema,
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
            partition_columns,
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

async fn build_old_data_plan(
    ctx: &PlannerContext<'_>,
    condition_expr: Expr,
    condition: Arc<dyn PhysicalExpr>,
    skip_partition_only: bool,
    snapshot_state: &DeltaSnapshot,
    old_input_schema: SchemaRef,
    evolved_table_schema: SchemaRef,
    partition_columns: &[String],
) -> Result<Arc<dyn ExecutionPlan>> {
    let config_options = Arc::clone(ctx.session().config().options());
    let session_tz = sail_common_datafusion::session::time_zone::session_time_zone(&config_options)
        .map(Arc::<str>::from);
    let version = snapshot_state.version();
    let partition_only = !predicate_requires_stats(&condition_expr, partition_columns);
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
        &evolved_table_schema,
        condition_expr.clone(),
    )?;

    let find_files_exec: Arc<dyn ExecutionPlan> = Arc::new(DeltaDiscoveryExec::new(
        meta_scan,
        ctx.table_url().clone(),
        version,
        partition_columns.to_vec(),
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

    let scan_exec: Arc<dyn ExecutionPlan> = Arc::new(DeltaScanByAddsExec::new(
        Arc::clone(&find_files_exec),
        ctx.table_url().clone(),
        snapshot_state.metadata().id().to_string(),
        version,
        old_input_schema.clone(),
        old_input_schema,
        crate::datasource::DeltaScanConfig::default(),
        None,
        None,
        None,
        snapshot_state.load_config().catalog_managed_commits.clone(),
    ));

    let aligned_scan =
        align_plan_to_target_schema(scan_exec, &evolved_table_schema, session_tz, config_options)?;

    use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
    let condition =
        sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory {}
            .create(evolved_table_schema, aligned_scan.schema())?
            .rewrite(condition)?;
    let filter_exec = Arc::new(FilterExec::try_new(condition, aligned_scan)?);

    Ok(filter_exec)
}
