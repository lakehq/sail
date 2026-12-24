// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::{DataFusionError, Result, ScalarValue, ToDFSchema, internal_err};
use datafusion::logical_expr::{Expr, Operator, col, lit, when};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_common::{JoinType, NullEquality};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, IsNullExpr, Literal};
use sail_common_datafusion::datasource::{
    MERGE_ROW_INDEX_COLUMN, OPERATION_COLUMN, PhysicalSinkMode, RowLevelCommand,
    RowLevelOperationType, RowLevelTarget,
};
use sail_common_datafusion::logical_expr::ExprWithSource;

use super::super::writer_options::DeltaWriterExecOptions;
use super::commit::{
    assemble_commit_plan, build_adds_from_touched_files, build_remove_from_touched_files,
};
use super::context::PlannerContext;
use super::utils::{LogReplayOptions, prepare_delta_writer_input};
use crate::datasource::PATH_COLUMN;
use crate::physical_plan::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeltaCommitExec,
    DeltaDecodePath, DeltaWriteContext, DeltaWriterExec, prepare_delta_write_context,
};
use crate::spec::DeltaOperation;

/// Unified information for Delta row-level write operations (DELETE, UPDATE, MERGE).
#[derive(Debug, Clone)]
pub struct RowLevelWriteInfo {
    pub command: RowLevelCommand,
    pub target: RowLevelTarget,
    /// Logical aliases selected by the target scan, including any schema evolution.
    pub row_tracking_columns: Option<(String, String)>,
    /// Condition for DELETE/UPDATE. `None` for MERGE.
    pub condition: Option<ExprWithSource>,
    /// Pre-expanded physical plan carrying row intent for MERGE and UPDATE.
    pub expanded_input: Option<Arc<dyn ExecutionPlan>>,
    pub change_data_plan: Option<Arc<dyn ExecutionPlan>>,
    pub change_data_preimage: Option<String>,
    /// Physical plan that yields touched file paths for row-level rewrites or DV updates.
    pub touched_file_plan: Option<Arc<dyn ExecutionPlan>>,
    /// Physical plan that yields target file path and file-local row index rows to delete via DVs.
    pub deletion_vector_plan: Option<Arc<dyn ExecutionPlan>>,
    /// How rows in `deletion_vector_plan` map to UPDATE and DELETE invalidations.
    pub deletion_vector_operation_mode: Option<DeletionVectorRowOperationMode>,
    /// Whether a MERGE statement includes any `WHEN NOT MATCHED ... THEN INSERT` clauses.
    pub has_insert_actions: bool,
    pub with_schema_evolution: bool,
    /// Commit operation metadata.
    pub operation: Option<DeltaOperation>,
}

/// Entry point for MERGE execution. Expects the logical MERGE to be fully
/// expanded during Delta logical MERGE planning and passed down as pre-expanded plans.
pub async fn build_merge_plan(
    ctx: &PlannerContext<'_>,
    merge_info: RowLevelWriteInfo,
) -> Result<Arc<dyn ExecutionPlan>> {
    build_row_level_rewrite_plan(ctx, merge_info).await
}

pub(super) fn fallback_row_level_operation(info: &RowLevelWriteInfo) -> DeltaOperation {
    info.operation
        .clone()
        .unwrap_or_else(|| match info.command {
            RowLevelCommand::Truncate => DeltaOperation::Truncate {},
            RowLevelCommand::Delete => DeltaOperation::Delete {
                predicate: info.condition.as_ref().and_then(|c| c.source.clone()),
            },
            RowLevelCommand::Update => DeltaOperation::Update {
                predicate: info.condition.as_ref().and_then(|c| c.source.clone()),
            },
            RowLevelCommand::Merge => DeltaOperation::Merge {
                predicate: None,
                merge_predicate: None,
                matched_predicates: Vec::new(),
                not_matched_predicates: Vec::new(),
                not_matched_by_source_predicates: Vec::new(),
            },
        })
}

/// Copy-on-Write assembly for a pre-expanded row-level operation.
pub(crate) async fn build_row_level_rewrite_plan(
    ctx: &PlannerContext<'_>,
    row_level_info: RowLevelWriteInfo,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table = ctx.open_table().await?;
    let snapshot_state = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    DeltaWriteContext::validate_snapshot_write_target(
        &snapshot_state,
        &fallback_row_level_operation(&row_level_info),
    )?;
    let version = snapshot_state.version();
    let table_schema = snapshot_state
        .input_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_columns = snapshot_state.metadata().partition_columns().clone();

    let mut options = DeltaWriterExecOptions::try_from(ctx.options().clone())?;
    if row_level_info.with_schema_evolution {
        options.merge_schema = true;
    }

    let expanded = row_level_info.expanded_input.clone().ok_or_else(|| {
        DataFusionError::Plan("pre-expanded row-level plan missing expanded input".to_string())
    })?;

    options.row_level_command = Some(row_level_info.command);
    options.merge_change_data_preimage = row_level_info.change_data_preimage.clone();
    let operation = row_level_info.operation.clone();
    if options.merge_change_data_preimage.is_some() {
        super::change_data::validate_change_data_input(&expanded)?;
    }

    let touched_plan_opt = row_level_info.touched_file_plan.clone();

    // Targeted rewrite: if we have a touched file plan, restrict the writer input to:
    // - rows from touched files (post-merge)
    // - inserted rows (path is NULL)
    //
    // Untouched files remain as-is (not removed, not rewritten).
    let writer_input: Arc<dyn ExecutionPlan> = if let Some(touched_plan) = &touched_plan_opt {
        build_targeted_writer_input(
            row_level_info.command,
            &expanded,
            touched_plan,
            !ctx.config().identity_columns_to_track.is_empty()
                || options.merge_change_data_preimage.is_some(),
        )?
    } else if options.merge_change_data_preimage.is_some() {
        // Without file removals, untouched target rows must not be rewritten.
        // NULL paths retain inserts and source-metric rows from the same evaluation.
        build_insert_rows_input(&expanded)?
    } else {
        Arc::clone(&expanded)
    };

    // DeltaWriterExec consumes operation/metric columns for MERGE metrics. Drop only
    // metadata already used for targeted rewrite before handing rows to the writer.
    let writer_input: Arc<dyn ExecutionPlan> = prepare_row_level_writer_rows(
        ctx,
        row_level_info.row_tracking_columns,
        writer_input,
        &mut options,
    )?;
    let writer_input = prepare_delta_writer_input(writer_input, &partition_columns, None)?;

    // Build the remove source from the touched files, if any.
    let remove_source = if let Some(touched_plan) = &touched_plan_opt {
        let touched_for_remove = reset_plan_states(Arc::clone(touched_plan))?;
        Some(
            build_remove_from_touched_files(
                ctx,
                &snapshot_state,
                touched_for_remove,
                ctx.table_url(),
                version,
                &partition_columns,
            )
            .await?,
        )
    } else {
        None
    };

    let mut write_context = prepare_delta_write_context(
        ctx.table_url(),
        Some(&snapshot_state),
        &options,
        ctx.metadata_configuration(),
        &partition_columns,
        &PhysicalSinkMode::Append,
        true,
        &writer_input.schema(),
        None,
        operation.clone(),
        None,
    )?;
    write_context.commit_context.identity_columns_to_track =
        ctx.config().identity_columns_to_track.clone();

    let change_data_writer = row_level_info
        .change_data_plan
        .map(|input| {
            super::change_data::build_change_data_writer(
                ctx,
                input,
                options.clone(),
                &write_context,
                &partition_columns,
            )
        })
        .transpose()?;
    assemble_commit_plan(
        writer_input,
        remove_source,
        change_data_writer,
        Some(snapshot_state.physical_partition_columns()),
        ctx.table_url().clone(),
        options,
        ctx.metadata_configuration().clone(),
        partition_columns,
        true, // table exists
        table_schema,
        ctx.options().user_metadata.clone(),
        write_context,
        ctx.lakehouse_table().cloned(),
        ctx.config().output,
    )
}

/// Merge-on-Read MERGE appends inserted and updated rows while invalidating changed target rows
/// with deletion vectors.
pub async fn build_merge_plan_mor(
    ctx: &PlannerContext<'_>,
    merge_info: RowLevelWriteInfo,
) -> Result<Arc<dyn ExecutionPlan>> {
    let has_update_actions = merge_has_update_actions(&merge_info);
    if (has_update_actions || merge_has_delete_actions(&merge_info))
        && merge_info.deletion_vector_plan.is_none()
    {
        return internal_err!(
            "Merge-on-Read MERGE UPDATE and DELETE clauses require file-local row-index metadata"
        );
    }

    let expanded = merge_info.expanded_input.clone().ok_or_else(|| {
        DataFusionError::Plan("pre-expanded MERGE plan missing expanded input".to_string())
    })?;
    let writer_input = if merge_info.change_data_preimage.is_some() {
        expanded
    } else if has_update_actions {
        build_merge_mor_changed_rows_input(&expanded)?
    } else if merge_info.deletion_vector_plan.is_some() {
        build_insert_rows_input(&expanded)?
    } else {
        expanded
    };

    let writes_parquet = merge_info.has_insert_actions
        || has_update_actions
        || merge_info.change_data_plan.is_some()
        || merge_info.change_data_preimage.is_some()
        || merge_info.deletion_vector_plan.is_none();

    assemble_row_level_mor_plan(ctx, merge_info, writer_input, writes_parquet).await
}

/// Assemble a row-level Merge-on-Read commit from changed data rows and row-index deletes.
pub(crate) async fn assemble_row_level_mor_plan(
    ctx: &PlannerContext<'_>,
    row_level_info: RowLevelWriteInfo,
    writer_input: Arc<dyn ExecutionPlan>,
    writes_parquet: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table = ctx.open_table().await?;
    let snapshot_state = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    DeltaWriteContext::validate_snapshot_write_target(
        &snapshot_state,
        &fallback_row_level_operation(&row_level_info),
    )?;
    let version = snapshot_state.version();
    snapshot_state
        .verify_deletion_vectors()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let table_schema = snapshot_state
        .input_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_columns = snapshot_state.metadata().partition_columns().clone();

    let mut options = if writes_parquet {
        DeltaWriterExecOptions::try_from(ctx.options().clone())?
    } else {
        DeltaWriterExecOptions::for_metadata_only(ctx.options().clone())
    };
    if row_level_info.with_schema_evolution {
        options.merge_schema = true;
    }

    options.row_level_command = Some(row_level_info.command);
    options.merge_change_data_preimage = row_level_info.change_data_preimage.clone();
    options.merge_on_read = true;
    if options.merge_change_data_preimage.is_some() {
        super::change_data::validate_change_data_input(&writer_input)?;
    }
    let operation = row_level_info.operation.clone();
    let deletion_vector_plan = row_level_info.deletion_vector_plan.clone();
    let deletion_vector_operation_mode = row_level_info.deletion_vector_operation_mode;
    let touched_file_plan = row_level_info.touched_file_plan.clone();
    let writer_input = prepare_row_level_writer_rows(
        ctx,
        row_level_info.row_tracking_columns,
        writer_input,
        &mut options,
    )?;
    let writer_input = prepare_delta_writer_input(writer_input, &partition_columns, None)?;
    let writer_schema = writer_input.schema();
    let mut write_context = prepare_delta_write_context(
        ctx.table_url(),
        Some(&snapshot_state),
        &options,
        ctx.metadata_configuration(),
        &partition_columns,
        &PhysicalSinkMode::Append,
        true,
        &writer_schema,
        None,
        operation.clone(),
        None,
    )?;
    write_context.commit_context.identity_columns_to_track =
        ctx.config().identity_columns_to_track.clone();

    let change_data_writer = row_level_info
        .change_data_plan
        .map(|input| {
            super::change_data::build_change_data_writer(
                ctx,
                input,
                options.clone(),
                &write_context,
                &partition_columns,
            )
        })
        .transpose()?;

    let writer: Arc<dyn ExecutionPlan> = Arc::new(DeltaWriterExec::new(
        writer_input,
        ctx.table_url().clone(),
        options,
        ctx.metadata_configuration().clone(),
        partition_columns.clone(),
        PhysicalSinkMode::Append,
        true,
        table_schema.clone(),
        write_context.clone(),
    )?);

    let commit_input: Arc<dyn ExecutionPlan> = if let Some(deletion_vector_plan) =
        deletion_vector_plan
    {
        let deletion_vector_operation_mode = deletion_vector_operation_mode.ok_or_else(|| {
            DataFusionError::Internal(
                "row-level deletion-vector plan is missing its operation mode".to_string(),
            )
        })?;
        let touched_file_plan = touched_file_plan.ok_or_else(|| {
            DataFusionError::Plan(
                "pre-expanded row-level plan missing touched-file input for deletion vectors"
                    .to_string(),
            )
        })?;
        let touched_adds = build_adds_from_touched_files(
            ctx,
            &snapshot_state,
            touched_file_plan,
            ctx.table_url(),
            version,
            &partition_columns,
            LogReplayOptions {
                include_extended_add_metadata: true,
                ..Default::default()
            },
        )
        .await?;
        let target_partitions = ctx.session().config().target_partitions().max(1);
        let deletion_vector_plan =
            hash_repartition_by_column(deletion_vector_plan, PATH_COLUMN, target_partitions)?;
        let deletion_vector_plan =
            sort_by_column_preserving_partitioning(deletion_vector_plan, PATH_COLUMN)?;
        // DV row paths are decoded, so metadata must hash the same representation.
        let metadata_path = DeltaDecodePath::expression(PATH_COLUMN, &touched_adds.schema())?;
        let touched_adds = Arc::new(RepartitionExec::try_new(
            touched_adds,
            Partitioning::Hash(vec![metadata_path], target_partitions),
        )?);
        let dv_writer: Arc<dyn ExecutionPlan> =
            Arc::new(crate::physical_plan::DeletionVectorRowsWriterExec::new(
                deletion_vector_plan,
                touched_adds,
                ctx.table_url().clone(),
                DeletionVectorRowsWriterConfig::new(
                    PATH_COLUMN,
                    sail_common_datafusion::datasource::MERGE_ROW_INDEX_COLUMN,
                    deletion_vector_operation_mode,
                    version,
                    snapshot_state
                        .table_properties()
                        .deletion_vector_prefix_length(),
                    Some(snapshot_state.physical_partition_columns()),
                    operation,
                ),
            )?);
        UnionExec::try_new(vec![writer, dv_writer])?
    } else {
        writer
    };

    let commit_input = if let Some(change_data) = change_data_writer {
        UnionExec::try_new(vec![commit_input, change_data])?
    } else {
        commit_input
    };

    Ok(Arc::new(
        DeltaCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(commit_input)),
            ctx.table_url().clone(),
            partition_columns,
            true,
            table_schema,
            PhysicalSinkMode::Append,
            ctx.options().user_metadata.clone(),
            write_context.commit_context.clone(),
            ctx.lakehouse_table().cloned(),
        )
        .with_output(ctx.config().output),
    ))
}

pub(super) fn hash_repartition_by_column(
    input: Arc<dyn ExecutionPlan>,
    column_name: &str,
    partition_count: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let idx = input
        .schema()
        .index_of(column_name)
        .map_err(|e| DataFusionError::Plan(format!("{e}")))?;
    let expr: Arc<dyn datafusion_physical_expr::PhysicalExpr> =
        Arc::new(Column::new(column_name, idx));
    Ok(Arc::new(RepartitionExec::try_new(
        input,
        Partitioning::Hash(vec![expr], partition_count.max(1)),
    )?))
}

pub(super) fn sort_by_column_preserving_partitioning(
    input: Arc<dyn ExecutionPlan>,
    column_name: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let idx = input
        .schema()
        .index_of(column_name)
        .map_err(|e| DataFusionError::Plan(format!("{e}")))?;
    let ordering = LexOrdering::new(vec![PhysicalSortExpr {
        expr: Arc::new(Column::new(column_name, idx)),
        options: SortOptions {
            descending: false,
            nulls_first: false,
        },
    }])
    .ok_or_else(|| {
        DataFusionError::Internal("failed to create row-level deletion-vector ordering".to_string())
    })?;
    Ok(Arc::new(
        SortExec::new(ordering, input).with_preserve_partitioning(true),
    ))
}

/// Build targeted writer input for a Copy-on-Write UPDATE or MERGE.
///
/// Filters the expanded plan to include only:
/// - Insert rows (path is NULL) — new rows not in any existing file
/// - Touched rows (inner join with touched files) — rows from files being rewritten
fn build_targeted_writer_input(
    command: RowLevelCommand,
    expanded: &Arc<dyn ExecutionPlan>,
    touched_plan: &Arc<dyn ExecutionPlan>,
    single_evaluation: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Keep the postimage stream single-consumer: it may contain stateful identity allocation.
    let projected_for_touched = if single_evaluation {
        Arc::clone(expanded)
    } else {
        reset_plan_states(Arc::clone(expanded))?
    };
    let touched_plan_for_writer = reset_plan_states(Arc::clone(touched_plan))?;
    let projected_schema = expanded.schema();
    if projected_schema.column_with_name(PATH_COLUMN).is_none() {
        return internal_err!(
            "row-level writer input is missing required column '{PATH_COLUMN}' for targeted rewrite"
        );
    }
    if touched_plan
        .schema()
        .column_with_name(PATH_COLUMN)
        .is_none()
    {
        return internal_err!(
            "row-level touched file plan is missing required column '{PATH_COLUMN}'"
        );
    }

    let path_idx = projected_schema
        .index_of(PATH_COLUMN)
        .map_err(|e| DataFusionError::Plan(format!("{e}")))?;

    // Touched rows: inner join touched_paths (small, collected) with writer input (big).
    let touched_schema = touched_plan.schema();
    let touched_idx = touched_schema
        .index_of(PATH_COLUMN)
        .map_err(|e| DataFusionError::Plan(format!("{e}")))?;

    let join = Arc::new(HashJoinExec::try_new(
        touched_plan_for_writer,
        projected_for_touched,
        vec![(
            Arc::new(Column::new(PATH_COLUMN, touched_idx)),
            Arc::new(Column::new(PATH_COLUMN, path_idx)),
        )],
        None,
        &if command == RowLevelCommand::Merge && single_evaluation {
            JoinType::Right
        } else {
            JoinType::Inner
        },
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    let join: Arc<dyn ExecutionPlan> = if command == RowLevelCommand::Merge && single_evaluation {
        let touched: Arc<dyn PhysicalExpr> =
            Arc::new(datafusion_physical_expr::expressions::IsNotNullExpr::new(
                Arc::new(Column::new(PATH_COLUMN, touched_idx)),
            ));
        let inserted: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(Arc::new(Column::new(
            PATH_COLUMN,
            touched_schema.fields().len() + path_idx,
        ))));
        Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(touched, Operator::Or, inserted)),
            join,
        )?)
    } else {
        join
    };

    // Keep only the right side columns (original writer input schema) after join.
    let left_cols = touched_schema.fields().len();
    let proj_exprs = projected_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            (
                Arc::new(Column::new(f.name(), left_cols + i))
                    as Arc<dyn datafusion_physical_expr::PhysicalExpr>,
                f.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    let touched_rows: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(proj_exprs, join)?);

    match command {
        RowLevelCommand::Merge if !single_evaluation => {
            UnionExec::try_new(vec![build_insert_rows_input(expanded)?, touched_rows])
        }
        RowLevelCommand::Update | RowLevelCommand::Merge => Ok(touched_rows),
        RowLevelCommand::Truncate | RowLevelCommand::Delete => {
            internal_err!(
                "DELETE/TRUNCATE does not use the targeted row-level writer input assembly path"
            )
        }
    }
}

/// Build MERGE MoR writer input for source-only INSERT rows.
fn build_insert_rows_input(expanded: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let projected_schema = expanded.schema();
    if projected_schema.column_with_name(PATH_COLUMN).is_none() {
        return internal_err!(
            "MERGE writer input is missing required column '{PATH_COLUMN}' for insert filtering"
        );
    }

    let path_idx = projected_schema
        .index_of(PATH_COLUMN)
        .map_err(|e| DataFusionError::Plan(format!("{e}")))?;
    let insert_pred: Arc<dyn datafusion_physical_expr::PhysicalExpr> = Arc::new(IsNullExpr::new(
        Arc::new(Column::new(PATH_COLUMN, path_idx)),
    ));
    Ok(Arc::new(FilterExec::try_new(
        insert_pred,
        Arc::clone(expanded),
    )?))
}

/// Build MERGE MoR writer input for source-only rows and replacement rows from UPDATE clauses.
fn build_merge_mor_changed_rows_input(
    expanded: &Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let projected_schema = expanded.schema();
    let path_idx = projected_schema.index_of(PATH_COLUMN).map_err(|_| {
        DataFusionError::Internal(format!(
            "MERGE writer input is missing required column '{PATH_COLUMN}' for changed-row filtering"
        ))
    })?;
    let operation_idx = projected_schema.index_of(OPERATION_COLUMN).map_err(|_| {
        DataFusionError::Internal(format!(
            "MERGE writer input is missing required column '{OPERATION_COLUMN}' for changed-row filtering"
        ))
    })?;

    let source_only_row: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(Arc::new(Column::new(
        PATH_COLUMN,
        path_idx,
    ))));
    let matched_update: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new(OPERATION_COLUMN, operation_idx)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int32(Some(
            RowLevelOperationType::MatchedUpdate.as_i32(),
        )))),
    ));
    let not_matched_by_source_update: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new(OPERATION_COLUMN, operation_idx)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int32(Some(
            RowLevelOperationType::NotMatchedBySourceUpdate.as_i32(),
        )))),
    ));
    let update_row: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        matched_update,
        Operator::Or,
        not_matched_by_source_update,
    ));
    let changed_row: Arc<dyn PhysicalExpr> =
        Arc::new(BinaryExpr::new(source_only_row, Operator::Or, update_row));

    Ok(Arc::new(FilterExec::try_new(
        changed_row,
        Arc::clone(expanded),
    )?))
}

/// Consume target metadata before writing postimages. Source-only MERGE rows
/// have a null target ID. Leave the version null for every changed row so it
/// inherits the successful commit's default, including after a retry.
fn prepare_row_level_writer_rows(
    ctx: &PlannerContext<'_>,
    tracking: Option<(String, String)>,
    input: Arc<dyn ExecutionPlan>,
    options: &mut DeltaWriterExecOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    // An insert-only MERGE never carries target metadata.
    if schema.column_with_name(PATH_COLUMN).is_none() {
        return Ok(input);
    }
    options.materialized_row_tracking_columns = tracking;
    // Only MERGE with extra metadata forwards the DV row index. A COW
    // UPDATE can have a user column with that name.
    let strip_index =
        options.merge_on_read && options.row_level_command == Some(RowLevelCommand::Merge);
    let mut projections = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            f.name() != PATH_COLUMN && !(strip_index && f.name() == MERGE_ROW_INDEX_COLUMN)
        })
        .map(|(i, f)| {
            (
                Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>,
                f.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    if let Some((id, version)) = &options.materialized_row_tracking_columns {
        schema.index_of(id)?;
        let copied = col(OPERATION_COLUMN).eq(lit(RowLevelOperationType::Copy.as_i32()));
        let version_value = when(
            copied,
            Expr::Column(datafusion_common::Column::from_name(version)),
        )
        .otherwise(lit(ScalarValue::Int64(None)))?;
        let value = ctx
            .session()
            .create_physical_expr(version_value, &schema.to_dfschema()?)?;
        let Some(projection) = projections.iter_mut().find(|(_, name)| name == version) else {
            return internal_err!("Delta rewrite is missing the target row commit version");
        };
        projection.0 = value;
    }
    Ok(Arc::new(ProjectionExec::try_new(projections, input)?))
}

pub(crate) fn merge_has_update_actions(info: &RowLevelWriteInfo) -> bool {
    matches!(
        info.deletion_vector_operation_mode,
        Some(DeletionVectorRowOperationMode::Update | DeletionVectorRowOperationMode::Mixed)
    )
}

fn merge_has_delete_actions(info: &RowLevelWriteInfo) -> bool {
    matches!(
        info.deletion_vector_operation_mode,
        Some(DeletionVectorRowOperationMode::Delete | DeletionVectorRowOperationMode::Mixed)
    )
}
