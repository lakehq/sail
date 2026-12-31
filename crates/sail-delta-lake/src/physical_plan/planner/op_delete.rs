// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result, ToDFSchema};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_common::Statistics;
use sail_common_datafusion::datasource::{
    MERGE_ROW_INDEX_COLUMN, OPERATION_COLUMN, RowLevelCommand, RowLevelOperationType,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;
use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec, share_ctes};

use super::commit::assemble_commit_plan;
use super::context::PlannerContext;
use super::dml_metadata::build_dml_file_metadata;
use super::metadata_predicate::{build_metadata_filter, predicate_requires_stats};
use super::utils::prepare_delta_writer_input;
use crate::datasource::{
    DeltaScanConfig, PATH_COLUMN, RowTrackingScanColumns, df_logical_schema,
    physical_predicate_uses_struct_value, rewrite_predicate_for_column_mapping,
};
use crate::physical_plan::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeletionVectorRowsWriterExec,
    DeltaCommitContext, DeltaDecodePath, DeltaDiscoveryExec, DeltaScanByAddsExec,
    DeltaWriteContext, DeltaWriterExecOptions, prepare_delta_write_context,
};
use crate::spec::{ColumnMappingMode, DeltaOperation};
use crate::table::DeltaSnapshot;

/// Each branch needs its own reader, including when the scan is reset for CDC.
/// Reusing a stateful plan directly can starve the remove branch on workers.
struct DeleteCandidates {
    cte: Arc<SharedCte>,
    files: Arc<dyn ExecutionPlan>,
}

impl DeleteCandidates {
    async fn new(
        ctx: &PlannerContext<'_>,
        snapshot: &DeltaSnapshot,
        predicate: datafusion::logical_expr::Expr,
        partition_only: bool,
        extended: bool,
    ) -> Result<Self> {
        let metadata = build_dml_file_metadata(ctx, snapshot, extended).await?;
        let filtered = build_metadata_filter(
            ctx.session(),
            metadata,
            snapshot,
            snapshot.schema(),
            predicate,
        )?;
        let files: Arc<dyn ExecutionPlan> = Arc::new(DeltaDiscoveryExec::new(
            filtered,
            ctx.table_url().clone(),
            snapshot.version(),
            snapshot.metadata().partition_columns().clone(),
            partition_only,
        )?);
        // Filtering can parallelize a single in-memory input. Keep the resulting
        // partitions instead of gathering them back to one for every reader.
        let partitions = ctx.session().config().target_partitions().max(1);
        // Session CTE ids count up from zero. REPLACE ON uses usize::MAX.
        let cte = Arc::new(
            SharedCte::new(
                usize::MAX - 1,
                "delta_delete_candidates".to_string(),
                Partitioning::UnknownPartitioning(partitions),
            )
            .with_plan(Arc::clone(&files)),
        );
        Ok(Self { cte, files })
    }

    fn scan(&self) -> Arc<dyn ExecutionPlan> {
        let schema = self.files.schema();
        Arc::new(SharedCteScanExec::new(
            Arc::clone(&self.cte),
            schema.clone(),
            &Statistics::new_unknown(&schema),
            None,
        ))
    }

    // A single in-memory batch can describe many files. Distribute individual
    // files, and use the same routing key as the deletion vector writer.
    fn scan_by_path(&self, partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let input = self.scan();
        let path = DeltaDecodePath::expression(PATH_COLUMN, &input.schema())?;
        Ok(Arc::new(RepartitionExec::try_new(
            input,
            Partitioning::Hash(vec![path], partitions),
        )?))
    }

    fn share(self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        share_ctes(plan, vec![(self.cte, self.files)])
    }
}

pub async fn build_delete_plan(
    ctx: &PlannerContext<'_>,
    condition: ExprWithSource,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table = ctx.open_table().await?;
    let snapshot_state = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    DeltaWriteContext::validate_snapshot_write_target(
        snapshot_state,
        &DeltaOperation::Delete {
            predicate: condition.source.clone(),
        },
    )?;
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
    // DELETE removes rows only when the predicate is true; false and null rows remain.
    let retention_condition = condition_expr.clone().is_not_true();
    let physical_retention_condition = ctx
        .session()
        .create_physical_expr(retention_condition, &table_df_schema)?;

    let partition_only = !predicate_requires_stats(&condition_expr, &partition_columns);
    let candidates =
        DeleteCandidates::new(ctx, snapshot_state, condition_expr, partition_only, false).await?;

    let find_files_writer = if partition_only {
        candidates.scan()
    } else {
        candidates.scan_by_path(ctx.session().config().target_partitions().max(1))?
    };
    let tracking = if partition_only {
        None
    } else {
        RowTrackingScanColumns::rewrite_columns(snapshot_state)?
    };
    let mut scan_config = DeltaScanConfig {
        hash_partition_files: !partition_only,
        ..Default::default()
    };
    let scan_schema = scan_config.enable_row_tracking(snapshot_state, &table_schema, &tracking);
    let scan_exec = Arc::new(DeltaScanByAddsExec::new(
        find_files_writer,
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

    // Adapt the predicate to the scan schema. PhysicalExpr Column indices are schema-dependent,
    // and DeltaScanByAddsExec may reorder/augment the schema compared to the original table schema.
    let adapter_factory = Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {});
    let adapter = adapter_factory
        .create(table_schema.clone(), scan_exec.schema())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let adapted_retention_condition = adapter
        .rewrite(physical_retention_condition)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    // Whole-file deletes infer CDF from removes; an empty CDC action would suppress it.
    let change_data = if !partition_only
        && crate::change_data_feed::enabled(snapshot_state.metadata())
    {
        let deleted = Arc::new(datafusion::physical_expr::expressions::NotExpr::new(
            adapted_retention_condition.clone(),
        ));
        let scan = datafusion::physical_plan::execution_plan::reset_plan_states(scan_exec.clone())?;
        let matches = Arc::new(FilterExec::try_new(deleted, scan)?);
        Some(super::change_data::tag_change_rows(
            matches,
            &table_schema,
            "delete",
        )?)
    } else {
        None
    };
    let writer_rows: Arc<dyn ExecutionPlan> = if partition_only {
        // Metadata-only scans emit no data. Do not tag their empty batches as exact zero deletes.
        scan_exec
    } else {
        let schema = scan_exec.schema();
        let operation = Arc::new(datafusion::physical_expr::expressions::CaseExpr::try_new(
            None,
            vec![(
                adapted_retention_condition,
                Arc::new(datafusion::physical_expr::expressions::Literal::new(
                    datafusion_common::ScalarValue::Int32(Some(
                        RowLevelOperationType::Copy.as_i32(),
                    )),
                )) as _,
            )],
            Some(Arc::new(
                datafusion::physical_expr::expressions::Literal::new(
                    datafusion_common::ScalarValue::Int32(Some(
                        RowLevelOperationType::Delete.as_i32(),
                    )),
                ),
            )),
        )?);
        let mut projection = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                (
                    Arc::new(Column::new(field.name(), index))
                        as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                    field.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        projection.push((operation, OPERATION_COLUMN.to_string()));
        Arc::new(ProjectionExec::try_new(projection, scan_exec)?)
    };
    let writer_input = prepare_delta_writer_input(writer_rows, &partition_columns, None)?;

    let operation = Some(DeltaOperation::Delete {
        predicate: condition.source,
    });
    let mut writer_options = if partition_only {
        DeltaWriterExecOptions::for_metadata_only(ctx.options().clone())
    } else {
        DeltaWriterExecOptions::try_from(ctx.options().clone())?
    };
    writer_options.materialized_row_tracking_columns = tracking;
    writer_options.row_level_command = (!partition_only).then_some(RowLevelCommand::Delete);
    let write_context = prepare_delta_write_context(
        ctx.table_url(),
        Some(snapshot_state),
        &writer_options,
        ctx.metadata_configuration(),
        &partition_columns,
        &sail_common_datafusion::datasource::PhysicalSinkMode::Append,
        ctx.table_exists(),
        &writer_input.schema(),
        None,
        operation,
        None,
    )?;

    let change_data_writer = change_data
        .map(|input| {
            super::change_data::build_change_data_writer(
                ctx,
                input,
                writer_options.clone(),
                &write_context,
                &partition_columns,
            )
        })
        .transpose()?;
    let commit = assemble_commit_plan(
        writer_input,
        Some(candidates.scan()),
        change_data_writer,
        Some(snapshot_state.physical_partition_columns()),
        ctx.table_url().clone(),
        writer_options,
        ctx.metadata_configuration().clone(),
        partition_columns,
        ctx.table_exists(),
        table_schema,
        ctx.options().user_metadata.clone(),
        write_context,
        ctx.lakehouse_table().cloned(),
        ctx.config().output,
    )?;
    candidates.share(commit)
}

/// Merge-on-Read DELETE: write deletion vectors instead of rewriting files.
///
/// The plan:
/// 1. Discover affected files via the metadata pipeline (same as CoW)
/// 2. For each affected file, scan to find matching row indices
/// 3. Write DV files with bitmaps of the matching rows
/// 4. Emit Remove(old_add) + Add(path, dv=new_dv) commit actions
pub async fn build_delete_plan_mor(
    ctx: &PlannerContext<'_>,
    condition: ExprWithSource,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table = ctx.open_table().await?;
    let snapshot_state = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    DeltaWriteContext::validate_snapshot_write_target(
        snapshot_state,
        &DeltaOperation::Delete {
            predicate: condition.source.clone(),
        },
    )?;
    let version = snapshot_state.version();

    // Verify that deletion vectors are enabled on this table
    snapshot_state
        .verify_deletion_vectors()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let table_schema = snapshot_state
        .input_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_columns = snapshot_state.metadata().partition_columns().clone();
    let table_df_schema = table_schema
        .clone()
        .to_dfschema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let condition_expr = condition.expr.clone();
    let physical_condition = ctx
        .session()
        .create_physical_expr(condition_expr.clone(), &table_df_schema)?;

    // Partition-only predicates can delete entire files without scanning data.
    // For MoR with partition-only predicates, we still fall back to file removal
    // since there's no benefit in writing DVs for entire files.
    let partition_only = !predicate_requires_stats(&condition_expr, &partition_columns);
    if partition_only {
        // For partition-only predicates, use the CoW path as it's more efficient
        // (just remove whole files).
        return build_delete_plan(ctx, condition).await;
    }

    let candidates =
        DeleteCandidates::new(ctx, snapshot_state, condition_expr, false, true).await?;
    let target_partitions = ctx.session().config().target_partitions().max(1);
    let find_files = candidates.scan_by_path(target_partitions)?;
    let scan_config = DeltaScanConfig {
        file_column_name: Some(PATH_COLUMN.to_string()),
        row_index_column_name: Some(MERGE_ROW_INDEX_COLUMN.to_string()),
        hash_partition_files: true,
        enable_parquet_pushdown: true,
        ..Default::default()
    };
    let scan_schema = df_logical_schema(
        snapshot_state,
        &scan_config.file_column_name,
        &scan_config.row_index_column_name,
        &None,
        &None,
        Some(Arc::clone(&table_schema)),
    )
    .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let mut projection = collect_columns(&physical_condition)
        .into_iter()
        .map(|column| column.index())
        .collect::<Vec<_>>();
    let change_data_enabled = crate::change_data_feed::enabled(snapshot_state.metadata());
    if change_data_enabled {
        projection = (0..table_schema.fields().len()).collect();
    }
    projection.sort_unstable();
    projection.dedup();
    projection.push(scan_schema.index_of(PATH_COLUMN)?);
    projection.push(scan_schema.index_of(MERGE_ROW_INDEX_COLUMN)?);
    let scan_schema = Arc::new(scan_schema.project(&projection)?);
    let column_mapping_mode = snapshot_state.effective_column_mapping_mode();
    // Struct fields in the data files of column-mapped tables use physical names, so a
    // condition using a whole struct value is only evaluated on the scan output below.
    let pushdown_filter = if column_mapping_mode != ColumnMappingMode::None
        && physical_predicate_uses_struct_value(&physical_condition, &table_schema)
    {
        None
    } else {
        Some(rewrite_predicate_for_column_mapping(
            Arc::clone(&physical_condition),
            &table_schema,
            column_mapping_mode,
        )?)
    };
    let scan: Arc<dyn ExecutionPlan> = Arc::new(DeltaScanByAddsExec::new(
        find_files,
        ctx.table_url().clone(),
        snapshot_state.metadata().id().to_string(),
        version,
        Arc::clone(&table_schema),
        Arc::clone(&scan_schema),
        scan_config,
        Some(projection),
        None,
        pushdown_filter,
        snapshot_state.load_config().catalog_managed_commits.clone(),
    ));
    let physical_condition = SchemaEvolutionPhysicalExprAdapterFactory {}
        .create(Arc::clone(&table_schema), Arc::clone(&scan_schema))?
        .rewrite(physical_condition)?;
    let matches: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(physical_condition, scan)?);
    let change_data_writer = if change_data_enabled {
        let input = datafusion::physical_plan::execution_plan::reset_plan_states(matches.clone())?;
        let input = super::change_data::tag_change_rows(input, &table_schema, "delete")?;
        let options = DeltaWriterExecOptions::try_from(ctx.options().clone())?;
        let write_context = prepare_delta_write_context(
            ctx.table_url(),
            Some(snapshot_state),
            &options,
            ctx.metadata_configuration(),
            &partition_columns,
            &sail_common_datafusion::datasource::PhysicalSinkMode::Append,
            true,
            &table_schema,
            None,
            None,
            None,
        )?;
        Some(super::change_data::build_change_data_writer(
            ctx,
            input,
            options,
            &write_context,
            &partition_columns,
        )?)
    } else {
        None
    };
    let positions = [PATH_COLUMN, MERGE_ROW_INDEX_COLUMN]
        .into_iter()
        .map(|name| {
            Ok((
                Arc::new(Column::new(name, scan_schema.index_of(name)?)) as _,
                name.to_string(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let matches: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(positions, matches)?);

    // The writer consumes metadata and matching rows independently across workers.
    let metadata = candidates.scan_by_path(target_partitions)?;
    let dv_writer: Arc<dyn ExecutionPlan> = Arc::new(DeletionVectorRowsWriterExec::new(
        matches,
        metadata,
        ctx.table_url().clone(),
        DeletionVectorRowsWriterConfig::new(
            PATH_COLUMN,
            MERGE_ROW_INDEX_COLUMN,
            DeletionVectorRowOperationMode::Delete,
            version,
            snapshot_state
                .table_properties()
                .deletion_vector_prefix_length(),
            Some(snapshot_state.physical_partition_columns()),
            Some(DeltaOperation::Delete {
                predicate: condition.source,
            }),
        ),
    )?);

    let dv_writer = if let Some(change_data) = change_data_writer {
        datafusion::physical_plan::union::UnionExec::try_new(vec![dv_writer, change_data])?
    } else {
        dv_writer
    };

    // Wrap in CoalescePartitions → DeltaCommitExec for final commit
    let coalesced: Arc<dyn ExecutionPlan> = Arc::new(
        datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(dv_writer),
    );

    candidates.share(Arc::new(
        crate::physical_plan::DeltaCommitExec::new(
            coalesced,
            ctx.table_url().clone(),
            partition_columns,
            ctx.table_exists(),
            table_schema,
            sail_common_datafusion::datasource::PhysicalSinkMode::Append,
            ctx.options().user_metadata.clone(),
            DeltaCommitContext::from_snapshot(snapshot_state.as_ref()),
            ctx.lakehouse_table().cloned(),
        )
        .with_output(ctx.config().output),
    ))
}
