// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, ToDFSchema};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, TableSource};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use sail_common_datafusion::schema_evolution::SchemaEvolutionCastColumnExpr;

use crate::datasource::pruning::{
    partition_filter_mask, partition_filter_mask_for_indices, predicate_has_unsafe_bound_cast,
    prune_adds_by_expr, prune_snapshot_indices_by_expr, select_files_for_limit,
    select_indices_for_limit,
};
use crate::datasource::scan::{
    FileScanParams, TableStatsMode, build_file_scan_config, file_scan_projection_for_schema,
    map_statistics_to_schema, projected_byte_size,
};
use crate::datasource::{
    DeltaMetadataAggregateConfig, DeltaScanConfig, RowTrackingScanColumns,
    predicate_uses_struct_value, rewrite_predicate_for_column_mapping, simplify_expr,
};
use crate::logical::table_source::{DeltaMetadataAggregateSource, DeltaTableSource};
use crate::options::r#gen::DeltaWriteOptions;
use crate::physical_plan::planner::metadata_predicate::{
    CheckpointPruningSpec, build_metadata_stats_schema, build_scan_metadata_filter,
    predicate_requires_stats,
};
use crate::physical_plan::planner::utils::LogReplayOptions;
use crate::physical_plan::planner::{DeltaPlannerConfig, PlannerContext};
use crate::physical_plan::{
    DeltaDiscoveryExec, DeltaScanByAddsExec, INLINE_ADD_BUDGET, add_payload_fits,
    delta_action_schema, encode_actions,
};
use crate::schema::get_physical_schema;
use crate::snapshot::cache::{CheckpointPartitionSummary, load_checkpoint_partition_summary};
use crate::spec::{Action, Add, ColumnMappingMode, StructType};

#[derive(Debug, Clone)]
pub(crate) enum DeltaFileSource {
    /// The snapshot loaded the authoritative active Add set (`require_files = true`).
    Eager(Arc<Vec<Add>>),
    /// Active files were intentionally omitted and must be reconstructed from the log at runtime.
    Replay,
}

fn can_inline_replay_adds(adds: &[Add]) -> bool {
    INLINE_ADD_BUDGET
        .checked_sub(size_of_val(adds))
        .is_some_and(|remaining| add_payload_fits(adds, remaining))
}

pub(crate) async fn plan_delta_scan(
    session: &dyn Session,
    source: &DeltaTableSource,
    file_source: DeltaFileSource,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let snapshot = source.snapshot();
    let log_store = source.log_store();
    let mut config = source.config().clone();
    snapshot
        .ensure_data_read_supported()
        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;

    // A checksum with allFiles suggests a small table, but a matching header alone cannot
    // establish membership or deletion vectors. Materialize the pinned version through the
    // snapshot cache before bypassing distributed log replay.
    let requested_replay = matches!(file_source, DeltaFileSource::Replay);
    let materialized = if requested_replay
        && config.commit_version_column_name.is_none()
        && config.commit_timestamp_column_name.is_none()
        && snapshot.load_config().catalog_managed_commits.is_none()
        && snapshot
            .load_validated_checksum(log_store.as_ref())
            .await
            .is_some_and(|crc| crc.all_files.as_deref().is_some_and(can_inline_replay_adds))
    {
        let mut full_config = snapshot.load_config().clone();
        full_config.require_files = true;
        crate::snapshot::cache::load_cached_delta_snapshot(
            &session,
            log_store,
            &full_config,
            Some(snapshot.version()),
            true,
            None,
            source
                .catalog_table
                .as_ref()
                .map(|(provider, parts)| (provider.as_str(), parts.as_slice())),
        )
        .await
        .ok()
        .filter(|full| {
            full.metadata() == snapshot.metadata()
                && full.protocol() == snapshot.protocol()
                && can_inline_replay_adds(full.adds())
        })
    } else {
        None
    };
    let (snapshot, file_source) = if let Some(full) = materialized.as_ref() {
        (full, DeltaFileSource::Eager(full.shared_adds()))
    } else {
        (snapshot, file_source)
    };

    let kmode = snapshot.effective_column_mapping_mode();
    let full_logical_schema = source.schema();
    // Binding may have selected a user column or a lateral alias over a
    // potential metadata reference. Avoid materializing unprojected metadata.
    if !config.file_metadata.is_empty()
        && projection
            .is_some_and(|columns| !columns.contains(&(full_logical_schema.fields().len() - 1)))
    {
        config.file_metadata.clear();
    } else if config
        .file_metadata
        .iter()
        .any(|field| field.is_row_tracking())
    {
        config.row_tracking_columns = Some(RowTrackingScanColumns::new(
            snapshot,
            RowTrackingScanColumns::names(snapshot)?,
        ));
    }
    let table_partition_cols = snapshot.metadata().partition_columns().clone();
    let logical_schema = if let Some(used_columns) = projection {
        let mut fields = vec![];
        for idx in used_columns {
            fields.push(full_logical_schema.field(*idx).to_owned());
        }
        // partition filters with Exact pushdown were removed from projection by DF optimizer,
        // we need to add them back for the predicate pruning to work
        let filter_expr = conjunction(filters.iter().cloned());
        if let Some(expr) = &filter_expr {
            for c in expr.column_refs() {
                let idx = full_logical_schema.index_of(c.name.as_str())?;
                if !used_columns.contains(&idx) {
                    fields.push(full_logical_schema.field(idx).to_owned());
                }
            }
        }
        // Ensure all partition columns are included in logical schema
        for partition_col in table_partition_cols.iter() {
            if let Ok(idx) = full_logical_schema.index_of(partition_col.as_str())
                && !used_columns.contains(&idx)
                && !fields.iter().any(|f| f.name() == partition_col)
            {
                fields.push(full_logical_schema.field(idx).to_owned());
            }
        }
        Arc::new(ArrowSchema::new(fields))
    } else {
        Arc::clone(&full_logical_schema)
    };

    // A touched-file or row-index branch can prune both rewrite columns.
    if config.file_metadata.is_empty()
        && let Some(tracking) = &config.row_tracking_columns
        && logical_schema.column_with_name(&tracking.row_id).is_none()
        && logical_schema
            .column_with_name(&tracking.commit_version)
            .is_none()
    {
        config.row_tracking_columns = None;
    }

    let (scan_projection, projection_prefix_len) = if let Some(used_columns) = projection {
        let mut scan_projection = used_columns.clone();
        let filter_expr = conjunction(filters.iter().cloned());
        if let Some(expr) = &filter_expr {
            for c in expr.column_refs() {
                let idx = full_logical_schema.index_of(c.name.as_str())?;
                if !scan_projection.contains(&idx) {
                    scan_projection.push(idx);
                }
            }
        }
        for partition_col in table_partition_cols.iter() {
            if let Ok(idx) = full_logical_schema.index_of(partition_col.as_str())
                && !scan_projection.contains(&idx)
            {
                scan_projection.push(idx);
            }
        }
        (Some(scan_projection), Some(used_columns.len()))
    } else {
        (None, None)
    };

    // Separate filters for pruning vs pushdown.
    //
    // Exact and Inexact filters are used for pruning; Inexact are additionally pushed down.
    let partition_cols = &table_partition_cols;
    let predicates: Vec<&Expr> = filters.iter().collect();
    let pushdown_filters =
        crate::datasource::get_pushdown_filters(&predicates, partition_cols.as_slice());
    let exact_filters = pushdown_filters
        .iter()
        .all(|pushdown| *pushdown == datafusion::logical_expr::TableProviderFilterPushDown::Exact);

    let mut partition_filters = Vec::new();
    let mut parquet_pushdown_filters = Vec::new();
    for (filter, pushdown) in filters.iter().zip(pushdown_filters) {
        match pushdown {
            datafusion::logical_expr::TableProviderFilterPushDown::Exact => {
                partition_filters.push(filter.clone());
            }
            datafusion::logical_expr::TableProviderFilterPushDown::Inexact => {
                parquet_pushdown_filters.push(filter.clone());
            }
            datafusion::logical_expr::TableProviderFilterPushDown::Unsupported => {}
        }
    }
    // Keep unsafe casts in the residual filter only, including when replay uses pinned files.
    parquet_pushdown_filters
        .retain(|filter| !predicate_has_unsafe_bound_cast(filter, &full_logical_schema));
    if kmode != ColumnMappingMode::None {
        // Struct fields in the data files use physical names, so a predicate using a whole
        // struct value cannot be evaluated against the files. Such predicates are still
        // applied to the scan output since Inexact filters are re-evaluated after the scan.
        let df_schema = full_logical_schema.clone().to_dfschema()?;
        parquet_pushdown_filters.retain(|filter| !predicate_uses_struct_value(filter, &df_schema));
    }

    let stats_source_schema = Arc::new(snapshot.schema().clone());

    let mut stats_filters = parquet_pushdown_filters.clone();
    for predicate in &source.file_predicates {
        if predicate_requires_stats(predicate, partition_cols) {
            stats_filters.push(predicate.clone());
        } else {
            partition_filters.push(predicate.clone());
        }
    }
    let pruning_expr = conjunction(partition_filters.iter().chain(&stats_filters).cloned());
    let partition_predicate = conjunction(partition_filters);
    let stats_filter_expr = conjunction(stats_filters);

    let file_source = match file_source {
        DeltaFileSource::Eager(files) => {
            if let Some(mut indices) = snapshot.add_indices_for_slice(files.as_ref()) {
                if let Some(predicate) = partition_predicate.clone() {
                    let values = partition_filter_mask_for_indices(
                        session,
                        snapshot,
                        &logical_schema,
                        &indices,
                        predicate,
                    )?;
                    indices = indices
                        .into_iter()
                        .enumerate()
                        .filter_map(|(pos, idx)| {
                            (values.is_valid(pos) && values.value(pos)).then_some(idx)
                        })
                        .collect();
                }
                if let Some(predicate) = stats_filter_expr.as_ref() {
                    let pruning_mask = prune_snapshot_indices_by_expr(
                        session,
                        snapshot,
                        &indices,
                        Arc::clone(&full_logical_schema),
                        predicate.clone(),
                    )?;
                    indices = indices
                        .into_iter()
                        .zip(pruning_mask)
                        .filter_map(|(idx, keep)| keep.then_some(idx))
                        .collect();
                }
                if let Some(limit) = limit
                    && exact_filters
                {
                    indices = select_indices_for_limit(snapshot, &indices, limit);
                }
                let all_adds = snapshot.adds();
                if indices.len() == all_adds.len()
                    && indices.iter().enumerate().all(|(pos, &idx)| pos == idx)
                {
                    DeltaFileSource::Eager(files)
                } else {
                    let pruned_files = indices
                        .into_iter()
                        .map(|idx| all_adds[idx].clone())
                        .collect();
                    DeltaFileSource::Eager(Arc::new(pruned_files))
                }
            } else {
                let files = if let Some(predicate) = partition_predicate.clone() {
                    let values = partition_filter_mask(
                        session,
                        snapshot,
                        &logical_schema,
                        &files,
                        predicate,
                    )?;
                    Arc::new(
                        files
                            .iter()
                            .enumerate()
                            .filter(|(index, _)| values.is_valid(*index) && values.value(*index))
                            .map(|(_, add)| add.clone())
                            .collect::<Vec<_>>(),
                    )
                } else {
                    files
                };
                let files = if let Some(predicate) = stats_filter_expr.as_ref() {
                    let pruning_mask = prune_adds_by_expr(
                        session,
                        files.as_ref(),
                        Arc::clone(&full_logical_schema),
                        predicate.clone(),
                        kmode,
                    )?;
                    let pruned_files = match Arc::try_unwrap(files) {
                        Ok(files) => files
                            .into_iter()
                            .zip(pruning_mask)
                            .filter_map(|(add, keep)| keep.then_some(add))
                            .collect(),
                        Err(files) => files
                            .iter()
                            .zip(pruning_mask)
                            .filter(|(_, keep)| *keep)
                            .map(|(add, _)| add.clone())
                            .collect(),
                    };
                    Arc::new(pruned_files)
                } else {
                    files
                };
                let files = if let Some(limit) = limit
                    && exact_filters
                {
                    Arc::new(select_files_for_limit(&files, limit))
                } else {
                    files
                };
                DeltaFileSource::Eager(files)
            }
        }
        DeltaFileSource::Replay => DeltaFileSource::Replay,
    };

    // Build physical file schema (non-partition columns)
    let kschema_arc = snapshot.schema();
    let logical_kernel = StructType::try_from(kschema_arc)?;
    let physical_arrow: ArrowSchema = get_physical_schema(&logical_kernel, kmode)?;
    let physical_partition_cols: HashSet<String> = snapshot
        .physical_partition_columns()
        .into_iter()
        .map(|column| column.physical_name)
        .collect();

    let file_fields = physical_arrow
        .fields()
        .iter()
        .filter(|f| !physical_partition_cols.contains(f.name()))
        .cloned()
        .collect::<Vec<_>>();
    let file_schema = Arc::new(ArrowSchema::new(file_fields));

    // Prepare pushdown filter for Parquet.
    let pushdown_filter = if !parquet_pushdown_filters.is_empty() {
        let df_schema = full_logical_schema.clone().to_dfschema()?;
        let pushdown_expr = conjunction(parquet_pushdown_filters);
        pushdown_expr
            .map(|expr| {
                simplify_expr(session, &df_schema, expr).map_err(|e| {
                    datafusion::common::DataFusionError::Plan(format!(
                        "failed to simplify parquet pushdown filter: {e}"
                    ))
                })
            })
            .transpose()?
    } else {
        None
    };
    // The parquet scan resolves predicate columns against the physical file schema,
    // so column-mapped tables need the predicate rewritten from logical to physical names.
    let pushdown_filter = pushdown_filter
        .map(|expr| rewrite_predicate_for_column_mapping(expr, snapshot.schema(), kmode))
        .transpose()?;

    let row_index_projected = config
        .row_index_column_name
        .as_ref()
        .is_some_and(|name| logical_schema.field_with_name(name).is_ok());
    let has_row_filter = pushdown_filter.is_some();
    if let DeltaFileSource::Eager(files) = &file_source
        && !requested_replay
        && !row_index_projected
        && config.row_tracking_columns.is_none()
        // The adds reader materializes block descriptors after file splitting.
        && !config.file_metadata.iter().any(|field| field.is_block())
        && !files.iter().any(|add| add.deletion_vector.is_some())
    {
        let output_schema = if let Some(used_columns) = projection {
            let fields = used_columns
                .iter()
                .map(|idx| full_logical_schema.field(*idx).to_owned())
                .collect::<Vec<_>>();
            Arc::new(ArrowSchema::new(fields))
        } else {
            Arc::clone(&full_logical_schema)
        };
        let file_scan_projection =
            file_scan_projection_for_schema(snapshot, &config, &file_schema, &output_schema)?;

        let file_scan_config = build_file_scan_config(
            snapshot,
            log_store,
            files,
            &config,
            FileScanParams {
                projection: Some(&file_scan_projection),
                limit,
                pushdown_filter,
                sort_order: None,
                table_stats_mode: TableStatsMode::Snapshot,
            },
            session,
            file_schema,
        )
        .await?;

        let scan_exec = DataSourceExec::from_data_source(file_scan_config);
        return align_delta_scan_output(scan_exec, output_schema);
    }

    let table_url = log_store.config().location.clone();
    let target_partitions = session.config().target_partitions().max(1);
    let (find_files, output_statistics): (Arc<dyn ExecutionPlan>, Option<_>) = match file_source {
        DeltaFileSource::Eager(files) => {
            let output_statistics = snapshot
                .datafusion_table_statistics_for_adds(files.as_ref())
                .map(|statistics| {
                    map_statistics_to_schema(&statistics, &stats_source_schema, &logical_schema)
                })
                .map(|statistics| {
                    if has_row_filter || limit.is_some() {
                        // A predicate may be applied inside only some file scans, and a pushed limit
                        // is enforced per execution partition. Selected-file statistics remain useful
                        // upper-bound estimates but no longer describe this node exactly.
                        statistics.to_inexact()
                    } else {
                        statistics
                    }
                });
            (
                build_eager_adds_input(files.as_ref(), target_partitions)?,
                output_statistics,
            )
        }
        DeltaFileSource::Replay => {
            let include_stats = pruning_expr
                .as_ref()
                .is_some_and(|expr| predicate_requires_stats(expr, &table_partition_cols));
            let has_pruning_expr = pruning_expr.is_some();
            let crc = snapshot.load_validated_checksum(log_store.as_ref()).await;
            if let Some(crc) = crc.as_deref() {
                log::debug!(
                    "Delta replay estimates for version {}: files={}, allFiles={}, DVs={:?}, deleted rows={:?}, largest file size bin (bytes, count)={:?}, deletion counts by bin={:?}",
                    snapshot.version(),
                    crc.num_files,
                    crc.all_files.is_some(),
                    crc.num_deletion_vectors_opt,
                    crc.num_deleted_records_opt,
                    crc.file_size_histogram.as_ref().and_then(|hist| {
                        hist.sorted_bin_boundaries
                            .iter()
                            .zip(&hist.file_counts)
                            .rfind(|(_, count)| **count > 0)
                    }),
                    crc.deleted_record_counts_histogram_opt
                        .as_ref()
                        .map(|hist| &hist.deleted_record_counts),
                );
            }
            let (find_files, summary) =
                build_replayed_adds_input(session, source, &config, pruning_expr, include_stats)
                    .await?;
            let base_statistics = if let Some(summary) = summary {
                snapshot
                    .datafusion_table_statistics_from_checkpoint_summary(
                        session,
                        &summary,
                        partition_predicate.as_ref(),
                    )
                    .or_else(|| snapshot.datafusion_table_statistics())
            } else {
                snapshot.datafusion_table_statistics()
            };
            let output_statistics = base_statistics
                .map(|statistics| {
                    map_statistics_to_schema(&statistics, &stats_source_schema, &logical_schema)
                })
                .map(|statistics| {
                    if has_row_filter || limit.is_some() || has_pruning_expr {
                        statistics.to_inexact()
                    } else {
                        statistics
                    }
                });
            (find_files, output_statistics)
        }
    };

    // The trailing partition/filter fields are internal to this scan. Cost the
    // visible prefix, including widths ProjectionExec cannot infer (e.g. Boolean).
    let mut output_statistics = output_statistics;
    if let (Some(stats), Some(len)) = (&mut output_statistics, projection_prefix_len)
        && len < logical_schema.fields().len()
        && let Some(bytes) = projected_byte_size(&stats.column_statistics, 0..len)
    {
        stats.total_byte_size = datafusion::common::stats::Precision::Inexact(bytes);
    }

    let mut scan_exec: Arc<dyn ExecutionPlan> = Arc::new(
        DeltaScanByAddsExec::new(
            find_files,
            table_url,
            snapshot.metadata().id().to_string(),
            snapshot.version(),
            stats_source_schema,
            logical_schema.clone(),
            config.clone(),
            scan_projection.clone(),
            limit,
            pushdown_filter,
            snapshot.load_config().catalog_managed_commits.clone(),
        )
        .with_output_statistics(output_statistics),
    );

    // NOTE: Keep filtering inside DeltaScanByAddsExec pushdown path for now.
    // Wrapping an additional FilterExec here can trigger DataFusion interval
    // inference assertion failures on some nullable predicates in metadata-as-data
    // scans (tracked separately).

    if let Some(prefix_len) = projection_prefix_len {
        let mut proj_exprs = Vec::with_capacity(prefix_len);
        for idx in 0..prefix_len {
            let field = logical_schema.field(idx);
            let expr = Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>;
            proj_exprs.push((expr, field.name().clone()));
        }
        scan_exec = Arc::new(ProjectionExec::try_new(proj_exprs, scan_exec)?);
    }

    Ok(scan_exec)
}

pub(crate) async fn plan_delta_metadata_aggregate(
    session: &dyn Session,
    source: &DeltaMetadataAggregateSource,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table = &source.table;
    let snapshot = table.snapshot();
    snapshot
        .ensure_data_read_supported()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let mut config = table.config().clone();
    config.file_metadata.clear();
    config.row_tracking_columns = None;
    config.metadata_aggregate = Some(DeltaMetadataAggregateConfig {
        group_columns: source.group_columns.clone(),
    });
    let (find_files, _) = build_replayed_adds_input(
        session,
        table,
        &config,
        conjunction(source.filters.clone()),
        true,
    )
    .await?;
    Ok(Arc::new(DeltaScanByAddsExec::new(
        find_files,
        table.log_store().config().location.clone(),
        snapshot.metadata().id().to_string(),
        snapshot.version(),
        Arc::new(snapshot.schema().clone()),
        Arc::clone(&source.schema),
        config,
        None,
        None,
        None,
        snapshot.load_config().catalog_managed_commits.clone(),
    )))
}

async fn build_replayed_adds_input(
    session: &dyn Session,
    source: &DeltaTableSource,
    config: &DeltaScanConfig,
    pruning_expr: Option<Expr>,
    include_stats_json: bool,
) -> Result<(
    Arc<dyn ExecutionPlan>,
    Option<Arc<CheckpointPartitionSummary>>,
)> {
    let snapshot = source.snapshot();
    let table_url = source.log_store().config().location.clone();
    let partition_columns = snapshot.metadata().partition_columns();
    let planner_options =
        DeltaWriteOptions::with_log_replay_strategy(config.delta_log_replay_strategy)?;
    let planner_ctx = PlannerContext::new(
        session,
        DeltaPlannerConfig::new(
            table_url.clone(),
            planner_options,
            HashMap::new(),
            partition_columns.clone(),
            None,
            true,
        ),
    );
    let logical_schema = config
        .schema
        .clone()
        .unwrap_or_else(|| Arc::new(snapshot.schema().clone()));
    let stats_parsed_schema = if include_stats_json
        && config.metadata_aggregate.is_none()
        && let Some(expr) = pruning_expr.as_ref()
    {
        Some(build_metadata_stats_schema(snapshot, expr)?)
    } else {
        None
    };
    let checkpoint_pruning = pruning_expr.as_ref().map(|expr| {
        CheckpointPruningSpec::from_snapshot(snapshot, Arc::clone(&logical_schema), expr.clone())
    });
    let options = LogReplayOptions {
        include_stats_json,
        stats_parsed_schema,
        checkpoint_pruning,
        ..Default::default()
    };
    let meta_scan = crate::physical_plan::planner::utils::build_log_replay_pipeline_with_options(
        &planner_ctx,
        snapshot,
        options,
    )
    .await?;
    let meta_scan = if let Some(predicate) = pruning_expr {
        build_scan_metadata_filter(
            session,
            meta_scan,
            source,
            config
                .schema
                .as_deref()
                .unwrap_or_else(|| snapshot.schema()),
            predicate,
        )?
    } else {
        meta_scan
    };
    let find_files: Arc<dyn ExecutionPlan> = Arc::new(DeltaDiscoveryExec::new(
        meta_scan,
        table_url,
        snapshot.version(),
        partition_columns.clone(),
        false,
    )?);
    let find_files = Arc::new(RepartitionExec::try_new(
        find_files,
        Partitioning::RoundRobinBatch(session.config().target_partitions().max(1)),
    )?);
    // Use the same listing as replay, including any V2 checkpoint sidecars.
    let summary = if config.metadata_aggregate.is_none()
        && let Some(segment) = planner_ctx.get_cached_log_segment_files(snapshot.version())
    {
        load_checkpoint_partition_summary(&session, source.log_store(), snapshot, &segment).await
    } else {
        None
    };
    Ok((find_files, summary))
}

pub(crate) fn build_eager_adds_input(
    adds: &[Add],
    target_partitions: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let partition_count = target_partitions.max(1).min(adds.len().max(1));
    let mut actions = vec![Vec::new(); partition_count];
    let mut queue = (0..partition_count)
        .map(|partition| std::cmp::Reverse((0u64, partition)))
        .collect::<std::collections::BinaryHeap<_>>();
    let mut files = adds.iter().collect::<Vec<_>>();
    files.sort_by_key(|add| std::cmp::Reverse(add.size));
    for add in files {
        let Some(std::cmp::Reverse((bytes, partition))) = queue.pop() else {
            return Err(DataFusionError::Internal(
                "Delta scan has no file partitions".into(),
            ));
        };
        let cost = (add.size.max(0) as u64).saturating_add(4 * 1024 * 1024);
        actions[partition].push(Action::Add(add.clone()));
        queue.push(std::cmp::Reverse((bytes.saturating_add(cost), partition)));
    }
    const EAGER_ADD_BATCH_FILES: usize = 1024;
    let partitions = actions
        .into_iter()
        .map(|actions| {
            let mut actions = actions.into_iter();
            std::iter::from_fn(|| {
                let chunk = actions
                    .by_ref()
                    .take(EAGER_ADD_BATCH_FILES)
                    .collect::<Vec<_>>();
                (!chunk.is_empty()).then(|| encode_actions(chunk, None))
            })
            .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;
    let input: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&partitions, delta_action_schema()?, None)?;
    Ok(input)
}

pub(crate) fn align_delta_scan_output(
    input: Arc<dyn ExecutionPlan>,
    target_schema: SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    if input_schema.fields().len() != target_schema.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "cannot align Delta scan with {} fields to logical schema with {} fields",
            input_schema.fields().len(),
            target_schema.fields().len()
        )));
    }
    if input_schema == target_schema {
        return Ok(input);
    }

    let expressions = input_schema
        .fields()
        .iter()
        .zip(target_schema.fields())
        .enumerate()
        .map(|(index, (input_field, target_field))| {
            let column = Arc::new(Column::new(input_field.name(), index)) as Arc<dyn PhysicalExpr>;
            let renamed_input_field = input_field.as_ref().clone().with_name(target_field.name());
            let expression: Arc<dyn PhysicalExpr> = if &renamed_input_field == target_field.as_ref()
            {
                column
            } else {
                if input_field.data_type() != target_field.data_type()
                    && matches!(
                        (input_field.data_type(), target_field.data_type()),
                        (
                            ArrowDataType::Timestamp(_, _),
                            ArrowDataType::Timestamp(_, _)
                        )
                    )
                {
                    return Err(DataFusionError::Plan(format!(
                        "Delta Parquet scan did not restore timestamp field '{}' from {} to {}",
                        target_field.name(),
                        input_field.data_type(),
                        target_field.data_type()
                    )));
                }
                Arc::new(SchemaEvolutionCastColumnExpr::new(
                    column,
                    Arc::clone(input_field),
                    Arc::clone(target_field),
                    None,
                ))
            };
            Ok((expression, target_field.name().clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    let projection =
        Arc::new(ProjectionExec::try_new(expressions, input)?) as Arc<dyn ExecutionPlan>;

    if projection.schema() != target_schema {
        return Err(DataFusionError::Plan(format!(
            "Delta scan projection produced schema {} instead of {}",
            projection.schema(),
            target_schema
        )));
    }
    Ok(projection)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, RecordBatch, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
    use datafusion::execution::context::TaskContext;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;

    #[test]
    fn wide_adds_stay_on_the_replay_path() {
        let add = Add {
            tags: Some([("tag".to_string(), Some("x".repeat(1024)))].into()),
            ..Default::default()
        };
        assert!(can_inline_replay_adds(std::slice::from_ref(&add)));
        assert!(!add_payload_fits(std::slice::from_ref(&add), 1024));
        assert!(!add_payload_fits(&[add.clone(), add], 2048));
    }

    #[test]
    fn align_delta_scan_output_reuses_exact_input() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let input = Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;

        let aligned = align_delta_scan_output(Arc::clone(&input), schema)?;

        assert!(Arc::ptr_eq(&aligned, &input));
        Ok(())
    }

    #[test]
    fn align_delta_scan_output_rejects_unrestored_timestamp_timezone() -> Result<()> {
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        )]));
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("America/Los_Angeles")),
            ),
            true,
        )]));

        let Err(error) =
            align_delta_scan_output(Arc::new(EmptyExec::new(input_schema)), target_schema)
        else {
            return Err(DataFusionError::Plan(
                "expected unrestored timestamp timezone to be rejected".to_string(),
            ));
        };

        assert!(
            error
                .to_string()
                .contains("did not restore timestamp field")
        );
        Ok(())
    }

    #[tokio::test]
    async fn align_delta_scan_output_handles_nullable_to_non_nullable_struct() -> Result<()> {
        let input_struct_fields: Fields = vec![Field::new("a", DataType::Int32, true)].into();
        let target_struct_fields: Fields = vec![Field::new("a", DataType::Int32, false)].into();
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(input_struct_fields.clone()),
            true,
        )]));
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(target_struct_fields),
            false,
        )]));

        let clean_batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![Arc::new(StructArray::try_new(
                input_struct_fields.clone(),
                vec![Arc::new(Int32Array::from(vec![Some(42)]))],
                None,
            )?)],
        )?;
        let clean_input: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
            &[vec![clean_batch]],
            Arc::clone(&input_schema),
            None,
        )?;
        let aligned = align_delta_scan_output(clean_input, Arc::clone(&target_schema))?;
        let batches = collect(aligned, Arc::new(TaskContext::default())).await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema(), target_schema);

        let dirty_batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![Arc::new(StructArray::try_new(
                input_struct_fields,
                vec![Arc::new(Int32Array::from(vec![None]))],
                None,
            )?)],
        )?;
        let dirty_input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![dirty_batch]], input_schema, None)?;
        let aligned = align_delta_scan_output(dirty_input, target_schema)?;
        assert!(
            collect(aligned, Arc::new(TaskContext::default()))
                .await
                .is_err()
        );
        Ok(())
    }
}
