// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chrono::Utc;
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::Session;
use datafusion::common::{Result, plan_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion_physical_expr::expressions::PhysicalSortExpr;
use datafusion_physical_expr::utils::reassign_expr_columns;
use datafusion_physical_expr::{LexOrdering, PhysicalExpr};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use sail_data_source::options::ResolveOptions;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::maintenance::{
    DeltaMaintenanceExec, DeltaMaintenanceNode, DeltaMaintenancePredicate,
    resolve_maintenance_read_options,
};
use super::rewrite_exec::DeltaOptimizeRewriteExec;
use super::{optional_bool, optional_string};
use crate::DeltaLakeSource;
use crate::catalog::coordinator::{DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable};
use crate::datasource::RowTrackingScanColumns;
use crate::delta_log::LogStoreRef;
use crate::options::r#gen::DeltaWriteOptions;
use crate::physical_plan::{
    DeltaScanByAddsExec, DeltaWriterExec, DeltaWriterExecOptions, delta_action_schema,
    encode_actions, prepare_delta_write_context,
};
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    Action, Add, CommitAction, DeltaError, DeltaOperation, RemoveOptions, StructType,
    physical_path_eq, selected_stats_physical_paths,
};
use crate::table::{
    DeltaPinAccess, is_catalog_managed_commit, load_delta_read_state,
    resolved_delta_catalog_context,
};
use crate::transaction::{CommitBuilder, CommitProperties};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaOptimizePlan {
    pub table_url: String,
    pub table_id: String,
    pub version: i64,
    pub removed: Vec<Add>,
    pub considered: usize,
    pub optimized_partitions: usize,
    pub num_bins: usize,
    pub parallelism: usize,
    #[serde(default)]
    pub zorder_columns: Vec<String>,
    #[serde(default)]
    pub clustering_columns: Vec<String>,
}

pub(crate) async fn plan(
    session: &dyn Session,
    node: &DeltaMaintenanceNode,
    filter: Option<DeltaMaintenancePredicate>,
) -> Result<DeltaMaintenanceExec> {
    let invocation = &node.call.invocation;
    let options = &node.options;
    let table_url = DeltaLakeSource::parse_table_url(session, node.paths.clone()).await?;
    let read_options = resolve_maintenance_read_options(session, node.read_options.clone(), None)?;
    let (snapshot, log_store, scan_config) = load_delta_read_state(
        session,
        table_url,
        None,
        read_options,
        false,
        false,
        node.lakehouse_table.clone(),
        DeltaPinAccess::None,
    )
    .await?;
    super::maintenance::validate_snapshot(&snapshot, invocation, node.lakehouse_table.as_ref())?;
    let drop = if invocation.procedure.name == "drop_feature" {
        let drop = super::drop_feature::DropFeature::validate(&snapshot, invocation)?;
        if !drop.needs_rewrite(&snapshot)? {
            return DeltaMaintenanceExec::try_new(node.call.clone(), node.options.clone(), filter);
        }
        Some(drop)
    } else {
        None
    };
    let purge = invocation.procedure.name == "reorg" || drop.is_some();
    let is_full = optional_bool(invocation, "full")?.unwrap_or(false);
    let zorder_clause = optional_string(invocation, "zorder")?;
    let is_clustered = crate::clustering::is_liquid_clustered(&snapshot);
    let (resolved_zorder, zorder_column_names) = if let Some(clause) = zorder_clause {
        if is_clustered {
            return plan_err!("ZORDER BY is not supported on liquid-clustered tables");
        }
        let parsed = crate::clustering::zorder::parse_zorder_clause(clause)?;
        let delta_schema = StructType::try_from(snapshot.schema())?;
        let partition_columns = snapshot.metadata().partition_columns();
        let mode = snapshot.effective_column_mapping_mode();
        let option = |key: &str, default| -> Result<bool> {
            options
                .get(key)
                .map(|value| value.trim().to_ascii_lowercase().parse::<bool>())
                .transpose()
                .map_err(|e| DeltaError::generic(format!("{key}: {e}")).into())
                .map(|v| v.unwrap_or(default))
        };
        let columns = crate::clustering::zorder::resolve_and_validate_zorder_columns(
            &delta_schema,
            mode,
            partition_columns,
            &parsed,
            option("spark.sql.caseSensitive", false)?,
        )?;
        const CHECK_STATS: &str =
            "spark.databricks.delta.optimize.zorder.checkStatsCollection.enabled";
        if option(CHECK_STATS, true)? {
            let fields = delta_schema
                .fields()
                .filter(|field| {
                    !partition_columns
                        .iter()
                        .any(|part| spark_case_insensitive_name_eq(field.name(), part))
                })
                .cloned();
            let data_schema = StructType::try_new(fields)?;
            let selected =
                selected_stats_physical_paths(&data_schema, snapshot.table_properties(), mode, &[]);
            let missing = columns
                .iter()
                .filter(|column| {
                    !selected.iter().any(|stat| {
                        physical_path_eq(stat.physical_path.path(), &column.physical_path)
                    })
                })
                .map(|column| crate::clustering::format_logical_column_path(&column.logical_path))
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                return plan_err!(
                    "[DELTA_ZORDERING_ON_COLUMN_WITHOUT_STATS] ZORDER BY requires statistics collection on [{}]. Set {CHECK_STATS}=false to disable this check.",
                    missing.join(", ")
                );
            }
        }
        // Delta history uses Spark's UnresolvedAttribute.name, which quotes only path
        // segments containing dots. Sort expressions still use the resolved schema names.
        let names = parsed
            .into_iter()
            .map(|mut path| {
                for part in &mut path {
                    if part.contains('.') {
                        *part = format!("`{part}`");
                    }
                }
                path.join(".")
            })
            .collect::<Vec<_>>();
        (columns, names)
    } else {
        (vec![], vec![])
    };
    if is_full && !is_clustered {
        return plan_err!("OPTIMIZE FULL is not supported on non-liquid-clustered tables");
    }
    if is_clustered && filter.is_some() {
        return plan_err!("OPTIMIZE WHERE is not supported on liquid-clustered tables");
    }
    let row_tracking_cols = RowTrackingScanColumns::rewrite_columns(&snapshot)?;
    let zorder_logical_cols = resolved_zorder
        .iter()
        .map(|col| col.logical_path.clone())
        .collect::<Vec<_>>();
    let zorder_physical_cols = resolved_zorder
        .iter()
        .map(|col| col.physical_path.clone())
        .collect::<Vec<_>>();
    let physical_clustering_cols = if is_clustered && !purge {
        crate::clustering::extract_physical_clustering_columns(&snapshot)?
    } else {
        vec![]
    };
    let logical_clustering_cols = if is_clustered && !purge {
        crate::clustering::extract_logical_clustering_columns(&snapshot)?
    } else {
        vec![]
    };
    let clustering_column_names = logical_clustering_cols
        .iter()
        .map(|p| crate::clustering::format_logical_column_path(p))
        .collect::<Vec<_>>();
    // PURGE selects files by their contents, independent of OPTIMIZE thresholds.
    let (min_size, ratio) = if purge {
        (0, 0.0)
    } else {
        let min_size = positive_size(
            options,
            "spark.databricks.delta.optimize.minFileSize",
            1 << 30,
        )?;
        let ratio = options
            .get("spark.databricks.delta.optimize.maxDeletedRowsRatio")
            .map(|value| value.parse::<f64>())
            .transpose()
            .map_err(|e| DeltaError::generic(e.to_string()))?
            .unwrap_or(0.05);
        if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
            return plan_err!("OPTIMIZE maxDeletedRowsRatio must be between zero and one");
        }
        (min_size, ratio)
    };
    let max_size = positive_size(
        options,
        "spark.databricks.delta.optimize.maxFileSize",
        1 << 30,
    )?;
    let session_tz = sail_common_datafusion::session::time_zone::session_spark_time_zone(
        session.config_options(),
    );
    let candidates = select_files_with_timezone(&snapshot, filter.as_ref(), &session_tz)?;
    let considered = candidates.len();
    let candidates = if let Some(drop) = &drop {
        let candidates = drop
            .rewrite_candidates(session, &snapshot, &log_store, candidates)
            .await?;
        if candidates.is_empty() {
            return DeltaMaintenanceExec::try_new(node.call.clone(), node.options.clone(), filter);
        }
        candidates
    } else if purge {
        super::reorg::files_to_purge(session, &snapshot, &log_store, candidates).await?
    } else {
        candidates
    };
    let mut bins = vec![];
    let mut optimized_partitions = 0;
    if is_clustered && !logical_clustering_cols.is_empty() {
        let current_zorder_by = serde_json::to_string(&clustering_column_names)
            .map_err(|e| DeltaError::generic(e.to_string()))?;
        let mut eligible = Vec::new();
        if is_full {
            eligible = candidates;
        } else {
            let mut zcube_groups: BTreeMap<String, Vec<(Add, bool)>> = BTreeMap::new();
            let mut untagged_clustered = Vec::new();
            let mut unclustered = Vec::new();
            for add in candidates {
                let is_foreign_provider =
                    add.clustering_provider.as_deref().is_some_and(|provider| {
                        provider != crate::clustering::LIQUID_CLUSTERING_PROVIDER
                    });
                if is_foreign_provider {
                    continue;
                }
                let dv_rewrite = add.deletion_vector.as_ref().is_some_and(|dv| {
                    let records = add
                        .get_stats()
                        .ok()
                        .flatten()
                        .map(|stats| stats.num_records);
                    records.is_none_or(|records| {
                        records <= 0 || dv.cardinality as f64 / records as f64 > ratio
                    })
                });
                if add.clustering_provider.is_none() {
                    unclustered.push(add);
                    continue;
                }
                let tag_zorder_by = add
                    .tags
                    .as_ref()
                    .and_then(|tags| tags.get(crate::clustering::ZCUBE_ZORDER_BY_TAG))
                    .and_then(|v| v.as_deref());
                // Skip files clustered with a different set of clustering columns during
                // incremental OPTIMIZE (OPTIMIZE FULL reclusters them).
                if let Some(zorder_by) = tag_zorder_by
                    && zorder_by != current_zorder_by
                {
                    continue;
                }
                if let Some(zcube_id) = add
                    .tags
                    .as_ref()
                    .and_then(|tags| tags.get(crate::clustering::ZCUBE_ID_TAG))
                    .and_then(|v| v.as_deref())
                {
                    zcube_groups
                        .entry(zcube_id.to_string())
                        .or_default()
                        .push((add, dv_rewrite));
                } else if add.size < min_size || dv_rewrite {
                    untagged_clustered.push(add);
                }
            }
            let mut partial_zcubes: Vec<Vec<(Add, bool)>> = Vec::new();
            for group in zcube_groups.into_values() {
                let group_size = group
                    .iter()
                    .fold(0_i64, |acc, (f, _)| acc.saturating_add(f.size));
                let has_dv = group.iter().any(|(_, dv)| *dv);
                if group_size < min_size || has_dv {
                    partial_zcubes.push(group);
                }
            }
            // Skip an isolated completed ZCube below `min_size` when there are no unclustered
            // files, no other partial cubes, and no deletion vectors to purge.
            let isolated_completed_cube = unclustered.is_empty()
                && untagged_clustered.is_empty()
                && partial_zcubes.len() == 1
                && partial_zcubes[0].iter().all(|(_, dv)| !*dv);
            if !isolated_completed_cube {
                eligible.extend(unclustered);
                eligible.extend(untagged_clustered);
                for group in partial_zcubes {
                    eligible.extend(group.into_iter().map(|(f, _)| f));
                }
            }
        }
        eligible.sort_by(|a, b| a.size.cmp(&b.size).then(a.path.cmp(&b.path)));
        // Group multiple target-sized files into each clustering bin (ZCube) so overlapping
        // files are globally Hilbert-sorted together before splitting output at `max_size`,
        // while keeping bins bounded so large tables can run in parallel across workers.
        const CLUSTERING_BIN_MULTIPLIER: i64 = 4;
        let clustering_bin_size = max_size.saturating_mul(CLUSTERING_BIN_MULTIPLIER);
        let mut bin = vec![];
        let mut size = 0_i64;
        for file in eligible {
            if size.saturating_add(file.size) > clustering_bin_size && !bin.is_empty() {
                retain_clustered_bin(&mut bins, std::mem::take(&mut bin), is_full);
                size = 0;
            }
            size = size
                .checked_add(file.size)
                .ok_or_else(|| DeltaError::generic("OPTIMIZE bin size overflow"))?;
            bin.push(file);
        }
        retain_clustered_bin(&mut bins, bin, is_full);
        if !bins.is_empty() {
            optimized_partitions = 1;
        }
    } else if !resolved_zorder.is_empty() {
        let partition_columns = snapshot.physical_partition_columns();
        let mut partitions: BTreeMap<BTreeMap<String, Option<String>>, Vec<Add>> = BTreeMap::new();
        for add in candidates {
            let mut key = add
                .partition_values
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<BTreeMap<_, _>>();
            for column in &partition_columns {
                let Some(value) = key.get_mut(&column.physical_name) else {
                    continue;
                };
                if value.as_deref() == Some("") {
                    let field = snapshot.schema().field_with_name(&column.logical_name)?;
                    if crate::conversion::parse_optional_partition_value_with_timezone(
                        value.as_deref(),
                        field.data_type(),
                        &session_tz,
                    )?
                    .is_null()
                    {
                        *value = None;
                    }
                }
            }
            partitions.entry(key).or_default().push(add);
        }
        // [CREDIT]: https://github.com/delta-io/delta/blob/v4.0.0/spark/src/main/scala/org/apache/spark/sql/delta/commands/OptimizeTableStrategy.scala#L161-L189
        for mut files in partitions.into_values() {
            files.sort_by(|a, b| a.size.cmp(&b.size).then(a.path.cmp(&b.path)));
            if !files.is_empty() {
                bins.push(files);
                optimized_partitions += 1;
            }
        }
    } else {
        let partition_columns = snapshot.physical_partition_columns();
        let mut partitions: BTreeMap<BTreeMap<String, Option<String>>, Vec<Add>> = BTreeMap::new();
        for add in candidates {
            let dv_rewrite = add.deletion_vector.as_ref().is_some_and(|dv| {
                let records = add
                    .get_stats()
                    .ok()
                    .flatten()
                    .map(|stats| stats.num_records);
                records.is_none_or(|records| {
                    records <= 0 || dv.cardinality as f64 / records as f64 > ratio
                })
            });
            if purge || is_full || add.size < min_size || dv_rewrite {
                let mut key = add
                    .partition_values
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<BTreeMap<_, _>>();
                // Normalize null encodings without changing nonempty partition spellings or Add actions.
                for column in &partition_columns {
                    let Some(value) = key.get_mut(&column.physical_name) else {
                        continue;
                    };
                    if value.as_deref() == Some("") {
                        let field = snapshot.schema().field_with_name(&column.logical_name)?;
                        if crate::conversion::parse_optional_partition_value(
                            value.as_deref(),
                            field.data_type(),
                        )?
                        .is_null()
                        {
                            *value = None;
                        }
                    }
                }
                partitions.entry(key).or_default().push(add);
            }
        }
        for mut files in partitions.into_values() {
            files.sort_by(|a, b| a.size.cmp(&b.size).then(a.path.cmp(&b.path)));
            let before = bins.len();
            let mut bin = vec![];
            let mut size = 0_i64;
            for file in files {
                if size.saturating_add(file.size) > max_size && !bin.is_empty() {
                    retain_bin(&mut bins, std::mem::take(&mut bin), purge);
                    size = 0;
                }
                size = size
                    .checked_add(file.size)
                    .ok_or_else(|| DeltaError::generic("OPTIMIZE bin size overflow"))?;
                bin.push(file);
            }
            retain_bin(&mut bins, bin, purge);
            if bins.len() > before {
                optimized_partitions += 1;
            }
        }
    }
    let removed = bins.iter().flatten().cloned().collect::<Vec<_>>();
    let delta_options = DeltaWriteOptions::resolve(session, vec![])?;
    let mut writer_options = if removed.is_empty() {
        DeltaWriterExecOptions::for_metadata_only(delta_options)
    } else {
        DeltaWriterExecOptions::try_from(delta_options)?
    };
    writer_options.target_file_size = max_size as u64;
    if is_clustered && !logical_clustering_cols.is_empty() {
        writer_options.clustering_provider =
            Some(crate::clustering::LIQUID_CLUSTERING_PROVIDER.to_string());
        writer_options.clustering_zorder_by = Some(
            serde_json::to_string(&clustering_column_names)
                .map_err(|e| DeltaError::generic(e.to_string()))?,
        );
    }
    let schema = snapshot.input_schema()?;
    let mut scan_config = scan_config;
    let scan_output_schema =
        scan_config.enable_row_tracking(&snapshot, &schema, &row_tracking_cols);
    writer_options.materialized_row_tracking_columns = row_tracking_cols;
    let operation = rewrite_operation(invocation, &zorder_column_names, &clustering_column_names)?;
    let mut write_context = prepare_delta_write_context(
        snapshot.table_url(),
        Some(&snapshot),
        &writer_options,
        snapshot.metadata().configuration(),
        snapshot.metadata().partition_columns(),
        &PhysicalSinkMode::Append,
        true,
        &schema,
        None,
        Some(operation.clone()),
        None,
    )?;
    if let Some(drop) = &drop {
        drop.prepare_writer(&snapshot, &mut write_context)?;
    }
    let num_bins = bins.len();
    let parallelism = session
        .config()
        .target_partitions()
        .max(1)
        .min(num_bins.max(1));
    let clustering_string_boundaries =
        extract_clustering_string_boundaries(&removed, &physical_clustering_cols);
    let rewrite_plan = DeltaOptimizePlan {
        table_url: snapshot.table_url().to_string(),
        table_id: snapshot.metadata().id().to_string(),
        version: snapshot.version(),
        removed,
        considered,
        optimized_partitions,
        num_bins,
        parallelism,
        zorder_columns: zorder_column_names,
        clustering_columns: clustering_column_names,
    };
    let mut assignments = vec![Vec::new(); parallelism];
    let mut assigned_bytes = vec![0_i64; parallelism];
    let mut order = bins
        .iter()
        .enumerate()
        .map(|(index, files)| Ok((index, total_size(files)?)))
        .collect::<Result<Vec<_>>>()?;
    order.sort_by_key(|(index, bytes)| (std::cmp::Reverse(*bytes), *index));
    for (index, bytes) in order {
        let task = (0..parallelism)
            .min_by_key(|task| assigned_bytes[*task])
            .ok_or_else(|| DeltaError::generic("OPTIMIZE requires a rewrite task"))?;
        assignments[task].push(index);
        assigned_bytes[task] = assigned_bytes[task].saturating_add(bytes);
    }
    if bins.is_empty() {
        bins.push(vec![]);
        assignments[0].push(0);
    }
    let scan = |groups: Vec<Vec<Add>>| -> Result<Arc<dyn ExecutionPlan>> {
        let partitions = groups
            .into_iter()
            .map(|files| {
                if files.is_empty() {
                    return Ok(vec![]);
                }
                encode_actions(files.into_iter().map(Action::Add).collect(), None)
                    .map(|batch| vec![batch])
            })
            .collect::<Result<Vec<_>>>()?;
        let files = DataSourceExec::from_data_source(MemorySourceConfig::try_new(
            &partitions,
            delta_action_schema()?,
            None,
        )?);
        Ok(Arc::new(
            DeltaScanByAddsExec::new(
                files,
                snapshot.table_url().clone(),
                snapshot.metadata().id().to_string(),
                snapshot.version(),
                scan_output_schema.clone(),
                scan_output_schema.clone(),
                scan_config.clone(),
                None,
                None,
                None,
                snapshot.load_config().catalog_managed_commits.clone(),
            )
            .preserve_file_groups(),
        ))
    };
    let writer = |input: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DeltaWriterExec::new(
            input,
            snapshot.table_url().clone(),
            writer_options.clone(),
            snapshot.metadata().configuration().clone(),
            snapshot.metadata().partition_columns().clone(),
            PhysicalSinkMode::Append,
            true,
            schema.clone(),
            write_context.clone(),
        )?))
    };
    let tie_breakers = |columns: &[Vec<String>]| -> Result<Vec<PhysicalSortExpr>> {
        let df_schema = datafusion_common::DFSchema::try_from(scan_output_schema.clone())?;
        let mut exprs = vec![];
        for path in columns {
            if let Some((first, rest)) = path.split_first() {
                let mut logical_expr = datafusion::logical_expr::Expr::Column(
                    datafusion_common::Column::from_name(first),
                );
                for segment in rest {
                    logical_expr = datafusion::functions::core::get_field().call(vec![
                        logical_expr,
                        datafusion::logical_expr::lit(segment.clone()),
                    ]);
                }
                let tie_breaker = session.create_physical_expr(logical_expr, &df_schema)?;
                exprs.push(PhysicalSortExpr::new(tie_breaker, SortOptions::default()));
            }
        }
        Ok(exprs)
    };
    let sorted_writer = |groups, key: Arc<dyn PhysicalExpr>, ties: &[PhysicalSortExpr]| {
        let mut sort_exprs = vec![PhysicalSortExpr::new(key, SortOptions::default())];
        sort_exprs.extend_from_slice(ties);
        let ordering = LexOrdering::new(sort_exprs)
            .ok_or_else(|| DeltaError::generic("OPTIMIZE clustering requires a sort expression"))?;
        writer(Arc::new(
            SortExec::new(ordering, scan(groups)?).with_preserve_partitioning(true),
        ))
    };
    let writer = if !logical_clustering_cols.is_empty() {
        let ties = tie_breakers(&logical_clustering_cols)?;
        let key = crate::clustering::hilbert::HilbertKeyExpr::try_new_with_boundaries(
            logical_clustering_cols,
            clustering_string_boundaries,
        )?;
        sorted_writer(bins, Arc::new(key), &ties)?
    } else if !zorder_logical_cols.is_empty() {
        let ties = tie_breakers(&zorder_logical_cols)?;
        // ZORDER has one bin per table partition. Keep each bin's sort and writer
        // together so its numeric range and string boundaries stay local to that bin.
        // Union concatenates the output partitions in bin order for the task assignments.
        let writers = bins
            .into_iter()
            .map(|files| {
                let boundaries =
                    extract_clustering_string_boundaries(&files, &zorder_physical_cols);
                let bounds = crate::clustering::zorder::extract_zorder_coord_bounds(
                    &files,
                    &resolved_zorder,
                    &boundaries,
                );
                let key = crate::clustering::zorder::ZOrderKeyExpr::try_new_with_stats(
                    zorder_logical_cols.clone(),
                    boundaries,
                    bounds,
                )?;
                sorted_writer(vec![files], Arc::new(key), &ties)
            })
            .collect::<Result<Vec<_>>>()?;
        UnionExec::try_new(writers)?
    } else {
        writer(scan(bins)?)?
    };
    let input = Arc::new(DeltaOptimizeRewriteExec::try_new(writer, assignments)?);
    DeltaMaintenanceExec::try_new(node.call.clone(), node.options.clone(), filter)?
        .with_optimize(input, rewrite_plan)
}

fn rewrite_operation(
    invocation: &LakeProcedureInvocation,
    zorder_columns: &[String],
    clustering_columns: &[String],
) -> Result<DeltaOperation> {
    let predicate = optional_string(invocation, "predicate")?.map(str::to_string);
    Ok(
        if matches!(invocation.procedure.name.as_str(), "reorg" | "drop_feature") {
            DeltaOperation::Reorg { predicate }
        } else {
            DeltaOperation::Optimize {
                predicate,
                z_order_by: zorder_columns.to_vec(),
                cluster_by: clustering_columns.to_vec(),
            }
        },
    )
}

pub(super) fn rewrite_actions(removed: &[Add], added: &[Add], finished: i64) -> Vec<CommitAction> {
    let mut actions = added
        .iter()
        .cloned()
        .map(|mut add| {
            add.data_change = false;
            CommitAction::Add(add)
        })
        .collect::<Vec<_>>();
    actions.extend(removed.iter().cloned().map(|add| {
        let mut remove = add.into_remove_with_options(
            finished,
            RemoveOptions {
                extended_file_metadata: Some(true),
                include_tags: true,
            },
        );
        remove.data_change = false;
        CommitAction::Remove(remove)
    }));
    actions
}

pub(super) async fn finish<C>(
    ctx: &C,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    invocation: &LakeProcedureInvocation,
    plan: &DeltaOptimizePlan,
    added: Vec<Add>,
    started: i64,
) -> Result<RecordBatch>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let DeltaOptimizePlan {
        removed,
        considered,
        optimized_partitions,
        num_bins,
        parallelism,
        zorder_columns,
        clustering_columns,
        ..
    } = plan;
    let schema = snapshot.input_schema()?;
    let operation = rewrite_operation(invocation, zorder_columns, clustering_columns)?;
    let finished = Utc::now().timestamp_millis();
    if !removed.is_empty() {
        let actions = rewrite_actions(removed, &added, finished);
        let mut added_sizes = added.iter().map(|file| file.size).collect::<Vec<_>>();
        added_sizes.sort_unstable();
        let count = added_sizes.len();
        let mut metrics = HashMap::new();
        for (key, value) in [
            ("minFileSize", added_sizes.first().copied().unwrap_or(0)),
            ("maxFileSize", added_sizes.last().copied().unwrap_or(0)),
            (
                "p25FileSize",
                added_sizes.get(count / 4).copied().unwrap_or(0),
            ),
            (
                "p50FileSize",
                added_sizes.get(count / 2).copied().unwrap_or(0),
            ),
            (
                "p75FileSize",
                added_sizes.get(count * 3 / 4).copied().unwrap_or(0),
            ),
            ("numAddedFiles", added.len() as i64),
            ("numRemovedFiles", removed.len() as i64),
            ("numAddedBytes", total_size(&added)?),
            ("numRemovedBytes", total_size(removed)?),
            (
                "numDeletionVectorsRemoved",
                removed
                    .iter()
                    .filter(|file| file.deletion_vector.is_some())
                    .count() as i64,
            ),
        ] {
            metrics.insert(key.to_string(), json!(value));
        }
        let commit_properties = CommitProperties::from_session_config(&ctx.session_config())?
            .with_operation_metrics(metrics);
        if is_catalog_managed_commit(Some(snapshot.as_ref()), &actions) {
            let Some(lakehouse) = resolved_delta_catalog_context(lakehouse_table) else {
                return plan_err!(
                    "catalog-managed Delta writes require a managed catalog table reference"
                );
            };
            let Some(table) = DeltaCatalogManagedTable::from_context(lakehouse) else {
                return plan_err!(
                    "Missing catalog table identity for catalog-managed Delta commit"
                );
            };
            DeltaCatalogCommitCoordinator::new(ctx, lakehouse)
                .commit_actions(
                    &table,
                    &log_store,
                    Some(snapshot.clone()),
                    &actions,
                    &operation,
                    commit_properties,
                )
                .await?;
        } else {
            CommitBuilder::from(commit_properties)
                .with_actions(actions)
                .build(Some(snapshot.clone()), log_store, operation)
                .await?;
        }
    }
    let dvs = removed
        .iter()
        .filter_map(|file| file.deletion_vector.as_ref())
        .collect::<Vec<_>>();
    let stats_columns = snapshot.table_properties().data_skipping_num_indexed_cols;
    let indexed = match stats_columns {
        Some(crate::spec::DataSkippingNumIndexedCols::NumColumns(n)) => {
            n.min(schema.fields().len() as u64) as i64
        }
        Some(crate::spec::DataSkippingNumIndexedCols::AllColumns) => -1,
        None => schema.fields().len().min(32) as i64,
    };
    let clustering_stats = if !clustering_columns.is_empty() {
        let mut zcube_files = 0_i64;
        let mut zcube_size = 0_i64;
        let mut other_files = 0_i64;
        let mut other_size = 0_i64;
        let mut distinct_zcube_ids = std::collections::HashSet::new();
        let mut has_untagged_zcube = false;
        for file in removed {
            if file.clustering_provider.as_deref()
                == Some(crate::clustering::LIQUID_CLUSTERING_PROVIDER)
            {
                zcube_files += 1;
                zcube_size = zcube_size.saturating_add(file.size);
                if let Some(id) = file
                    .tags
                    .as_ref()
                    .and_then(|tags| tags.get(crate::clustering::ZCUBE_ID_TAG))
                    .and_then(|v| v.as_deref())
                {
                    distinct_zcube_ids.insert(id);
                } else {
                    has_untagged_zcube = true;
                }
            } else {
                other_files += 1;
                other_size = other_size.saturating_add(file.size);
            }
        }
        let input_num_zcubes = distinct_zcube_ids.len() as i64 + i64::from(has_untagged_zcube);
        let removed_size = total_size(removed)?;
        json!({
            "inputZCubeFiles": {"numFiles": zcube_files, "size": zcube_size},
            "inputOtherFiles": {"numFiles": other_files, "size": other_size},
            "inputNumZCubes": input_num_zcubes,
            "mergedFiles": {"numFiles": removed.len() as i64, "size": removed_size},
            "numOutputZCubes": if !added.is_empty() { *num_bins as i64 } else { 0 }
        })
    } else {
        Value::Null
    };
    let zorder_stats = if !zorder_columns.is_empty() {
        let removed_size = total_size(removed)?;
        json!({
            "strategyName": "all",
            "inputCubeFiles": {"num": 0, "size": 0},
            "inputOtherFiles": {"num": removed.len() as i64, "size": removed_size},
            "inputNumCubes": 0,
            "mergedFiles": {"num": removed.len() as i64, "size": removed_size},
            "numOutputCubes": *optimized_partitions as i64,
            "mergedNumCubes": Value::Null
        })
    } else {
        Value::Null
    };
    let row = json!({"path": snapshot.table_url().as_str().trim_end_matches('/'), "metrics": {
        "numFilesAdded": added.len(), "numFilesRemoved": removed.len(),
        "filesAdded": sizes(&added)?, "filesRemoved": sizes(removed)?, "partitionsOptimized": optimized_partitions,
        "zOrderStats": zorder_stats, "clusteringStats": clustering_stats, "numBins": num_bins, "numBatches": 1,
        "totalConsideredFiles": considered, "totalFilesSkipped": considered - removed.len(),
        "preserveInsertionOrder": false, "numFilesSkippedToReduceWriteAmplification": 0,
        "numBytesSkippedToReduceWriteAmplification": 0, "startTimeMs": started, "endTimeMs": finished,
        "totalClusterParallelism": parallelism, "totalScheduledTasks": if *num_bins == 0 { 0 } else { *parallelism }, "autoCompactParallelismStats": null,
        "deletionVectorStats": if dvs.is_empty() { Value::Null } else { json!({"numDeletionVectorsRemoved": dvs.len(), "numDeletionVectorRowsRemoved": dvs.iter().map(|dv| dv.cardinality).sum::<i64>()}) },
        "numTableColumns": schema.fields().len(), "numTableColumnsWithStats": indexed
    }});
    serde_arrow::to_record_batch(invocation.procedure.schema().fields(), &[row])
        .map_err(|e| DeltaError::generic_err(e).into())
}

fn extract_clustering_string_boundaries(
    files: &[Add],
    physical_clustering_cols: &[Vec<String>],
) -> Vec<Vec<String>> {
    const MAX_BOUNDARIES: usize = 1024;
    if physical_clustering_cols.is_empty() {
        return vec![];
    }
    let mut per_col: Vec<Vec<String>> = vec![Vec::new(); physical_clustering_cols.len()];
    for file in files {
        let Ok(Some(stats)) = file.get_stats() else {
            continue;
        };
        for (col_idx, physical_path) in physical_clustering_cols.iter().enumerate() {
            let Some((first, rest)) = physical_path.split_first() else {
                continue;
            };
            let rest_refs: Vec<&str> = rest.iter().map(String::as_str).collect();
            for values in [&stats.min_values, &stats.max_values] {
                if let Some(crate::spec::StatValue::String(s)) = values
                    .get(first)
                    .and_then(|v| v.get_path(&rest_refs))
                    .and_then(|v| v.as_value())
                {
                    per_col[col_idx].push(s.clone());
                }
            }
        }
    }
    for boundaries in &mut per_col {
        boundaries.sort();
        boundaries.dedup();
        if boundaries.len() > MAX_BOUNDARIES {
            let len = boundaries.len();
            let mut sampled = Vec::with_capacity(MAX_BOUNDARIES);
            for i in 0..MAX_BOUNDARIES {
                let idx = i * (len - 1) / (MAX_BOUNDARIES - 1);
                sampled.push(boundaries[idx].clone());
            }
            sampled.dedup();
            *boundaries = sampled;
        }
    }
    per_col
}

fn retain_bin(bins: &mut Vec<Vec<Add>>, bin: Vec<Add>, purge: bool) {
    if bin.len() > 1
        || bin
            .first()
            .is_some_and(|file| purge || file.deletion_vector.is_some())
    {
        bins.push(bin);
    }
}

fn retain_clustered_bin(bins: &mut Vec<Vec<Add>>, bin: Vec<Add>, is_full: bool) {
    let should_retain = if is_full {
        !bin.is_empty()
    } else {
        bin.len() > 1
            || bin.first().is_some_and(|file| {
                file.deletion_vector.is_some() || file.clustering_provider.is_none()
            })
    };
    if should_retain {
        bins.push(bin);
    }
}

fn positive_size(options: &BTreeMap<String, String>, key: &str, default: i64) -> Result<i64> {
    let size = options
        .get(key)
        .map(|value| value.parse::<i64>())
        .transpose()
        .map_err(|e| DeltaError::generic(e.to_string()))?
        .unwrap_or(default);
    if size <= 0 {
        return plan_err!("{key} must be positive");
    }
    Ok(size)
}

fn select_files_with_timezone(
    snapshot: &DeltaSnapshot,
    filter: Option<&DeltaMaintenancePredicate>,
    session_tz: &sail_common::datetime::timezone::SparkTimeZone,
) -> Result<Vec<Add>> {
    let Some(filter) = filter else {
        return Ok(snapshot.adds().to_vec());
    };
    if snapshot.schema().fields() != filter.schema.fields() {
        return plan_err!("OPTIMIZE table schema changed after predicate planning");
    }
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    filter.expr.apply(|expr| {
        if let Some(column) = expr.downcast_ref::<datafusion::physical_expr::expressions::Column>()
            && !snapshot
                .metadata()
                .partition_columns()
                .contains(&column.name().to_string())
        {
            return plan_err!("OPTIMIZE predicates may reference only partition columns");
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let batch = partition_values_batch_with_timezone(snapshot, &filter.schema, session_tz)?;
    let expr = reassign_expr_columns(filter.expr.clone(), &batch.schema())?;
    let values = expr.evaluate(&batch)?.into_array(batch.num_rows())?;
    let mask = values
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
        .ok_or_else(|| DeltaError::generic("OPTIMIZE predicate must be Boolean"))?;
    Ok(snapshot
        .adds()
        .iter()
        .enumerate()
        .filter(|(i, _)| mask.is_valid(*i) && mask.value(*i))
        .map(|(_, add)| add.clone())
        .collect())
}

fn partition_values_batch_with_timezone(
    snapshot: &DeltaSnapshot,
    schema: &Schema,
    session_tz: &sail_common::datetime::timezone::SparkTimeZone,
) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| {
                snapshot
                    .metadata()
                    .partition_columns()
                    .contains(field.name())
            })
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ));
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let physical = crate::schema::arrow_field_physical_name(
            field,
            snapshot.effective_column_mapping_mode(),
        );
        let values = snapshot
            .adds()
            .iter()
            .map(|add| {
                crate::conversion::parse_optional_partition_value_with_timezone(
                    add.partition_values
                        .get(physical)
                        .and_then(Option::as_deref),
                    field.data_type(),
                    session_tz,
                )
            })
            .collect::<crate::spec::DeltaResult<Vec<_>>>()?;
        columns.push(if values.is_empty() {
            datafusion::arrow::array::new_empty_array(field.data_type())
        } else {
            datafusion_common::ScalarValue::iter_to_array(values)?
        });
    }
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &datafusion::arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(snapshot.adds().len())),
    )?)
}

fn total_size(files: &[Add]) -> Result<i64> {
    files.iter().try_fold(0_i64, |sum, file| {
        sum.checked_add(file.size)
            .ok_or_else(|| DeltaError::generic("OPTIMIZE file size overflow").into())
    })
}

fn sizes(files: &[Add]) -> Result<Value> {
    let size = total_size(files)?;
    Ok(
        json!({"min": files.iter().map(|file| file.size).min(), "max": files.iter().map(|file| file.size).max(),
        "avg": if files.is_empty() { 0.0 } else { size as f64 / files.len() as f64 }, "totalFiles": files.len(), "totalSize": size}),
    )
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion_common::{DataFusionError, ScalarValue};
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, lit};
    use object_store::ObjectStore;
    use object_store::memory::InMemory;

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::snapshot::DeltaSnapshotConfig;
    use crate::spec::inspection::DeltaCommandType;
    use crate::spec::{DataType, Metadata, Protocol, SaveMode, StructField, StructType};

    async fn predicate_snapshot(
        data_columns: usize,
        partitioned: bool,
        num_files: usize,
    ) -> Result<DeltaSnapshot> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = url::Url::parse("memory:///").unwrap();
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        let protocol = Protocol::new(1, 2, None, None);
        let fields = (0..data_columns)
            .map(|i| StructField::not_null(format!("value{i}"), DataType::LONG))
            .chain([
                StructField::not_null("p", DataType::LONG),
                StructField::not_null("q", DataType::LONG),
            ]);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new(fields)?,
            if partitioned {
                vec!["p".into(), "q".into()]
            } else {
                vec![]
            },
            0,
            HashMap::new(),
        )?;
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        actions.extend((0..num_files).map(|i| {
            CommitAction::Add(Add {
                path: format!("{i}.parquet"),
                partition_values: if partitioned {
                    HashMap::from([
                        ("p".into(), Some((i + 1).to_string())),
                        ("q".into(), Some("10".into())),
                    ])
                } else {
                    HashMap::new()
                },
                size: 10,
                data_change: true,
                ..Default::default()
            })
        }));
        CommitBuilder::default()
            .with_actions(actions)
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;
        Ok(DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await?)
    }

    fn select_files(
        snapshot: &DeltaSnapshot,
        filter: Option<&DeltaMaintenancePredicate>,
    ) -> Result<Vec<Add>> {
        select_files_with_timezone(
            snapshot,
            filter,
            &sail_common::datetime::timezone::SparkTimeZone::FixedOffset(0),
        )
    }

    fn partition_values_batch(snapshot: &DeltaSnapshot, schema: &Schema) -> Result<RecordBatch> {
        partition_values_batch_with_timezone(
            snapshot,
            schema,
            &sail_common::datetime::timezone::SparkTimeZone::FixedOffset(0),
        )
    }

    #[tokio::test]
    async fn predicate_batch_allocates_only_partition_columns() -> Result<()> {
        let mut memory = None;
        for data_columns in [1, 32] {
            let snapshot = predicate_snapshot(data_columns, true, 2).await?;
            let batch = partition_values_batch(&snapshot, snapshot.schema())?;
            assert_eq!(batch.num_rows(), 2);
            assert_eq!(batch.num_columns(), 2);
            assert_eq!(batch.schema().field(0).name(), "p");
            assert_eq!(batch.schema().field(1).name(), "q");
            assert!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .all(|field| field.is_nullable())
            );
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap(),
                &Int64Array::from(vec![1, 2])
            );
            assert_eq!(
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap(),
                &Int64Array::from(vec![10, 10])
            );
            let allocated = batch.get_array_memory_size();
            assert_eq!(*memory.get_or_insert(allocated), allocated);
            // p's old index either names q or is out of bounds in the projected batch.
            let filter = DeltaMaintenancePredicate {
                schema: Arc::new(snapshot.schema().clone()),
                expr: Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("p", data_columns)),
                    Operator::Eq,
                    lit(1_i64),
                )),
            };
            let selected = select_files(&snapshot, Some(&filter))?;
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].path, "0.parquet");
        }
        Ok(())
    }

    #[tokio::test]
    async fn predicate_batch_preserves_zero_column_row_count() -> Result<()> {
        for num_files in [0, 2] {
            let snapshot = predicate_snapshot(1, false, num_files).await?;
            let batch = partition_values_batch(&snapshot, snapshot.schema())?;
            assert_eq!(batch.num_columns(), 0);
            assert_eq!(batch.num_rows(), num_files);
            assert_eq!(batch.get_array_memory_size(), 0);
            for (value, expected) in [(Some(true), num_files), (Some(false), 0), (None, 0)] {
                let filter = DeltaMaintenancePredicate {
                    schema: Arc::new(snapshot.schema().clone()),
                    expr: lit(ScalarValue::Boolean(value)),
                };
                assert_eq!(select_files(&snapshot, Some(&filter))?.len(), expected);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn predicate_projection_preserves_validation() -> Result<()> {
        let snapshot = predicate_snapshot(1, true, 2).await?;
        let mut filter = DeltaMaintenancePredicate {
            schema: Arc::new(snapshot.schema().clone()),
            expr: Arc::new(BinaryExpr::new(
                Arc::new(Column::new("value0", 0)),
                Operator::Eq,
                lit(1_i64),
            )),
        };
        assert!(
            matches!(select_files(&snapshot, Some(&filter)), Err(DataFusionError::Plan(message))
            if message == "OPTIMIZE predicates may reference only partition columns")
        );
        filter.expr = lit(true);
        let mut fields = filter.schema.fields().to_vec();
        fields[0] = Arc::new(fields[0].as_ref().clone().with_nullable(true));
        filter.schema = Arc::new(Schema::new(fields));
        assert!(
            matches!(select_files(&snapshot, Some(&filter)), Err(DataFusionError::Plan(message))
            if message == "OPTIMIZE table schema changed after predicate planning")
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit_uses_planned_snapshot_for_concurrent_changes() -> Result<()> {
        for concurrent_change in ["append", "remove", "metadata"] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let url = url::Url::parse("memory:///").unwrap();
            let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
            let protocol = Protocol::new(1, 2, None, None);
            let metadata = Metadata::try_new(
                None,
                None,
                StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
                vec![],
                0,
                HashMap::new(),
            )?;
            let file = |path: &str| Add {
                path: path.to_string(),
                size: 10,
                data_change: true,
                stats: Some(r#"{"numRecords":1}"#.to_string()),
                ..Default::default()
            };
            let removed = vec![file("a.parquet"), file("b.parquet")];
            let mut actions = vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ];
            actions.extend(removed.iter().cloned().map(CommitAction::Add));
            CommitBuilder::default()
                .with_actions(actions)
                .build(
                    None,
                    log_store.clone(),
                    DeltaOperation::Create {
                        mode: SaveMode::ErrorIfExists,
                        location: url.to_string(),
                        protocol: Box::new(protocol),
                        metadata: Box::new(metadata.clone()),
                    },
                )
                .await?;
            let snapshot = Arc::new(
                DeltaSnapshot::try_new(
                    log_store.as_ref(),
                    DeltaSnapshotConfig::default(),
                    Some(0),
                    None,
                )
                .await?,
            );
            let plan = DeltaOptimizePlan {
                table_url: url.to_string(),
                table_id: metadata.id().to_string(),
                version: 0,
                removed: removed.clone(),
                considered: 2,
                optimized_partitions: 1,
                num_bins: 1,
                parallelism: 1,
                zorder_columns: vec![],
                clustering_columns: vec![],
            };
            let concurrent_action = match concurrent_change {
                "append" => CommitAction::Add(file("appended.parquet")),
                "remove" => CommitAction::Remove(
                    removed[0]
                        .clone()
                        .into_remove_with_options(1, RemoveOptions::default()),
                ),
                _ => CommitAction::Metadata(metadata),
            };
            CommitBuilder::default()
                .with_actions(vec![concurrent_action])
                .build(
                    Some(snapshot.clone()),
                    log_store.clone(),
                    DeltaOperation::Write {
                        mode: SaveMode::Append,
                        partition_by: None,
                        predicate: None,
                        overwrite_scope: None,
                    },
                )
                .await?;
            let procedure = super::super::descriptor(DeltaCommandType::Optimize);
            let invocation = LakeProcedureInvocation {
                arguments: vec![
                    sail_common_datafusion::lakeprocedure::LakeProcedureValue::Null;
                    procedure.parameters.len()
                ],
                procedure,
            };
            let session = datafusion::prelude::SessionContext::new();
            let result = finish(
                &session,
                None,
                snapshot,
                log_store.clone(),
                &invocation,
                &plan,
                vec![file("optimized.parquet")],
                0,
            )
            .await;
            let latest = DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?;
            if concurrent_change == "append" {
                result?;
                assert_eq!(latest.version(), 2);
                let mut paths = latest
                    .adds()
                    .iter()
                    .map(|add| add.path.as_str())
                    .collect::<Vec<_>>();
                paths.sort();
                assert_eq!(paths, ["appended.parquet", "optimized.parquet"]);
                assert!(
                    !latest
                        .adds()
                        .iter()
                        .find(|add| add.path == "optimized.parquet")
                        .unwrap()
                        .data_change
                );
            } else {
                let Err(datafusion::common::DataFusionError::External(error)) = result else {
                    return plan_err!("{concurrent_change} must invalidate the rewrite");
                };
                assert!(matches!(
                    error.downcast_ref::<crate::spec::TransactionError>(),
                    Some(crate::spec::TransactionError::CommitConflict(_))
                ));
                assert_eq!(latest.version(), 1);
                assert!(
                    latest
                        .adds()
                        .iter()
                        .all(|add| add.path != "optimized.parquet")
                );
            }
        }
        Ok(())
    }
}
