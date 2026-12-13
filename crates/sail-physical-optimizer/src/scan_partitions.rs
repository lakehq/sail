// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, replace_children_if_necessary,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{FileRange, PartitionedFile};
use sail_common_datafusion::scan::ParquetScanMetadata;

/// Minimum compressed scan size (32 MiB) before inserting a downstream
/// `RoundRobinBatch` repartition to restore parallelism when a large file
/// has fewer row groups than `desired_partitions` (e.g. a multi-GiB single-file
/// Parquet table with only 2-4 giant row groups).
const MIN_SCAN_BYTES_FOR_ROUND_ROBIN: u64 = 32 * 1024 * 1024;

/// Correct automatic parallelism using Parquet's actual units of scan work.
/// Runs after EnsureRequirements, which otherwise splits files by byte size and
/// treats filtered (inexact) row counts as a reason to add round-robin exchanges.
#[derive(Debug)]
pub struct OptimizeScanPartitions;

impl PhysicalOptimizerRule for OptimizeScanPartitions {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        rewrite(plan, config)
    }

    fn name(&self) -> &str {
        "OptimizeScanPartitions"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn rewrite(plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    // Unknown scan partition counts may shrink through unary operators and
    // union/collect-left joins. Keep partition alignment for other multi-input
    // operators (e.g. InterleaveExec). Explicit exchanges retain their outputs.
    let allow_count_change = children.len() <= 1
        || plan.is::<UnionExec>()
        || plan
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|join| join.mode == PartitionMode::CollectLeft);
    let children = children
        .into_iter()
        .map(|child| {
            let rewritten = rewrite(Arc::clone(child), config)?;
            if !allow_count_change
                && rewritten.output_partitioning().partition_count()
                    != child.output_partitioning().partition_count()
            {
                Ok(Arc::clone(child))
            } else {
                Ok(rewritten)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, children)?;
    if config.optimizer.repartition_file_scans
        && let Some(source) = plan.downcast_ref::<DataSourceExec>()
        && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
        && scan.file_source.is::<ParquetSource>()
        && let Some((groups, desired_partitions, total_size)) =
            repartition_row_groups(scan, config.optimizer.repartition_file_min_size)
    {
        let group_count = groups.len();
        let scan = FileScanConfigBuilder::from(scan.clone())
            .with_file_groups(groups)
            .build();
        let source_exec: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        if desired_partitions > group_count && total_size >= MIN_SCAN_BYTES_FOR_ROUND_ROBIN {
            return Ok(Arc::new(RepartitionExec::try_new(
                source_exec,
                Partitioning::RoundRobinBatch(desired_partitions),
            )?));
        }
        return Ok(source_exec);
    }
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
        && let Some((count, by_size)) =
            scan_partition_budget(exchange.input(), config.optimizer.repartition_file_min_size)
    {
        let exchange_partitions = exchange.partitioning().partition_count();
        if count == exchange_partitions || (count < exchange_partitions && by_size <= count) {
            // ExplicitRepartitionExec is intentionally not matched. Preserve the
            // scan's row-group parallelism when the scan is small enough that
            // row-group count already covers `by_size`, or when an inserted
            // scan exchange already matches the requested partition count.
            return Ok(Arc::clone(exchange.input()));
        }
        let target = by_size.min(exchange_partitions);
        if target > count && target < exchange_partitions {
            return Ok(Arc::new(RepartitionExec::try_new(
                Arc::clone(exchange.input()),
                Partitioning::RoundRobinBatch(target),
            )?));
        }
    }
    Ok(plan)
}

fn scan_partition_budget(plan: &Arc<dyn ExecutionPlan>, min_size: usize) -> Option<(usize, usize)> {
    if plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>() {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return None;
        };
        return scan_partition_budget(child, min_size);
    }
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
    {
        let (_, by_size) = scan_partition_budget(exchange.input(), min_size)?;
        let count = exchange.partitioning().partition_count();
        return Some((count, by_size));
    }
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let scan = source.data_source().downcast_ref::<FileScanConfig>()?;
    if !scan.file_source.is::<ParquetSource>() {
        return None;
    }
    // Only apply this to scans with row-group planning metadata.
    // Cache sortedness per shared `ParquetScanMetadata` instance so files split
    // into many single-row-group ranges use O(log R) binary search instead of
    // O(R^2) linear scans.
    let mut sorted_cache: HashMap<*const ParquetScanMetadata, bool> = HashMap::new();
    let mut total_size = 0u64;
    for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
        let metadata = file.extensions.get_arc::<ParquetScanMetadata>()?;
        if let Some(range) = file.range.as_ref() {
            let is_sorted = *sorted_cache
                .entry(Arc::as_ptr(&metadata))
                .or_insert_with(|| {
                    metadata
                        .row_groups
                        .windows(2)
                        .all(|groups| groups[0].offset <= groups[1].offset)
                });
            if is_sorted {
                let start = metadata
                    .row_groups
                    .partition_point(|group| group.offset < range.start);
                for group in &metadata.row_groups[start..] {
                    if !range.contains(group.offset) {
                        break;
                    }
                    total_size = total_size.saturating_add(group.compressed_size.max(1));
                }
            } else {
                for group in &metadata.row_groups {
                    if range.contains(group.offset) {
                        total_size = total_size.saturating_add(group.compressed_size.max(1));
                    }
                }
            }
        } else {
            for group in &metadata.row_groups {
                total_size = total_size.saturating_add(group.compressed_size.max(1));
            }
        }
    }
    let count = plan.output_partitioning().partition_count();
    let by_size = if total_size < MIN_SCAN_BYTES_FOR_ROUND_ROBIN {
        count
    } else {
        usize::try_from(total_size.div_ceil(min_size.max(1) as u64).max(1)).unwrap_or(usize::MAX)
    };
    Some((count, by_size))
}

fn repartition_row_groups(
    scan: &FileScanConfig,
    min_size: usize,
) -> Option<(Vec<FileGroup>, usize, u64)> {
    // Retain file-group partitioning and ordering contracts. Limit pushdown can
    // also make the identity/order of a file group observable.
    if scan.file_groups.len() <= 1
        || scan.output_partitioning.is_some()
        || !scan.output_ordering.is_empty()
        || scan.preserve_order
        || scan.limit.is_some()
    {
        return None;
    }

    let mut validated: HashSet<(*const ParquetScanMetadata, i64)> = HashSet::new();
    let mut units: Vec<(u64, PartitionedFile)> = Vec::new();
    for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
        let metadata = file.extensions.get_arc::<ParquetScanMetadata>()?;
        let file_end = i64::try_from(file.object_meta.size).ok()?;
        // Parquet range pruning uses the first column's first page, not the
        // row group's metadata offset or the projected column's offset.
        if validated.insert((Arc::as_ptr(&metadata), file_end))
            && (metadata
                .row_groups
                .iter()
                .any(|group| group.offset < 0 || group.offset >= file_end)
                || metadata
                    .row_groups
                    .windows(2)
                    .any(|groups| groups[0].offset >= groups[1].offset))
        {
            return None;
        }
        let start = file.range.as_ref().map_or(0, |range| {
            metadata
                .row_groups
                .partition_point(|group| group.offset < range.start)
        });
        for (offset, group) in metadata.row_groups[start..].iter().enumerate() {
            if file
                .range
                .as_ref()
                .is_some_and(|range| !range.contains(group.offset))
            {
                break;
            }
            let index = start + offset;
            let mut unit = file.clone();
            unit.range = Some(FileRange {
                start: group.offset,
                end: metadata
                    .row_groups
                    .get(index + 1)
                    .map_or(file_end, |group| group.offset),
            });
            // Whole-file statistics are not valid for an individual row group.
            // The scan's aggregate statistics remain unchanged.
            unit.statistics = None;
            units.push((group.compressed_size.max(1), unit));
        }
    }
    if units.is_empty() {
        return None;
    }
    let total_size = units
        .iter()
        .try_fold(0u64, |total, (size, _)| total.checked_add(*size))?;
    let by_size =
        usize::try_from(total_size.div_ceil(min_size.max(1) as u64).max(1)).unwrap_or(usize::MAX);
    let desired_partitions = scan.file_groups.len().min(by_size);
    let count = desired_partitions.min(units.len());
    // Even when the count does not decrease, align byte ranges to row groups to
    // eliminate empty ranges caused by unevenly sized row groups.
    units.sort_by_key(|(size, _)| Reverse(*size));
    let mut groups = vec![vec![]; count];
    let mut sizes: BinaryHeap<_> = (0..count).map(|index| Reverse((0u64, index))).collect();
    for (size, file) in units {
        let Reverse((used, index)) = sizes.pop()?;
        groups[index].push(file);
        sizes.push(Reverse((used.saturating_add(size), index)));
    }
    Some((
        groups.into_iter().map(FileGroup::new).collect(),
        desired_partitions,
        total_size,
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::object_store::ObjectMeta;
    use datafusion::object_store::path::Path;
    use datafusion::physical_expr::expressions::lit;
    use sail_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};

    use super::*;

    #[test]
    fn outer_round_robin_collapses_above_inserted_scan_exchange() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let row_group_size = 20 * 1024 * 1024; // 20 MiB each -> 40 MiB total (>= 32 MiB)
        let metadata = ParquetScanMetadata {
            row_groups: vec![
                ParquetRowGroup {
                    offset: 0,
                    compressed_size: row_group_size,
                    num_rows: 1_000_000,
                },
                ParquetRowGroup {
                    offset: row_group_size as i64,
                    compressed_size: row_group_size,
                    num_rows: 1_000_000,
                },
            ],
        };
        let mut file = PartitionedFile::from(ObjectMeta {
            location: Path::from("large.parquet"),
            last_modified: Default::default(),
            size: row_group_size * 2,
            e_tag: None,
            version: None,
        });
        file.extensions.insert(metadata);

        // Start with 64 file groups (oversized byte-split) under Filter -> RoundRobinBatch(64)
        let file_groups: Vec<FileGroup> = (0..64)
            .map(|i| {
                let mut f = file.clone();
                if i > 0 {
                    f.range = Some(FileRange {
                        start: (row_group_size * 2) as i64,
                        end: (row_group_size * 2) as i64,
                    });
                }
                FileGroup::new(vec![f])
            })
            .collect();
        let scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(file_groups)
        .build();
        let source: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(lit(true), source)?);
        let outer: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            filter,
            Partitioning::RoundRobinBatch(64),
        )?);

        let mut config = ConfigOptions::default();
        config.optimizer.repartition_file_scans = true;
        config.optimizer.repartition_file_min_size = 4 * 1024 * 1024; // 40 MiB / 4 MiB = 10

        let optimized = OptimizeScanPartitions.optimize(outer, &config)?;
        // Outer RoundRobin(64) must be removed because inner RoundRobin(10) already meets by_size=10.
        assert!(optimized.is::<FilterExec>());
        assert_eq!(optimized.output_partitioning().partition_count(), 10);

        // When by_size exceeds the requested partition count (e.g. 1 GiB / 8 MiB = 128 > 64),
        // the inner scan exchange already distributes across 64 partitions, so the outer
        // RoundRobin(64) must also be removed to avoid a redundant second redistribution.
        let large_rg = 512 * 1024 * 1024; // 512 MiB each -> 1 GiB total
        let large_meta = ParquetScanMetadata {
            row_groups: vec![
                ParquetRowGroup {
                    offset: 0,
                    compressed_size: large_rg,
                    num_rows: 10_000_000,
                },
                ParquetRowGroup {
                    offset: large_rg as i64,
                    compressed_size: large_rg,
                    num_rows: 10_000_000,
                },
            ],
        };
        let mut large_file = PartitionedFile::from(ObjectMeta {
            location: Path::from("huge.parquet"),
            last_modified: Default::default(),
            size: large_rg * 2,
            e_tag: None,
            version: None,
        });
        large_file.extensions.insert(large_meta);
        let large_groups: Vec<FileGroup> = (0..64)
            .map(|i| {
                let mut f = large_file.clone();
                if i > 0 {
                    f.range = Some(FileRange {
                        start: (large_rg * 2) as i64,
                        end: (large_rg * 2) as i64,
                    });
                }
                FileGroup::new(vec![f])
            })
            .collect();
        let large_scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(large_groups)
        .build();
        let large_source: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(large_scan);
        let large_filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(lit(true), large_source)?);
        let large_outer: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            large_filter,
            Partitioning::RoundRobinBatch(64),
        )?);
        let mut large_config = ConfigOptions::default();
        large_config.optimizer.repartition_file_scans = true;
        large_config.optimizer.repartition_file_min_size = 8 * 1024 * 1024;
        let large_opt = OptimizeScanPartitions.optimize(large_outer, &large_config)?;
        assert!(large_opt.is::<FilterExec>());
        assert_eq!(large_opt.output_partitioning().partition_count(), 64);

        // Below the 32 MiB cutoff (e.g. 20 MiB total with 2 row groups and 4 MiB min size),
        // an outer RoundRobin(64) must be removed rather than resized to RoundRobin(5).
        let small_rg = 10 * 1024 * 1024; // 10 MiB each -> 20 MiB total (< 32 MiB)
        let small_meta = ParquetScanMetadata {
            row_groups: vec![
                ParquetRowGroup {
                    offset: 0,
                    compressed_size: small_rg,
                    num_rows: 100_000,
                },
                ParquetRowGroup {
                    offset: small_rg as i64,
                    compressed_size: small_rg,
                    num_rows: 100_000,
                },
            ],
        };
        let mut small_file = PartitionedFile::from(ObjectMeta {
            location: Path::from("small.parquet"),
            last_modified: Default::default(),
            size: small_rg * 2,
            e_tag: None,
            version: None,
        });
        small_file.extensions.insert(small_meta);
        let small_groups: Vec<FileGroup> = (0..64)
            .map(|i| {
                let mut f = small_file.clone();
                if i > 0 {
                    f.range = Some(FileRange {
                        start: (small_rg * 2) as i64,
                        end: (small_rg * 2) as i64,
                    });
                }
                FileGroup::new(vec![f])
            })
            .collect();
        let small_scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(small_groups)
        .build();
        let small_source: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(small_scan);
        let small_filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(lit(true), small_source)?);
        let small_outer: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            small_filter,
            Partitioning::RoundRobinBatch(64),
        )?);
        let small_opt = OptimizeScanPartitions.optimize(small_outer, &config)?;
        assert!(small_opt.is::<FilterExec>());
        assert_eq!(small_opt.output_partitioning().partition_count(), 2);
        Ok(())
    }
}
