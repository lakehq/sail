// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::EmissionType;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, replace_children_if_necessary,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{FileRange, PartitionedFile};
use sail_common_datafusion::input_file::InputFileMetadataSource;
use sail_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};
use sail_data_source::formats::csv::CsvSource;

/// Adjust automatic parallelism for Parquet row groups and limited CSV scans.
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
        rewrite(plan, config, false)
    }

    fn name(&self) -> &str {
        "OptimizeScanPartitions"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn rewrite(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    limited: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Blocking operators must consume their input even when their output is limited.
    let limited = (limited || plan.fetch().is_some())
        && plan.properties().emission_type != EmissionType::Final;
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
            let rewritten = rewrite(Arc::clone(child), config, limited)?;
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
        && let Some(ranges) =
            repartition_row_groups(scan, config.optimizer.repartition_file_min_size)
    {
        let mut scan = scan.clone();
        ranges.replace_file_groups(&mut scan.file_groups)?;
        return Ok(DataSourceExec::from_data_source(scan));
    }
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
        && scan_partition_count(exchange.input(), limited)
            .is_some_and(|count| count <= exchange.partitioning().partition_count())
    {
        // ExplicitRepartitionExec is intentionally not matched. Preserve the
        // scan's row-group parallelism even when it produces multiple batches,
        // without making filtered statistics exact.
        return Ok(Arc::clone(exchange.input()));
    }
    Ok(plan)
}

fn scan_partition_count(plan: &Arc<dyn ExecutionPlan>, limited: bool) -> Option<usize> {
    if plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>() {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return None;
        };
        return scan_partition_count(child, limited);
    }
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let scan = source.data_source().downcast_ref::<FileScanConfig>()?;
    if limited {
        // Round-robin exchanges coalesce sparse batches before the residual
        // filter can satisfy LIMIT, potentially reading the entire CSV file.
        let source = scan
            .file_source
            .downcast_ref::<InputFileMetadataSource>()
            .map_or(&scan.file_source, InputFileMetadataSource::file_source);
        if source
            .downcast_ref::<CsvSource>()
            .is_some_and(|csv| !csv.eq_filters().is_empty())
        {
            return Some(plan.output_partitioning().partition_count());
        }
    }
    if !scan.file_source.is::<ParquetSource>() {
        return None;
    }
    // Only apply this to scans with row-group planning metadata.
    scan.file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .all(|file| file.extensions.get::<ParquetScanMetadata>().is_some())
        .then_some(plan.output_partitioning().partition_count())
}

struct RowGroupRanges<'a> {
    count: usize,
    units: Vec<(u64, &'a PartitionedFile, FileRange)>,
}

fn repartition_row_groups(scan: &FileScanConfig, min_size: usize) -> Option<RowGroupRanges<'_>> {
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

    plan_row_group_ranges(&scan.file_groups, min_size)
}

// Parquet range pruning uses the first column's first page. An existing
// byte split owns precisely the groups whose first page lies in that split.
pub(crate) fn selected_row_groups(
    file: &PartitionedFile,
    groups: &[ParquetRowGroup],
) -> Option<Range<usize>> {
    let end = i64::try_from(file.object_meta.size).ok()?;
    if groups.first().is_some_and(|g| g.offset < 0)
        || groups.last().is_some_and(|g| g.offset >= end)
        || groups
            .windows(2)
            .any(|pair| pair[0].offset >= pair[1].offset)
    {
        return None;
    }
    let Some(range) = &file.range else {
        return Some(0..groups.len());
    };
    let start = groups.partition_point(|g| g.offset < range.start);
    let stop = groups.partition_point(|g| g.offset < range.end);
    (start <= stop).then_some(start..stop)
}

fn plan_row_group_ranges(files: &[FileGroup], min_size: usize) -> Option<RowGroupRanges<'_>> {
    let mut inputs = Vec::new();
    let mut total_size = 0u64;
    let mut num_groups = 0usize;
    for file in files.iter().flat_map(FileGroup::iter) {
        let all = &file.extensions.get::<ParquetScanMetadata>()?.row_groups;
        let selected = selected_row_groups(file, all)?;
        let end = all
            .get(selected.end)
            .map_or(i64::try_from(file.object_meta.size).ok()?, |g| g.offset);
        let groups = all.get(selected)?;
        if groups.is_empty() {
            continue;
        }
        for group in groups {
            total_size = total_size.checked_add(group.compressed_size.max(1))?;
        }
        num_groups = num_groups.checked_add(groups.len())?;
        inputs.push((file, groups, end));
    }
    let by_size = total_size.div_ceil(min_size.max(1) as u64);
    let count = files
        .len()
        .min(num_groups)
        .min(usize::try_from(by_size).unwrap_or(usize::MAX));
    if count == 0 {
        return None;
    }

    // Only split input ranges when there are multiple partitions to balance.
    let byte_budget = if count == 1 {
        u64::MAX
    } else {
        total_size / count as u64 / 8
    };
    // The group cap ensures that even a single oversized row group cannot
    // starve the other partitions of work.
    let group_cap = num_groups / count;
    let mut units = Vec::with_capacity(inputs.len());
    for (file, mut groups, end) in inputs {
        while let Some(first) = groups.first() {
            let mut size = first.compressed_size.max(1);
            let mut len = 1;
            for group in groups.iter().take(group_cap).skip(1) {
                let next = size + group.compressed_size.max(1);
                if next > byte_budget {
                    break;
                }
                size = next;
                len += 1;
            }
            groups = &groups[len..];
            let range = FileRange {
                start: first.offset,
                end: groups.first().map_or(end, |group| group.offset),
            };
            units.push((size, file, range));
        }
    }

    units.sort_by_key(|(size, ..)| Reverse(*size));
    Some(RowGroupRanges { count, units })
}

impl RowGroupRanges<'_> {
    fn replace_file_groups(self, groups: &mut Vec<FileGroup>) -> Result<()> {
        // Drop the cloned input list before materializing any output descriptors.
        // The ranges borrow the original scan, which is still live during the rewrite.
        groups.clear();
        groups.resize(self.count, FileGroup::new(vec![]));
        let mut sizes: BinaryHeap<_> = (0..self.count)
            .map(|index| Reverse((0u64, index)))
            .collect();
        for (size, file, range) in self.units {
            let mut unit = file.clone();
            unit.range = Some(range);
            // Whole-file statistics are not valid for a partial range.
            unit.statistics = None;
            let mut smallest = sizes.peek_mut().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("missing scan partition")
            })?;
            let Reverse((used, index)) = *smallest;
            groups[index].push(unit);
            *smallest = Reverse((used + size, index));
        }
        Ok(())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn input(sizes: &[u64]) -> PartitionedFile {
        let mut file = PartitionedFile::new("test.parquet", sizes.len() as u64 * 10 + 4);
        let row_groups = sizes
            .iter()
            .enumerate()
            .map(|(index, size)| ParquetRowGroup {
                offset: 4 + index as i64 * 10,
                compressed_size: *size,
                num_rows: 1,
            })
            .collect();
        file.extensions.insert(ParquetScanMetadata { row_groups });
        file
    }

    #[test]
    fn compact_ranges_cover_only_selected_row_groups() {
        let file = input(&[1; 512]);
        // A split inside a row group, a split exactly at a page offset,
        // and a gap whose row groups must not be reintroduced.
        let groups = [
            FileGroup::new(vec![file.clone().with_range(4, 1279)]),
            FileGroup::new(vec![
                file.clone().with_range(1279, 2564),
                file.with_range(3004, 5124),
            ]),
        ];
        let mut output = groups.to_vec();
        plan_row_group_ranges(&groups, 1)
            .unwrap()
            .replace_file_groups(&mut output)
            .unwrap();
        assert_eq!(output.len(), 2);
        let mut ranges = vec![];
        for file in output.iter().flat_map(FileGroup::iter) {
            let range = file.range.as_ref().unwrap();
            assert_eq!(range.start % 10, 4);
            assert_eq!(range.end % 10, 4);
            ranges.push((range.start, range.end));
        }
        assert!(ranges.len() < 32);
        let mut offsets = ranges
            .iter()
            .flat_map(|&(start, end)| (start..end).step_by(10))
            .collect::<Vec<_>>();
        offsets.sort_unstable();
        assert_eq!(
            offsets,
            (4..2564).chain(3004..5124).step_by(10).collect::<Vec<_>>()
        );
    }

    #[test]
    fn single_partition_keeps_each_input_range_intact() {
        let file = input(&[1; 32]);
        let groups = [
            FileGroup::new(vec![file.clone().with_range(4, 164)]),
            FileGroup::new(vec![file.with_range(244, 324)]),
        ];
        let plan = plan_row_group_ranges(&groups, 24).unwrap();
        assert_eq!(plan.count, 1);
        let ranges = plan
            .units
            .iter()
            .map(|(_, _, range)| (range.start, range.end))
            .collect::<Vec<_>>();
        assert_eq!(ranges, [(4, 164), (244, 324)]);
    }

    #[test]
    fn skewed_row_groups_preserve_parallelism() {
        let file = input(&[100_000, 1, 1, 1, 1, 1, 1, 1]);
        let mut groups = vec![FileGroup::new(vec![]); 4];
        groups[0].push(file);
        let mut output = groups.to_vec();
        plan_row_group_ranges(&groups, 1)
            .unwrap()
            .replace_file_groups(&mut output)
            .unwrap();
        assert_eq!(output.len(), 4);
        assert!(output.iter().all(|group| !group.files().is_empty()));
        let first = output[0].files()[0].range.as_ref().unwrap();
        assert_eq!((first.start, first.end), (4, 14));
    }
}
