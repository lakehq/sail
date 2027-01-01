// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;
use std::sync::Arc;

use datafusion::common::{Constraints, Statistics};
use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_common_datafusion::input_file::InputFileMetadataSource;
use sail_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};
use sail_plan_core::graph::{Deferred, PlanGraph, Scan};

use crate::arrow::{schema_to_arrow, validate_arrow_schema_match};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use crate::registry::{ExecutionLease, FunctionKernels, build_binding_key};

/// Builds the physical `ExecutionPlan` for a `Scan` using its pinned `TableProvider` from `lease`.
pub async fn build_scan_execution_plan(
    graph: &PlanGraph,
    scan: &Scan,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let Deferred::Ready(source_id) = scan.source else {
        return Err(PlanBackendError::Admission(
            "unresolved source in scan kernel".to_string(),
        ));
    };
    let Deferred::Ready(snapshot_id) = scan.snapshot else {
        return Err(PlanBackendError::Admission(
            "unresolved snapshot in scan kernel".to_string(),
        ));
    };
    let Deferred::Ready(read) = &scan.read else {
        return Err(PlanBackendError::Admission(
            "unresolved scan read in scan kernel".to_string(),
        ));
    };
    let key = build_binding_key(graph, source_id, snapshot_id)?;
    let pinned = lease.source(&key).ok_or_else(|| {
        PlanBackendError::MissingBinding(format!(
            "missing pinned provider for {}:{}",
            key.format, key.identifier
        ))
    })?;
    let source = graph
        .resources()
        .source(source_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid source id {}", source_id.0)))?;
    let declared_schema = schema_to_arrow(graph.symbols(), graph.data_types(), &source.schema)?;
    validate_arrow_schema_match(pinned.arrow_schema.as_ref(), &declared_schema)?;

    let projection: Option<Vec<usize>> = read
        .projection
        .as_ref()
        .map(|columns| columns.iter().map(|&column| column as usize).collect());

    let pushed_filters = read
        .pushed_filters
        .iter()
        .filter_map(|filter| {
            match build_datafusion_expression_for_schema(
                graph,
                filter.expression,
                &pinned.arrow_schema,
                None,
                kernels,
                lease,
            ) {
                Ok(Some(expr)) => Some(Ok(expr)),
                _ => build_datafusion_filter_expression(
                    graph,
                    filter.expression,
                    pinned.arrow_schema.as_ref(),
                    None,
                )
                .transpose(),
            }
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;

    let limit = read.limit.map(|n| n as usize);
    let mut plan = pinned
        .provider
        .scan_with_options(
            state,
            projection.as_deref(),
            &pushed_filters,
            limit,
            read.wrap_input_file_metadata,
        )
        .await?;

    if !plan.children().is_empty() {
        plan = crate::finalize::finalize_provider_execution_plan(
            plan,
            state.config_options().as_ref(),
        )?;
    }
    let target_partitions = graph.context().planning.target_partitions.max(1) as usize;
    if target_partitions > 1
        && graph.context().planning.enable_repartition_file_scans
        && read.is_file_scan
        && read.output_ordering.is_empty()
        && read.limit.is_none()
    {
        plan =
            repartition_file_scan_leaves(plan, target_partitions, state.config_options().as_ref())?;
    }
    if read.wrap_input_file_metadata {
        plan = wrap_scan_with_input_file_metadata(plan)?;
    }
    if read.optimize_row_group_partitions {
        let min_size = graph.context().planning.repartition_file_min_size as usize;
        plan = optimize_parquet_row_group_partitions(plan, min_size)?;
    }

    Ok(plan)
}

fn repartition_file_scan_leaves(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
    config: &datafusion::config::ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};

    if let Ok(Some(repart)) = plan.repartitioned(target_partitions, config) {
        return Ok(repart);
    }
    Ok(plan
        .transform_up(|node| {
            if node.is::<DataSourceExec>()
                && let Ok(Some(repart)) = node.repartitioned(target_partitions, config)
            {
                return Ok(Transformed::yes(repart));
            }
            Ok(Transformed::no(node))
        })
        .data()?)
}

fn wrap_scan_with_input_file_metadata(
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};

    Ok(plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            if config.file_source.is::<InputFileMetadataSource>() {
                return Ok(Transformed::no(node));
            }
            let source = Arc::new(InputFileMetadataSource::try_new(Arc::clone(
                &config.file_source,
            ))?) as Arc<dyn FileSource>;
            let statistics = Statistics::new_unknown(source.table_schema().table_schema());
            let mut new_config = FileScanConfigBuilder::from(config.clone())
                .with_source(source)
                .with_statistics(statistics)
                .with_output_ordering(Vec::new())
                .with_output_partitioning(None)
                .build();
            new_config.constraints = Constraints::default();
            let wrapped = scan.clone().with_data_source(Arc::new(new_config));
            Ok(Transformed::yes(Arc::new(wrapped) as Arc<dyn ExecutionPlan>))
        })
        .data()?)
}

fn optimize_parquet_row_group_partitions(
    plan: Arc<dyn ExecutionPlan>,
    min_size: usize,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};

    Ok(plan
        .transform_up(|node| {
            let Some(source) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            if !scan.file_source.is::<ParquetSource>() {
                return Ok(Transformed::no(node));
            }
            let Some(ranges) = repartition_row_groups(scan, min_size) else {
                return Ok(Transformed::no(node));
            };
            let mut new_scan = scan.clone();
            ranges.replace_file_groups(&mut new_scan.file_groups)?;
            Ok(Transformed::yes(DataSourceExec::from_data_source(new_scan)))
        })
        .data()?)
}

struct RowGroupRanges<'a> {
    count: usize,
    units: Vec<(u64, &'a PartitionedFile, FileRange)>,
}

fn repartition_row_groups(scan: &FileScanConfig, min_size: usize) -> Option<RowGroupRanges<'_>> {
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

    let byte_budget = if count == 1 {
        u64::MAX
    } else {
        total_size / count as u64 / 8
    };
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
    fn replace_file_groups(self, groups: &mut Vec<FileGroup>) -> datafusion_common::Result<()> {
        groups.clear();
        groups.resize(self.count, FileGroup::new(vec![]));
        let mut sizes: BinaryHeap<_> = (0..self.count)
            .map(|index| Reverse((0u64, index)))
            .collect();
        for (size, file, range) in self.units {
            let mut unit = file.clone();
            unit.range = Some(range);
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
