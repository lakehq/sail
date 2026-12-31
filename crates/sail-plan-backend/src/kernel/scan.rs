// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::BinaryHeap;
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
use sail_common_datafusion::scan::ParquetScanMetadata;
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
            let Some(groups) = repartition_row_groups(scan, min_size) else {
                return Ok(Transformed::no(node));
            };
            let new_scan = FileScanConfigBuilder::from(scan.clone())
                .with_file_groups(groups)
                .build();
            Ok(Transformed::yes(DataSourceExec::from_data_source(new_scan)))
        })
        .data()?)
}

fn repartition_row_groups(scan: &FileScanConfig, min_size: usize) -> Option<Vec<FileGroup>> {
    if scan.file_groups.len() <= 1
        || scan.output_partitioning.is_some()
        || !scan.output_ordering.is_empty()
        || scan.preserve_order
        || scan.limit.is_some()
    {
        return None;
    }
    let mut units: Vec<(u64, PartitionedFile)> = Vec::new();
    for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
        let metadata = file.extensions.get::<ParquetScanMetadata>()?;
        let file_end = i64::try_from(file.object_meta.size).ok()?;
        if metadata
            .row_groups
            .iter()
            .any(|group| group.offset < 0 || group.offset >= file_end)
            || metadata
                .row_groups
                .windows(2)
                .any(|groups| groups[0].offset >= groups[1].offset)
        {
            return None;
        }
        for (index, group) in metadata.row_groups.iter().enumerate() {
            if file
                .range
                .as_ref()
                .is_some_and(|range| !range.contains(group.offset))
            {
                continue;
            }
            let mut unit = file.clone();
            unit.range = Some(FileRange {
                start: group.offset,
                end: metadata
                    .row_groups
                    .get(index + 1)
                    .map_or(file_end, |g| g.offset),
            });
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
    let by_size = total_size.div_ceil(min_size.max(1) as u64).max(1);
    let count = scan
        .file_groups
        .len()
        .min(units.len())
        .min(usize::try_from(by_size).unwrap_or(usize::MAX));
    units.sort_by_key(|(size, _)| Reverse(*size));
    let mut groups = vec![vec![]; count];
    let mut sizes: BinaryHeap<_> = (0..count).map(|index| Reverse((0u64, index))).collect();
    for (size, file) in units {
        let Reverse((used, index)) = sizes.pop()?;
        groups[index].push(file);
        sizes.push(Reverse((used.saturating_add(size), index)));
    }
    Some(groups.into_iter().map(FileGroup::new).collect())
}
