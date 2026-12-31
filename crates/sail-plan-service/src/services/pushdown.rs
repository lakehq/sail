// SPDX-License-Identifier: Apache-2.0

use datafusion_common::stats::Precision;
use datafusion_expr::{Expr, TableProviderFilterPushDown};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use sail_plan_backend::registry::{FunctionKernels, ResourceBindingKey, ResourceRegistry};
use sail_plan_core::graph::{
    ColumnStatistics, RelationStatistics, ScanStatistics, StatisticPrecision,
};
use sail_plan_engine::runtime::{ScanReadLookupRequest, ScanReadLookupResponse};
use sail_plan_optimizer::physical::FilterPushdownStatus;

use crate::error::{PlanServiceError, PlanServiceResult};

fn convert_precision(p: Precision<usize>) -> StatisticPrecision {
    match p {
        Precision::Exact(v) => StatisticPrecision::Exact(v as u64),
        Precision::Inexact(v) => StatisticPrecision::Estimate(v as u64),
        Precision::Absent => StatisticPrecision::Unknown,
    }
}

fn convert_statistics(stats: Option<datafusion_common::Statistics>) -> ScanStatistics {
    let Some(stats) = stats else {
        return ScanStatistics::unknown();
    };
    let columns = stats
        .column_statistics
        .into_iter()
        .map(|col| ColumnStatistics {
            null_count: convert_precision(col.null_count),
            distinct_count: convert_precision(col.distinct_count),
            min_value: None,
            max_value: None,
            exact_min_max: false,
        })
        .collect();
    ScanStatistics {
        relation: RelationStatistics {
            row_count: convert_precision(stats.num_rows),
            total_byte_size: convert_precision(stats.total_byte_size),
        },
        columns,
    }
}

/// Negotiates filter pushdown (`Exact`, `Inexact`, `Unsupported`) against the pinned `TableProvider`
/// using the self-contained portable `ExpressionFragment` carried by `ScanReadLookupRequest`.
pub(crate) fn plan_scan_read_request(
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    request: &ScanReadLookupRequest,
) -> PlanServiceResult<ScanReadLookupResponse> {
    let binding_key = ResourceBindingKey {
        format: request.source_format.clone(),
        identifier: request.source_identifier.clone(),
        snapshot_version: request.snapshot_version.clone(),
    };
    let pinned = registry.source(&binding_key).ok_or_else(|| {
        PlanServiceError::Backend(PlanBackendError::MissingBinding(format!(
            "source {}:{} missing during scan read planning",
            binding_key.format, binding_key.identifier
        )))
    })?;

    let statistics = convert_statistics(pinned.provider.statistics());
    let supports_limit_pushdown = pinned.provider.is_file_scan();
    let is_file_scan = supports_limit_pushdown
        || matches!(
            binding_key.format.as_str(),
            "delta" | "iceberg" | "parquet" | "csv" | "json" | "avro" | "arrow" | "text" | "binary"
        );
    let partition_count = pinned
        .provider
        .known_partition_count()
        .map(|n| n.max(1) as u32)
        .unwrap_or(2);

    if request.candidate_indices.is_empty() {
        return Ok(ScanReadLookupResponse {
            filter_statuses: Vec::new(),
            partition_count,
            statistics,
            is_file_scan,
            supports_limit_pushdown,
        });
    }

    let Some(fragment) = &request.filter_fragment else {
        return Err(PlanServiceError::InvalidInput(
            "missing filter fragment for non-empty scan pushdown candidates".to_string(),
        ));
    };
    if fragment.roots.len() != request.candidate_indices.len() {
        return Err(PlanServiceError::InvalidInput(format!(
            "filter fragment root count {} does not match candidate count {}",
            fragment.roots.len(),
            request.candidate_indices.len()
        )));
    }
    let Some(scan_relation_schema) = &fragment.input_schema else {
        return Err(PlanServiceError::InvalidInput(
            "scan filter fragment is missing input schema".to_string(),
        ));
    };
    let eval_graph = fragment.to_eval_graph().map_err(PlanBackendError::from)?;

    // Translate each candidate filter expression against the full source schema, preserving
    // explicit candidate index alignment.
    let translated_filters = request
        .candidate_indices
        .iter()
        .zip(fragment.roots.iter())
        .filter_map(|(&candidate_idx, &expression_id)| {
            let idx = candidate_idx as usize;
            match build_datafusion_expression_for_schema(
                &eval_graph,
                expression_id,
                &pinned.arrow_schema,
                Some(scan_relation_schema),
                kernels,
                registry,
            ) {
                Ok(Some(expression)) => Some(Ok((idx, expression))),
                _ => build_datafusion_filter_expression(
                    &eval_graph,
                    expression_id,
                    pinned.arrow_schema.as_ref(),
                    Some(scan_relation_schema),
                )
                .map(|maybe_expression| maybe_expression.map(|expression| (idx, expression)))
                .transpose(),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut statuses = vec![FilterPushdownStatus::Unsupported; request.candidate_indices.len()];
    if !translated_filters.is_empty() {
        let expression_references: Vec<&Expr> = translated_filters
            .iter()
            .map(|(_, expression)| expression)
            .collect();
        let provider_statuses = pinned
            .provider
            .supports_filters_pushdown(&expression_references)?;
        if provider_statuses.len() != translated_filters.len() {
            return Err(PlanServiceError::InvalidInput(format!(
                "provider returned {} filter pushdown statuses for {} filters",
                provider_statuses.len(),
                translated_filters.len()
            )));
        }
        for ((original_index, _), status) in translated_filters.into_iter().zip(provider_statuses) {
            if original_index >= statuses.len() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "candidate index {original_index} out of bounds for {} filters",
                    statuses.len()
                )));
            }
            statuses[original_index] = match status {
                TableProviderFilterPushDown::Exact => FilterPushdownStatus::Exact,
                TableProviderFilterPushDown::Inexact => FilterPushdownStatus::Inexact,
                TableProviderFilterPushDown::Unsupported => FilterPushdownStatus::Unsupported,
            };
        }
    }

    Ok(ScanReadLookupResponse {
        filter_statuses: statuses,
        partition_count,
        statistics,
        is_file_scan,
        supports_limit_pushdown,
    })
}
