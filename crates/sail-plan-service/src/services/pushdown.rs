// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::TableProviderFilterPushDown;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use sail_plan_backend::registry::{FunctionKernels, ResourceBindingKey, ResourceRegistry};
use sail_plan_core::graph::Deferred;
use sail_plan_engine::runtime::{ScanReadLookupRequest, ScanReadLookupResponse};
use sail_plan_optimizer::physical::FilterPushdownStatus;

use crate::error::{PlanServiceError, PlanServiceResult};

/// Negotiates filter pushdown (`Exact`, `Inexact`, `Unsupported`) against the pinned `TableProvider`.
pub fn plan_scan_read_request(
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

    if request.candidate_filters.is_empty() {
        return Ok(ScanReadLookupResponse {
            filter_statuses: Vec::new(),
            partition_count: 1,
        });
    }

    let scan_relation = request
        .graph_snapshot
        .relation(request.scan_relation)
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "scan relation {} missing in snapshot",
                request.scan_relation.0
            ))
        })?;
    let Deferred::Ready(scan_relation_schema) = &scan_relation.schema else {
        return Err(PlanServiceError::InvalidInput(
            "scan relation schema is not ready during read planning".to_string(),
        ));
    };

    // Translate each candidate filter expression against the full source schema.
    let translated_filters = request
        .candidate_filters
        .iter()
        .enumerate()
        .filter_map(|(i, &expression_id)| {
            match build_datafusion_expression_for_schema(
                &request.graph_snapshot,
                expression_id,
                &pinned.arrow_schema,
                Some(scan_relation_schema),
                kernels,
                registry,
            ) {
                Ok(Some(expression)) => Some(Ok((i, expression))),
                _ => build_datafusion_filter_expression(
                    &request.graph_snapshot,
                    expression_id,
                    pinned.arrow_schema.as_ref(),
                    Some(scan_relation_schema),
                )
                .map(|maybe_expression| maybe_expression.map(|expression| (i, expression)))
                .transpose(),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut statuses = vec![FilterPushdownStatus::Unsupported; request.candidate_filters.len()];
    if !translated_filters.is_empty() {
        let expression_references: Vec<&datafusion_expr::Expr> = translated_filters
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
            statuses[original_index] = match status {
                TableProviderFilterPushDown::Exact => FilterPushdownStatus::Exact,
                TableProviderFilterPushDown::Inexact => FilterPushdownStatus::Inexact,
                TableProviderFilterPushDown::Unsupported => FilterPushdownStatus::Unsupported,
            };
        }
    }

    Ok(ScanReadLookupResponse {
        filter_statuses: statuses,
        partition_count: 1,
    })
}
