// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{Expr as DataFusionExpr, TableProviderFilterPushDown};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::expression::build_datafusion_filter_expression;
use sail_plan_backend::registry::{ResourceBindingKey, ResourceRegistry};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_engine::FilterPushdownStatus;
use sail_plan_engine::runtime::{ScanReadLookupRequest, ScanReadLookupResponse};

use crate::error::{PlanServiceError, PlanServiceResult};

/// Negotiates filter pushdown (`Exact`, `Inexact`, `Unsupported`) against the pinned `TableProvider`.
pub fn plan_scan_read_request(
    registry: &ResourceRegistry,
    request: &ScanReadLookupRequest,
) -> PlanServiceResult<ScanReadLookupResponse> {
    let binding_key = ResourceBindingKey {
        format: request.source_format.clone(),
        identifier: request.source_identifier.clone(),
        snapshot_version: request.snapshot_version.clone(),
    };
    let pinned = registry.get_source(&binding_key).ok_or_else(|| {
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
    let mut valid_indices: Vec<usize> = Vec::new();
    let mut valid_expressions: Vec<DataFusionExpr> = Vec::new();

    for (i, &expression_id) in request.candidate_filters.iter().enumerate() {
        let translated = build_datafusion_filter_expression(
            &request.graph_snapshot,
            expression_id,
            pinned.arrow_schema.as_ref(),
            Some(scan_relation_schema),
        )?;
        if let Some(expression) = translated {
            valid_indices.push(i);
            valid_expressions.push(expression);
        }
    }

    let mut statuses = vec![FilterPushdownStatus::Unsupported; request.candidate_filters.len()];
    if !valid_expressions.is_empty() {
        let expression_references: Vec<&DataFusionExpr> = valid_expressions.iter().collect();
        let provider_statuses = pinned
            .provider
            .supports_filters_pushdown(&expression_references)?;
        if provider_statuses.len() != valid_indices.len() {
            return Err(PlanServiceError::InvalidInput(format!(
                "provider returned {} filter pushdown statuses for {} filters",
                provider_statuses.len(),
                valid_indices.len()
            )));
        }
        for (original_index, status) in valid_indices.into_iter().zip(provider_statuses) {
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
