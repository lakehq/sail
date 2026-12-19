// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{Expr as DfExpr, TableProviderFilterPushDown};
use sail_plan_backend::kernel::expression::build_datafusion_filter_expr;
use sail_plan_backend::registry::{ResourceBindingKey, ResourceRegistry};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_engine::FilterPushdownStatus;
use sail_plan_engine::runtime::{ScanReadLookupRequest, ScanReadLookupResponse};

use crate::error::{PlanServiceError, PlanServiceResult};

fn decode_utf8(bytes: &[u8]) -> PlanServiceResult<String> {
    String::from_utf8(bytes.to_vec())
        .map_err(|e| PlanServiceError::InvalidInput(format!("non-UTF-8 source key: {e}")))
}

/// Negotiates filter pushdown (`Exact`, `Inexact`, `Unsupported`) against the pinned `TableProvider`.
pub fn plan_scan_read_request(
    registry: &ResourceRegistry,
    request: &ScanReadLookupRequest,
) -> PlanServiceResult<ScanReadLookupResponse> {
    let format = decode_utf8(&request.source_format)?;
    let identifier = decode_utf8(&request.source_identifier)?;
    let snapshot_version = match &request.snapshot_version {
        Some(b) => Some(decode_utf8(b)?),
        None => None,
    };
    let binding_key = ResourceBindingKey {
        format,
        identifier,
        snapshot_version,
    };
    let pinned = registry.get_source(&binding_key).ok_or_else(|| {
        PlanServiceError::Backend(sail_plan_backend::error::PlanBackendError::MissingBinding(
            format!(
                "source {}:{} missing during scan read planning",
                binding_key.format, binding_key.identifier
            ),
        ))
    })?;

    if request.candidate_filters.is_empty() {
        return Ok(ScanReadLookupResponse {
            filter_statuses: Vec::new(),
            partition_count: 1,
        });
    }

    let scan_rel = request
        .graph_snapshot
        .relation(request.scan_relation)
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "scan relation {} missing in snapshot",
                request.scan_relation.0
            ))
        })?;
    let Deferred::Ready(scan_rel_schema) = &scan_rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "scan relation schema is not ready during read planning".to_string(),
        ));
    };

    // Translate each candidate filter expression against the full source schema.
    let mut translated: Vec<Option<DfExpr>> = Vec::with_capacity(request.candidate_filters.len());
    let mut valid_indices: Vec<usize> = Vec::new();
    let mut valid_exprs: Vec<DfExpr> = Vec::new();

    for (idx, &eid) in request.candidate_filters.iter().enumerate() {
        let df_opt = build_datafusion_filter_expr(
            &request.graph_snapshot,
            eid,
            pinned.arrow_schema.as_ref(),
            Some(scan_rel_schema),
        )?;
        if let Some(expr) = df_opt {
            valid_indices.push(idx);
            valid_exprs.push(expr.clone());
            translated.push(Some(expr));
        } else {
            translated.push(None);
        }
    }

    let mut statuses = vec![FilterPushdownStatus::Unsupported; request.candidate_filters.len()];
    if !valid_exprs.is_empty() {
        let expr_refs: Vec<&DfExpr> = valid_exprs.iter().collect();
        let provider_statuses = pinned.provider.supports_filters_pushdown(&expr_refs)?;
        if provider_statuses.len() != valid_indices.len() {
            return Err(PlanServiceError::InvalidInput(format!(
                "provider returned {} filter pushdown statuses for {} filters",
                provider_statuses.len(),
                valid_indices.len()
            )));
        }
        for (orig_idx, status) in valid_indices.into_iter().zip(provider_statuses) {
            statuses[orig_idx] = match status {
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
