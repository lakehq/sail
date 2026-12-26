// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::graph::{Deferred, PlanGraph, Scan};

use crate::admission::build_binding_key;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use crate::registry::{ExecutionLease, FunctionKernels};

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

    let plan = pinned
        .provider
        .scan(state, projection.as_deref(), &pushed_filters)
        .await?;
    Ok(plan)
}
