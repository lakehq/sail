// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::relation::Scan;

use crate::admission::build_binding_key;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_datafusion_filter_expression;
use crate::registry::ExecutionLease;

/// Builds the physical `ExecutionPlan` for a `Scan` using its pinned `TableProvider` from `lease`.
pub async fn build_scan_execution_plan(
    graph: &PlanGraph,
    scan: &Scan,
    lease: &ExecutionLease,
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
    let pinned = lease.get_source(&key).ok_or_else(|| {
        PlanBackendError::MissingBinding(format!(
            "missing pinned provider for {}:{}",
            key.format, key.identifier
        ))
    })?;

    let projection: Option<Vec<usize>> = read
        .projection
        .as_ref()
        .map(|columns| columns.iter().map(|&column| column as usize).collect());

    let mut pushed_filters = Vec::with_capacity(read.pushed_filters.len());
    for filter in &read.pushed_filters {
        if let Some(expression) = build_datafusion_filter_expression(
            graph,
            filter.expr,
            pinned.arrow_schema.as_ref(),
            None,
        )? {
            pushed_filters.push(expression);
        }
    }

    let plan = pinned
        .provider
        .scan(state, projection.as_deref(), &pushed_filters)
        .await?;
    Ok(plan)
}
