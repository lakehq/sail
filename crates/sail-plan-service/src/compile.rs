// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_plan_backend::admission::{AdmittedPlan, build_binding_key};
use sail_plan_backend::registry::{FunctionKernels, ResourceBindingKey, ResourceRegistry};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::id::RelationId;
use sail_plan_core::graph::relation::RelationKind;
use sail_plan_engine::runtime::{Request, RequestPayload, Response, ResponsePayload};
use sail_plan_engine::{
    AnalyzedPlan, DispatchPlan, PlanningOperation, PlanningOutput, PlanningStep, resume, start,
};

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::spec_to_graph::spec_plan_to_graph;
use crate::services::pushdown::plan_scan_read_request;
use crate::services::source::resolve_source_request;

/// Result of compiling a query plan through the unified engine and admitting it in the backend.
pub struct CompiledPlan {
    pub admitted: AdmittedPlan,
    pub origins: OriginMap,
}

/// Runs the analysis-only schedule on `plan`, releasing all provisional resources on completion.
pub async fn analyze_spec(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    let plan_context = configuration.next_plan_context();
    let (graph, origins) = spec_plan_to_graph(plan, plan_context)?;
    let mut registry = ResourceRegistry::new();
    let output = drive_schedule(
        context,
        configuration,
        &mut registry,
        &origins,
        PlanningOperation::Analyze,
        graph,
    )
    .await?;
    // Release all provisional resources for portable analysis results.
    drop(registry);
    match output {
        PlanningOutput::Analyzed(analyzed) => Ok((analyzed, origins)),
        PlanningOutput::Dispatch(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Runs the full compilation schedule on `plan`, builds an `ExecutionLease` for reachable bindings,
/// and validates the result through `AdmittedPlan::try_new`.
pub async fn compile_spec(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    let plan_context = configuration.next_plan_context();
    let (graph, origins) = spec_plan_to_graph(plan, plan_context)?;
    let mut registry = ResourceRegistry::new();
    let output = drive_schedule(
        context,
        configuration,
        &mut registry,
        &origins,
        PlanningOperation::Compile,
        graph,
    )
    .await?;
    let dispatch: DispatchPlan = match output {
        PlanningOutput::Dispatch(dispatch) => dispatch,
        PlanningOutput::Analyzed(_) => {
            return Err(PlanServiceError::InvalidInput(
                "expected dispatch output from Compile schedule".to_string(),
            ));
        }
    };
    let reachable_keys = collect_reachable_source_keys(dispatch.graph())?;
    let lease = registry.into_execution_lease(&reachable_keys)?;
    let admitted = AdmittedPlan::try_new(dispatch.into_graph(), lease, kernels)?;
    Ok(CompiledPlan { admitted, origins })
}

async fn drive_schedule(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    origins: &OriginMap,
    operation: PlanningOperation,
    graph: PlanGraph,
) -> PlanServiceResult<PlanningOutput> {
    let mut step = start(operation, graph);
    loop {
        match step {
            PlanningStep::Suspended {
                continuation,
                requests,
                retired_scopes,
            } => {
                for scope in retired_scopes {
                    registry.retire_scope(scope.0);
                }
                let responses =
                    fulfill_requests(context, configuration, registry, requests).await?;
                step = resume(continuation, responses);
            }
            PlanningStep::Complete(output) => return Ok(output),
            PlanningStep::Failed(error) => {
                return Err(PlanServiceError::from_plan_error(error, origins));
            }
        }
    }
}

async fn fulfill_requests(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    requests: Vec<Request>,
) -> PlanServiceResult<Vec<Response>> {
    let mut responses = Vec::with_capacity(requests.len());
    for request in requests {
        let payload = match &request.payload {
            RequestPayload::ResolveSource(source_request) => {
                let description = resolve_source_request(
                    context,
                    configuration,
                    registry,
                    request.scope.0,
                    source_request,
                )
                .await?;
                ResponsePayload::SourceResolved(description)
            }
            RequestPayload::PlanScanRead(read_request) => {
                let planned = plan_scan_read_request(registry, read_request)?;
                ResponsePayload::ScanReadPlanned(planned)
            }
        };
        responses.push(Response {
            id: request.id,
            operation_id: request.operation_id,
            scope: request.scope,
            kind: request.kind,
            payload,
        });
    }
    Ok(responses)
}

fn collect_reachable_source_keys(
    graph: &PlanGraph,
) -> PlanServiceResult<HashSet<ResourceBindingKey>> {
    let mut keys = HashSet::new();
    let reachable_relations = graph.reachable_relations();
    for (i, &is_reachable) in reachable_relations.iter().enumerate() {
        if !is_reachable {
            continue;
        }
        let Some(relation) = graph.relation(RelationId(i as u32)) else {
            continue;
        };
        if let RelationKind::Scan(scan) = &relation.kind
            && let Deferred::Ready(source_id) = scan.source
            && let Deferred::Ready(snapshot_id) = scan.snapshot
        {
            let key = build_binding_key(graph, source_id, snapshot_id)?;
            keys.insert(key);
        }
    }
    Ok(keys)
}
