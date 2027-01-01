// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    BoundFunctionEntry, CommandAnalysisEntry, DiscoveredFunctionEntry,
    PendingFunctionDiscoveryItem, PendingFunctionItem, PendingPivotItem, PendingSourceItem,
    ResolvedPivotEntry, ResolvedSourceEntry,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{CommandId, PlanGraph};
use sail_plan_optimizer::logical::{PreparedSubqueryBinding, PreparedSystemCallSpec};
use sail_plan_optimizer::physical::{ScanReadCandidate, ScanReadDecision};

use crate::runtime::{
    CommandAnalysisRequest, CommandPrepareRequest, CommandPrepareResponse,
    FunctionBindLookupRequest, FunctionDiscoverLookupRequest, PivotLookupRequest, PlanningRuntime,
    RequestKind, RequestPayload, ResponseBatch, ResponsePayload, ScanReadLookupRequest, ScopeId,
    SourceLookupRequest,
};
use crate::schedule::pipeline::state::PendingWait;
use crate::schedule::steps::{
    PendingCommandAnalysisItem, PendingCommandPrepareItem, pending_source_target,
};

pub(super) fn enqueue_source_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PendingSourceItem, SourceLookupRequest)>,
) -> PlanResult<Vec<PendingWait<PendingSourceItem>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::ResolveSource,
            origin,
            RequestPayload::ResolveSource(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_source_responses(
    waits: Vec<PendingWait<PendingSourceItem>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<ResolvedSourceEntry>> {
    let mut resolved = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::SourceResolved(payload) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        let (relation, command, site) = pending_source_target(&wait.item);
        resolved.push(ResolvedSourceEntry {
            relation,
            command,
            site,
            payload: payload.clone(),
        });
    }
    Ok(resolved)
}

pub(super) fn enqueue_discovery_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PendingFunctionDiscoveryItem, FunctionDiscoverLookupRequest)>,
) -> PlanResult<Vec<PendingWait<PendingFunctionDiscoveryItem>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::DiscoverFunction,
            origin,
            RequestPayload::DiscoverFunction(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_discovery_responses(
    waits: Vec<PendingWait<PendingFunctionDiscoveryItem>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<DiscoveredFunctionEntry>> {
    let mut discovered = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::FunctionDiscovered(discovered_response) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        discovered.push(DiscoveredFunctionEntry {
            expression: wait.item.expression,
            site: wait.item.site,
            capabilities: discovered_response.capabilities,
            output_field_names: discovered_response.output_field_names.clone(),
        });
    }
    Ok(discovered)
}

pub(super) fn enqueue_pivot_requests(
    runtime: &mut PlanningRuntime,
    scope: ScopeId,
    pairs: Vec<(PendingPivotItem, PivotLookupRequest)>,
) -> PlanResult<Vec<PendingWait<PendingPivotItem>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request_in_scope(
            scope,
            RequestKind::ResolvePivot,
            origin,
            RequestPayload::ResolvePivot(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_pivot_responses(
    waits: Vec<PendingWait<PendingPivotItem>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<ResolvedPivotEntry>> {
    let mut resolved = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::PivotResolved(resolution) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        resolved.push(ResolvedPivotEntry {
            relation: wait.item.relation,
            site: wait.item.site,
            resolution: resolution.clone(),
        });
    }
    Ok(resolved)
}

pub(super) fn enqueue_function_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PendingFunctionItem, FunctionBindLookupRequest)>,
) -> PlanResult<Vec<PendingWait<PendingFunctionItem>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::BindFunction,
            origin,
            RequestPayload::BindFunction(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_function_responses(
    waits: Vec<PendingWait<PendingFunctionItem>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<BoundFunctionEntry>> {
    let mut bound = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::FunctionBound(binding) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        bound.push(BoundFunctionEntry {
            expression: wait.item.expression,
            site: wait.item.site,
            binding: binding.clone(),
        });
    }
    Ok(bound)
}

pub(super) fn enqueue_command_analysis_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PendingCommandAnalysisItem, CommandAnalysisRequest)>,
) -> PlanResult<Vec<PendingWait<PendingCommandAnalysisItem>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::CommandAnalysis,
            origin,
            RequestPayload::AnalyzeCommand(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_command_analysis_responses(
    waits: Vec<PendingWait<PendingCommandAnalysisItem>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<CommandAnalysisEntry>> {
    let mut entries = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::CommandAnalyzed(analysis) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        entries.push(CommandAnalysisEntry {
            command: wait.item.command,
            site: wait.item.site,
            analysis: analysis.clone(),
        });
    }
    Ok(entries)
}

pub(super) fn enqueue_prepared_subquery_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PreparedSystemCallSpec, FunctionBindLookupRequest)>,
) -> PlanResult<Vec<PendingWait<PreparedSystemCallSpec>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::BindFunction,
            origin,
            RequestPayload::BindFunction(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_prepared_subquery_responses(
    waits: Vec<PendingWait<PreparedSystemCallSpec>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<PreparedSubqueryBinding>> {
    let mut bindings = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::FunctionBound(binding) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        bindings.push(PreparedSubqueryBinding {
            kind: wait.item.kind,
            binding: binding.clone(),
            origin: wait.origin,
        });
    }
    Ok(bindings)
}

pub(super) fn enqueue_scan_read_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(ScanReadCandidate, ScanReadLookupRequest)>,
) -> PlanResult<Vec<PendingWait<ScanReadCandidate>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::PlanScanRead,
            origin,
            RequestPayload::PlanScanRead(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_scan_read_responses(
    waits: Vec<PendingWait<ScanReadCandidate>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<ScanReadDecision>> {
    let mut decisions = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::ScanReadPlanned(planned) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        if planned.filter_statuses.len() != wait.item.candidate_filters.len()
            || planned.partition_count == 0
        {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        }
        decisions.push(ScanReadDecision {
            scan_relation: wait.item.scan_relation,
            site: wait.item.site,
            filter_relation: wait.item.filter_relation,
            candidate_filters: wait.item.candidate_filters,
            non_pushable_filters: wait.item.non_pushable_filters,
            filter_statuses: planned.filter_statuses.clone(),
            required_from_above: wait.item.required_from_above,
            partition_count: planned.partition_count,
            statistics: planned.statistics.clone(),
            is_file_scan: planned.is_file_scan,
            supports_limit_pushdown: planned.supports_limit_pushdown,
        });
    }
    Ok(decisions)
}

pub(super) fn enqueue_command_prepare_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PendingCommandPrepareItem, CommandPrepareRequest)>,
) -> PlanResult<Vec<PendingWait<PendingCommandPrepareItem>>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::PrepareCommand,
            origin,
            RequestPayload::PrepareCommand(request),
        )?;
        waits.push(PendingWait { item, origin, slot });
    }
    Ok(waits)
}

pub(super) fn decode_command_prepare_responses(
    graph: &PlanGraph,
    waits: Vec<PendingWait<PendingCommandPrepareItem>>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<(CommandId, CommandPrepareResponse)>> {
    let mut updates = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        let ResponsePayload::CommandPrepared(prepared) = &response.payload else {
            return Err(PlanError::InvalidResponse {
                origin: wait.origin,
            });
        };
        if graph.command(wait.item.command).is_none() {
            return Err(PlanError::InvalidIndex {
                origin: wait.origin,
            });
        }
        updates.push((wait.item.command, *prepared));
    }
    Ok(updates)
}
