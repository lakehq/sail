// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::desugar::DesugarPlan;
use sail_plan_analyzer::analysis::resolve_columns::ResolveColumns;
use sail_plan_analyzer::analysis::resolve_functions::ResolveFunctions;
use sail_plan_analyzer::analysis::source::{
    ImportResolvedSources, PendingSourceItem, ResolvedSourceEntry, collect_pending_sources,
};
use sail_plan_analyzer::analysis::type_check::CheckTypes;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Deferred, Origin, PlanGraph, RelationKind, SnapshotSelector, SourceOption, SourceSyntax,
    SymbolId,
};
use sail_plan_core::rewrite::compare::has_same_structure;
use sail_plan_optimizer::logical::optimize_projections::OptimizeProjections;
use sail_plan_optimizer::logical::push_down_filter::PushDownFilter;
use sail_plan_optimizer::logical::rewrite_subqueries::RewriteSubqueries;
use sail_plan_optimizer::logical::simplify_predicates::SimplifyPredicates;
use sail_plan_optimizer::physical::bind_columns::BindColumns;
use sail_plan_optimizer::physical::effects::PlanEffects;
use sail_plan_optimizer::physical::enforcement::{EnforcePhysicalRequirements, ValidateExchanges};
use sail_plan_optimizer::physical::reads::{
    ImportScanReads, ScanReadCandidate, ScanReadDecision, collect_scan_read_candidates,
};
use sail_plan_optimizer::physical::strategies::SelectPhysicalStrategies;
use sail_plan_optimizer::physical::streaming::CheckDomains;

use crate::computation::{Computation, Either, LoopControl, LoopOutcome, Progress, PureStep};
use crate::runtime::{
    DecodedSourceOption, PlanningRuntime, RequestKind, RequestPayload, RequestSlot, ResponseBatch,
    ResponsePayload, ScanReadLookupRequest, SnapshotLookupSelector, SourceLookupRequest,
    SourceLookupSyntax,
};
use crate::schedule::markers::{
    AnalyzedMarker, AnalyzedPlan, Apply, DispatchPlan, InputValidatedMarker, LogicalInvariant,
    Optional, Plan, summarize_analyzed, summarize_logical_invariant,
};
use crate::schedule::pipeline::{PlanningOperation, PlanningOutput};

// --- Phase 1: Source Lookup Computation ---

pub(crate) struct CollectPendingSourcesStep;

impl PureStep<Plan<InputValidatedMarker>, PlanningRuntime, PlanError>
    for CollectPendingSourcesStep
{
    type Output = (Plan<InputValidatedMarker>, Vec<PendingSourceItem>);

    fn run(
        &self,
        plan: Plan<InputValidatedMarker>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let items = collect_pending_sources(plan.graph())?;
        Ok((plan, items))
    }
}

pub(crate) struct DecodePendingSourceRequestsStep;

impl PureStep<(Plan<InputValidatedMarker>, Vec<PendingSourceItem>), PlanningRuntime, PlanError>
    for DecodePendingSourceRequestsStep
{
    type Output = (
        Plan<InputValidatedMarker>,
        Vec<(PendingSourceItem, SourceLookupRequest)>,
    );

    fn run(
        &self,
        input: (Plan<InputValidatedMarker>, Vec<PendingSourceItem>),
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let (plan, items) = input;
        let decoded = decode_source_requests(plan.graph(), items)?;
        Ok((plan, decoded))
    }
}

pub(crate) struct LookupSource;

pub(crate) struct LookupSourceSuspension {
    item: PendingSourceItem,
    slot: RequestSlot,
}

impl
    Computation<(PendingSourceItem, SourceLookupRequest), PlanningRuntime, ResponseBatch, PlanError>
    for LookupSource
{
    type Output = ResolvedSourceEntry;
    type Suspension = LookupSourceSuspension;

    fn start(
        &self,
        input: (PendingSourceItem, SourceLookupRequest),
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        let (item, request) = input;
        let slot = runtime.request(
            RequestKind::ResolveSource,
            RequestPayload::ResolveSource(request),
        )?;
        Ok(Progress::Suspended(LookupSourceSuspension { item, slot }))
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &ResponseBatch,
        _runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        let response = responses.get(suspension.slot)?;
        match &response.payload {
            ResponsePayload::SourceResolved(description) => {
                Ok(Progress::Complete(ResolvedSourceEntry {
                    relation: suspension.item.relation,
                    site: suspension.item.site,
                    description: description.clone(),
                }))
            }
            _ => Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            }),
        }
    }
}

pub(crate) struct ImportSourcesAndAnalyzeStep;

impl PureStep<(Plan<InputValidatedMarker>, Vec<ResolvedSourceEntry>), PlanningRuntime, PlanError>
    for ImportSourcesAndAnalyzeStep
{
    type Output = Plan<AnalyzedMarker>;

    fn run(
        &self,
        input: (Plan<InputValidatedMarker>, Vec<ResolvedSourceEntry>),
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let (plan, resolved) = input;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ImportResolvedSources { resolved })?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&DesugarPlan)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ResolveColumns)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ResolveFunctions)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&CheckTypes)?;
        Ok(summarize_analyzed(plan))
    }
}

pub(crate) struct SelectOperationArmStep {
    pub(crate) operation: PlanningOperation,
}

impl PureStep<Plan<AnalyzedMarker>, PlanningRuntime, PlanError> for SelectOperationArmStep {
    type Output = Either<Plan<AnalyzedMarker>, Plan<AnalyzedMarker>>;

    fn run(
        &self,
        plan: Plan<AnalyzedMarker>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        match self.operation {
            PlanningOperation::Analyze => Ok(Either::Left(plan)),
            PlanningOperation::Compile => Ok(Either::Right(plan)),
        }
    }
}

pub(crate) struct FinishAnalyzeStep;

impl PureStep<Plan<AnalyzedMarker>, PlanningRuntime, PlanError> for FinishAnalyzeStep {
    type Output = PlanningOutput;

    fn run(
        &self,
        plan: Plan<AnalyzedMarker>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        Ok(PlanningOutput::Analyzed(AnalyzedPlan::from_plan(plan)))
    }
}

// --- Phase 2: Logical Optimization Bounded Fixed-Point Loop ---

pub(crate) struct PrepareLogicalStep;

impl PureStep<Plan<AnalyzedMarker>, PlanningRuntime, PlanError> for PrepareLogicalStep {
    type Output = Plan<LogicalInvariant>;

    fn run(
        &self,
        plan: Plan<AnalyzedMarker>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        runtime.charge_rewrite()?;
        let plan = plan.apply(&RewriteSubqueries)?;
        Ok(summarize_logical_invariant(plan))
    }
}

pub(crate) struct LogicalOptimizationRound;

impl PureStep<Plan<LogicalInvariant>, PlanningRuntime, PlanError> for LogicalOptimizationRound {
    type Output = LoopControl<Plan<LogicalInvariant>, Plan<LogicalInvariant>>;

    fn run(
        &self,
        plan: Plan<LogicalInvariant>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let before = plan.graph().clone();
        let enable_predicate_simplification = plan
            .graph()
            .context()
            .planning
            .enable_predicate_simplification;
        let enable_filter_pushdown = plan.graph().context().planning.enable_filter_pushdown;
        let enable_projection_pruning = plan.graph().context().planning.enable_projection_pruning;

        let step = Optional {
            enabled: enable_predicate_simplification,
            inner: Apply(SimplifyPredicates),
        };
        let plan = match step.start(plan, runtime)? {
            Progress::Complete(plan) => summarize_logical_invariant(plan),
            Progress::Suspended(never) => match never {},
        };

        let step = Optional {
            enabled: enable_filter_pushdown,
            inner: Apply(PushDownFilter),
        };
        let plan = match step.start(plan, runtime)? {
            Progress::Complete(plan) => summarize_logical_invariant(plan),
            Progress::Suspended(never) => match never {},
        };

        let step = Optional {
            enabled: enable_projection_pruning,
            inner: Apply(OptimizeProjections),
        };
        let plan = match step.start(plan, runtime)? {
            Progress::Complete(plan) => summarize_logical_invariant(plan),
            Progress::Suspended(never) => match never {},
        };

        if has_same_structure(&before, plan.graph()) {
            Ok(LoopControl::Break(plan))
        } else {
            Ok(LoopControl::Continue(plan))
        }
    }
}

pub(crate) struct AcceptBestEffortLogicalStep;

impl
    PureStep<
        LoopOutcome<Plan<LogicalInvariant>, Plan<LogicalInvariant>>,
        PlanningRuntime,
        PlanError,
    > for AcceptBestEffortLogicalStep
{
    type Output = Plan<LogicalInvariant>;

    fn run(
        &self,
        outcome: LoopOutcome<Plan<LogicalInvariant>, Plan<LogicalInvariant>>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        match outcome {
            LoopOutcome::Completed(plan) | LoopOutcome::LimitReached(plan) => Ok(plan),
        }
    }
}

// --- Phase 3: Physical Scan Read Planning & Finalization ---

pub(crate) struct CollectScanReadRequestsStep;

impl PureStep<Plan<LogicalInvariant>, PlanningRuntime, PlanError> for CollectScanReadRequestsStep {
    type Output = (
        Plan<LogicalInvariant>,
        Vec<(ScanReadCandidate, ScanReadLookupRequest)>,
    );

    fn run(
        &self,
        plan: Plan<LogicalInvariant>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let candidates = collect_scan_read_candidates(plan.graph())?;
        let pairs = build_scan_read_requests(plan.graph(), candidates)?;
        Ok((plan, pairs))
    }
}

pub(crate) struct LookupScanRead;

pub(crate) struct LookupScanReadSuspension {
    candidate: ScanReadCandidate,
    slot: RequestSlot,
}

impl
    Computation<
        (ScanReadCandidate, ScanReadLookupRequest),
        PlanningRuntime,
        ResponseBatch,
        PlanError,
    > for LookupScanRead
{
    type Output = ScanReadDecision;
    type Suspension = LookupScanReadSuspension;

    fn start(
        &self,
        input: (ScanReadCandidate, ScanReadLookupRequest),
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        let (candidate, request) = input;
        let slot = runtime.request(
            RequestKind::PlanScanRead,
            RequestPayload::PlanScanRead(request),
        )?;
        Ok(Progress::Suspended(LookupScanReadSuspension {
            candidate,
            slot,
        }))
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &ResponseBatch,
        _runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        let response = responses.get(suspension.slot)?;
        match &response.payload {
            ResponsePayload::ScanReadPlanned(planned) => {
                if planned.filter_statuses.len() != suspension.candidate.candidate_filters.len()
                    || planned.partition_count == 0
                {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                }
                Ok(Progress::Complete(ScanReadDecision {
                    scan_relation: suspension.candidate.scan_relation,
                    site: suspension.candidate.site,
                    filter_relation: suspension.candidate.filter_relation,
                    candidate_filters: suspension.candidate.candidate_filters,
                    non_pushable_filters: suspension.candidate.non_pushable_filters,
                    filter_statuses: planned.filter_statuses.clone(),
                    required_from_above: suspension.candidate.required_from_above,
                    partition_count: planned.partition_count,
                }))
            }
            _ => Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            }),
        }
    }
}

pub(crate) struct FinalizePhysicalAndDispatchStep;

impl PureStep<(Plan<LogicalInvariant>, Vec<ScanReadDecision>), PlanningRuntime, PlanError>
    for FinalizePhysicalAndDispatchStep
{
    type Output = PlanningOutput;

    fn run(
        &self,
        input: (Plan<LogicalInvariant>, Vec<ScanReadDecision>),
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let (plan, decisions) = input;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ImportScanReads { decisions })?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&PlanEffects)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&CheckDomains)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&SelectPhysicalStrategies)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&EnforcePhysicalRequirements)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ValidateExchanges)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&BindColumns)?;
        Ok(PlanningOutput::Dispatch(DispatchPlan::from_plan(plan)))
    }
}

fn decode_source_requests(
    graph: &PlanGraph,
    items: Vec<PendingSourceItem>,
) -> PlanResult<Vec<(PendingSourceItem, SourceLookupRequest)>> {
    let mut decoded = Vec::with_capacity(items.len());
    for item in items {
        let request = decode_source_request(graph, &item)?;
        decoded.push((item, request));
    }
    Ok(decoded)
}

fn decode_source_request(
    graph: &PlanGraph,
    item: &PendingSourceItem,
) -> PlanResult<SourceLookupRequest> {
    let syntax = match &item.syntax {
        SourceSyntax::NamedTable { name, options } => SourceLookupSyntax::NamedTable {
            name: decode_symbol_list(graph, name.as_slice())?,
            options: decode_options(graph, options.as_slice())?,
        },
        SourceSyntax::DataSource {
            format,
            paths,
            options,
        } => {
            let format = match format {
                Some(symbol) => Some(graph.require_symbol_owned(*symbol, Origin::none())?),
                None => None,
            };
            SourceLookupSyntax::DataSource {
                format,
                paths: decode_symbol_list(graph, paths.as_slice())?,
                options: decode_options(graph, options.as_slice())?,
            }
        }
    };
    let selector = match &item.selector {
        SnapshotSelector::Latest => SnapshotLookupSelector::Latest,
        SnapshotSelector::Version(version) => SnapshotLookupSelector::Version(*version),
        SnapshotSelector::TimestampMicroseconds(timestamp) => {
            SnapshotLookupSelector::TimestampMicroseconds(*timestamp)
        }
        SnapshotSelector::BranchOrTag(symbol) => SnapshotLookupSelector::BranchOrTag(
            graph.require_symbol_owned(*symbol, Origin::none())?,
        ),
    };
    Ok(SourceLookupRequest {
        site: item.site,
        syntax,
        selector,
    })
}

fn decode_symbol_list(graph: &PlanGraph, symbols: &[SymbolId]) -> PlanResult<Vec<String>> {
    let mut decoded = Vec::with_capacity(symbols.len());
    for &symbol in symbols {
        decoded.push(graph.require_symbol_owned(symbol, Origin::none())?);
    }
    Ok(decoded)
}

fn decode_options(
    graph: &PlanGraph,
    options: &[SourceOption],
) -> PlanResult<Vec<DecodedSourceOption>> {
    let mut decoded = Vec::with_capacity(options.len());
    for option in options {
        let key = graph.require_symbol_owned(option.key, Origin::none())?;
        let value = graph.require_symbol_owned(option.value, Origin::none())?;
        decoded.push(DecodedSourceOption { key, value });
    }
    Ok(decoded)
}

fn build_scan_read_requests(
    graph: &PlanGraph,
    candidates: Vec<ScanReadCandidate>,
) -> PlanResult<Vec<(ScanReadCandidate, ScanReadLookupRequest)>> {
    let mut pairs = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let request = build_scan_read_request(graph, &candidate)?;
        pairs.push((candidate, request));
    }
    Ok(pairs)
}

fn build_scan_read_request(
    graph: &PlanGraph,
    candidate: &ScanReadCandidate,
) -> PlanResult<ScanReadLookupRequest> {
    let source = graph.require_source(candidate.source_id, Origin::none())?;
    let source_format = graph.require_symbol_owned(source.key.format, Origin::none())?;
    let source_identifier = graph.require_symbol_owned(source.key.identifier, Origin::none())?;
    let snapshot_version = snapshot_version(graph, candidate)?;
    verify_scan_site(graph, candidate)?;
    Ok(ScanReadLookupRequest {
        site: candidate.site,
        scan_relation: candidate.scan_relation,
        source_format,
        source_identifier,
        snapshot_version,
        candidate_filters: candidate.candidate_filters.clone(),
        graph_snapshot: Box::new(graph.clone()),
    })
}

fn snapshot_version(
    graph: &PlanGraph,
    candidate: &ScanReadCandidate,
) -> PlanResult<Option<String>> {
    let Some(snapshot_id) = candidate.snapshot_id else {
        return Ok(None);
    };
    let Some(snapshot) = graph.resources().snapshot(candidate.source_id, snapshot_id) else {
        return Err(PlanError::UnresolvedSnapshot {
            origin: Origin::none(),
        });
    };
    let version = graph.require_symbol_owned(snapshot.key.version, Origin::none())?;
    Ok(Some(version))
}

fn verify_scan_site(graph: &PlanGraph, candidate: &ScanReadCandidate) -> PlanResult<()> {
    let Some(relation) = graph.relation(candidate.scan_relation) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    match &relation.kind {
        RelationKind::Scan(scan) if scan.site == candidate.site => match scan.source {
            Deferred::Ready(source_id) if source_id == candidate.source_id => Ok(()),
            _ => Err(PlanError::InvalidGraph {
                origin: relation.origin,
            }),
        },
        _ => Err(PlanError::InvalidGraph {
            origin: relation.origin,
        }),
    }
}
