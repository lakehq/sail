// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    BindScopes, BoundFunctionEntry, CheckTypes, DesugarPlan, DiscoveredFunctionEntry,
    ImportBoundFunctions, ImportDiscoveredFunctions, ImportResolvedSources,
    PendingFunctionDiscoveryItem, PendingFunctionItem, PendingSourceItem, PropagateTypes,
    ResolveColumns, ResolveFunctions, ResolvedSourceEntry, collect_pending_function_discoveries,
    collect_pending_functions, collect_pending_sources,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CompactTableBuilder, Deferred, ExpressionId, ExpressionKind, Origin, PlanGraph, RelationKind,
    SnapshotSelector, SourceOption, SourceSyntax, SymbolId,
};
use sail_plan_optimizer::logical::{
    OptimizeProjections, PushDownFilter, RewriteSubqueries, SimplifyPredicates,
};
use sail_plan_optimizer::physical::{
    BindColumns, CheckDomains, EnforcePhysicalRequirements, ImportScanReads, PlanEffects,
    ScanReadCandidate, ScanReadDecision, SelectPhysicalStrategies, ValidateExchanges,
    collect_scan_read_candidates,
};

use crate::computation::{Computation, Either, LoopControl, LoopOutcome, Progress, PureStep};
use crate::runtime::{
    DecodedSourceOption, FunctionBindArgumentDescriptor, FunctionBindLookupRequest,
    FunctionDiscoverLookupRequest, PlanningRuntime, RequestKind, RequestPayload, RequestSlot,
    ResponseBatch, ResponsePayload, ScanReadLookupRequest, SnapshotLookupSelector,
    SourceLookupRequest, SourceLookupSyntax,
};
use crate::schedule::markers::{
    AnalyzedMarker, AnalyzedPlan, Apply, ColumnsResolvedMarker, DispatchPlan, InputValidatedMarker,
    LogicalInvariant, Optional, Plan, summarize_analyzed, summarize_columns_resolved,
    summarize_input_validated, summarize_logical_invariant,
};
use crate::schedule::pipeline::{PlanningOutput, ScheduleMode};

// --- Phase 1a: Scope Binding & Iterative Source/View Resolution ---

pub(crate) struct BindScopesAndCollectSourcesStep;

impl PureStep<Plan<InputValidatedMarker>, PlanningRuntime, PlanError>
    for BindScopesAndCollectSourcesStep
{
    type Output = Either<
        Plan<InputValidatedMarker>,
        (
            Plan<InputValidatedMarker>,
            Vec<(PendingSourceItem, SourceLookupRequest)>,
        ),
    >;

    fn run(
        &self,
        plan: Plan<InputValidatedMarker>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        runtime.charge_rewrite()?;
        let plan = summarize_input_validated(plan.apply(&BindScopes)?);
        let items = collect_pending_sources(plan.graph())?;
        if items.is_empty() {
            Ok(Either::Left(plan))
        } else {
            let built = build_source_requests(plan.graph(), items)?;
            Ok(Either::Right((plan, built)))
        }
    }
}

pub(crate) struct BreakSourcesLoopStep;

impl PureStep<Plan<InputValidatedMarker>, PlanningRuntime, PlanError> for BreakSourcesLoopStep {
    type Output = LoopControl<Plan<InputValidatedMarker>, Plan<InputValidatedMarker>>;

    fn run(
        &self,
        plan: Plan<InputValidatedMarker>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        Ok(LoopControl::Break(plan))
    }
}

pub(crate) struct LookupSource;

pub(crate) struct LookupSourceSuspension {
    item: PendingSourceItem,
    origin: Origin,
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
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::ResolveSource,
            origin,
            RequestPayload::ResolveSource(request),
        )?;
        Ok(Progress::Suspended(LookupSourceSuspension {
            item,
            origin,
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
            ResponsePayload::SourceResolved(payload) => {
                let (relation, command, site) = pending_source_target(&suspension.item);
                Ok(Progress::Complete(ResolvedSourceEntry {
                    relation,
                    command,
                    site,
                    payload: payload.clone(),
                }))
            }
            _ => Err(PlanError::InvalidResponse {
                origin: suspension.origin,
            }),
        }
    }
}

pub(crate) struct ImportSourcesContinueStep;

impl PureStep<(Plan<InputValidatedMarker>, Vec<ResolvedSourceEntry>), PlanningRuntime, PlanError>
    for ImportSourcesContinueStep
{
    type Output = LoopControl<Plan<InputValidatedMarker>, Plan<InputValidatedMarker>>;

    fn run(
        &self,
        input: (Plan<InputValidatedMarker>, Vec<ResolvedSourceEntry>),
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let (plan, resolved) = input;
        runtime.charge_rewrite()?;
        let plan = summarize_input_validated(plan.apply(&ImportResolvedSources { resolved })?);
        Ok(LoopControl::Continue(plan))
    }
}

pub(crate) struct AcceptSourcesAndCollectDiscoveriesStep;

impl
    PureStep<
        LoopOutcome<Plan<InputValidatedMarker>, Plan<InputValidatedMarker>>,
        PlanningRuntime,
        PlanError,
    > for AcceptSourcesAndCollectDiscoveriesStep
{
    type Output = (
        Plan<InputValidatedMarker>,
        Vec<(PendingFunctionDiscoveryItem, FunctionDiscoverLookupRequest)>,
    );

    fn run(
        &self,
        outcome: LoopOutcome<Plan<InputValidatedMarker>, Plan<InputValidatedMarker>>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let plan = match outcome {
            LoopOutcome::Completed(plan) => plan,
            LoopOutcome::LimitReached(_) => {
                return Err(PlanError::ResourceLimit {
                    origin: Origin::none(),
                });
            }
        };
        let items = collect_pending_function_discoveries(plan.graph())?;
        let requests = build_function_discovery_requests(plan.graph(), items)?;
        Ok((plan, requests))
    }
}

pub(crate) struct LookupFunctionDiscovery;

pub(crate) struct LookupFunctionDiscoverySuspension {
    item: PendingFunctionDiscoveryItem,
    origin: Origin,
    slot: RequestSlot,
}

impl
    Computation<
        (PendingFunctionDiscoveryItem, FunctionDiscoverLookupRequest),
        PlanningRuntime,
        ResponseBatch,
        PlanError,
    > for LookupFunctionDiscovery
{
    type Output = DiscoveredFunctionEntry;
    type Suspension = LookupFunctionDiscoverySuspension;

    fn start(
        &self,
        input: (PendingFunctionDiscoveryItem, FunctionDiscoverLookupRequest),
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        let (item, request) = input;
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::DiscoverFunction,
            origin,
            RequestPayload::DiscoverFunction(request),
        )?;
        Ok(Progress::Suspended(LookupFunctionDiscoverySuspension {
            item,
            origin,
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
            ResponsePayload::FunctionDiscovered(capabilities) => {
                Ok(Progress::Complete(DiscoveredFunctionEntry {
                    expression: suspension.item.expression,
                    site: suspension.item.site,
                    capabilities: *capabilities,
                }))
            }
            _ => Err(PlanError::InvalidResponse {
                origin: suspension.origin,
            }),
        }
    }
}

pub(crate) struct ImportDiscoveriesAndResolveColumnsStep;

impl
    PureStep<(Plan<InputValidatedMarker>, Vec<DiscoveredFunctionEntry>), PlanningRuntime, PlanError>
    for ImportDiscoveriesAndResolveColumnsStep
{
    type Output = Plan<ColumnsResolvedMarker>;

    fn run(
        &self,
        input: (Plan<InputValidatedMarker>, Vec<DiscoveredFunctionEntry>),
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let (mut plan, discovered) = input;
        if !discovered.is_empty() {
            runtime.charge_rewrite()?;
            plan =
                summarize_input_validated(plan.apply(&ImportDiscoveredFunctions { discovered })?);
        }
        runtime.charge_rewrite()?;
        let plan = plan.apply(&DesugarPlan)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ResolveColumns)?;
        Ok(summarize_columns_resolved(plan))
    }
}

// --- Phase 1b: Wavefront Type Propagation & External Function Binding ---

pub(crate) struct PropagateAndCollectFunctionsStep;

impl PureStep<Plan<ColumnsResolvedMarker>, PlanningRuntime, PlanError>
    for PropagateAndCollectFunctionsStep
{
    type Output = Either<
        Plan<ColumnsResolvedMarker>,
        (
            Plan<ColumnsResolvedMarker>,
            Vec<(PendingFunctionItem, FunctionBindLookupRequest)>,
        ),
    >;

    fn run(
        &self,
        plan: Plan<ColumnsResolvedMarker>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        runtime.charge_rewrite()?;
        let plan = summarize_columns_resolved(plan.apply(&PropagateTypes)?);
        let items = collect_pending_functions(plan.graph())?;
        if items.is_empty() {
            Ok(Either::Left(plan))
        } else {
            let built = build_function_requests(plan.graph(), items)?;
            Ok(Either::Right((plan, built)))
        }
    }
}

pub(crate) struct BreakFunctionsLoopStep;

impl PureStep<Plan<ColumnsResolvedMarker>, PlanningRuntime, PlanError> for BreakFunctionsLoopStep {
    type Output = LoopControl<Plan<ColumnsResolvedMarker>, Plan<ColumnsResolvedMarker>>;

    fn run(
        &self,
        plan: Plan<ColumnsResolvedMarker>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        Ok(LoopControl::Break(plan))
    }
}

pub(crate) struct LookupFunction;

pub(crate) struct LookupFunctionSuspension {
    item: PendingFunctionItem,
    origin: Origin,
    slot: RequestSlot,
}

impl
    Computation<
        (PendingFunctionItem, FunctionBindLookupRequest),
        PlanningRuntime,
        ResponseBatch,
        PlanError,
    > for LookupFunction
{
    type Output = BoundFunctionEntry;
    type Suspension = LookupFunctionSuspension;

    fn start(
        &self,
        input: (PendingFunctionItem, FunctionBindLookupRequest),
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        let (item, request) = input;
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::BindFunction,
            origin,
            RequestPayload::BindFunction(request),
        )?;
        Ok(Progress::Suspended(LookupFunctionSuspension {
            item,
            origin,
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
            ResponsePayload::FunctionBound(binding) => Ok(Progress::Complete(BoundFunctionEntry {
                expression: suspension.item.expression,
                site: suspension.item.site,
                binding: binding.clone(),
            })),
            _ => Err(PlanError::InvalidResponse {
                origin: suspension.origin,
            }),
        }
    }
}

pub(crate) struct ImportFunctionsContinueStep;

impl PureStep<(Plan<ColumnsResolvedMarker>, Vec<BoundFunctionEntry>), PlanningRuntime, PlanError>
    for ImportFunctionsContinueStep
{
    type Output = LoopControl<Plan<ColumnsResolvedMarker>, Plan<ColumnsResolvedMarker>>;

    fn run(
        &self,
        input: (Plan<ColumnsResolvedMarker>, Vec<BoundFunctionEntry>),
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let (plan, bindings) = input;
        runtime.charge_rewrite()?;
        let plan =
            summarize_columns_resolved(plan.apply(&ImportBoundFunctions { bound: bindings })?);
        Ok(LoopControl::Continue(plan))
    }
}

pub(crate) struct FinalizeAnalysisStep;

impl
    PureStep<
        LoopOutcome<Plan<ColumnsResolvedMarker>, Plan<ColumnsResolvedMarker>>,
        PlanningRuntime,
        PlanError,
    > for FinalizeAnalysisStep
{
    type Output = Plan<AnalyzedMarker>;

    fn run(
        &self,
        outcome: LoopOutcome<Plan<ColumnsResolvedMarker>, Plan<ColumnsResolvedMarker>>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let plan = match outcome {
            LoopOutcome::Completed(plan) | LoopOutcome::LimitReached(plan) => plan,
        };
        runtime.charge_rewrite()?;
        let plan = plan.apply(&ResolveFunctions)?;
        runtime.charge_rewrite()?;
        let plan = plan.apply(&CheckTypes)?;
        Ok(summarize_analyzed(plan))
    }
}

pub(crate) struct SelectOperationArmStep {
    pub(crate) operation: ScheduleMode,
}

impl PureStep<Plan<AnalyzedMarker>, PlanningRuntime, PlanError> for SelectOperationArmStep {
    type Output = Either<Plan<AnalyzedMarker>, Plan<AnalyzedMarker>>;

    fn run(
        &self,
        plan: Plan<AnalyzedMarker>,
        _runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        match self.operation {
            ScheduleMode::Analyze => Ok(Either::Left(plan)),
            ScheduleMode::Compile => Ok(Either::Right(plan)),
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

        if before == *plan.graph() {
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
    origin: Origin,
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
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::PlanScanRead,
            origin,
            RequestPayload::PlanScanRead(request),
        )?;
        Ok(Progress::Suspended(LookupScanReadSuspension {
            candidate,
            origin,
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
                        origin: suspension.origin,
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
                origin: suspension.origin,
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

// --- Request Builders ---

fn pending_source_target(
    item: &PendingSourceItem,
) -> (
    Option<sail_plan_core::graph::RelationId>,
    Option<sail_plan_core::graph::CommandId>,
    sail_plan_core::graph::SiteId,
) {
    match item {
        PendingSourceItem::Scan { relation, site, .. }
        | PendingSourceItem::LocalRelation { relation, site, .. }
        | PendingSourceItem::Extension { relation, site, .. } => (Some(*relation), None, *site),
        PendingSourceItem::CommandAction { command, site, .. } => (None, Some(*command), *site),
    }
}

fn build_source_requests(
    graph: &PlanGraph,
    items: Vec<PendingSourceItem>,
) -> PlanResult<Vec<(PendingSourceItem, SourceLookupRequest)>> {
    let mut requests = Vec::with_capacity(items.len());
    for item in items {
        let request = build_source_request(graph, &item)?;
        requests.push((item, request));
    }
    Ok(requests)
}

fn relation_origin(graph: &PlanGraph, id: sail_plan_core::graph::RelationId) -> Origin {
    match graph.relation(id) {
        Some(r) => r.origin,
        None => Origin::none(),
    }
}

fn command_origin(graph: &PlanGraph, id: sail_plan_core::graph::CommandId) -> Origin {
    match graph.command(id) {
        Some(c) => c.origin,
        None => Origin::none(),
    }
}

fn build_source_request(
    graph: &PlanGraph,
    item: &PendingSourceItem,
) -> PlanResult<SourceLookupRequest> {
    match item {
        PendingSourceItem::Scan {
            relation,
            site,
            syntax,
            selector,
        } => {
            let origin = relation_origin(graph, *relation);
            let syntax = match syntax {
                SourceSyntax::NamedTable { name, options } => SourceLookupSyntax::NamedTable {
                    name: build_symbol_list(graph, name.as_slice())?,
                    options: build_options(graph, options.as_slice())?,
                },
                SourceSyntax::DataSource {
                    format,
                    paths,
                    options,
                    is_streaming,
                    ..
                } => {
                    let format = match format {
                        Some(symbol) => Some(graph.require_symbol_owned(*symbol, origin)?),
                        None => None,
                    };
                    SourceLookupSyntax::DataSource {
                        format,
                        paths: build_symbol_list(graph, paths.as_slice())?,
                        options: build_options(graph, options.as_slice())?,
                        is_streaming: *is_streaming,
                    }
                }
                SourceSyntax::TableFunction { name, options, .. } => {
                    SourceLookupSyntax::TableFunction {
                        name: build_symbol_list(graph, name.as_slice())?,
                        options: build_options(graph, options.as_slice())?,
                        relation: *relation,
                    }
                }
                SourceSyntax::DynamicTable { options, .. } => SourceLookupSyntax::DynamicTable {
                    options: build_options(graph, options.as_slice())?,
                    relation: *relation,
                },
            };
            let selector = match selector {
                SnapshotSelector::Latest => SnapshotLookupSelector::Latest,
                SnapshotSelector::Version(version) => SnapshotLookupSelector::Version(*version),
                SnapshotSelector::TimestampMicroseconds(timestamp) => {
                    SnapshotLookupSelector::TimestampMicroseconds(*timestamp)
                }
                SnapshotSelector::BranchOrTag(symbol) => SnapshotLookupSelector::BranchOrTag(
                    graph.require_symbol_owned(*symbol, origin)?,
                ),
                SnapshotSelector::VersionExpression(expression) => {
                    let fragment =
                        graph.extract_expression_fragment(&[*expression], None, Vec::new())?;
                    SnapshotLookupSelector::VersionExpression {
                        expression: *expression,
                        fragment,
                    }
                }
                SnapshotSelector::TimestampExpression(expression) => {
                    let fragment =
                        graph.extract_expression_fragment(&[*expression], None, Vec::new())?;
                    SnapshotLookupSelector::TimestampExpression {
                        expression: *expression,
                        fragment,
                    }
                }
            };
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax,
                selector,
            })
        }
        PendingSourceItem::LocalRelation {
            relation,
            site,
            binding_id,
        } => {
            let origin = relation_origin(graph, *relation);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax: SourceLookupSyntax::LocalRelation {
                    binding_id: graph.require_symbol_owned(*binding_id, origin)?,
                },
                selector: SnapshotLookupSelector::Latest,
            })
        }
        PendingSourceItem::Extension {
            relation,
            site,
            kind,
        } => {
            let origin = relation_origin(graph, *relation);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax: SourceLookupSyntax::Extension {
                    kind: graph.require_symbol_owned(*kind, origin)?,
                    relation: *relation,
                },
                selector: SnapshotLookupSelector::Latest,
            })
        }
        PendingSourceItem::CommandAction {
            command,
            site,
            kind,
        } => {
            let origin = command_origin(graph, *command);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax: SourceLookupSyntax::CommandAction {
                    kind: graph.require_symbol_owned(*kind, origin)?,
                    command: *command,
                },
                selector: SnapshotLookupSelector::Latest,
            })
        }
    }
}

fn build_function_discovery_requests(
    graph: &PlanGraph,
    items: Vec<PendingFunctionDiscoveryItem>,
) -> PlanResult<Vec<(PendingFunctionDiscoveryItem, FunctionDiscoverLookupRequest)>> {
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let request = build_function_discovery_request(graph, &item)?;
        pairs.push((item, request));
    }
    Ok(pairs)
}

fn build_function_discovery_request(
    graph: &PlanGraph,
    item: &PendingFunctionDiscoveryItem,
) -> PlanResult<FunctionDiscoverLookupRequest> {
    Ok(FunctionDiscoverLookupRequest {
        site: item.site,
        expression: item.expression,
        origin: item.origin,
        name: build_symbol_list(graph, item.syntax.name.as_slice())?,
        inline_id: item.syntax.inline_id,
        inline_is_aggregate: item.syntax.inline_is_aggregate,
        is_user_defined: item.syntax.is_user_defined,
        is_internal: item.syntax.is_internal,
    })
}

fn build_function_requests(
    graph: &PlanGraph,
    items: Vec<PendingFunctionItem>,
) -> PlanResult<Vec<(PendingFunctionItem, FunctionBindLookupRequest)>> {
    let mut requests = Vec::with_capacity(items.len());
    for item in items {
        let request = build_function_request(graph, &item)?;
        requests.push((item, request));
    }
    Ok(requests)
}

fn extract_call_bind_tables(
    graph: &PlanGraph,
    expression: ExpressionId,
) -> PlanResult<(
    Origin,
    CompactTableBuilder,
    Vec<FunctionBindArgumentDescriptor>,
    Vec<sail_plan_core::graph::Field>,
)> {
    let Some(expr) = graph.expression(expression) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = expr.origin;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return Err(PlanError::InvalidGraph { origin });
    };
    let mut tables = CompactTableBuilder::new(graph.data_types().len(), graph.values().len());
    let arguments =
        build_function_arg_descriptors(graph, &mut tables, call.arguments.as_slice(), origin)?;
    let order_by_fields = collect_order_by_fields(graph, &mut tables, call.order_by.as_slice())?;
    Ok((origin, tables, arguments, order_by_fields))
}

fn build_function_request(
    graph: &PlanGraph,
    item: &PendingFunctionItem,
) -> PlanResult<FunctionBindLookupRequest> {
    let (origin, tables, arguments, order_by_fields) =
        extract_call_bind_tables(graph, item.expression)?;
    let (symbols, data_types, values) = tables.into_parts();
    let name = build_symbol_list(graph, item.syntax.name.as_slice())?;
    let is_window = is_expression_used_as_window(graph, item.expression);
    let is_generator = is_expression_used_as_generator(graph, item.expression);
    let is_distinct = item.is_distinct || item.syntax.is_distinct;
    let ignore_nulls = item.ignore_nulls.or(item.syntax.ignore_nulls);
    let has_filter = item.has_filter || item.syntax.filter.is_some();
    #[expect(clippy::unnecessary_first_then_check)]
    let has_order_by = item.has_order_by || item.syntax.order_by.first().is_some();
    Ok(FunctionBindLookupRequest {
        site: item.site,
        expression: item.expression,
        origin,
        name,
        inline_id: item.syntax.inline_id,
        is_distinct,
        is_user_defined: item.syntax.is_user_defined,
        is_internal: item.syntax.is_internal,
        ignore_nulls,
        has_filter,
        has_order_by,
        is_window,
        is_generator,
        symbols,
        data_types,
        values,
        arguments,
        order_by_fields,
    })
}

fn build_function_arg_descriptors(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    args: &[sail_plan_core::graph::CallArgument],
    origin: Origin,
) -> PlanResult<Vec<FunctionBindArgumentDescriptor>> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        out.push(build_function_arg_descriptor(
            graph, tables, &args[i], origin,
        )?);
        i += 1;
    }
    Ok(out)
}

fn collect_order_by_fields(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    orders: &[sail_plan_core::graph::SortOrderExpr],
) -> PlanResult<Vec<sail_plan_core::graph::Field>> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < orders.len() {
        if let Some(sort_node) = graph.expression(orders[i].expression)
            && let Deferred::Ready(f) = &sort_node.field
        {
            out.push(tables.copy_field(graph.symbols(), graph.data_types(), f)?);
        }
        i += 1;
    }
    Ok(out)
}

fn build_function_arg_descriptor(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    arg: &sail_plan_core::graph::CallArgument,
    origin: Origin,
) -> PlanResult<FunctionBindArgumentDescriptor> {
    let Some(arg_node) = graph.expression(arg.expression) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    let Deferred::Ready(field) = &arg_node.field else {
        return Err(PlanError::InvalidGraph {
            origin: arg_node.origin,
        });
    };
    let copied_field = tables.copy_field(graph.symbols(), graph.data_types(), field)?;
    let alias = match arg.name {
        Some(sym) => Some(graph.require_symbol_owned(sym, origin)?),
        None => None,
    };
    let lambda_params = extract_lambda_param_names(graph, arg_node)?;
    let (literal_value, constant_fragment) = match &arg_node.kind {
        ExpressionKind::Literal(tv) => {
            let copied = tables.copy_typed_value(
                graph.symbols(),
                graph.data_types(),
                graph.values(),
                *tv,
            )?;
            (Some(copied), None)
        }
        _ => {
            let frag = if is_foldable_constant_candidate(graph, arg.expression) {
                graph
                    .extract_expression_fragment(&[arg.expression], None, Vec::new())
                    .ok()
            } else {
                None
            };
            (None, frag)
        }
    };
    Ok(FunctionBindArgumentDescriptor {
        field: copied_field,
        alias,
        lambda_params,
        literal_value,
        constant_fragment,
    })
}

fn extract_lambda_param_names(
    graph: &PlanGraph,
    arg_node: &sail_plan_core::graph::Expression,
) -> PlanResult<Option<Vec<String>>> {
    match &arg_node.kind {
        ExpressionKind::Lambda(lambda) => Ok(Some(collect_lambda_param_names(
            graph,
            lambda.parameters.as_slice(),
            arg_node.origin,
        )?)),
        _ => Ok(None),
    }
}

fn collect_lambda_param_names(
    graph: &PlanGraph,
    params: &[sail_plan_core::graph::LambdaParam],
    origin: Origin,
) -> PlanResult<Vec<String>> {
    let mut names = Vec::with_capacity(params.len());
    let mut i = 0usize;
    while i < params.len() {
        let text = match params[i].name.last() {
            Some(sym) => graph.require_symbol_owned(*sym, origin)?,
            None => String::from("_"),
        };
        names.push(text);
        i += 1;
    }
    Ok(names)
}

fn is_foldable_constant_candidate(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() {
            return false;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        if !is_node_foldable_constant(expr) {
            return false;
        }
        expr.push_children(&mut stack);
    }
    true
}

fn is_node_foldable_constant(expr: &sail_plan_core::graph::Expression) -> bool {
    match &expr.kind {
        ExpressionKind::Column(_)
        | ExpressionKind::OuterReference { .. }
        | ExpressionKind::Lambda(_)
        | ExpressionKind::LambdaVariable { .. }
        | ExpressionKind::Window(_)
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::Wildcard { .. }
        | ExpressionKind::UnresolvedRegex { .. }
        | ExpressionKind::TableArgument { .. }
        | ExpressionKind::ArgumentSlot(_) => false,
        ExpressionKind::FunctionCall(call) => {
            matches!(call.function, Deferred::Ready(_))
                && matches!(
                    expr.properties,
                    Deferred::Ready(props) if props.constant && !props.volatile
                )
        }
        _ => true,
    }
}

fn is_expression_used_as_window(graph: &PlanGraph, target: ExpressionId) -> bool {
    for expr in graph.expressions() {
        if let ExpressionKind::Window(win) = &expr.kind
            && win.function == target
        {
            return true;
        }
    }
    false
}

fn is_expression_used_as_generator(graph: &PlanGraph, target: ExpressionId) -> bool {
    for rel in graph.relations() {
        if let RelationKind::Generate(gen_node) = &rel.kind
            && gen_node.generator == target
        {
            return true;
        }
    }
    false
}

fn build_symbol_list(graph: &PlanGraph, symbols: &[SymbolId]) -> PlanResult<Vec<String>> {
    let mut list = Vec::with_capacity(symbols.len());
    for &symbol in symbols {
        list.push(graph.require_symbol_owned(symbol, Origin::none())?);
    }
    Ok(list)
}

fn build_options(
    graph: &PlanGraph,
    options: &[SourceOption],
) -> PlanResult<Vec<DecodedSourceOption>> {
    let mut built = Vec::with_capacity(options.len());
    for option in options {
        let key = graph.require_symbol_owned(option.key, Origin::none())?;
        let value = graph.require_symbol_owned(option.value, Origin::none())?;
        built.push(DecodedSourceOption { key, value });
    }
    Ok(built)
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
    let Some(scan_relation) = graph.relation(candidate.scan_relation) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = scan_relation.origin;
    let Deferred::Ready(scan_schema) = &scan_relation.schema else {
        return Err(PlanError::InvalidGraph { origin });
    };
    let source = graph.require_source(candidate.source_id, origin)?;
    let source_format = graph.require_symbol_owned(source.key.format, origin)?;
    let source_identifier = graph.require_symbol_owned(source.key.identifier, origin)?;
    let snapshot_version = snapshot_version(graph, candidate)?;
    verify_scan_site(graph, candidate)?;
    let (candidate_indices, filter_fragment) = if candidate.candidate_filters.is_empty() {
        (Vec::new(), None)
    } else {
        let mut indices = Vec::with_capacity(candidate.candidate_filters.len());
        for i in 0..candidate.candidate_filters.len() {
            indices.push(i as u32);
        }
        let fragment = graph.extract_expression_fragment(
            candidate.candidate_filters.as_slice(),
            Some(scan_schema.clone()),
            Vec::new(),
        )?;
        (indices, Some(fragment))
    };
    Ok(ScanReadLookupRequest {
        site: candidate.site,
        scan_relation: candidate.scan_relation,
        origin,
        source_format,
        source_identifier,
        snapshot_version,
        candidate_indices,
        filter_fragment,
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
