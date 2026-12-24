// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    BindScopes, BoundFunctionEntry, CheckTypes, DesugarPlan, ImportBoundFunctions,
    ImportResolvedSources, PendingFunctionItem, PendingSourceItem, PropagateTypes, ResolveColumns,
    ResolveFunctions, ResolvedSourceEntry, collect_pending_functions, collect_pending_sources,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Deferred, Origin, PlanGraph, RelationKind, SnapshotSelector, SourceOption, SourceSyntax,
    SymbolId,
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
    DecodedSourceOption, FunctionBindLookupRequest, PlanningRuntime, RequestKind, RequestPayload,
    RequestSlot, ResponseBatch, ResponsePayload, ScanReadLookupRequest, SnapshotLookupSelector,
    SourceLookupRequest, SourceLookupSyntax,
};
use crate::schedule::markers::{
    AnalyzedMarker, AnalyzedPlan, Apply, ColumnsResolvedMarker, DispatchPlan, InputValidatedMarker,
    LogicalInvariant, Optional, Plan, summarize_analyzed, summarize_columns_resolved,
    summarize_input_validated, summarize_logical_invariant,
};
use crate::schedule::pipeline::{PlanningOperation, PlanningOutput};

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
                origin: Origin::none(),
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

pub(crate) struct AcceptSourcesAndResolveColumnsStep;

impl
    PureStep<
        LoopOutcome<Plan<InputValidatedMarker>, Plan<InputValidatedMarker>>,
        PlanningRuntime,
        PlanError,
    > for AcceptSourcesAndResolveColumnsStep
{
    type Output = Plan<ColumnsResolvedMarker>;

    fn run(
        &self,
        outcome: LoopOutcome<Plan<InputValidatedMarker>, Plan<InputValidatedMarker>>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let plan = match outcome {
            LoopOutcome::Completed(plan) => plan,
            LoopOutcome::LimitReached(_) => {
                return Err(PlanError::ResourceLimit {
                    origin: Origin::none(),
                });
            }
        };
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
        let slot = runtime.request(
            RequestKind::BindFunction,
            RequestPayload::BindFunction(request),
        )?;
        Ok(Progress::Suspended(LookupFunctionSuspension { item, slot }))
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
                origin: Origin::none(),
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
                        Some(symbol) => Some(graph.require_symbol_owned(*symbol, Origin::none())?),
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
                        graph_snapshot: Box::new(graph.clone()),
                    }
                }
                SourceSyntax::DynamicTable { options, .. } => SourceLookupSyntax::DynamicTable {
                    options: build_options(graph, options.as_slice())?,
                    relation: *relation,
                    graph_snapshot: Box::new(graph.clone()),
                },
            };
            let selector = match selector {
                SnapshotSelector::Latest => SnapshotLookupSelector::Latest,
                SnapshotSelector::Version(version) => SnapshotLookupSelector::Version(*version),
                SnapshotSelector::TimestampMicroseconds(timestamp) => {
                    SnapshotLookupSelector::TimestampMicroseconds(*timestamp)
                }
                SnapshotSelector::BranchOrTag(symbol) => SnapshotLookupSelector::BranchOrTag(
                    graph.require_symbol_owned(*symbol, Origin::none())?,
                ),
                SnapshotSelector::VersionExpression(expression) => {
                    SnapshotLookupSelector::VersionExpression {
                        expression: *expression,
                        graph_snapshot: Box::new(graph.clone()),
                    }
                }
                SnapshotSelector::TimestampExpression(expression) => {
                    SnapshotLookupSelector::TimestampExpression {
                        expression: *expression,
                        graph_snapshot: Box::new(graph.clone()),
                    }
                }
            };
            Ok(SourceLookupRequest {
                site: *site,
                syntax,
                selector,
            })
        }
        PendingSourceItem::LocalRelation {
            site, binding_id, ..
        } => Ok(SourceLookupRequest {
            site: *site,
            syntax: SourceLookupSyntax::LocalRelation {
                binding_id: graph.require_symbol_owned(*binding_id, Origin::none())?,
            },
            selector: SnapshotLookupSelector::Latest,
        }),
        PendingSourceItem::Extension {
            relation,
            site,
            kind,
        } => Ok(SourceLookupRequest {
            site: *site,
            syntax: SourceLookupSyntax::Extension {
                kind: graph.require_symbol_owned(*kind, Origin::none())?,
                relation: *relation,
                graph_snapshot: Box::new(graph.clone()),
            },
            selector: SnapshotLookupSelector::Latest,
        }),
        PendingSourceItem::CommandAction {
            command,
            site,
            kind,
        } => Ok(SourceLookupRequest {
            site: *site,
            syntax: SourceLookupSyntax::CommandAction {
                kind: graph.require_symbol_owned(*kind, Origin::none())?,
                command: *command,
                graph_snapshot: Box::new(graph.clone()),
            },
            selector: SnapshotLookupSelector::Latest,
        }),
    }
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

fn build_function_request(
    graph: &PlanGraph,
    item: &PendingFunctionItem,
) -> PlanResult<FunctionBindLookupRequest> {
    Ok(FunctionBindLookupRequest {
        site: item.site,
        expression: item.expression,
        name: build_symbol_list(graph, item.syntax.name.as_slice())?,
        is_distinct: item.is_distinct || item.syntax.is_distinct,
        is_user_defined: item.syntax.is_user_defined,
        is_internal: item.syntax.is_internal,
        ignore_nulls: item.ignore_nulls.or(item.syntax.ignore_nulls),
        has_filter: item.has_filter || item.syntax.filter.is_some(),
        #[expect(clippy::unnecessary_first_then_check)]
        has_order_by: item.has_order_by || item.syntax.order_by.first().is_some(),
        graph_snapshot: Box::new(graph.clone()),
    })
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
