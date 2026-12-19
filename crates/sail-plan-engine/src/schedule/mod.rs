// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::marker::PhantomData;

use sail_plan_analyzer::analysis::desugar::DesugarPlan;
use sail_plan_analyzer::analysis::resolve_columns::ResolveColumns;
use sail_plan_analyzer::analysis::resolve_functions::ResolveFunctions;
use sail_plan_analyzer::analysis::source::{
    ImportResolvedSources, PendingSourceItem, ResolvedSourceEntry, collect_pending_sources,
};
use sail_plan_analyzer::analysis::type_check::CheckTypes;
use sail_plan_core::boundary::check_input_boundary;
use sail_plan_core::constraint::{
    ColumnSlotsBound, ColumnsResolved, Decorrelated, Desugared, DomainsConsistent, EffectsPlanned,
    ExchangesValid, FunctionsResolved, InputSyntaxValid, PhysicalRequirementsMet,
    PhysicalStrategiesSelected, SourcesPrepared, WellTyped,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{RelationKind, SnapshotSelector, SourceSyntax};
use sail_plan_core::rewrite::same_graph_structure;
use sail_plan_core::rule::{After, Applicable, Initial, Intersection, Rule, Satisfies};
use sail_plan_optimizer::logical::lower_subqueries::LowerSubqueries;
use sail_plan_optimizer::logical::optimize_projections::OptimizeProjections;
use sail_plan_optimizer::logical::push_down_filter::PushDownFilter;
use sail_plan_optimizer::logical::simplify_predicates::SimplifyPredicates;
use sail_plan_optimizer::physical::bind_columns::BindColumns;
use sail_plan_optimizer::physical::effects::PlanEffects;
use sail_plan_optimizer::physical::enforcement::{EnforcePhysicalRequirements, ValidateExchanges};
use sail_plan_optimizer::physical::reads::{
    ImportScanReads, ScanReadCandidate, ScanReadDecision, collect_scan_read_candidates,
};
use sail_plan_optimizer::physical::strategies::SelectPhysicalStrategies;
use sail_plan_optimizer::physical::streaming::CheckDomains;

use crate::computation::{
    Branch, Computation, Either, Loop, LoopControl, LoopOutcome, Never, Progress, Pure, PureStep,
    Then, Traverse, WithContext,
};
use crate::runtime::{
    DecodedSourceOption, PlanningRuntime, Request, RequestKind, RequestPayload, RequestSlot,
    Response, ResponseBatch, ResponsePayload, ScanReadLookupRequest, ScopeId,
    SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
};

/// Typed plan pairing a `PlanGraph` with a compile-time marker `M`.
/// Only this private schedule module can construct, transform, or erase a typed plan.
pub(crate) struct Plan<M = Initial> {
    graph: PlanGraph,
    marker: PhantomData<M>,
}

impl Plan<Initial> {
    fn from_validated_input(graph: PlanGraph) -> PlanResult<Plan<InputValidatedMarker>> {
        check_input_boundary(&graph)?;
        let compacted = graph.compact()?;
        Ok(Plan {
            graph: compacted,
            marker: PhantomData,
        })
    }
}

impl<M> Plan<M> {
    fn apply<R: Applicable<M>>(self, rule: &R) -> PlanResult<Plan<After<R, M>>> {
        let graph = <R as Rule>::apply(rule, self.graph)?;
        Ok(Plan {
            graph,
            marker: PhantomData,
        })
    }

    fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    fn into_graph(self) -> PlanGraph {
        self.graph
    }

    fn summarize<S>(self) -> Plan<S> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }

    fn into_intersection_left<N>(self) -> Plan<Intersection<M, N>> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }

    fn into_intersection_right<L>(self) -> Plan<Intersection<L, M>> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }
}

// Checkpoint summary markers bounding type growth and expressing loop invariants.
struct InputValidatedMarker;
impl Satisfies<InputSyntaxValid> for InputValidatedMarker {}

struct AnalyzedMarker;
impl Satisfies<Desugared> for AnalyzedMarker {}
impl Satisfies<ColumnsResolved> for AnalyzedMarker {}
impl Satisfies<FunctionsResolved> for AnalyzedMarker {}
impl Satisfies<WellTyped> for AnalyzedMarker {}

struct LogicalInvariant;
impl Satisfies<Desugared> for LogicalInvariant {}
impl Satisfies<ColumnsResolved> for LogicalInvariant {}
impl Satisfies<FunctionsResolved> for LogicalInvariant {}
impl Satisfies<WellTyped> for LogicalInvariant {}
impl Satisfies<Decorrelated> for LogicalInvariant {}

fn summarize_analyzed<M>(plan: Plan<M>) -> Plan<AnalyzedMarker>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>,
{
    plan.summarize()
}

fn summarize_logical_invariant<M>(plan: Plan<M>) -> Plan<LogicalInvariant>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<Decorrelated>,
{
    plan.summarize()
}

/// Opaque analyzed plan produced only after the analysis schedule discharges its contracts.
#[derive(Debug, Clone)]
pub struct AnalyzedPlan {
    graph: PlanGraph,
}

impl AnalyzedPlan {
    fn from_plan<M>(plan: Plan<M>) -> Self
    where
        M: Satisfies<Desugared>
            + Satisfies<ColumnsResolved>
            + Satisfies<FunctionsResolved>
            + Satisfies<WellTyped>,
    {
        Self {
            graph: plan.into_graph(),
        }
    }

    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn into_graph(self) -> PlanGraph {
        self.graph
    }
}

/// Opaque dispatch plan erased only after the schedule discharges all twelve dispatch constraints.
#[derive(Debug, Clone)]
pub struct DispatchPlan {
    graph: PlanGraph,
}

impl DispatchPlan {
    fn from_plan<M>(plan: Plan<M>) -> Self
    where
        M: Satisfies<Desugared>
            + Satisfies<ColumnsResolved>
            + Satisfies<FunctionsResolved>
            + Satisfies<WellTyped>
            + Satisfies<Decorrelated>
            + Satisfies<SourcesPrepared>
            + Satisfies<EffectsPlanned>
            + Satisfies<DomainsConsistent>
            + Satisfies<PhysicalStrategiesSelected>
            + Satisfies<PhysicalRequirementsMet>
            + Satisfies<ExchangesValid>
            + Satisfies<ColumnSlotsBound>,
    {
        Self {
            graph: plan.into_graph(),
        }
    }

    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn into_graph(self) -> PlanGraph {
        self.graph
    }
}

/// Fixed schedule requested by the service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanningOperation {
    Analyze,
    Compile,
}

/// Result produced when a planning schedule completes.
#[derive(Debug, Clone)]
pub enum PlanningOutput {
    Analyzed(AnalyzedPlan),
    Dispatch(DispatchPlan),
}

/// Public step result returned by `start` and `resume`.
pub enum PlanningStep {
    Complete(PlanningOutput),
    Suspended {
        continuation: Continuation,
        requests: Vec<Request>,
        retired_scopes: Vec<ScopeId>,
    },
    Failed(PlanError),
}

/// Opaque, single-use continuation owned by the service across an async suspension.
pub struct Continuation {
    operation: PlanningOperation,
    runtime: PlanningRuntime,
    state: Box<ScheduleSuspension>,
}

/// Lifts a `Rule` into a synchronous computation charging the rewrite budget.
struct Apply<R>(R);

impl<M, R> Computation<Plan<M>, PlanningRuntime, ResponseBatch, PlanError> for Apply<R>
where
    R: Applicable<M>,
{
    type Output = Plan<After<R, M>>;
    type Suspension = Never;

    fn start(
        &self,
        input: Plan<M>,
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        runtime.charge_rewrite()?;
        let next = input.apply(&self.0)?;
        Ok(Progress::Complete(next))
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        _responses: &ResponseBatch,
        _runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        match suspension {}
    }
}

/// Runs `inner` when `enabled` is true, otherwise passes `Plan<M>` through, joining into `Intersection<M, N>`.
struct Optional<A> {
    enabled: bool,
    inner: A,
}

impl<M, N, A> Computation<Plan<M>, PlanningRuntime, ResponseBatch, PlanError> for Optional<A>
where
    A: Computation<Plan<M>, PlanningRuntime, ResponseBatch, PlanError, Output = Plan<N>>,
{
    type Output = Plan<Intersection<M, N>>;
    type Suspension = A::Suspension;

    fn start(
        &self,
        input: Plan<M>,
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        if !self.enabled {
            return Ok(Progress::Complete(input.into_intersection_left()));
        }
        match self.inner.start(input, runtime)? {
            Progress::Complete(out) => Ok(Progress::Complete(out.into_intersection_right())),
            Progress::Suspended(sa) => Ok(Progress::Suspended(sa)),
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &ResponseBatch,
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        match self.inner.resume(suspension, responses, runtime)? {
            Progress::Complete(out) => Ok(Progress::Complete(out.into_intersection_right())),
            Progress::Suspended(sa) => Ok(Progress::Suspended(sa)),
        }
    }
}

// --- Phase 1: Source Lookup Computation ---

struct CollectPendingSourcesStep;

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

struct LookupSource;

struct LookupSourceSuspension {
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
        let (item, req) = input;
        let slot = runtime.request(
            RequestKind::ResolveSource,
            RequestPayload::ResolveSource(req),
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
            ResponsePayload::SourceResolved(desc) => Ok(Progress::Complete(ResolvedSourceEntry {
                relation: suspension.item.relation,
                site: suspension.item.site,
                description: desc.clone(),
            })),
            _ => Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            }),
        }
    }
}

fn reverse_vec<T>(mut items: Vec<T>) -> Vec<T> {
    let mut rev = Vec::with_capacity(items.len());
    while let Some(item) = items.pop() {
        rev.push(item);
    }
    rev
}

fn copy_symbol_bytes(
    graph: &PlanGraph,
    sym: sail_plan_core::graph::id::SymbolId,
) -> PlanResult<Vec<u8>> {
    let Some(bytes) = graph.symbols().get_bytes(sym) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    Ok(bytes.to_vec())
}

fn decode_symbol_list(
    graph: &PlanGraph,
    syms: &[sail_plan_core::graph::id::SymbolId],
) -> PlanResult<Vec<Vec<u8>>> {
    let mut out = Vec::with_capacity(syms.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < syms.len() && err.is_none() {
        match copy_symbol_bytes(graph, syms[i]) {
            Ok(bytes) => out.push(bytes),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

struct DecodePendingSourceRequestsStep;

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
        let mut rev = reverse_vec(items);
        let mut decoded = Vec::with_capacity(rev.len());
        let mut err: Option<PlanError> = None;
        while let Some(item) = rev.pop() {
            if err.is_none() {
                match decode_source_request(plan.graph(), &item) {
                    Ok(req) => decoded.push((item, req)),
                    Err(e) => err = Some(e),
                }
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok((plan, decoded)),
        }
    }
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
            let decoded_format = match format {
                Some(sym) => Some(copy_symbol_bytes(graph, *sym)?),
                None => None,
            };
            SourceLookupSyntax::DataSource {
                format: decoded_format,
                paths: decode_symbol_list(graph, paths.as_slice())?,
                options: decode_options(graph, options.as_slice())?,
            }
        }
    };
    let selector = match &item.selector {
        SnapshotSelector::Latest => SnapshotLookupSelector::Latest,
        SnapshotSelector::Version(v) => SnapshotLookupSelector::Version(*v),
        SnapshotSelector::TimestampMicros(ts) => SnapshotLookupSelector::TimestampMicros(*ts),
        SnapshotSelector::BranchOrTag(sym) => {
            SnapshotLookupSelector::BranchOrTag(copy_symbol_bytes(graph, *sym)?)
        }
    };
    Ok(SourceLookupRequest {
        site: item.site,
        syntax,
        selector,
    })
}

fn decode_one_option(
    graph: &PlanGraph,
    opt: &sail_plan_core::graph::relation::SourceOption,
) -> PlanResult<DecodedSourceOption> {
    let key = copy_symbol_bytes(graph, opt.key)?;
    let value = copy_symbol_bytes(graph, opt.value)?;
    Ok(DecodedSourceOption { key, value })
}

fn decode_options(
    graph: &PlanGraph,
    options: &[sail_plan_core::graph::relation::SourceOption],
) -> PlanResult<Vec<DecodedSourceOption>> {
    let mut out = Vec::with_capacity(options.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < options.len() && err.is_none() {
        match decode_one_option(graph, &options[i]) {
            Ok(opt) => out.push(opt),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

struct ImportSourcesAndAnalyzeStep;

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

// --- Phase 2: Logical Optimization Bounded Fixed-Point Loop ---

struct LowerAndPrepareLogicalStep;

impl PureStep<Plan<AnalyzedMarker>, PlanningRuntime, PlanError> for LowerAndPrepareLogicalStep {
    type Output = Plan<LogicalInvariant>;

    fn run(
        &self,
        plan: Plan<AnalyzedMarker>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        runtime.charge_rewrite()?;
        let lowered = plan.apply(&LowerSubqueries)?;
        Ok(summarize_logical_invariant(lowered))
    }
}

struct LogicalOptimizationRound;

impl PureStep<Plan<LogicalInvariant>, PlanningRuntime, PlanError> for LogicalOptimizationRound {
    type Output = LoopControl<Plan<LogicalInvariant>, Plan<LogicalInvariant>>;

    fn run(
        &self,
        plan: Plan<LogicalInvariant>,
        runtime: &mut PlanningRuntime,
    ) -> PlanResult<Self::Output> {
        let before = plan.graph().clone();
        let enable_simplify = plan
            .graph()
            .context()
            .planning
            .enable_predicate_simplification;
        let enable_filter = plan.graph().context().planning.enable_filter_pushdown;
        let enable_proj = plan.graph().context().planning.enable_projection_pruning;

        let step1 = Optional {
            enabled: enable_simplify,
            inner: Apply(SimplifyPredicates),
        };
        let plan = match step1.start(plan, runtime)? {
            Progress::Complete(p) => summarize_logical_invariant(p),
            Progress::Suspended(never) => match never {},
        };

        let step2 = Optional {
            enabled: enable_filter,
            inner: Apply(PushDownFilter),
        };
        let plan = match step2.start(plan, runtime)? {
            Progress::Complete(p) => summarize_logical_invariant(p),
            Progress::Suspended(never) => match never {},
        };

        let step3 = Optional {
            enabled: enable_proj,
            inner: Apply(OptimizeProjections),
        };
        let plan = match step3.start(plan, runtime)? {
            Progress::Complete(p) => summarize_logical_invariant(p),
            Progress::Suspended(never) => match never {},
        };

        if same_graph_structure(&before, plan.graph()) {
            Ok(LoopControl::Break(plan))
        } else {
            Ok(LoopControl::Continue(plan))
        }
    }
}

struct AcceptBestEffortLogicalStep;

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

struct CollectScanReadRequestsStep;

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
        let mut rev = reverse_vec(candidates);
        let mut pairs = Vec::with_capacity(rev.len());
        let mut err: Option<PlanError> = None;
        while let Some(cand) = rev.pop() {
            if err.is_none() {
                match build_scan_read_request(plan.graph(), &cand) {
                    Ok(req) => pairs.push((cand, req)),
                    Err(e) => err = Some(e),
                }
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok((plan, pairs)),
        }
    }
}

fn verify_scan_site(graph: &PlanGraph, cand: &ScanReadCandidate) -> PlanResult<()> {
    let Some(rel) = graph.relation(cand.scan_relation) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    match &rel.kind {
        RelationKind::Scan(scan) if scan.site == cand.site => match scan.source {
            Deferred::Ready(sid) if sid == cand.source_id => Ok(()),
            _ => Err(PlanError::InvalidGraph { origin: rel.origin }),
        },
        _ => Err(PlanError::InvalidGraph { origin: rel.origin }),
    }
}

fn snapshot_version_bytes(
    graph: &PlanGraph,
    cand: &ScanReadCandidate,
) -> PlanResult<Option<Vec<u8>>> {
    let Some(snap_id) = cand.snapshot_id else {
        return Ok(None);
    };
    let Some(snap_def) = graph.resources().snapshot(cand.source_id, snap_id) else {
        return Err(PlanError::UnresolvedSnapshot {
            origin: Origin::none(),
        });
    };
    let ver_sym = snap_def.key.version;
    Ok(Some(copy_symbol_bytes(graph, ver_sym)?))
}

fn build_scan_read_request(
    graph: &PlanGraph,
    cand: &ScanReadCandidate,
) -> PlanResult<ScanReadLookupRequest> {
    let Some(src_def) = graph.resources().source(cand.source_id) else {
        return Err(PlanError::UnresolvedSource {
            origin: Origin::none(),
        });
    };
    let fmt_sym = src_def.key.format;
    let id_sym = src_def.key.identifier;
    let fmt_bytes = copy_symbol_bytes(graph, fmt_sym)?;
    let id_bytes = copy_symbol_bytes(graph, id_sym)?;
    let snap_ver = snapshot_version_bytes(graph, cand)?;
    verify_scan_site(graph, cand)?;
    Ok(ScanReadLookupRequest {
        site: cand.site,
        scan_relation: cand.scan_relation,
        source_format: fmt_bytes,
        source_identifier: id_bytes,
        snapshot_version: snap_ver,
        candidate_filters: cand.candidate_filters.clone(),
        graph_snapshot: Box::new(graph.clone()),
    })
}

struct LookupScanRead;

struct LookupScanReadSuspension {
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
        let (candidate, req) = input;
        let slot = runtime.request(RequestKind::PlanScanRead, RequestPayload::PlanScanRead(req))?;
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

struct FinalizePhysicalAndDispatchStep;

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

struct FinishAnalyzeStep;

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

struct SelectOperationArmStep {
    operation: PlanningOperation,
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

// Type aliases for the composed schedule so suspension types stay explicit and first-order.
type ResolveAndAnalyzePipeline = Then<
    Pure<CollectPendingSourcesStep>,
    Then<
        Pure<DecodePendingSourceRequestsStep>,
        Then<WithContext<Traverse<LookupSource>>, Pure<ImportSourcesAndAnalyzeStep>>,
    >,
>;

type LogicalOptimizePipeline = Then<
    Pure<LowerAndPrepareLogicalStep>,
    Then<Loop<Pure<LogicalOptimizationRound>>, Pure<AcceptBestEffortLogicalStep>>,
>;

type PhysicalFinalizePipeline = Then<
    Pure<CollectScanReadRequestsStep>,
    Then<WithContext<Traverse<LookupScanRead>>, Pure<FinalizePhysicalAndDispatchStep>>,
>;

type UnifiedSchedule = Then<
    ResolveAndAnalyzePipeline,
    Then<
        Pure<SelectOperationArmStep>,
        Branch<Pure<FinishAnalyzeStep>, Then<LogicalOptimizePipeline, PhysicalFinalizePipeline>>,
    >,
>;

type UnifiedSuspension = <UnifiedSchedule as Computation<
    Plan<InputValidatedMarker>,
    PlanningRuntime,
    ResponseBatch,
    PlanError,
>>::Suspension;

struct ScheduleSuspension {
    inner: UnifiedSuspension,
    max_rounds: u32,
}

fn build_schedule(operation: PlanningOperation, max_rounds: u32) -> UnifiedSchedule {
    Then(
        Then(
            Pure(CollectPendingSourcesStep),
            Then(
                Pure(DecodePendingSourceRequestsStep),
                Then(
                    WithContext(Traverse(LookupSource)),
                    Pure(ImportSourcesAndAnalyzeStep),
                ),
            ),
        ),
        Then(
            Pure(SelectOperationArmStep { operation }),
            Branch(
                Pure(FinishAnalyzeStep),
                Then(
                    Then(
                        Pure(LowerAndPrepareLogicalStep),
                        Then(
                            Loop {
                                body: Pure(LogicalOptimizationRound),
                                max_iterations: max_rounds,
                            },
                            Pure(AcceptBestEffortLogicalStep),
                        ),
                    ),
                    Then(
                        Pure(CollectScanReadRequestsStep),
                        Then(
                            WithContext(Traverse(LookupScanRead)),
                            Pure(FinalizePhysicalAndDispatchStep),
                        ),
                    ),
                ),
            ),
        ),
    )
}

/// Starts a fixed planning schedule on a raw `PlanGraph`.
pub fn start(operation: PlanningOperation, input: PlanGraph) -> PlanningStep {
    let op_id = input.context().operation_id;
    let max_rewrites = input.context().planning.max_rewrite_steps;
    let max_requests = input.context().planning.max_requests;
    let max_rounds = input.context().planning.max_optimization_rounds;

    let plan = match Plan::from_validated_input(input) {
        Ok(p) => p,
        Err(err) => return PlanningStep::Failed(err),
    };
    let mut runtime = PlanningRuntime::new(op_id, max_rewrites, max_requests);
    let schedule = build_schedule(operation, max_rounds);
    match schedule.start(plan, &mut runtime) {
        Ok(Progress::Complete(output)) => {
            if runtime.has_pending_requests() {
                PlanningStep::Failed(PlanError::InvalidResponse {
                    origin: Origin::none(),
                })
            } else {
                PlanningStep::Complete(output)
            }
        }
        Ok(Progress::Suspended(inner)) => {
            let (requests, retired_scopes) = runtime.take_pending_batch();
            if requests.is_empty() {
                return PlanningStep::Failed(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            }
            PlanningStep::Suspended {
                continuation: Continuation {
                    operation,
                    runtime,
                    state: Box::new(ScheduleSuspension { inner, max_rounds }),
                },
                requests,
                retired_scopes,
            }
        }
        Err(err) => PlanningStep::Failed(err),
    }
}

/// Resumes a suspended planning continuation with the ordered batch of service responses.
pub fn resume(mut state: Continuation, responses: Vec<Response>) -> PlanningStep {
    let batch = match state.runtime.validate_responses(responses) {
        Ok(b) => b,
        Err(err) => return PlanningStep::Failed(err),
    };
    let operation = state.operation;
    let ScheduleSuspension { inner, max_rounds } = *state.state;
    let schedule = build_schedule(operation, max_rounds);
    match schedule.resume(inner, &batch, &mut state.runtime) {
        Ok(Progress::Complete(output)) => {
            if state.runtime.has_pending_requests() {
                PlanningStep::Failed(PlanError::InvalidResponse {
                    origin: Origin::none(),
                })
            } else {
                PlanningStep::Complete(output)
            }
        }
        Ok(Progress::Suspended(next)) => {
            let (requests, retired_scopes) = state.runtime.take_pending_batch();
            if requests.is_empty() {
                return PlanningStep::Failed(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            }
            PlanningStep::Suspended {
                continuation: Continuation {
                    operation,
                    runtime: state.runtime,
                    state: Box::new(ScheduleSuspension {
                        inner: next,
                        max_rounds,
                    }),
                },
                requests,
                retired_scopes,
            }
        }
        Err(err) => PlanningStep::Failed(err),
    }
}
