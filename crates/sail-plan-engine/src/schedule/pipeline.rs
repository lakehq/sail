// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    BindScopes, BoundFunctionEntry, CheckTypes, CommandAnalysisEntry, DesugarPlan,
    DiscoveredFunctionEntry, FunctionBindingQueue, ImportBoundFunctions, ImportCommandAnalysis,
    ImportDiscoveredFunctions, ImportResolvedPivots, ImportResolvedSources,
    PendingFunctionDiscoveryItem, PendingFunctionItem, PendingPivotItem, PendingSourceItem,
    PropagateTypes, ResolveColumns, ResolveFunctions, ResolvedPivotEntry, ResolvedSourceEntry,
    ResolvedSourcePayload, classify_function_stall, collect_pending_function_discoveries,
    collect_pending_pivots, collect_pending_sources, collect_reachable_scan_sites,
    count_fragment_sites, first_pending_function_origin,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{Origin, PlanGraph, SiteId};
use sail_plan_optimizer::logical::{
    OptimizeProjections, PreparedSubqueryBinding, PreparedSubqueryFunctions,
    PreparedSystemCallSpec, PushDownFilter, RewriteSubqueries, SimplifyPredicates,
    prepare_subquery_rewrite_calls,
};
use sail_plan_optimizer::physical::{
    BindColumns, CheckDomains, EnforcePhysicalRequirements, ImportScanReads, PlanEffects,
    ScanReadCandidate, ScanReadDecision, SelectPhysicalStrategies, ValidateExchanges,
    collect_scan_read_candidates,
};

use crate::runtime::{
    PlanningRuntime, Request, RequestKind, RequestPayload, RequestSlot, Response, ResponseBatch,
    ResponsePayload, ScopeId,
};
use crate::schedule::markers::{
    AnalyzedMarker, AnalyzedPlan, ColumnsResolvedMarker, DesugaredMarker, DomainsConsistentMarker,
    EffectsPlannedMarker, ExchangesValidMarker, FunctionsResolvedMarker, InputValidatedMarker,
    LogicalInvariant, PhysicalPlan, Plan, RequirementsMetMarker, SourcesPreparedMarker,
    StrategiesSelectedMarker, summarize_analyzed, summarize_columns_resolved, summarize_desugared,
    summarize_domains_consistent, summarize_effects_planned, summarize_exchanges_valid,
    summarize_functions_resolved, summarize_input_validated, summarize_logical_invariant,
    summarize_requirements_met, summarize_sources_prepared, summarize_strategies_selected,
};
use crate::schedule::steps::{
    PendingCommandAnalysisItem, PendingCommandPrepareItem, build_command_analysis_requests,
    build_command_prepare_requests, build_function_discovery_requests,
    build_function_requests_with_queue, build_pivot_requests, build_prepared_subquery_requests,
    build_scan_read_requests, build_source_requests, collect_pending_command_analyses,
    collect_pending_command_preparations, pending_source_target,
};

/// Fixed schedule requested by the service.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ScheduleMode {
    Analyze,
    Compile,
}

/// Result produced when a planning schedule completes.
#[cfg_attr(not(lean), derive(Debug, Clone))]
pub enum PlanningOutput {
    Analyzed(AnalyzedPlan),
    Physical(PhysicalPlan),
}

/// Descriptor emitted for each completed transformation at an observable inspection boundary.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct PlanningStep {
    pub rule: String,
    pub scope: ScopeId,
}

/// Outcome of starting, advancing, or resuming a planning computation.
pub enum PlanningProgress {
    Advanced {
        state: PlanningState,
        step: PlanningStep,
    },
    Suspended {
        state: PlanningState,
        requests: Vec<Request>,
        retired_scopes: Vec<ScopeId>,
    },
    Complete(PlanningOutput),
    Failed(PlanError),
}

/// Running planning computation exposing read-only graph inspection at step and suspension
/// boundaries.
pub struct PlanningState {
    mode: ScheduleMode,
    observable: bool,
    max_optimization_rounds: u32,
    runtime: PlanningRuntime,
    site_ancestry: Vec<(SiteId, Vec<String>)>,
    stage: EngineStage,
}

impl PlanningState {
    /// Returns a read-only view of the current `PlanGraph` at a valid step or suspension boundary.
    pub fn graph(&self) -> &PlanGraph {
        self.stage.graph()
    }

    /// Returns the active scope identifier of the running computation.
    pub fn scope(&self) -> ScopeId {
        self.runtime.current_scope()
    }

    /// Returns the schedule mode (`Analyze` or `Compile`).
    pub fn mode(&self) -> ScheduleMode {
        self.mode
    }
}

struct PendingSourceWait {
    item: PendingSourceItem,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingDiscoveryWait {
    item: PendingFunctionDiscoveryItem,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingPivotWait {
    item: PendingPivotItem,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingFunctionWait {
    item: PendingFunctionItem,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingPreparedSubqueryWait {
    spec: PreparedSystemCallSpec,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingScanReadWait {
    candidate: ScanReadCandidate,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingCommandAnalysisWait {
    item: PendingCommandAnalysisItem,
    origin: Origin,
    slot: RequestSlot,
}

struct PendingCommandPrepareWait {
    item: PendingCommandPrepareItem,
    origin: Origin,
    slot: RequestSlot,
}

enum EngineStage {
    BindScopes(Plan<InputValidatedMarker>),
    CollectSources(Plan<InputValidatedMarker>),
    WaitSources {
        plan: Plan<InputValidatedMarker>,
        waits: Vec<PendingSourceWait>,
    },
    CollectDiscoveries(Plan<InputValidatedMarker>),
    WaitDiscoveries {
        plan: Plan<InputValidatedMarker>,
        waits: Vec<PendingDiscoveryWait>,
    },
    CollectPivots(Plan<InputValidatedMarker>),
    WaitPivots {
        plan: Plan<InputValidatedMarker>,
        pivot_scope: ScopeId,
        waits: Vec<PendingPivotWait>,
    },
    RetirePivotScope {
        plan: Plan<InputValidatedMarker>,
        pivot_scope: ScopeId,
    },
    Desugar(Plan<InputValidatedMarker>),
    CollectDesugaredDiscoveries(Plan<DesugaredMarker>),
    WaitDesugaredDiscoveries {
        plan: Plan<DesugaredMarker>,
        waits: Vec<PendingDiscoveryWait>,
    },
    ResolveColumns(Plan<DesugaredMarker>),
    PropagateAndCollectFunctions {
        plan: Plan<ColumnsResolvedMarker>,
    },
    CollectReadyFunctions {
        plan: Plan<ColumnsResolvedMarker>,
        queue: FunctionBindingQueue,
    },
    WaitFunctions {
        plan: Plan<ColumnsResolvedMarker>,
        queue: FunctionBindingQueue,
        waits: Vec<PendingFunctionWait>,
    },
    ResolveFunctions(Plan<ColumnsResolvedMarker>),
    CheckTypes(Plan<FunctionsResolvedMarker>),
    CollectCommandAnalysis(Plan<AnalyzedMarker>),
    WaitCommandAnalysis {
        plan: Plan<AnalyzedMarker>,
        waits: Vec<PendingCommandAnalysisWait>,
    },
    FinishOrOptimize(Plan<AnalyzedMarker>),
    WaitPreparedSubqueryFunctions {
        plan: Plan<AnalyzedMarker>,
        waits: Vec<PendingPreparedSubqueryWait>,
    },
    LogicalSimplify {
        plan: Plan<LogicalInvariant>,
        round_changed: bool,
        rounds_remaining: u32,
    },
    LogicalPushDown {
        plan: Plan<LogicalInvariant>,
        round_changed: bool,
        rounds_remaining: u32,
    },
    LogicalOptimizeProjections {
        plan: Plan<LogicalInvariant>,
        round_changed: bool,
        rounds_remaining: u32,
    },
    CollectScanReads(Plan<LogicalInvariant>),
    WaitScanReads {
        plan: Plan<LogicalInvariant>,
        waits: Vec<PendingScanReadWait>,
    },
    CollectCommandPreparations(Plan<SourcesPreparedMarker>),
    WaitCommandPreparations {
        plan: Plan<SourcesPreparedMarker>,
        waits: Vec<PendingCommandPrepareWait>,
    },
    PlanEffects(Plan<SourcesPreparedMarker>),
    CheckDomains(Plan<EffectsPlannedMarker>),
    SelectPhysicalStrategies(Plan<DomainsConsistentMarker>),
    EnforcePhysicalRequirements(Plan<StrategiesSelectedMarker>),
    ValidateExchanges(Plan<RequirementsMetMarker>),
    BindColumns(Plan<ExchangesValidMarker>),
    FinalizePhysical(PhysicalPlan),
}

impl EngineStage {
    fn graph(&self) -> &PlanGraph {
        match self {
            Self::BindScopes(p)
            | Self::CollectSources(p)
            | Self::WaitSources { plan: p, .. }
            | Self::CollectDiscoveries(p)
            | Self::WaitDiscoveries { plan: p, .. }
            | Self::CollectPivots(p)
            | Self::WaitPivots { plan: p, .. }
            | Self::RetirePivotScope { plan: p, .. }
            | Self::Desugar(p) => p.graph(),
            Self::CollectDesugaredDiscoveries(p)
            | Self::WaitDesugaredDiscoveries { plan: p, .. }
            | Self::ResolveColumns(p) => p.graph(),
            Self::PropagateAndCollectFunctions { plan: p }
            | Self::CollectReadyFunctions { plan: p, .. }
            | Self::WaitFunctions { plan: p, .. }
            | Self::ResolveFunctions(p) => p.graph(),
            Self::CheckTypes(p) => p.graph(),
            Self::CollectCommandAnalysis(p)
            | Self::WaitCommandAnalysis { plan: p, .. }
            | Self::FinishOrOptimize(p)
            | Self::WaitPreparedSubqueryFunctions { plan: p, .. } => p.graph(),
            Self::LogicalSimplify { plan: p, .. }
            | Self::LogicalPushDown { plan: p, .. }
            | Self::LogicalOptimizeProjections { plan: p, .. }
            | Self::CollectScanReads(p)
            | Self::WaitScanReads { plan: p, .. } => p.graph(),
            Self::CollectCommandPreparations(p)
            | Self::WaitCommandPreparations { plan: p, .. }
            | Self::PlanEffects(p) => p.graph(),
            Self::CheckDomains(p) => p.graph(),
            Self::SelectPhysicalStrategies(p) => p.graph(),
            Self::EnforcePhysicalRequirements(p) => p.graph(),
            Self::ValidateExchanges(p) => p.graph(),
            Self::BindColumns(p) => p.graph(),
            Self::FinalizePhysical(p) => p.graph(),
        }
    }
}

/// Starts a planning schedule on a raw `PlanGraph` without intermediate step notifications.
pub fn start(mode: ScheduleMode, input: PlanGraph) -> PlanningProgress {
    start_internal(mode, input, false)
}

/// Starts a planning schedule emitting `PlanningProgress::Advanced` after every individual rule
/// transformation so callers can inspect intermediate `PlanGraph` states read-only.
pub fn start_observable(mode: ScheduleMode, input: PlanGraph) -> PlanningProgress {
    start_internal(mode, input, true)
}

/// Continues compilation directly from an already-analyzed `AnalyzedPlan` under the same
/// operation without repeating admission, source resolution, pivot reads, or analysis.
pub fn start_from_analyzed(analyzed: AnalyzedPlan) -> PlanningProgress {
    start_from_analyzed_internal(analyzed, false)
}

/// Continues observable compilation directly from an already-analyzed `AnalyzedPlan`, emitting
/// `PlanningProgress::Advanced` after every remaining rule transformation.
pub fn start_from_analyzed_observable(analyzed: AnalyzedPlan) -> PlanningProgress {
    start_from_analyzed_internal(analyzed, true)
}

fn start_from_analyzed_internal(analyzed: AnalyzedPlan, observable: bool) -> PlanningProgress {
    let plan = analyzed.into_plan();
    let operation_id = plan.graph().context().operation_id;
    let max_optimization_rounds = plan.graph().context().planning.max_optimization_rounds;
    let state = PlanningState {
        mode: ScheduleMode::Compile,
        observable,
        max_optimization_rounds,
        runtime: PlanningRuntime::new(operation_id),
        site_ancestry: Vec::new(),
        stage: EngineStage::FinishOrOptimize(plan),
    };
    drive_state(state)
}

fn start_internal(mode: ScheduleMode, input: PlanGraph, observable: bool) -> PlanningProgress {
    let operation_id = input.context().operation_id;
    let max_optimization_rounds = input.context().planning.max_optimization_rounds;
    let plan = match Plan::from_validated_input(input) {
        Ok(plan) => plan,
        Err(error) => return PlanningProgress::Failed(error),
    };
    let state = PlanningState {
        mode,
        observable,
        max_optimization_rounds,
        runtime: PlanningRuntime::new(operation_id),
        site_ancestry: Vec::new(),
        stage: EngineStage::BindScopes(plan),
    };
    drive_state(state)
}

/// Advances a `PlanningState` from an `Advanced` step boundary to the next boundary.
pub fn advance(state: PlanningState) -> PlanningProgress {
    drive_state(state)
}

/// Explicitly cancels an in-flight `PlanningState`, returning all active and unretired scopes for
/// host resource cleanup.
pub fn cancel(mut state: PlanningState) -> Vec<ScopeId> {
    state.runtime.cancel()
}

/// Resumes a suspended `PlanningState` with the ordered batch of service responses.
pub fn resume(mut state: PlanningState, responses: Vec<Response>) -> PlanningProgress {
    let batch = match state.runtime.validate_responses(responses) {
        Ok(batch) => batch,
        Err(error) => return PlanningProgress::Failed(error),
    };
    let resumed = match apply_resume_batch(state, &batch) {
        Ok(resumed) => resumed,
        Err(error) => return PlanningProgress::Failed(error),
    };
    match resumed {
        StepOutcome::Continue(next) => drive_state(next),
        StepOutcome::Advanced { state: next, rule } => {
            if next.observable {
                let scope = next.runtime.current_scope();
                PlanningProgress::Advanced {
                    state: next,
                    step: PlanningStep { rule, scope },
                }
            } else {
                drive_state(next)
            }
        }
        StepOutcome::Suspended(next) => suspend_state(next),
        StepOutcome::Complete(output) => complete_state(output),
    }
}

enum StepOutcome {
    Continue(PlanningState),
    Advanced { state: PlanningState, rule: String },
    Suspended(PlanningState),
    Complete(PlanningOutput),
}

fn drive_state(mut state: PlanningState) -> PlanningProgress {
    loop {
        match step_once(state) {
            Ok(StepOutcome::Continue(next)) => {
                state = next;
            }
            Ok(StepOutcome::Advanced { state: next, rule }) => {
                if next.observable {
                    let scope = next.runtime.current_scope();
                    return PlanningProgress::Advanced {
                        state: next,
                        step: PlanningStep { rule, scope },
                    };
                }
                state = next;
            }
            Ok(StepOutcome::Suspended(next)) => return suspend_state(next),
            Ok(StepOutcome::Complete(output)) => return complete_state(output),
            Err(error) => return PlanningProgress::Failed(error),
        }
    }
}

fn suspend_state(mut state: PlanningState) -> PlanningProgress {
    let (requests, retired_scopes) = state.runtime.take_pending_batch();
    if requests.is_empty() {
        return PlanningProgress::Failed(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    }
    PlanningProgress::Suspended {
        state,
        requests,
        retired_scopes,
    }
}

fn complete_state(output: PlanningOutput) -> PlanningProgress {
    PlanningProgress::Complete(output)
}

struct StateHead {
    mode: ScheduleMode,
    observable: bool,
    max_optimization_rounds: u32,
    runtime: PlanningRuntime,
    site_ancestry: Vec<(SiteId, Vec<String>)>,
}

impl StateHead {
    fn into_state(self, stage: EngineStage) -> PlanningState {
        PlanningState {
            mode: self.mode,
            observable: self.observable,
            max_optimization_rounds: self.max_optimization_rounds,
            runtime: self.runtime,
            site_ancestry: self.site_ancestry,
            stage,
        }
    }
}

fn step_collect_sources(
    mut head: StateHead,
    plan: Plan<InputValidatedMarker>,
) -> PlanResult<StepOutcome> {
    let items = collect_pending_sources(plan.graph())?;
    if items.is_empty() {
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::CollectDiscoveries(plan)),
        ))
    } else {
        let pairs = build_source_requests(plan.graph(), items)?;
        let waits = enqueue_source_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(
            head.into_state(EngineStage::WaitSources { plan, waits }),
        ))
    }
}

fn step_collect_discoveries(
    mut head: StateHead,
    plan: Plan<InputValidatedMarker>,
) -> PlanResult<StepOutcome> {
    let items = collect_pending_function_discoveries(plan.graph())?;
    if items.is_empty() {
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::CollectPivots(plan)),
        ))
    } else {
        let pairs = build_function_discovery_requests(plan.graph(), items)?;
        let waits = enqueue_discovery_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(
            head.into_state(EngineStage::WaitDiscoveries { plan, waits }),
        ))
    }
}

fn step_collect_desugared_discoveries(
    mut head: StateHead,
    plan: Plan<DesugaredMarker>,
) -> PlanResult<StepOutcome> {
    let items = collect_pending_function_discoveries(plan.graph())?;
    if items.is_empty() {
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::ResolveColumns(plan)),
        ))
    } else {
        let pairs = build_function_discovery_requests(plan.graph(), items)?;
        let waits = enqueue_discovery_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(head.into_state(
            EngineStage::WaitDesugaredDiscoveries { plan, waits },
        )))
    }
}

fn step_collect_pivots(
    mut head: StateHead,
    plan: Plan<InputValidatedMarker>,
) -> PlanResult<StepOutcome> {
    let items = collect_pending_pivots(plan.graph())?;
    if items.is_empty() {
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::Desugar(plan)),
        ))
    } else {
        let origin = items[0].origin;
        let pivot_scope = head.runtime.open_child_scope(origin)?;
        let pairs = build_pivot_requests(plan.graph(), items)?;
        let waits = enqueue_pivot_requests(&mut head.runtime, pivot_scope, pairs)?;
        Ok(StepOutcome::Suspended(head.into_state(
            EngineStage::WaitPivots {
                plan,
                pivot_scope,
                waits,
            },
        )))
    }
}

fn has_any_coercion(coercions: &[Option<sail_plan_core::graph::DataTypeId>]) -> bool {
    let mut i = 0usize;
    while i < coercions.len() {
        if coercions[i].is_some() {
            return true;
        }
        i += 1;
    }
    false
}

fn bound_batch_may_compact(bound: &[BoundFunctionEntry]) -> bool {
    let mut i = 0usize;
    while i < bound.len() {
        if bound[i].binding.expansion.is_some()
            || has_any_coercion(bound[i].binding.coercions.as_slice())
        {
            return true;
        }
        i += 1;
    }
    false
}

fn step_collect_ready_functions(
    mut head: StateHead,
    plan: Plan<ColumnsResolvedMarker>,
    mut queue: FunctionBindingQueue,
) -> PlanResult<StepOutcome> {
    let items = queue.take_ready_items(plan.graph());
    if items.is_empty() {
        if let Some(origin) = first_pending_function_origin(plan.graph()) {
            return Err(classify_function_stall(plan.graph(), origin));
        }
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::ResolveFunctions(plan)),
        ))
    } else {
        let pairs = build_function_requests_with_queue(plan.graph(), &queue, items)?;
        let waits = enqueue_function_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(head.into_state(
            EngineStage::WaitFunctions { plan, queue, waits },
        )))
    }
}

fn step_finish_or_optimize(
    mut head: StateHead,
    plan: Plan<AnalyzedMarker>,
) -> PlanResult<StepOutcome> {
    match head.mode {
        ScheduleMode::Analyze => {
            if head.runtime.has_pending_requests() {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            }
            Ok(StepOutcome::Complete(PlanningOutput::Analyzed(
                AnalyzedPlan::from_plan(plan),
            )))
        }
        ScheduleMode::Compile => {
            let specs = prepare_subquery_rewrite_calls(plan.graph());
            if specs.is_empty() {
                apply_subquery_rewrite(head, plan, PreparedSubqueryFunctions::default())
            } else {
                let pairs = build_prepared_subquery_requests(plan.graph(), specs)?;
                let waits = enqueue_prepared_subquery_requests(&mut head.runtime, pairs)?;
                Ok(StepOutcome::Suspended(head.into_state(
                    EngineStage::WaitPreparedSubqueryFunctions { plan, waits },
                )))
            }
        }
    }
}

fn apply_subquery_rewrite(
    head: StateHead,
    plan: Plan<AnalyzedMarker>,
    prepared: PreparedSubqueryFunctions,
) -> PlanResult<StepOutcome> {
    let plan = summarize_logical_invariant(plan.apply(&RewriteSubqueries { prepared })?);
    let rounds_remaining = head.max_optimization_rounds;
    let next_stage = if rounds_remaining == 0 {
        EngineStage::CollectScanReads(plan)
    } else {
        EngineStage::LogicalSimplify {
            plan,
            round_changed: false,
            rounds_remaining,
        }
    };
    Ok(StepOutcome::Advanced {
        state: head.into_state(next_stage),
        rule: String::from("RewriteSubqueries"),
    })
}

fn step_logical_simplify(
    head: StateHead,
    plan: Plan<LogicalInvariant>,
    round_changed: bool,
    rounds_remaining: u32,
) -> PlanResult<StepOutcome> {
    let enabled = plan
        .graph()
        .context()
        .planning
        .enable_predicate_simplification;
    if enabled {
        let (plan, changed) = plan.apply_tracked(&SimplifyPredicates)?;
        let plan = summarize_logical_invariant(plan);
        Ok(StepOutcome::Advanced {
            state: head.into_state(EngineStage::LogicalPushDown {
                plan,
                round_changed: round_changed || changed,
                rounds_remaining,
            }),
            rule: String::from("SimplifyPredicates"),
        })
    } else {
        Ok(StepOutcome::Continue(head.into_state(
            EngineStage::LogicalPushDown {
                plan,
                round_changed,
                rounds_remaining,
            },
        )))
    }
}

fn step_logical_push_down(
    head: StateHead,
    plan: Plan<LogicalInvariant>,
    round_changed: bool,
    rounds_remaining: u32,
) -> PlanResult<StepOutcome> {
    let enabled = plan.graph().context().planning.enable_filter_pushdown;
    if enabled {
        let (plan, changed) = plan.apply_tracked(&PushDownFilter)?;
        let plan = summarize_logical_invariant(plan);
        Ok(StepOutcome::Advanced {
            state: head.into_state(EngineStage::LogicalOptimizeProjections {
                plan,
                round_changed: round_changed || changed,
                rounds_remaining,
            }),
            rule: String::from("PushDownFilter"),
        })
    } else {
        Ok(StepOutcome::Continue(head.into_state(
            EngineStage::LogicalOptimizeProjections {
                plan,
                round_changed,
                rounds_remaining,
            },
        )))
    }
}

fn step_logical_optimize_projections(
    head: StateHead,
    plan: Plan<LogicalInvariant>,
    round_changed: bool,
    rounds_remaining: u32,
) -> PlanResult<StepOutcome> {
    let enabled = plan.graph().context().planning.enable_projection_pruning;
    let (plan, applied, changed) = if enabled {
        let (plan, changed) = plan.apply_tracked(&OptimizeProjections)?;
        (summarize_logical_invariant(plan), true, changed)
    } else {
        (plan, false, false)
    };
    let round_changed = round_changed || changed;
    let next_remaining = rounds_remaining.saturating_sub(1);
    let next_stage = if next_remaining == 0 || !round_changed {
        EngineStage::CollectScanReads(plan)
    } else {
        EngineStage::LogicalSimplify {
            plan,
            round_changed: false,
            rounds_remaining: next_remaining,
        }
    };
    let state = head.into_state(next_stage);
    if applied {
        Ok(StepOutcome::Advanced {
            state,
            rule: String::from("OptimizeProjections"),
        })
    } else {
        Ok(StepOutcome::Continue(state))
    }
}

fn step_collect_scan_reads(
    mut head: StateHead,
    plan: Plan<LogicalInvariant>,
) -> PlanResult<StepOutcome> {
    let candidates = collect_scan_read_candidates(plan.graph())?;
    if candidates.is_empty() {
        let plan = summarize_sources_prepared(plan.apply(&ImportScanReads {
            decisions: Vec::new(),
        })?);
        Ok(StepOutcome::Advanced {
            state: head.into_state(EngineStage::CollectCommandPreparations(plan)),
            rule: String::from("ImportScanReads"),
        })
    } else {
        let pairs = build_scan_read_requests(plan.graph(), candidates)?;
        let waits = enqueue_scan_read_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(
            head.into_state(EngineStage::WaitScanReads { plan, waits }),
        ))
    }
}

fn step_bind_columns(head: StateHead, plan: Plan<ExchangesValidMarker>) -> PlanResult<StepOutcome> {
    let plan = plan.apply(&BindColumns)?;
    if head.runtime.has_pending_requests() {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    }
    let physical = PhysicalPlan::from_plan(plan);
    Ok(StepOutcome::Advanced {
        state: head.into_state(EngineStage::FinalizePhysical(physical)),
        rule: String::from("BindColumns"),
    })
}

fn step_collect_command_analysis(
    mut head: StateHead,
    plan: Plan<AnalyzedMarker>,
) -> PlanResult<StepOutcome> {
    let items = collect_pending_command_analyses(plan.graph());
    if items.is_empty() {
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::FinishOrOptimize(plan)),
        ))
    } else {
        let pairs = build_command_analysis_requests(plan.graph(), items)?;
        let waits = enqueue_command_analysis_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(head.into_state(
            EngineStage::WaitCommandAnalysis { plan, waits },
        )))
    }
}

fn enqueue_command_analysis_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(
        PendingCommandAnalysisItem,
        crate::runtime::CommandAnalysisRequest,
    )>,
) -> PlanResult<Vec<PendingCommandAnalysisWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::CommandAnalysis,
            origin,
            RequestPayload::AnalyzeCommand(request),
        )?;
        waits.push(PendingCommandAnalysisWait { item, origin, slot });
    }
    Ok(waits)
}

fn decode_command_analysis_responses(
    waits: Vec<PendingCommandAnalysisWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<CommandAnalysisEntry>> {
    let mut entries = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::CommandAnalyzed(analysis) => {
                entries.push(CommandAnalysisEntry {
                    command: wait.item.command,
                    site: wait.item.site,
                    analysis: analysis.clone(),
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(entries)
}

fn has_pending_command_reanalysis(entries: &[CommandAnalysisEntry]) -> bool {
    let mut i = 0usize;
    while i < entries.len() {
        if entries[i].analysis.needs_reanalysis {
            return true;
        }
        i += 1;
    }
    false
}

fn has_command_analysis_extra_inputs(entries: &[CommandAnalysisEntry]) -> bool {
    let mut i = 0usize;
    while i < entries.len() {
        if !entries[i].analysis.extra_executable_inputs.is_empty() {
            return true;
        }
        i += 1;
    }
    false
}

fn did_single_command_analysis_make_progress(
    graph: &PlanGraph,
    entry: &CommandAnalysisEntry,
) -> bool {
    let analysis = &entry.analysis;
    if !analysis.dynamic_expressions.is_empty()
        || analysis.schema_bindings.is_some()
        || analysis.target_relation_schema_override.is_some()
        || analysis.insert_mode_override.is_some()
        || !analysis.extra_executable_inputs.is_empty()
        || analysis.skipped == Some(true)
    {
        return true;
    }
    if let Some(new_defer) = analysis.defer_command_expressions
        && let Some(cmd) = graph.command(entry.command)
        && cmd.defer_command_expressions != new_defer
    {
        return true;
    }
    false
}

fn did_command_analysis_make_progress(graph: &PlanGraph, entries: &[CommandAnalysisEntry]) -> bool {
    let mut i = 0usize;
    while i < entries.len() {
        if did_single_command_analysis_make_progress(graph, &entries[i]) {
            return true;
        }
        i += 1;
    }
    false
}

fn has_command_analysis_round_overflow(
    graph: &PlanGraph,
    entries: &[CommandAnalysisEntry],
) -> bool {
    let mut i = 0usize;
    while i < entries.len() {
        if let Some(cmd) = graph.command(entries[i].command)
            && cmd.analysis_round == u8::MAX
        {
            return true;
        }
        i += 1;
    }
    false
}

fn step_collect_command_preparations(
    mut head: StateHead,
    plan: Plan<SourcesPreparedMarker>,
) -> PlanResult<StepOutcome> {
    let items = collect_pending_command_preparations(plan.graph());
    if items.is_empty() {
        Ok(StepOutcome::Continue(
            head.into_state(EngineStage::PlanEffects(plan)),
        ))
    } else {
        let pairs = build_command_prepare_requests(plan.graph(), items)?;
        let waits = enqueue_command_prepare_requests(&mut head.runtime, pairs)?;
        Ok(StepOutcome::Suspended(head.into_state(
            EngineStage::WaitCommandPreparations { plan, waits },
        )))
    }
}

fn step_once(state: PlanningState) -> PlanResult<StepOutcome> {
    let head = StateHead {
        mode: state.mode,
        observable: state.observable,
        max_optimization_rounds: state.max_optimization_rounds,
        runtime: state.runtime,
        site_ancestry: state.site_ancestry,
    };
    match state.stage {
        EngineStage::BindScopes(plan) => {
            let plan = summarize_input_validated(plan.apply(&BindScopes)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectSources(plan)),
                rule: String::from("BindScopes"),
            })
        }
        EngineStage::CollectSources(plan) => step_collect_sources(head, plan),
        EngineStage::WaitSources { .. }
        | EngineStage::WaitDiscoveries { .. }
        | EngineStage::WaitDesugaredDiscoveries { .. }
        | EngineStage::WaitPivots { .. }
        | EngineStage::WaitFunctions { .. }
        | EngineStage::WaitCommandAnalysis { .. }
        | EngineStage::WaitPreparedSubqueryFunctions { .. }
        | EngineStage::WaitScanReads { .. }
        | EngineStage::WaitCommandPreparations { .. } => Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        }),
        EngineStage::CollectDiscoveries(plan) => step_collect_discoveries(head, plan),
        EngineStage::CollectPivots(plan) => step_collect_pivots(head, plan),
        EngineStage::RetirePivotScope { plan, pivot_scope } => {
            let mut head = head;
            head.runtime.retire_scope(pivot_scope);
            Ok(StepOutcome::Continue(
                head.into_state(EngineStage::CollectPivots(plan)),
            ))
        }
        EngineStage::Desugar(plan) => {
            let plan = summarize_desugared(plan.apply(&DesugarPlan)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectDesugaredDiscoveries(plan)),
                rule: String::from("DesugarPlan"),
            })
        }
        EngineStage::CollectDesugaredDiscoveries(plan) => {
            step_collect_desugared_discoveries(head, plan)
        }
        EngineStage::ResolveColumns(plan) => {
            let plan = summarize_columns_resolved(plan.apply(&ResolveColumns)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::PropagateAndCollectFunctions { plan }),
                rule: String::from("ResolveColumns"),
            })
        }
        EngineStage::PropagateAndCollectFunctions { plan } => {
            let plan = summarize_columns_resolved(plan.apply(&PropagateTypes)?);
            let queue = FunctionBindingQueue::build(plan.graph())?;
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectReadyFunctions { plan, queue }),
                rule: String::from("PropagateTypes"),
            })
        }
        EngineStage::CollectReadyFunctions { plan, queue } => {
            step_collect_ready_functions(head, plan, queue)
        }
        EngineStage::ResolveFunctions(plan) => {
            let plan = summarize_functions_resolved(plan.apply(&ResolveFunctions)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CheckTypes(plan)),
                rule: String::from("ResolveFunctions"),
            })
        }
        EngineStage::CheckTypes(plan) => {
            let plan = summarize_analyzed(plan.apply(&CheckTypes)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectCommandAnalysis(plan)),
                rule: String::from("CheckTypes"),
            })
        }
        EngineStage::CollectCommandAnalysis(plan) => step_collect_command_analysis(head, plan),
        EngineStage::FinishOrOptimize(plan) => step_finish_or_optimize(head, plan),
        EngineStage::LogicalSimplify {
            plan,
            round_changed,
            rounds_remaining,
        } => step_logical_simplify(head, plan, round_changed, rounds_remaining),
        EngineStage::LogicalPushDown {
            plan,
            round_changed,
            rounds_remaining,
        } => step_logical_push_down(head, plan, round_changed, rounds_remaining),
        EngineStage::LogicalOptimizeProjections {
            plan,
            round_changed,
            rounds_remaining,
        } => step_logical_optimize_projections(head, plan, round_changed, rounds_remaining),
        EngineStage::CollectScanReads(plan) => step_collect_scan_reads(head, plan),
        EngineStage::CollectCommandPreparations(plan) => {
            step_collect_command_preparations(head, plan)
        }
        EngineStage::PlanEffects(plan) => {
            let plan = summarize_effects_planned(plan.apply(&PlanEffects)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CheckDomains(plan)),
                rule: String::from("PlanEffects"),
            })
        }
        EngineStage::CheckDomains(plan) => {
            let plan = summarize_domains_consistent(plan.apply(&CheckDomains)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::SelectPhysicalStrategies(plan)),
                rule: String::from("CheckDomains"),
            })
        }
        EngineStage::SelectPhysicalStrategies(plan) => {
            let plan = summarize_strategies_selected(plan.apply(&SelectPhysicalStrategies)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::EnforcePhysicalRequirements(plan)),
                rule: String::from("SelectPhysicalStrategies"),
            })
        }
        EngineStage::EnforcePhysicalRequirements(plan) => {
            let plan = summarize_requirements_met(plan.apply(&EnforcePhysicalRequirements)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::ValidateExchanges(plan)),
                rule: String::from("EnforcePhysicalRequirements"),
            })
        }
        EngineStage::ValidateExchanges(plan) => {
            let plan = summarize_exchanges_valid(plan.apply(&ValidateExchanges)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::BindColumns(plan)),
                rule: String::from("ValidateExchanges"),
            })
        }
        EngineStage::BindColumns(plan) => step_bind_columns(head, plan),
        EngineStage::FinalizePhysical(physical) => {
            Ok(StepOutcome::Complete(PlanningOutput::Physical(physical)))
        }
    }
}

fn apply_resume_batch(mut state: PlanningState, batch: &ResponseBatch) -> PlanResult<StepOutcome> {
    match state.stage {
        EngineStage::WaitSources { plan, waits } => {
            let resolved = decode_source_responses(waits, batch)?;
            let next_site_before = plan.graph().next_site_id();
            let view_ranges = collect_and_check_view_ancestry(
                &state.site_ancestry,
                resolved.as_slice(),
                next_site_before,
            )?;
            let plan = summarize_input_validated(plan.apply(&ImportResolvedSources { resolved })?);
            let new_scan_sites = collect_reachable_scan_sites(plan.graph());
            record_child_view_ancestries(
                &mut state.site_ancestry,
                view_ranges.as_slice(),
                new_scan_sites.as_slice(),
            );
            state.stage = EngineStage::BindScopes(plan);
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportResolvedSources"),
            })
        }
        EngineStage::WaitDiscoveries { plan, waits } => {
            let discovered = decode_discovery_responses(waits, batch)?;
            let plan =
                summarize_input_validated(plan.apply(&ImportDiscoveredFunctions { discovered })?);
            state.stage = EngineStage::CollectPivots(plan);
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportDiscoveredFunctions"),
            })
        }
        EngineStage::WaitDesugaredDiscoveries { plan, waits } => {
            let discovered = decode_discovery_responses(waits, batch)?;
            let plan = summarize_desugared(plan.apply(&ImportDiscoveredFunctions { discovered })?);
            state.stage = EngineStage::ResolveColumns(plan);
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportDiscoveredFunctions"),
            })
        }
        EngineStage::WaitPivots {
            plan,
            pivot_scope,
            waits,
        } => {
            let resolved = decode_pivot_responses(waits, batch)?;
            let plan = summarize_input_validated(plan.apply(&ImportResolvedPivots { resolved })?);
            state.stage = EngineStage::RetirePivotScope { plan, pivot_scope };
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportResolvedPivots"),
            })
        }
        EngineStage::WaitFunctions {
            plan,
            mut queue,
            waits,
        } => {
            let bound = decode_function_responses(waits, batch)?;
            let may_compact = bound_batch_may_compact(bound.as_slice());
            let mut bound_ids = Vec::with_capacity(bound.len());
            let mut i = 0usize;
            while i < bound.len() {
                bound_ids.push(bound[i].expression);
                i += 1;
            }
            let plan = summarize_columns_resolved(plan.apply(&ImportBoundFunctions { bound })?);
            if !may_compact && queue.wake_after_bound(plan.graph(), bound_ids.as_slice()) {
                state.stage = EngineStage::CollectReadyFunctions { plan, queue };
            } else {
                state.stage = EngineStage::PropagateAndCollectFunctions { plan };
            }
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportBoundFunctions"),
            })
        }
        EngineStage::WaitCommandAnalysis { plan, waits } => {
            let entries = decode_command_analysis_responses(waits, batch)?;
            let needs_reanalysis = has_pending_command_reanalysis(entries.as_slice());
            if needs_reanalysis {
                if !did_command_analysis_make_progress(plan.graph(), entries.as_slice())
                    || has_command_analysis_round_overflow(plan.graph(), entries.as_slice())
                {
                    return Err(PlanError::CycleDetected {
                        origin: Origin::none(),
                    });
                }
                let added_inputs = has_command_analysis_extra_inputs(entries.as_slice());
                let next_plan =
                    plan.apply_command_analysis_for_reanalysis(&ImportCommandAnalysis { entries })?;
                if added_inputs {
                    state.stage = EngineStage::BindScopes(next_plan);
                } else {
                    let pending_sources = collect_pending_sources(next_plan.graph())?;
                    if !pending_sources.is_empty() {
                        state.stage = EngineStage::CollectSources(next_plan);
                    } else {
                        state.stage = EngineStage::CollectDiscoveries(next_plan);
                    }
                }
            } else {
                let analyzed =
                    plan.apply_final_command_analysis(&ImportCommandAnalysis { entries })?;
                state.stage = EngineStage::FinishOrOptimize(analyzed);
            }
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportCommandAnalysis"),
            })
        }
        EngineStage::WaitPreparedSubqueryFunctions { plan, waits } => {
            let bindings = decode_prepared_subquery_responses(waits, batch)?;
            let head = StateHead {
                mode: state.mode,
                observable: state.observable,
                max_optimization_rounds: state.max_optimization_rounds,
                runtime: state.runtime,
                site_ancestry: state.site_ancestry,
            };
            apply_subquery_rewrite(head, plan, PreparedSubqueryFunctions { bindings })
        }
        EngineStage::WaitScanReads { plan, waits } => {
            let decisions = decode_scan_read_responses(waits, batch)?;
            let plan = summarize_sources_prepared(plan.apply(&ImportScanReads { decisions })?);
            state.stage = EngineStage::CollectCommandPreparations(plan);
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("ImportScanReads"),
            })
        }
        EngineStage::WaitCommandPreparations { plan, waits } => {
            let updates = decode_command_prepare_responses(plan.graph(), waits, batch)?;
            let plan = plan.apply_command_preparations(updates.as_slice())?;
            state.stage = EngineStage::PlanEffects(plan);
            Ok(StepOutcome::Advanced {
                state,
                rule: String::from("PrepareCommand"),
            })
        }
        _ => Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        }),
    }
}

// --- Request Enqueue & Response Decode Helpers ---

fn enqueue_source_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(PendingSourceItem, crate::runtime::SourceLookupRequest)>,
) -> PlanResult<Vec<PendingSourceWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::ResolveSource,
            origin,
            RequestPayload::ResolveSource(request),
        )?;
        waits.push(PendingSourceWait { item, origin, slot });
    }
    Ok(waits)
}

fn decode_source_responses(
    waits: Vec<PendingSourceWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<ResolvedSourceEntry>> {
    let mut resolved = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::SourceResolved(payload) => {
                let (relation, command, site) = pending_source_target(&wait.item);
                resolved.push(ResolvedSourceEntry {
                    relation,
                    command,
                    site,
                    payload: payload.clone(),
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(resolved)
}

fn enqueue_discovery_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(
        PendingFunctionDiscoveryItem,
        crate::runtime::FunctionDiscoverLookupRequest,
    )>,
) -> PlanResult<Vec<PendingDiscoveryWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::DiscoverFunction,
            origin,
            RequestPayload::DiscoverFunction(request),
        )?;
        waits.push(PendingDiscoveryWait { item, origin, slot });
    }
    Ok(waits)
}

fn decode_discovery_responses(
    waits: Vec<PendingDiscoveryWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<DiscoveredFunctionEntry>> {
    let mut discovered = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::FunctionDiscovered(capabilities) => {
                discovered.push(DiscoveredFunctionEntry {
                    expression: wait.item.expression,
                    site: wait.item.site,
                    capabilities: *capabilities,
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(discovered)
}

fn enqueue_pivot_requests(
    runtime: &mut PlanningRuntime,
    scope: ScopeId,
    pairs: Vec<(PendingPivotItem, crate::runtime::PivotLookupRequest)>,
) -> PlanResult<Vec<PendingPivotWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request_in_scope(
            scope,
            RequestKind::ResolvePivot,
            origin,
            RequestPayload::ResolvePivot(request),
        )?;
        waits.push(PendingPivotWait { item, origin, slot });
    }
    Ok(waits)
}

fn decode_pivot_responses(
    waits: Vec<PendingPivotWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<ResolvedPivotEntry>> {
    let mut resolved = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::PivotResolved(resolution) => {
                resolved.push(ResolvedPivotEntry {
                    relation: wait.item.relation,
                    site: wait.item.site,
                    resolution: resolution.clone(),
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(resolved)
}

fn enqueue_function_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(
        PendingFunctionItem,
        crate::runtime::FunctionBindLookupRequest,
    )>,
) -> PlanResult<Vec<PendingFunctionWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::BindFunction,
            origin,
            RequestPayload::BindFunction(request),
        )?;
        waits.push(PendingFunctionWait { item, origin, slot });
    }
    Ok(waits)
}

fn decode_function_responses(
    waits: Vec<PendingFunctionWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<BoundFunctionEntry>> {
    let mut bound = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::FunctionBound(binding) => {
                bound.push(BoundFunctionEntry {
                    expression: wait.item.expression,
                    site: wait.item.site,
                    binding: binding.clone(),
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(bound)
}

fn enqueue_prepared_subquery_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(
        PreparedSystemCallSpec,
        crate::runtime::FunctionBindLookupRequest,
    )>,
) -> PlanResult<Vec<PendingPreparedSubqueryWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (spec, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::BindFunction,
            origin,
            RequestPayload::BindFunction(request),
        )?;
        waits.push(PendingPreparedSubqueryWait { spec, origin, slot });
    }
    Ok(waits)
}

fn decode_prepared_subquery_responses(
    waits: Vec<PendingPreparedSubqueryWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<PreparedSubqueryBinding>> {
    let mut bindings = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::FunctionBound(binding) => {
                bindings.push(PreparedSubqueryBinding {
                    kind: wait.spec.kind,
                    binding: binding.clone(),
                    origin: wait.origin,
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(bindings)
}

fn enqueue_scan_read_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(ScanReadCandidate, crate::runtime::ScanReadLookupRequest)>,
) -> PlanResult<Vec<PendingScanReadWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (candidate, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::PlanScanRead,
            origin,
            RequestPayload::PlanScanRead(request),
        )?;
        waits.push(PendingScanReadWait {
            candidate,
            origin,
            slot,
        });
    }
    Ok(waits)
}

fn decode_scan_read_responses(
    waits: Vec<PendingScanReadWait>,
    batch: &ResponseBatch,
) -> PlanResult<Vec<ScanReadDecision>> {
    let mut decisions = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::ScanReadPlanned(planned) => {
                if planned.filter_statuses.len() != wait.candidate.candidate_filters.len()
                    || planned.partition_count == 0
                {
                    return Err(PlanError::InvalidResponse {
                        origin: wait.origin,
                    });
                }
                decisions.push(ScanReadDecision {
                    scan_relation: wait.candidate.scan_relation,
                    site: wait.candidate.site,
                    filter_relation: wait.candidate.filter_relation,
                    candidate_filters: wait.candidate.candidate_filters,
                    non_pushable_filters: wait.candidate.non_pushable_filters,
                    filter_statuses: planned.filter_statuses.clone(),
                    required_from_above: wait.candidate.required_from_above,
                    partition_count: planned.partition_count,
                });
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(decisions)
}

fn enqueue_command_prepare_requests(
    runtime: &mut PlanningRuntime,
    pairs: Vec<(
        PendingCommandPrepareItem,
        crate::runtime::CommandPrepareRequest,
    )>,
) -> PlanResult<Vec<PendingCommandPrepareWait>> {
    let mut waits = Vec::with_capacity(pairs.len());
    for (item, request) in pairs {
        let origin = request.origin;
        let slot = runtime.request(
            RequestKind::PrepareCommand,
            origin,
            RequestPayload::PrepareCommand(request),
        )?;
        waits.push(PendingCommandPrepareWait { item, origin, slot });
    }
    Ok(waits)
}

fn decode_command_prepare_responses(
    graph: &PlanGraph,
    waits: Vec<PendingCommandPrepareWait>,
    batch: &ResponseBatch,
) -> PlanResult<
    Vec<(
        sail_plan_core::graph::CommandId,
        crate::runtime::CommandPrepareResponse,
    )>,
> {
    let mut updates = Vec::with_capacity(waits.len());
    for wait in waits {
        let response = batch.get(wait.slot)?;
        match &response.payload {
            ResponsePayload::CommandPrepared(prepared) => {
                if graph.command(wait.item.command).is_none() {
                    return Err(PlanError::InvalidIndex {
                        origin: wait.origin,
                    });
                }
                updates.push((wait.item.command, *prepared));
            }
            _ => {
                return Err(PlanError::InvalidResponse {
                    origin: wait.origin,
                });
            }
        }
    }
    Ok(updates)
}

// --- Per-Expansion-Path View Ancestry & Cycle Detection ---

struct ViewSiteRange {
    start_site: u32,
    end_site: u32,
    child_ancestry: Vec<String>,
}

fn lookup_site_ancestry(ancestries: &[(SiteId, Vec<String>)], site: SiteId) -> Vec<String> {
    let mut i = 0usize;
    while i < ancestries.len() {
        if ancestries[i].0 == site {
            return ancestries[i].1.clone();
        }
        i += 1;
    }
    Vec::new()
}

fn contains_view_key(ancestry: &[String], key: &str) -> bool {
    let mut i = 0usize;
    while i < ancestry.len() {
        if ancestry[i].as_str() == key {
            return true;
        }
        i += 1;
    }
    false
}

fn step_view_ancestry(
    ancestries: &[(SiteId, Vec<String>)],
    entry: &ResolvedSourceEntry,
    cursor: &mut u32,
) -> PlanResult<Option<ViewSiteRange>> {
    let ResolvedSourcePayload::View(view) = &entry.payload else {
        return Ok(None);
    };
    let count = count_fragment_sites(&view.fragment);
    let mut child_ancestry = lookup_site_ancestry(ancestries, entry.site);
    if let Some(id_sym) = view.view_identity
        && let Some(key) = view.fragment.symbols().get(id_sym)
    {
        if contains_view_key(child_ancestry.as_slice(), key) {
            return Err(PlanError::CycleDetected {
                origin: Origin::none(),
            });
        }
        child_ancestry.push(String::from(key));
    }
    let start_site = *cursor;
    let end_site = start_site.saturating_add(count);
    *cursor = end_site;
    if !child_ancestry.is_empty() && count > 0 {
        Ok(Some(ViewSiteRange {
            start_site,
            end_site,
            child_ancestry,
        }))
    } else {
        Ok(None)
    }
}

fn collect_and_check_view_ancestry(
    ancestries: &[(SiteId, Vec<String>)],
    resolved: &[ResolvedSourceEntry],
    next_site_before: u32,
) -> PlanResult<Vec<ViewSiteRange>> {
    let mut cursor = next_site_before;
    let mut ranges = Vec::new();
    let mut i = 0usize;
    while i < resolved.len() {
        if let Some(range) = step_view_ancestry(ancestries, &resolved[i], &mut cursor)? {
            ranges.push(range);
        }
        i += 1;
    }
    Ok(ranges)
}

fn find_ancestry_for_new_site(ranges: &[ViewSiteRange], site: SiteId) -> Option<Vec<String>> {
    let mut i = 0usize;
    while i < ranges.len() {
        if site.0 >= ranges[i].start_site && site.0 < ranges[i].end_site {
            return Some(ranges[i].child_ancestry.clone());
        }
        i += 1;
    }
    None
}

fn record_child_view_ancestries(
    ancestries: &mut Vec<(SiteId, Vec<String>)>,
    ranges: &[ViewSiteRange],
    scan_sites: &[SiteId],
) {
    if ranges.is_empty() {
        return;
    }
    let mut i = 0usize;
    while i < scan_sites.len() {
        let site = scan_sites[i];
        if let Some(child_ancestry) = find_ancestry_for_new_site(ranges, site) {
            ancestries.push((site, child_ancestry));
        }
        i += 1;
    }
}
