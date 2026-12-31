// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    FunctionBindingQueue, PendingFunctionDiscoveryItem, PendingFunctionItem, PendingPivotItem,
    PendingSourceItem,
};
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{Origin, PlanGraph, SiteId};
use sail_plan_optimizer::logical::PreparedSystemCallSpec;
use sail_plan_optimizer::physical::ScanReadCandidate;

use crate::runtime::{PlanningRuntime, Request, RequestSlot, ScopeId};
use crate::schedule::markers::{
    AnalyzedMarker, AnalyzedPlan, ColumnsResolvedMarker, DesugaredMarker, DomainsConsistentMarker,
    EffectsPlannedMarker, ExchangesValidMarker, FunctionsResolvedMarker, InputValidatedMarker,
    LogicalInvariant, PhysicalPlan, Plan, RequirementsMetMarker, SourcesPreparedMarker,
    StrategiesSelectedMarker,
};
use crate::schedule::steps::{PendingCommandAnalysisItem, PendingCommandPrepareItem};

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
    pub(super) mode: ScheduleMode,
    pub(super) observable: bool,
    pub(super) max_optimization_rounds: u32,
    pub(super) runtime: PlanningRuntime,
    pub(super) site_ancestry: Vec<(SiteId, Vec<String>)>,
    pub(super) stage: EngineStage,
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

    pub(super) fn into_parts(self) -> (StateHead, EngineStage) {
        (
            StateHead {
                mode: self.mode,
                observable: self.observable,
                max_optimization_rounds: self.max_optimization_rounds,
                runtime: self.runtime,
                site_ancestry: self.site_ancestry,
            },
            self.stage,
        )
    }
}

pub(super) enum StepOutcome {
    Continue(PlanningState),
    Advanced { state: PlanningState, rule: String },
    Suspended(PlanningState),
    Complete(PlanningOutput),
}

pub(super) struct StateHead {
    pub(super) mode: ScheduleMode,
    pub(super) observable: bool,
    pub(super) max_optimization_rounds: u32,
    pub(super) runtime: PlanningRuntime,
    pub(super) site_ancestry: Vec<(SiteId, Vec<String>)>,
}

impl StateHead {
    pub(super) fn into_state(self, stage: EngineStage) -> PlanningState {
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

pub(super) struct PendingWait<T> {
    pub(super) item: T,
    pub(super) origin: Origin,
    pub(super) slot: RequestSlot,
}

#[derive(Clone, Copy)]
pub(super) enum LogicalLoopPass {
    OptimizeUnions,
    SimplifyPredicates,
    ReplaceDistinctWithAggregate,
    EliminateJoin,
    ExtractEquijoinPredicate,
    EliminateDuplicatedExpr,
    EliminateFilter,
    EliminateCrossJoin,
    EliminateLimit,
    PropagateEmptyRelation,
    FilterNullJoinKeys,
    EliminateOuterJoin,
    EliminateSorts,
    PushDownLimit,
    PushDownFilter,
    OptimizeAggregates,
    CommonSubexprEliminate,
    OptimizeProjections,
    OptimizeSharedCtes,
}

#[derive(Clone, Copy)]
pub(super) enum LogicalPostPass {
    RewriteBinaryGrouping,
    RefreshLambdaVariables,
}

#[derive(Clone, Copy)]
pub(super) enum PhysicalPreStrategyPass {
    AddOutputRequirements,
    AggregateStatistics,
    EliminateConstantJoin,
    JoinReorder,
}

#[derive(Clone, Copy)]
pub(super) enum PhysicalStrategyPass {
    SelectSemiJoinBuildSide,
    LimitedDistinctAggregation,
    OptimizeCorrelationCasts,
    PhysicalFilterPushdown,
    WindowTopN,
    WrapInputFileMetadataSource,
    PushDownInputFileMetadata,
}

#[derive(Clone, Copy)]
pub(super) enum PhysicalPostReqPass {
    OptimizeScanPartitions,
    CombinePartialFinalAggregate,
    OptimizeAggregateOrder,
    PushDownStructFieldAccess,
    ContextSafeProjectionPushdownFirst,
    RemoveOutputRequirements,
    TopKAggregation,
    LimitPushPastWindows,
    HashJoinBuffering,
    LimitPushdown,
    TopKRepartition,
    ContextSafeProjectionPushdownSecond,
    PushdownSort,
    EnsureCooperative,
    PostFilterPushdown,
    RewriteInputFileMetadataFallback,
    KeepPartitionSensitiveInputs,
    RemoveSatisfiedKeyDistribution,
    RewriteExplicitRepartition,
    RewriteCollectLeftHashJoin,
}

pub(super) enum EngineStage {
    BindScopes(Plan<InputValidatedMarker>),
    CollectSources(Plan<InputValidatedMarker>),
    WaitSources {
        plan: Plan<InputValidatedMarker>,
        waits: Vec<PendingWait<PendingSourceItem>>,
    },
    CollectDiscoveries(Plan<InputValidatedMarker>),
    WaitDiscoveries {
        plan: Plan<InputValidatedMarker>,
        waits: Vec<PendingWait<PendingFunctionDiscoveryItem>>,
    },
    CollectPivots(Plan<InputValidatedMarker>),
    WaitPivots {
        plan: Plan<InputValidatedMarker>,
        pivot_scope: ScopeId,
        waits: Vec<PendingWait<PendingPivotItem>>,
    },
    RetirePivotScope {
        plan: Plan<InputValidatedMarker>,
        pivot_scope: ScopeId,
    },
    Desugar(Plan<InputValidatedMarker>),
    CollectDesugaredDiscoveries(Plan<DesugaredMarker>),
    WaitDesugaredDiscoveries {
        plan: Plan<DesugaredMarker>,
        waits: Vec<PendingWait<PendingFunctionDiscoveryItem>>,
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
        waits: Vec<PendingWait<PendingFunctionItem>>,
    },
    ResolveFunctions(Plan<ColumnsResolvedMarker>),
    CheckTypes(Plan<FunctionsResolvedMarker>),
    CollectCommandAnalysis(Plan<AnalyzedMarker>),
    WaitCommandAnalysis {
        plan: Plan<AnalyzedMarker>,
        waits: Vec<PendingWait<PendingCommandAnalysisItem>>,
    },
    FinishOrOptimize(Plan<AnalyzedMarker>),
    PreSubqueryPullUp(Plan<AnalyzedMarker>),
    PreSubqueryEliminateSorts(Plan<AnalyzedMarker>),
    PrepareSubqueryRewrite(Plan<AnalyzedMarker>),
    WaitPreparedSubqueryFunctions {
        plan: Plan<AnalyzedMarker>,
        waits: Vec<PendingWait<PreparedSystemCallSpec>>,
    },
    LogicalLoop {
        plan: Plan<LogicalInvariant>,
        pass: LogicalLoopPass,
        round_changed: bool,
        rounds_remaining: u32,
    },
    LogicalPost {
        plan: Plan<LogicalInvariant>,
        pass: LogicalPostPass,
    },
    CollectScanReads(Plan<LogicalInvariant>),
    WaitScanReads {
        plan: Plan<LogicalInvariant>,
        waits: Vec<PendingWait<ScanReadCandidate>>,
    },
    CollectCommandPreparations(Plan<SourcesPreparedMarker>),
    WaitCommandPreparations {
        plan: Plan<SourcesPreparedMarker>,
        waits: Vec<PendingWait<PendingCommandPrepareItem>>,
    },
    PlanEffects(Plan<SourcesPreparedMarker>),
    CheckDomains(Plan<EffectsPlannedMarker>),
    PhysicalPreStrategy {
        plan: Plan<DomainsConsistentMarker>,
        pass: PhysicalPreStrategyPass,
    },
    SelectPhysicalStrategies(Plan<DomainsConsistentMarker>),
    PhysicalPostStrategy {
        plan: Plan<StrategiesSelectedMarker>,
        pass: PhysicalStrategyPass,
    },
    EnforcePhysicalRequirements(Plan<StrategiesSelectedMarker>),
    PhysicalPostReq {
        plan: Plan<RequirementsMetMarker>,
        pass: PhysicalPostReqPass,
    },
    ValidateExchanges(Plan<RequirementsMetMarker>),
    BindColumns(Plan<ExchangesValidMarker>),
    FinalizePhysical(PhysicalPlan),
}

impl EngineStage {
    pub(super) fn graph(&self) -> &PlanGraph {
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
            | Self::PreSubqueryPullUp(p)
            | Self::PreSubqueryEliminateSorts(p)
            | Self::PrepareSubqueryRewrite(p)
            | Self::WaitPreparedSubqueryFunctions { plan: p, .. } => p.graph(),
            Self::LogicalLoop { plan: p, .. }
            | Self::LogicalPost { plan: p, .. }
            | Self::CollectScanReads(p)
            | Self::WaitScanReads { plan: p, .. } => p.graph(),
            Self::CollectCommandPreparations(p)
            | Self::WaitCommandPreparations { plan: p, .. }
            | Self::PlanEffects(p) => p.graph(),
            Self::CheckDomains(p) => p.graph(),
            Self::PhysicalPreStrategy { plan: p, .. } | Self::SelectPhysicalStrategies(p) => {
                p.graph()
            }
            Self::PhysicalPostStrategy { plan: p, .. } | Self::EnforcePhysicalRequirements(p) => {
                p.graph()
            }
            Self::PhysicalPostReq { plan: p, .. } | Self::ValidateExchanges(p) => p.graph(),
            Self::BindColumns(p) => p.graph(),
            Self::FinalizePhysical(p) => p.graph(),
        }
    }
}
