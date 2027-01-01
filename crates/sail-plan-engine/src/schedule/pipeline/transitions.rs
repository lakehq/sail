// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    BindScopes, BoundFunctionEntry, CheckTypes, CommandAnalysisEntry, DesugarPlan,
    FunctionBindingQueue, ImportBoundFunctions, ImportCommandAnalysis, ImportDiscoveredFunctions,
    ImportResolvedPivots, ImportResolvedSources, PropagateTypes, ResolveColumns, ResolveFunctions,
    classify_function_stall, collect_pending_function_discoveries, collect_pending_pivots,
    collect_pending_sources, collect_reachable_scan_sites, first_pending_function_origin,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{DataTypeId, Origin, PlanGraph};
use sail_plan_optimizer::logical::{
    CommonSubexprEliminate, EliminateCrossJoin, EliminateDuplicatedExpr, EliminateFilter,
    EliminateJoin, EliminateLimit, EliminateOuterJoin, EliminateSorts, ExtractEquijoinPredicate,
    FilterNullJoinKeys, OptimizeAggregates, OptimizeProjections, OptimizeSharedCtes,
    OptimizeUnions, PreparedSubqueryFunctions, PropagateEmptyRelation,
    PullUpCorrelatedFiltersAbovePartitionSensitiveNodes, PushDownFilter, PushDownLimit,
    RefreshLambdaVariables, ReplaceDistinctWithAggregate, RewriteBinaryGrouping, RewriteSubqueries,
    SimplifyPredicates, SplitSharedCteProjections, StageSeededRandom,
    prepare_subquery_rewrite_calls,
};
use sail_plan_optimizer::physical::{
    AddOutputRequirements, AggregateStatistics, BindColumns, CheckDomains,
    CombinePartialFinalAggregate, ContextSafeProjectionPushdown, EliminateConstantJoin,
    EnforcePhysicalRequirements, EnsureCooperative, HashJoinBuffering, ImportScanReads,
    JoinReorder, KeepPartitionSensitiveInputs, LimitPushPastWindows, LimitPushdown,
    LimitedDistinctAggregation, OptimizeAggregateOrder, OptimizeCorrelationCasts,
    OptimizeScanPartitions, PhysicalFilterPushdown, PlanEffects, PostFilterPushdown,
    PushDownInputFileMetadata, PushDownStructFieldAccess, PushdownSort, RemoveOutputRequirements,
    RemoveSatisfiedKeyDistribution, RewriteCollectLeftHashJoin, RewriteExplicitRepartition,
    RewriteInputFileMetadataFallback, SelectPhysicalStrategies, SelectSemiJoinBuildSide,
    TopKAggregation, TopKRepartition, ValidateExchanges, WindowTopN, WrapInputFileMetadataSource,
    collect_scan_read_candidates,
};

use crate::runtime::ResponseBatch;
use crate::schedule::markers::{
    AnalyzedMarker, AnalyzedPlan, ColumnsResolvedMarker, DesugaredMarker, DomainsConsistentMarker,
    ExchangesValidMarker, InputValidatedMarker, LogicalInvariant, PhysicalPlan, Plan,
    RequirementsMetMarker, SourcesPreparedMarker, StrategiesSelectedMarker, summarize_analyzed,
    summarize_columns_resolved, summarize_desugared, summarize_domains_consistent,
    summarize_effects_planned, summarize_exchanges_valid, summarize_functions_resolved,
    summarize_input_validated, summarize_logical_invariant, summarize_requirements_met,
    summarize_sources_prepared, summarize_strategies_selected,
};
use crate::schedule::pipeline::ancestry::{
    collect_and_check_view_ancestry, record_child_view_ancestries,
};
use crate::schedule::pipeline::requests::{
    decode_command_analysis_responses, decode_command_prepare_responses,
    decode_discovery_responses, decode_function_responses, decode_pivot_responses,
    decode_prepared_subquery_responses, decode_scan_read_responses, decode_source_responses,
    enqueue_command_analysis_requests, enqueue_command_prepare_requests,
    enqueue_discovery_requests, enqueue_function_requests, enqueue_pivot_requests,
    enqueue_prepared_subquery_requests, enqueue_scan_read_requests, enqueue_source_requests,
};
use crate::schedule::pipeline::state::{
    EngineStage, LogicalLoopPass, LogicalPostPass, PhysicalPostReqPass, PhysicalPreStrategyPass,
    PhysicalStrategyPass, PlanningOutput, PlanningState, ScheduleMode, StateHead, StepOutcome,
};
use crate::schedule::steps::{
    build_command_analysis_requests, build_command_prepare_requests,
    build_function_discovery_requests, build_function_requests_with_queue, build_pivot_requests,
    build_prepared_subquery_requests, build_scan_read_requests, build_source_requests,
    collect_pending_command_analyses, collect_pending_command_preparations,
};

pub(super) fn step_once(state: PlanningState) -> PlanResult<StepOutcome> {
    let (mut head, stage) = state.into_parts();
    match stage {
        EngineStage::BindScopes(plan) => {
            let plan = summarize_input_validated(plan.apply(&BindScopes)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectSources(plan)),
                rule: String::from("BindScopes"),
            })
        }
        EngineStage::CollectSources(plan) => head.step_collect_sources(plan),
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
        EngineStage::CollectDiscoveries(plan) => head.step_collect_discoveries(plan),
        EngineStage::CollectPivots(plan) => head.step_collect_pivots(plan),
        EngineStage::RetirePivotScope { plan, pivot_scope } => {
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
            head.step_collect_desugared_discoveries(plan)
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
            head.step_collect_ready_functions(plan, queue)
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
        EngineStage::CollectCommandAnalysis(plan) => head.step_collect_command_analysis(plan),
        EngineStage::FinishOrOptimize(plan) => head.step_finish_or_optimize(plan),
        EngineStage::PreSubqueryPullUp(plan) => {
            let plan = summarize_analyzed(plan.apply(&StageSeededRandom)?);
            let plan = summarize_analyzed(
                plan.apply(&PullUpCorrelatedFiltersAbovePartitionSensitiveNodes)?,
            );
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::PreSubqueryEliminateSorts(plan)),
                rule: String::from("PullUpCorrelatedFiltersAbovePartitionSensitiveNodes"),
            })
        }
        EngineStage::PreSubqueryEliminateSorts(plan) => {
            let plan = summarize_analyzed(plan.apply(&EliminateLimit)?);
            let plan = summarize_analyzed(plan.apply(&EliminateSorts)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::PrepareSubqueryRewrite(plan)),
                rule: String::from("EliminateSorts"),
            })
        }
        EngineStage::PrepareSubqueryRewrite(plan) => head.step_prepare_subquery_rewrite(plan),
        EngineStage::LogicalLoop {
            plan,
            pass,
            round_changed,
            rounds_remaining,
        } => head.step_logical_loop(plan, pass, round_changed, rounds_remaining),
        EngineStage::LogicalPost { plan, pass } => head.step_logical_post(plan, pass),
        EngineStage::CollectScanReads(plan) => head.step_collect_scan_reads(plan),
        EngineStage::CollectCommandPreparations(plan) => {
            head.step_collect_command_preparations(plan)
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
                state: head.into_state(EngineStage::PhysicalPreStrategy {
                    plan,
                    pass: PhysicalPreStrategyPass::AddOutputRequirements,
                }),
                rule: String::from("CheckDomains"),
            })
        }
        EngineStage::PhysicalPreStrategy { plan, pass } => {
            head.step_physical_pre_strategy(plan, pass)
        }
        EngineStage::SelectPhysicalStrategies(plan) => {
            let plan = summarize_strategies_selected(plan.apply(&SelectPhysicalStrategies)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::PhysicalPostStrategy {
                    plan,
                    pass: PhysicalStrategyPass::SelectSemiJoinBuildSide,
                }),
                rule: String::from("SelectPhysicalStrategies"),
            })
        }
        EngineStage::PhysicalPostStrategy { plan, pass } => {
            head.step_physical_post_strategy(plan, pass)
        }
        EngineStage::EnforcePhysicalRequirements(plan) => {
            let plan = summarize_requirements_met(plan.apply(&EnforcePhysicalRequirements)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::PhysicalPostReq {
                    plan,
                    pass: PhysicalPostReqPass::OptimizeScanPartitions,
                }),
                rule: String::from("EnforcePhysicalRequirements"),
            })
        }
        EngineStage::PhysicalPostReq { plan, pass } => head.step_physical_post_req(plan, pass),
        EngineStage::ValidateExchanges(plan) => {
            let plan = summarize_exchanges_valid(plan.apply(&ValidateExchanges)?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::BindColumns(plan)),
                rule: String::from("ValidateExchanges"),
            })
        }
        EngineStage::BindColumns(plan) => head.step_bind_columns(plan),
        EngineStage::FinalizePhysical(physical) => {
            Ok(StepOutcome::Complete(PlanningOutput::Physical(physical)))
        }
    }
}

pub(super) fn apply_resume_batch(
    state: PlanningState,
    batch: &ResponseBatch,
) -> PlanResult<StepOutcome> {
    let (mut head, stage) = state.into_parts();
    match stage {
        EngineStage::WaitSources { plan, waits } => {
            let resolved = decode_source_responses(waits, batch)?;
            let next_site_before = plan.graph().next_site_id();
            let view_ranges = collect_and_check_view_ancestry(
                &head.site_ancestry,
                resolved.as_slice(),
                next_site_before,
            )?;
            let plan = summarize_input_validated(plan.apply(&ImportResolvedSources { resolved })?);
            let scan_sites = collect_reachable_scan_sites(plan.graph());
            record_child_view_ancestries(
                &mut head.site_ancestry,
                view_ranges.as_slice(),
                scan_sites.as_slice(),
            );
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::BindScopes(plan)),
                rule: String::from("ImportResolvedSources"),
            })
        }
        EngineStage::WaitDiscoveries { plan, waits } => {
            let discovered = decode_discovery_responses(waits, batch)?;
            let plan =
                summarize_input_validated(plan.apply(&ImportDiscoveredFunctions { discovered })?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectPivots(plan)),
                rule: String::from("ImportDiscoveredFunctions"),
            })
        }
        EngineStage::WaitDesugaredDiscoveries { plan, waits } => {
            let discovered = decode_discovery_responses(waits, batch)?;
            let plan = summarize_desugared(plan.apply(&ImportDiscoveredFunctions { discovered })?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::ResolveColumns(plan)),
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
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::RetirePivotScope { plan, pivot_scope }),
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
            let next_stage =
                if !may_compact && queue.wake_after_bound(plan.graph(), bound_ids.as_slice()) {
                    EngineStage::CollectReadyFunctions { plan, queue }
                } else {
                    EngineStage::PropagateAndCollectFunctions { plan }
                };
            Ok(StepOutcome::Advanced {
                state: head.into_state(next_stage),
                rule: String::from("ImportBoundFunctions"),
            })
        }
        EngineStage::WaitCommandAnalysis { plan, waits } => {
            let entries = decode_command_analysis_responses(waits, batch)?;
            let needs_reanalysis = has_pending_command_reanalysis(entries.as_slice());
            let next_stage = if needs_reanalysis {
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
                    EngineStage::BindScopes(next_plan)
                } else {
                    let pending_sources = collect_pending_sources(next_plan.graph())?;
                    if !pending_sources.is_empty() {
                        EngineStage::CollectSources(next_plan)
                    } else {
                        EngineStage::CollectDiscoveries(next_plan)
                    }
                }
            } else {
                let analyzed =
                    plan.apply_final_command_analysis(&ImportCommandAnalysis { entries })?;
                EngineStage::FinishOrOptimize(analyzed)
            };
            Ok(StepOutcome::Advanced {
                state: head.into_state(next_stage),
                rule: String::from("ImportCommandAnalysis"),
            })
        }
        EngineStage::WaitPreparedSubqueryFunctions { plan, waits } => {
            let bindings = decode_prepared_subquery_responses(waits, batch)?;
            head.apply_subquery_rewrite(plan, PreparedSubqueryFunctions { bindings })
        }
        EngineStage::WaitScanReads { plan, waits } => {
            let decisions = decode_scan_read_responses(waits, batch)?;
            let plan = summarize_sources_prepared(plan.apply(&ImportScanReads { decisions })?);
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::CollectCommandPreparations(plan)),
                rule: String::from("ImportScanReads"),
            })
        }
        EngineStage::WaitCommandPreparations { plan, waits } => {
            let updates = decode_command_prepare_responses(plan.graph(), waits, batch)?;
            let plan = plan.apply_command_preparations(updates.as_slice())?;
            Ok(StepOutcome::Advanced {
                state: head.into_state(EngineStage::PlanEffects(plan)),
                rule: String::from("PrepareCommand"),
            })
        }
        _ => Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        }),
    }
}

impl StateHead {
    fn step_collect_sources(mut self, plan: Plan<InputValidatedMarker>) -> PlanResult<StepOutcome> {
        let items = collect_pending_sources(plan.graph())?;
        if items.is_empty() {
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::CollectDiscoveries(plan)),
            ))
        } else {
            let pairs = build_source_requests(plan.graph(), items)?;
            let waits = enqueue_source_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(
                self.into_state(EngineStage::WaitSources { plan, waits }),
            ))
        }
    }

    fn step_collect_discoveries(
        mut self,
        plan: Plan<InputValidatedMarker>,
    ) -> PlanResult<StepOutcome> {
        let items = collect_pending_function_discoveries(plan.graph())?;
        if items.is_empty() {
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::CollectPivots(plan)),
            ))
        } else {
            let pairs = build_function_discovery_requests(plan.graph(), items)?;
            let waits = enqueue_discovery_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(
                self.into_state(EngineStage::WaitDiscoveries { plan, waits }),
            ))
        }
    }

    fn step_collect_pivots(mut self, plan: Plan<InputValidatedMarker>) -> PlanResult<StepOutcome> {
        let items = collect_pending_pivots(plan.graph())?;
        if items.is_empty() {
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::Desugar(plan)),
            ))
        } else {
            let origin = items[0].origin;
            let pivot_scope = self.runtime.open_child_scope(origin)?;
            let pairs = build_pivot_requests(plan.graph(), items)?;
            let waits = enqueue_pivot_requests(&mut self.runtime, pivot_scope, pairs)?;
            Ok(StepOutcome::Suspended(self.into_state(
                EngineStage::WaitPivots {
                    plan,
                    pivot_scope,
                    waits,
                },
            )))
        }
    }

    fn step_collect_desugared_discoveries(
        mut self,
        plan: Plan<DesugaredMarker>,
    ) -> PlanResult<StepOutcome> {
        let items = collect_pending_function_discoveries(plan.graph())?;
        if items.is_empty() {
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::ResolveColumns(plan)),
            ))
        } else {
            let pairs = build_function_discovery_requests(plan.graph(), items)?;
            let waits = enqueue_discovery_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(self.into_state(
                EngineStage::WaitDesugaredDiscoveries { plan, waits },
            )))
        }
    }

    fn step_collect_ready_functions(
        mut self,
        plan: Plan<ColumnsResolvedMarker>,
        mut queue: FunctionBindingQueue,
    ) -> PlanResult<StepOutcome> {
        let items = queue.take_ready_items(plan.graph());
        if items.is_empty() {
            if let Some(origin) = first_pending_function_origin(plan.graph()) {
                return Err(classify_function_stall(plan.graph(), origin));
            }
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::ResolveFunctions(plan)),
            ))
        } else {
            let pairs = build_function_requests_with_queue(plan.graph(), &queue, items)?;
            let waits = enqueue_function_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(self.into_state(
                EngineStage::WaitFunctions { plan, queue, waits },
            )))
        }
    }

    fn step_collect_command_analysis(
        mut self,
        plan: Plan<AnalyzedMarker>,
    ) -> PlanResult<StepOutcome> {
        let items = collect_pending_command_analyses(plan.graph());
        if items.is_empty() {
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::FinishOrOptimize(plan)),
            ))
        } else {
            let pairs = build_command_analysis_requests(plan.graph(), items)?;
            let waits = enqueue_command_analysis_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(self.into_state(
                EngineStage::WaitCommandAnalysis { plan, waits },
            )))
        }
    }

    fn step_finish_or_optimize(self, plan: Plan<AnalyzedMarker>) -> PlanResult<StepOutcome> {
        match self.mode {
            ScheduleMode::Analyze => {
                if self.runtime.has_pending_requests() {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                }
                Ok(StepOutcome::Complete(PlanningOutput::Analyzed(
                    AnalyzedPlan::from_plan(plan),
                )))
            }
            ScheduleMode::Compile => Ok(StepOutcome::Continue(
                self.into_state(EngineStage::PreSubqueryPullUp(plan)),
            )),
        }
    }

    fn step_prepare_subquery_rewrite(
        mut self,
        plan: Plan<AnalyzedMarker>,
    ) -> PlanResult<StepOutcome> {
        let specs = prepare_subquery_rewrite_calls(plan.graph());
        if specs.is_empty() {
            self.apply_subquery_rewrite(plan, PreparedSubqueryFunctions::default())
        } else {
            let pairs = build_prepared_subquery_requests(plan.graph(), specs)?;
            let waits = enqueue_prepared_subquery_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(self.into_state(
                EngineStage::WaitPreparedSubqueryFunctions { plan, waits },
            )))
        }
    }

    fn apply_subquery_rewrite(
        self,
        plan: Plan<AnalyzedMarker>,
        prepared: PreparedSubqueryFunctions,
    ) -> PlanResult<StepOutcome> {
        let plan = summarize_logical_invariant(plan.apply(&RewriteSubqueries { prepared })?);
        let plan = summarize_logical_invariant(plan.apply(&SplitSharedCteProjections)?);
        let plan = summarize_logical_invariant(plan.apply(&StageSeededRandom)?);
        let rounds_remaining = self.max_optimization_rounds;
        let next_stage = if rounds_remaining == 0 {
            EngineStage::LogicalPost {
                plan,
                pass: LogicalPostPass::RewriteBinaryGrouping,
            }
        } else {
            EngineStage::LogicalLoop {
                plan,
                pass: LogicalLoopPass::OptimizeUnions,
                round_changed: false,
                rounds_remaining,
            }
        };
        Ok(StepOutcome::Advanced {
            state: self.into_state(next_stage),
            rule: String::from("RewriteSubqueries"),
        })
    }

    fn step_logical_loop(
        self,
        plan: Plan<LogicalInvariant>,
        pass: LogicalLoopPass,
        round_changed: bool,
        rounds_remaining: u32,
    ) -> PlanResult<StepOutcome> {
        let enable_predicate_simplification = plan
            .graph()
            .context()
            .planning
            .enable_predicate_simplification;
        let enable_filter_pushdown = plan.graph().context().planning.enable_filter_pushdown;
        let enable_projection_pruning = plan.graph().context().planning.enable_projection_pruning;
        match pass {
            LogicalLoopPass::OptimizeUnions => {
                let (plan, changed) = plan.apply_tracked(&OptimizeUnions)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::SimplifyPredicates,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("OptimizeUnions"),
                })
            }
            LogicalLoopPass::SimplifyPredicates => {
                if enable_predicate_simplification {
                    let (plan, changed) = plan.apply_tracked(&SimplifyPredicates)?;
                    let plan = summarize_logical_invariant(plan);
                    Ok(StepOutcome::Advanced {
                        state: self.into_state(EngineStage::LogicalLoop {
                            plan,
                            pass: LogicalLoopPass::ReplaceDistinctWithAggregate,
                            round_changed: round_changed || changed,
                            rounds_remaining,
                        }),
                        rule: String::from("SimplifyPredicates"),
                    })
                } else {
                    Ok(StepOutcome::Continue(self.into_state(
                        EngineStage::LogicalLoop {
                            plan,
                            pass: LogicalLoopPass::ReplaceDistinctWithAggregate,
                            round_changed,
                            rounds_remaining,
                        },
                    )))
                }
            }
            LogicalLoopPass::ReplaceDistinctWithAggregate => {
                let (plan, changed) = plan.apply_tracked(&ReplaceDistinctWithAggregate)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateJoin,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("ReplaceDistinctWithAggregate"),
                })
            }
            LogicalLoopPass::EliminateJoin => {
                let (plan, changed) = plan.apply_tracked(&EliminateJoin)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::ExtractEquijoinPredicate,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateJoin"),
                })
            }
            LogicalLoopPass::ExtractEquijoinPredicate => {
                let (plan, changed) = plan.apply_tracked(&ExtractEquijoinPredicate)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateDuplicatedExpr,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("ExtractEquijoinPredicate"),
                })
            }
            LogicalLoopPass::EliminateDuplicatedExpr => {
                let (plan, changed) = plan.apply_tracked(&EliminateDuplicatedExpr)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateFilter,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateDuplicatedExpr"),
                })
            }
            LogicalLoopPass::EliminateFilter => {
                let (plan, changed) = plan.apply_tracked(&EliminateFilter)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateCrossJoin,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateFilter"),
                })
            }
            LogicalLoopPass::EliminateCrossJoin => {
                let (plan, changed) = plan.apply_tracked(&EliminateCrossJoin)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateLimit,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateCrossJoin"),
                })
            }
            LogicalLoopPass::EliminateLimit => {
                let (plan, changed) = plan.apply_tracked(&EliminateLimit)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::PropagateEmptyRelation,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateLimit"),
                })
            }
            LogicalLoopPass::PropagateEmptyRelation => {
                let (plan, changed) = plan.apply_tracked(&PropagateEmptyRelation)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::FilterNullJoinKeys,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("PropagateEmptyRelation"),
                })
            }
            LogicalLoopPass::FilterNullJoinKeys => {
                let (plan, changed) = plan.apply_tracked(&FilterNullJoinKeys)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateOuterJoin,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("FilterNullJoinKeys"),
                })
            }
            LogicalLoopPass::EliminateOuterJoin => {
                let (plan, changed) = plan.apply_tracked(&EliminateOuterJoin)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::EliminateSorts,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateOuterJoin"),
                })
            }
            LogicalLoopPass::EliminateSorts => {
                let (plan, changed) = plan.apply_tracked(&EliminateSorts)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::PushDownLimit,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("EliminateSorts"),
                })
            }
            LogicalLoopPass::PushDownLimit => {
                let (plan, changed) = plan.apply_tracked(&PushDownLimit)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::PushDownFilter,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("PushDownLimit"),
                })
            }
            LogicalLoopPass::PushDownFilter => {
                if enable_filter_pushdown {
                    let (plan, changed) = plan.apply_tracked(&PushDownFilter)?;
                    let plan = summarize_logical_invariant(plan);
                    Ok(StepOutcome::Advanced {
                        state: self.into_state(EngineStage::LogicalLoop {
                            plan,
                            pass: LogicalLoopPass::OptimizeAggregates,
                            round_changed: round_changed || changed,
                            rounds_remaining,
                        }),
                        rule: String::from("PushDownFilter"),
                    })
                } else {
                    Ok(StepOutcome::Continue(self.into_state(
                        EngineStage::LogicalLoop {
                            plan,
                            pass: LogicalLoopPass::OptimizeAggregates,
                            round_changed,
                            rounds_remaining,
                        },
                    )))
                }
            }
            LogicalLoopPass::OptimizeAggregates => {
                let (plan, changed) = plan.apply_tracked(&OptimizeAggregates)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::CommonSubexprEliminate,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("OptimizeAggregates"),
                })
            }
            LogicalLoopPass::CommonSubexprEliminate => {
                let (plan, changed) = plan.apply_tracked(&CommonSubexprEliminate)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::OptimizeProjections,
                        round_changed: round_changed || changed,
                        rounds_remaining,
                    }),
                    rule: String::from("CommonSubexprEliminate"),
                })
            }
            LogicalLoopPass::OptimizeProjections => {
                let (plan, applied, changed) = if enable_projection_pruning {
                    let (plan, changed) = plan.apply_tracked(&OptimizeProjections)?;
                    (summarize_logical_invariant(plan), true, changed)
                } else {
                    (plan, false, false)
                };
                let round_changed = round_changed || changed;
                let next_stage = EngineStage::LogicalLoop {
                    plan,
                    pass: LogicalLoopPass::OptimizeSharedCtes,
                    round_changed,
                    rounds_remaining,
                };
                let state = self.into_state(next_stage);
                if applied {
                    Ok(StepOutcome::Advanced {
                        state,
                        rule: String::from("OptimizeProjections"),
                    })
                } else {
                    Ok(StepOutcome::Continue(state))
                }
            }
            LogicalLoopPass::OptimizeSharedCtes => {
                let (plan, split_changed) = plan.apply_tracked(&SplitSharedCteProjections)?;
                let plan = summarize_logical_invariant(plan);
                let (plan, opt_changed) = plan.apply_tracked(&OptimizeSharedCtes)?;
                let plan = summarize_logical_invariant(plan);
                let round_changed = round_changed || split_changed || opt_changed;
                let next_remaining = rounds_remaining.saturating_sub(1);
                let next_stage = if next_remaining == 0 || !round_changed {
                    EngineStage::LogicalPost {
                        plan,
                        pass: LogicalPostPass::RewriteBinaryGrouping,
                    }
                } else {
                    EngineStage::LogicalLoop {
                        plan,
                        pass: LogicalLoopPass::OptimizeUnions,
                        round_changed: false,
                        rounds_remaining: next_remaining,
                    }
                };
                Ok(StepOutcome::Advanced {
                    state: self.into_state(next_stage),
                    rule: String::from("OptimizeSharedCtes"),
                })
            }
        }
    }

    fn step_logical_post(
        self,
        plan: Plan<LogicalInvariant>,
        pass: LogicalPostPass,
    ) -> PlanResult<StepOutcome> {
        match pass {
            LogicalPostPass::RewriteBinaryGrouping => {
                let (plan, _) = plan.apply_tracked(&RewriteBinaryGrouping)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::LogicalPost {
                        plan,
                        pass: LogicalPostPass::RefreshLambdaVariables,
                    }),
                    rule: String::from("RewriteBinaryGrouping"),
                })
            }
            LogicalPostPass::RefreshLambdaVariables => {
                let (plan, _) = plan.apply_tracked(&RefreshLambdaVariables)?;
                let plan = summarize_logical_invariant(plan);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::CollectScanReads(plan)),
                    rule: String::from("RefreshLambdaVariables"),
                })
            }
        }
    }

    fn step_physical_pre_strategy(
        self,
        plan: Plan<DomainsConsistentMarker>,
        pass: PhysicalPreStrategyPass,
    ) -> PlanResult<StepOutcome> {
        match pass {
            PhysicalPreStrategyPass::AddOutputRequirements => {
                let plan = summarize_domains_consistent(plan.apply(&AddOutputRequirements)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPreStrategy {
                        plan,
                        pass: PhysicalPreStrategyPass::AggregateStatistics,
                    }),
                    rule: String::from("AddOutputRequirements"),
                })
            }
            PhysicalPreStrategyPass::AggregateStatistics => {
                let plan = summarize_domains_consistent(plan.apply(&AggregateStatistics)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPreStrategy {
                        plan,
                        pass: PhysicalPreStrategyPass::EliminateConstantJoin,
                    }),
                    rule: String::from("AggregateStatistics"),
                })
            }
            PhysicalPreStrategyPass::EliminateConstantJoin => {
                let plan = summarize_domains_consistent(plan.apply(&EliminateConstantJoin)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPreStrategy {
                        plan,
                        pass: PhysicalPreStrategyPass::JoinReorder,
                    }),
                    rule: String::from("EliminateConstantJoin"),
                })
            }
            PhysicalPreStrategyPass::JoinReorder => {
                let plan = summarize_domains_consistent(plan.apply(&JoinReorder)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::SelectPhysicalStrategies(plan)),
                    rule: String::from("JoinReorder"),
                })
            }
        }
    }

    fn step_physical_post_strategy(
        self,
        plan: Plan<StrategiesSelectedMarker>,
        pass: PhysicalStrategyPass,
    ) -> PlanResult<StepOutcome> {
        match pass {
            PhysicalStrategyPass::SelectSemiJoinBuildSide => {
                let plan = summarize_strategies_selected(plan.apply(&SelectSemiJoinBuildSide)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostStrategy {
                        plan,
                        pass: PhysicalStrategyPass::LimitedDistinctAggregation,
                    }),
                    rule: String::from("SelectSemiJoinBuildSide"),
                })
            }
            PhysicalStrategyPass::LimitedDistinctAggregation => {
                let plan = summarize_strategies_selected(plan.apply(&LimitedDistinctAggregation)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostStrategy {
                        plan,
                        pass: PhysicalStrategyPass::OptimizeCorrelationCasts,
                    }),
                    rule: String::from("LimitedDistinctAggregation"),
                })
            }
            PhysicalStrategyPass::OptimizeCorrelationCasts => {
                let plan = summarize_strategies_selected(plan.apply(&OptimizeCorrelationCasts)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostStrategy {
                        plan,
                        pass: PhysicalStrategyPass::PhysicalFilterPushdown,
                    }),
                    rule: String::from("OptimizeCorrelationCasts"),
                })
            }
            PhysicalStrategyPass::PhysicalFilterPushdown => {
                let plan = summarize_strategies_selected(plan.apply(&PhysicalFilterPushdown)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostStrategy {
                        plan,
                        pass: PhysicalStrategyPass::WindowTopN,
                    }),
                    rule: String::from("PhysicalFilterPushdown"),
                })
            }
            PhysicalStrategyPass::WindowTopN => {
                let plan = summarize_strategies_selected(plan.apply(&WindowTopN)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostStrategy {
                        plan,
                        pass: PhysicalStrategyPass::WrapInputFileMetadataSource,
                    }),
                    rule: String::from("WindowTopN"),
                })
            }
            PhysicalStrategyPass::WrapInputFileMetadataSource => {
                let plan = summarize_strategies_selected(plan.apply(&WrapInputFileMetadataSource)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostStrategy {
                        plan,
                        pass: PhysicalStrategyPass::PushDownInputFileMetadata,
                    }),
                    rule: String::from("WrapInputFileMetadataSource"),
                })
            }
            PhysicalStrategyPass::PushDownInputFileMetadata => {
                let plan = summarize_strategies_selected(plan.apply(&PushDownInputFileMetadata)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::EnforcePhysicalRequirements(plan)),
                    rule: String::from("PushDownInputFileMetadata"),
                })
            }
        }
    }

    fn step_physical_post_req(
        self,
        plan: Plan<RequirementsMetMarker>,
        pass: PhysicalPostReqPass,
    ) -> PlanResult<StepOutcome> {
        match pass {
            PhysicalPostReqPass::OptimizeScanPartitions => {
                let plan = summarize_requirements_met(plan.apply(&OptimizeScanPartitions)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::CombinePartialFinalAggregate,
                    }),
                    rule: String::from("OptimizeScanPartitions"),
                })
            }
            PhysicalPostReqPass::CombinePartialFinalAggregate => {
                let plan = summarize_requirements_met(plan.apply(&CombinePartialFinalAggregate)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::OptimizeAggregateOrder,
                    }),
                    rule: String::from("CombinePartialFinalAggregate"),
                })
            }
            PhysicalPostReqPass::OptimizeAggregateOrder => {
                let plan = summarize_requirements_met(plan.apply(&OptimizeAggregateOrder)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::PushDownStructFieldAccess,
                    }),
                    rule: String::from("OptimizeAggregateOrder"),
                })
            }
            PhysicalPostReqPass::PushDownStructFieldAccess => {
                let plan = summarize_requirements_met(plan.apply(&PushDownStructFieldAccess)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::ContextSafeProjectionPushdownFirst,
                    }),
                    rule: String::from("PushDownStructFieldAccess"),
                })
            }
            PhysicalPostReqPass::ContextSafeProjectionPushdownFirst => {
                let plan = summarize_requirements_met(plan.apply(&ContextSafeProjectionPushdown)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::RemoveOutputRequirements,
                    }),
                    rule: String::from("ContextSafeProjectionPushdown"),
                })
            }
            PhysicalPostReqPass::RemoveOutputRequirements => {
                let plan = summarize_requirements_met(plan.apply(&RemoveOutputRequirements)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::TopKAggregation,
                    }),
                    rule: String::from("RemoveOutputRequirements"),
                })
            }
            PhysicalPostReqPass::TopKAggregation => {
                let plan = summarize_requirements_met(plan.apply(&TopKAggregation)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::LimitPushPastWindows,
                    }),
                    rule: String::from("TopKAggregation"),
                })
            }
            PhysicalPostReqPass::LimitPushPastWindows => {
                let plan = summarize_requirements_met(plan.apply(&LimitPushPastWindows)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::HashJoinBuffering,
                    }),
                    rule: String::from("LimitPushPastWindows"),
                })
            }
            PhysicalPostReqPass::HashJoinBuffering => {
                let plan = summarize_requirements_met(plan.apply(&HashJoinBuffering)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::LimitPushdown,
                    }),
                    rule: String::from("HashJoinBuffering"),
                })
            }
            PhysicalPostReqPass::LimitPushdown => {
                let plan = summarize_requirements_met(plan.apply(&LimitPushdown)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::TopKRepartition,
                    }),
                    rule: String::from("LimitPushdown"),
                })
            }
            PhysicalPostReqPass::TopKRepartition => {
                let plan = summarize_requirements_met(plan.apply(&TopKRepartition)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::ContextSafeProjectionPushdownSecond,
                    }),
                    rule: String::from("TopKRepartition"),
                })
            }
            PhysicalPostReqPass::ContextSafeProjectionPushdownSecond => {
                let plan = summarize_requirements_met(plan.apply(&ContextSafeProjectionPushdown)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::PushdownSort,
                    }),
                    rule: String::from("ContextSafeProjectionPushdown"),
                })
            }
            PhysicalPostReqPass::PushdownSort => {
                let plan = summarize_requirements_met(plan.apply(&PushdownSort)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::EnsureCooperative,
                    }),
                    rule: String::from("PushdownSort"),
                })
            }
            PhysicalPostReqPass::EnsureCooperative => {
                let plan = summarize_requirements_met(plan.apply(&EnsureCooperative)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::PostFilterPushdown,
                    }),
                    rule: String::from("EnsureCooperative"),
                })
            }
            PhysicalPostReqPass::PostFilterPushdown => {
                let plan = summarize_requirements_met(plan.apply(&PostFilterPushdown)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::RewriteInputFileMetadataFallback,
                    }),
                    rule: String::from("PostFilterPushdown"),
                })
            }
            PhysicalPostReqPass::RewriteInputFileMetadataFallback => {
                let plan =
                    summarize_requirements_met(plan.apply(&RewriteInputFileMetadataFallback)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::KeepPartitionSensitiveInputs,
                    }),
                    rule: String::from("RewriteInputFileMetadataFallback"),
                })
            }
            PhysicalPostReqPass::KeepPartitionSensitiveInputs => {
                let plan = summarize_requirements_met(plan.apply(&KeepPartitionSensitiveInputs)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::RemoveSatisfiedKeyDistribution,
                    }),
                    rule: String::from("KeepPartitionSensitiveInputs"),
                })
            }
            PhysicalPostReqPass::RemoveSatisfiedKeyDistribution => {
                let plan = summarize_requirements_met(plan.apply(&RemoveSatisfiedKeyDistribution)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::RewriteExplicitRepartition,
                    }),
                    rule: String::from("RemoveSatisfiedKeyDistribution"),
                })
            }
            PhysicalPostReqPass::RewriteExplicitRepartition => {
                let plan = summarize_requirements_met(plan.apply(&RewriteExplicitRepartition)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::PhysicalPostReq {
                        plan,
                        pass: PhysicalPostReqPass::RewriteCollectLeftHashJoin,
                    }),
                    rule: String::from("RewriteExplicitRepartition"),
                })
            }
            PhysicalPostReqPass::RewriteCollectLeftHashJoin => {
                let plan = summarize_requirements_met(plan.apply(&RewriteCollectLeftHashJoin)?);
                Ok(StepOutcome::Advanced {
                    state: self.into_state(EngineStage::ValidateExchanges(plan)),
                    rule: String::from("RewriteCollectLeftHashJoin"),
                })
            }
        }
    }

    fn step_collect_scan_reads(mut self, plan: Plan<LogicalInvariant>) -> PlanResult<StepOutcome> {
        let candidates = collect_scan_read_candidates(plan.graph())?;
        if candidates.is_empty() {
            let plan = summarize_sources_prepared(plan.apply(&ImportScanReads {
                decisions: Vec::new(),
            })?);
            Ok(StepOutcome::Advanced {
                state: self.into_state(EngineStage::CollectCommandPreparations(plan)),
                rule: String::from("ImportScanReads"),
            })
        } else {
            let pairs = build_scan_read_requests(plan.graph(), candidates)?;
            let waits = enqueue_scan_read_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(
                self.into_state(EngineStage::WaitScanReads { plan, waits }),
            ))
        }
    }

    fn step_collect_command_preparations(
        mut self,
        plan: Plan<SourcesPreparedMarker>,
    ) -> PlanResult<StepOutcome> {
        let items = collect_pending_command_preparations(plan.graph());
        if items.is_empty() {
            Ok(StepOutcome::Continue(
                self.into_state(EngineStage::PlanEffects(plan)),
            ))
        } else {
            let pairs = build_command_prepare_requests(plan.graph(), items)?;
            let waits = enqueue_command_prepare_requests(&mut self.runtime, pairs)?;
            Ok(StepOutcome::Suspended(self.into_state(
                EngineStage::WaitCommandPreparations { plan, waits },
            )))
        }
    }

    fn step_bind_columns(self, plan: Plan<ExchangesValidMarker>) -> PlanResult<StepOutcome> {
        let plan = plan.apply(&BindColumns)?;
        if self.runtime.has_pending_requests() {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        }
        let physical = PhysicalPlan::from_plan(plan);
        Ok(StepOutcome::Advanced {
            state: self.into_state(EngineStage::FinalizePhysical(physical)),
            rule: String::from("BindColumns"),
        })
    }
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

fn has_any_coercion(coercions: &[Option<DataTypeId>]) -> bool {
    let mut i = 0usize;
    while i < coercions.len() {
        if coercions[i].is_some() {
            return true;
        }
        i += 1;
    }
    false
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
        && let Some(command) = graph.command(entry.command)
        && command.defer_command_expressions != new_defer
    {
        return true;
    }
    false
}

fn has_command_analysis_round_overflow(
    graph: &PlanGraph,
    entries: &[CommandAnalysisEntry],
) -> bool {
    let mut i = 0usize;
    while i < entries.len() {
        if let Some(command) = graph.command(entries[i].command)
            && command.analysis_round == u8::MAX
        {
            return true;
        }
        i += 1;
    }
    false
}
