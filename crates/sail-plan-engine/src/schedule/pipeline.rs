// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::vec::Vec;

use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{Origin, PlanGraph};

use crate::computation::{Branch, Computation, Loop, Progress, Pure, Then, Traverse, WithContext};
use crate::runtime::{PlanningRuntime, Request, Response, ResponseBatch, ScopeId};
use crate::schedule::markers::{AnalyzedPlan, DispatchPlan, InputValidatedMarker, Plan};
use crate::schedule::steps::{
    AcceptBestEffortLogicalStep, AcceptSourcesAndCollectDiscoveriesStep,
    BindScopesAndCollectSourcesStep, BreakFunctionsLoopStep, BreakSourcesLoopStep,
    CollectScanReadRequestsStep, FinalizeAnalysisStep, FinalizePhysicalAndDispatchStep,
    FinishAnalyzeStep, ImportDiscoveriesAndResolveColumnsStep, ImportFunctionsContinueStep,
    ImportSourcesContinueStep, LogicalOptimizationRound, LookupFunction, LookupFunctionDiscovery,
    LookupScanRead, LookupSource, PrepareLogicalStep, PropagateAndCollectFunctionsStep,
    SelectOperationArmStep,
};

const MAX_SOURCE_RESOLUTION_ROUNDS: u32 = 512;
const MAX_FUNCTION_BIND_ROUNDS: u32 = 256;

/// Fixed schedule requested by the service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleMode {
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
    operation: ScheduleMode,
    runtime: PlanningRuntime,
    state: Box<ScheduleSuspension>,
}

/// Starts a fixed planning schedule on a raw `PlanGraph`.
pub fn start(operation: ScheduleMode, input: PlanGraph) -> PlanningStep {
    let operation_id = input.context().operation_id;
    let max_rewrite_steps = input.context().planning.max_rewrite_steps;
    let max_requests = input.context().planning.max_requests;
    let max_rounds = input.context().planning.max_optimization_rounds;

    let plan = match Plan::from_validated_input(input) {
        Ok(plan) => plan,
        Err(error) => return PlanningStep::Failed(error),
    };
    let mut runtime = PlanningRuntime::new(operation_id, max_rewrite_steps, max_requests);
    let schedule = build_schedule(operation, max_rounds);
    let result = schedule.start(plan, &mut runtime);
    finish_schedule_step(operation, max_rounds, runtime, result)
}

/// Resumes a suspended planning continuation with the ordered batch of service responses.
pub fn resume(mut state: Continuation, responses: Vec<Response>) -> PlanningStep {
    let batch = match state.runtime.validate_responses(responses) {
        Ok(batch) => batch,
        Err(error) => return PlanningStep::Failed(error),
    };
    let operation = state.operation;
    let ScheduleSuspension { inner, max_rounds } = *state.state;
    let schedule = build_schedule(operation, max_rounds);
    let result = schedule.resume(inner, &batch, &mut state.runtime);
    finish_schedule_step(operation, max_rounds, state.runtime, result)
}

// Type aliases for the composed schedule so suspension types stay explicit and first-order.
type SourceResolutionRound = Then<
    Pure<BindScopesAndCollectSourcesStep>,
    Branch<
        Pure<BreakSourcesLoopStep>,
        Then<WithContext<Traverse<LookupSource>>, Pure<ImportSourcesContinueStep>>,
    >,
>;

type FunctionBindingRound = Then<
    Pure<PropagateAndCollectFunctionsStep>,
    Branch<
        Pure<BreakFunctionsLoopStep>,
        Then<WithContext<Traverse<LookupFunction>>, Pure<ImportFunctionsContinueStep>>,
    >,
>;

type FunctionDiscoveryAndResolveStage = Then<
    Pure<AcceptSourcesAndCollectDiscoveriesStep>,
    Then<
        WithContext<Traverse<LookupFunctionDiscovery>>,
        Pure<ImportDiscoveriesAndResolveColumnsStep>,
    >,
>;

type ResolveAndAnalyzePipeline = Then<
    Loop<SourceResolutionRound>,
    Then<
        FunctionDiscoveryAndResolveStage,
        Then<Loop<FunctionBindingRound>, Pure<FinalizeAnalysisStep>>,
    >,
>;

type LogicalOptimizePipeline = Then<
    Pure<PrepareLogicalStep>,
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

fn build_schedule(operation: ScheduleMode, max_rounds: u32) -> UnifiedSchedule {
    let source_loop = Loop {
        body: Then(
            Pure(BindScopesAndCollectSourcesStep),
            Branch(
                Pure(BreakSourcesLoopStep),
                Then(
                    WithContext(Traverse(LookupSource)),
                    Pure(ImportSourcesContinueStep),
                ),
            ),
        ),
        max_iterations: MAX_SOURCE_RESOLUTION_ROUNDS,
    };
    let function_loop = Loop {
        body: Then(
            Pure(PropagateAndCollectFunctionsStep),
            Branch(
                Pure(BreakFunctionsLoopStep),
                Then(
                    WithContext(Traverse(LookupFunction)),
                    Pure(ImportFunctionsContinueStep),
                ),
            ),
        ),
        max_iterations: MAX_FUNCTION_BIND_ROUNDS,
    };
    Then(
        Then(
            source_loop,
            Then(
                Then(
                    Pure(AcceptSourcesAndCollectDiscoveriesStep),
                    Then(
                        WithContext(Traverse(LookupFunctionDiscovery)),
                        Pure(ImportDiscoveriesAndResolveColumnsStep),
                    ),
                ),
                Then(function_loop, Pure(FinalizeAnalysisStep)),
            ),
        ),
        Then(
            Pure(SelectOperationArmStep { operation }),
            Branch(
                Pure(FinishAnalyzeStep),
                Then(
                    Then(
                        Pure(PrepareLogicalStep),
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

fn finish_schedule_step(
    operation: ScheduleMode,
    max_rounds: u32,
    mut runtime: PlanningRuntime,
    result: Result<Progress<PlanningOutput, UnifiedSuspension>, PlanError>,
) -> PlanningStep {
    match result {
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
        Err(error) => PlanningStep::Failed(error),
    }
}
