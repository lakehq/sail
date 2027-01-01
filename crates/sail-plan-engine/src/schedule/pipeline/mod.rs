// SPDX-License-Identifier: Apache-2.0

mod ancestry;
mod requests;
mod state;
mod transitions;

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{Origin, PlanGraph};

use crate::runtime::{PlanningRuntime, Response, ScopeId};
use crate::schedule::markers::{AnalyzedPlan, Plan};
use crate::schedule::pipeline::state::{EngineStage, StepOutcome};
pub use crate::schedule::pipeline::state::{
    PlanningOutput, PlanningProgress, PlanningState, PlanningStep, ScheduleMode,
};
use crate::schedule::pipeline::transitions::{apply_resume_batch, step_once};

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
pub fn resume(state: PlanningState, responses: Vec<Response>) -> PlanningProgress {
    match resume_step(state, responses) {
        Ok(StepOutcome::Continue(next)) => drive_state(next),
        Ok(StepOutcome::Advanced { state: next, rule }) => {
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
        Ok(StepOutcome::Suspended(next)) => suspend_state(next),
        Ok(StepOutcome::Complete(output)) => complete_state(output),
        Err(error) => PlanningProgress::Failed(error),
    }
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

fn resume_step(mut state: PlanningState, responses: Vec<Response>) -> PlanResult<StepOutcome> {
    let batch = state.runtime.validate_responses(responses)?;
    apply_resume_batch(state, &batch)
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
