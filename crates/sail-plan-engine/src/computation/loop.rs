// SPDX-License-Identifier: Apache-2.0

use crate::computation::{Computation, Progress, Runtime};

/// Control decision returned by one iteration of `Loop`.
pub enum LoopControl<S, O> {
    Continue(S),
    Break(O),
}

/// Termination result of a bounded `Loop`.
pub enum LoopOutcome<S, O> {
    Completed(O),
    LimitReached(S),
}

/// Saved suspension state of a bounded `Loop`.
pub struct LoopSuspension<SA> {
    pub remaining: u32,
    pub inner: SA,
}

/// Bounded iterative loop feeding `LoopControl::Continue(s)` back into the body up to `max_iterations`.
pub struct Loop<A> {
    pub body: A,
    pub max_iterations: u32,
}

type LoopStepResult<S, O, SA, Err> = Result<Progress<LoopOutcome<S, O>, LoopSuspension<SA>>, Err>;

fn run_loop_iterations<S, O, R, Resp, Err, A>(
    body: &A,
    initial_state: S,
    initial_remaining: u32,
    runtime: &mut R,
) -> LoopStepResult<S, O, A::Suspension, Err>
where
    R: Runtime<Resp, Err>,
    A: Computation<S, R, Resp, Err, Output = LoopControl<S, O>>,
{
    let mut remaining = initial_remaining;
    let mut state = initial_state;
    loop {
        let Some(next_remaining) = remaining.checked_sub(1) else {
            return Ok(Progress::Complete(LoopOutcome::LimitReached(state)));
        };
        remaining = next_remaining;
        match body.start(state, runtime)? {
            Progress::Suspended(inner) => {
                return Ok(Progress::Suspended(LoopSuspension { remaining, inner }));
            }
            Progress::Complete(LoopControl::Break(output)) => {
                return Ok(Progress::Complete(LoopOutcome::Completed(output)));
            }
            Progress::Complete(LoopControl::Continue(next_state)) => {
                state = next_state;
            }
        }
    }
}

impl<S, O, R, Resp, Err, A> Computation<S, R, Resp, Err> for Loop<A>
where
    R: Runtime<Resp, Err>,
    A: Computation<S, R, Resp, Err, Output = LoopControl<S, O>>,
{
    type Output = LoopOutcome<S, O>;
    type Suspension = LoopSuspension<A::Suspension>;

    fn start(
        &self,
        input: S,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        run_loop_iterations(&self.body, input, self.max_iterations, runtime)
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let remaining = suspension.remaining;
        match self.body.resume(suspension.inner, responses, runtime)? {
            Progress::Suspended(inner) => {
                Ok(Progress::Suspended(LoopSuspension { remaining, inner }))
            }
            Progress::Complete(LoopControl::Break(output)) => {
                Ok(Progress::Complete(LoopOutcome::Completed(output)))
            }
            Progress::Complete(LoopControl::Continue(next_state)) => {
                run_loop_iterations(&self.body, next_state, remaining, runtime)
            }
        }
    }
}
