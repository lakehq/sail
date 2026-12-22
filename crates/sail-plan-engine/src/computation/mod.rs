// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

/// Uninhabited suspension type for synchronous `Pure` computations.
#[derive(Debug)]
pub enum Never {}

/// Outcome of advancing a computation synchronously.
pub enum Progress<O, S> {
    Complete(O),
    Suspended(S),
}

/// Abstract runtime backing `Computation` execution.
pub trait Runtime<Responses, Error> {}

/// Resumable, synchronous computation over a `Runtime`.
pub trait Computation<I, R, Resp, Err>
where
    R: Runtime<Resp, Err>,
{
    type Output;
    type Suspension;

    fn start(
        &self,
        input: I,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err>;

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err>;
}

/// Sum type selecting between two branch arms or suspension states.
pub enum Either<L, R> {
    Left(L),
    Right(R),
}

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

/// First-order synchronous transformation lifted into `Pure<T>`.
pub trait PureStep<I, R, Err> {
    type Output;

    fn run(&self, input: I, runtime: &mut R) -> Result<Self::Output, Err>;
}

/// Runs a synchronous `PureStep` once without ever suspending.
pub struct Pure<T>(pub T);

impl<I, R, Resp, Err, T> Computation<I, R, Resp, Err> for Pure<T>
where
    R: Runtime<Resp, Err>,
    T: PureStep<I, R, Err>,
{
    type Output = T::Output;
    type Suspension = Never;

    fn start(
        &self,
        input: I,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let output = self.0.run(input, runtime)?;
        Ok(Progress::Complete(output))
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        _responses: &Resp,
        _runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        match suspension {}
    }
}

/// Sequences `A: I -> M` followed by `B: M -> O`.
pub struct Then<A, B>(pub A, pub B);

impl<I, R, Resp, Err, A, B> Computation<I, R, Resp, Err> for Then<A, B>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err>,
    B: Computation<A::Output, R, Resp, Err>,
{
    type Output = B::Output;
    type Suspension = Either<A::Suspension, B::Suspension>;

    fn start(
        &self,
        input: I,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        match self.0.start(input, runtime)? {
            Progress::Suspended(first) => Ok(Progress::Suspended(Either::Left(first))),
            Progress::Complete(middle) => match self.1.start(middle, runtime)? {
                Progress::Suspended(second) => Ok(Progress::Suspended(Either::Right(second))),
                Progress::Complete(output) => Ok(Progress::Complete(output)),
            },
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        match suspension {
            Either::Left(first) => match self.0.resume(first, responses, runtime)? {
                Progress::Suspended(first) => Ok(Progress::Suspended(Either::Left(first))),
                Progress::Complete(middle) => match self.1.start(middle, runtime)? {
                    Progress::Suspended(second) => Ok(Progress::Suspended(Either::Right(second))),
                    Progress::Complete(output) => Ok(Progress::Complete(output)),
                },
            },
            Either::Right(second) => match self.1.resume(second, responses, runtime)? {
                Progress::Suspended(second) => Ok(Progress::Suspended(Either::Right(second))),
                Progress::Complete(output) => Ok(Progress::Complete(output)),
            },
        }
    }
}

/// Runs arm `A` on `Either::Left(I)` or arm `B` on `Either::Right(J)` and resumes only the chosen arm.
pub struct Branch<A, B>(pub A, pub B);

impl<I, J, O, R, Resp, Err, A, B> Computation<Either<I, J>, R, Resp, Err> for Branch<A, B>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err, Output = O>,
    B: Computation<J, R, Resp, Err, Output = O>,
{
    type Output = O;
    type Suspension = Either<A::Suspension, B::Suspension>;

    fn start(
        &self,
        input: Either<I, J>,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        match input {
            Either::Left(left) => match self.0.start(left, runtime)? {
                Progress::Complete(output) => Ok(Progress::Complete(output)),
                Progress::Suspended(suspension) => {
                    Ok(Progress::Suspended(Either::Left(suspension)))
                }
            },
            Either::Right(right) => match self.1.start(right, runtime)? {
                Progress::Complete(output) => Ok(Progress::Complete(output)),
                Progress::Suspended(suspension) => {
                    Ok(Progress::Suspended(Either::Right(suspension)))
                }
            },
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        match suspension {
            Either::Left(suspension) => match self.0.resume(suspension, responses, runtime)? {
                Progress::Complete(output) => Ok(Progress::Complete(output)),
                Progress::Suspended(suspension) => {
                    Ok(Progress::Suspended(Either::Left(suspension)))
                }
            },
            Either::Right(suspension) => match self.1.resume(suspension, responses, runtime)? {
                Progress::Complete(output) => Ok(Progress::Complete(output)),
                Progress::Suspended(suspension) => {
                    Ok(Progress::Suspended(Either::Right(suspension)))
                }
            },
        }
    }
}

/// Carries an owned context value `T` past a child computation `A: I -> M`.
pub struct WithContext<A>(pub A);

impl<T, I, R, Resp, Err, A> Computation<(T, I), R, Resp, Err> for WithContext<A>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err>,
{
    type Output = (T, A::Output);
    type Suspension = (T, A::Suspension);

    fn start(
        &self,
        input: (T, I),
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let (context, inner) = input;
        match self.0.start(inner, runtime)? {
            Progress::Complete(output) => Ok(Progress::Complete((context, output))),
            Progress::Suspended(suspension) => Ok(Progress::Suspended((context, suspension))),
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let (context, inner) = suspension;
        match self.0.resume(inner, responses, runtime)? {
            Progress::Complete(output) => Ok(Progress::Complete((context, output))),
            Progress::Suspended(suspension) => Ok(Progress::Suspended((context, suspension))),
        }
    }
}

/// Advances independent children in input order, saving completed outputs and resuming only suspended ones.
pub struct Traverse<A>(pub A);

struct TraverseStep<Output, Suspension> {
    states: Vec<Progress<Output, Suspension>>,
    any_suspended: bool,
}

fn start_traverse_items<I, R, Resp, Err, A>(
    child: &A,
    inputs: Vec<I>,
    runtime: &mut R,
) -> Result<TraverseStep<A::Output, A::Suspension>, Err>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err>,
{
    let mut states: Vec<Progress<A::Output, A::Suspension>> = Vec::with_capacity(inputs.len());
    let mut any_suspended = false;
    for item in inputs {
        let step = child.start(item, runtime)?;
        if matches!(step, Progress::Suspended(_)) {
            any_suspended = true;
        }
        states.push(step);
    }
    Ok(TraverseStep {
        states,
        any_suspended,
    })
}

fn resume_traverse_items<I, R, Resp, Err, A>(
    child: &A,
    suspension: Vec<Progress<A::Output, A::Suspension>>,
    responses: &Resp,
    runtime: &mut R,
) -> Result<TraverseStep<A::Output, A::Suspension>, Err>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err>,
{
    let mut states: Vec<Progress<A::Output, A::Suspension>> = Vec::with_capacity(suspension.len());
    let mut any_suspended = false;
    for state in suspension {
        match state {
            Progress::Complete(output) => states.push(Progress::Complete(output)),
            Progress::Suspended(inner) => {
                let step = child.resume(inner, responses, runtime)?;
                if matches!(step, Progress::Suspended(_)) {
                    any_suspended = true;
                }
                states.push(step);
            }
        }
    }
    Ok(TraverseStep {
        states,
        any_suspended,
    })
}

impl<I, R, Resp, Err, A> Computation<Vec<I>, R, Resp, Err> for Traverse<A>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err>,
{
    type Output = Vec<A::Output>;
    type Suspension = Vec<Progress<A::Output, A::Suspension>>;

    fn start(
        &self,
        inputs: Vec<I>,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let outcome = start_traverse_items(&self.0, inputs, runtime)?;
        finalize_traverse(outcome.states, outcome.any_suspended)
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let outcome = resume_traverse_items(&self.0, suspension, responses, runtime)?;
        finalize_traverse(outcome.states, outcome.any_suspended)
    }
}

fn wrap_outputs_as_complete<O, S>(outputs: Vec<O>) -> Vec<Progress<O, S>> {
    let mut wrapped: Vec<Progress<O, S>> = Vec::with_capacity(outputs.len());
    for output in outputs {
        wrapped.push(Progress::Complete(output));
    }
    wrapped
}

type TraverseProgress<O, S> = Progress<Vec<O>, Vec<Progress<O, S>>>;

fn finalize_traverse<O, S, E>(
    states: Vec<Progress<O, S>>,
    any_suspended: bool,
) -> Result<TraverseProgress<O, S>, E> {
    if any_suspended {
        return Ok(Progress::Suspended(states));
    }
    let mut outputs: Vec<O> = Vec::with_capacity(states.len());
    let mut suspended: Option<Vec<Progress<O, S>>> = None;
    for state in states {
        match &mut suspended {
            Some(remaining) => remaining.push(state),
            None => match state {
                Progress::Complete(output) => outputs.push(output),
                Progress::Suspended(inner) => {
                    #[expect(clippy::mem_replace_with_default)]
                    let previous = core::mem::replace(&mut outputs, Vec::new());
                    let mut remaining = wrap_outputs_as_complete(previous);
                    remaining.push(Progress::Suspended(inner));
                    suspended = Some(remaining);
                }
            },
        }
    }
    match suspended {
        Some(remaining) => Ok(Progress::Suspended(remaining)),
        None => Ok(Progress::Complete(outputs)),
    }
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

/// Runs two heterogeneous children `(A, B)` and retains progress for whichever finishes first.
#[expect(dead_code)]
pub struct Both<A, B>(pub A, pub B);

impl<I, J, R, Resp, Err, A, B> Computation<(I, J), R, Resp, Err> for Both<A, B>
where
    R: Runtime<Resp, Err>,
    A: Computation<I, R, Resp, Err>,
    B: Computation<J, R, Resp, Err>,
{
    type Output = (A::Output, B::Output);
    type Suspension = (
        Progress<A::Output, A::Suspension>,
        Progress<B::Output, B::Suspension>,
    );

    fn start(
        &self,
        input: (I, J),
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let (left_input, right_input) = input;
        let left_progress = self.0.start(left_input, runtime)?;
        let right_progress = self.1.start(right_input, runtime)?;
        match (left_progress, right_progress) {
            (Progress::Complete(left_output), Progress::Complete(right_output)) => {
                Ok(Progress::Complete((left_output, right_output)))
            }
            (left, right) => Ok(Progress::Suspended((left, right))),
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let (left_suspension, right_suspension) = suspension;
        let left_progress = match left_suspension {
            Progress::Complete(output) => Progress::Complete(output),
            Progress::Suspended(inner) => self.0.resume(inner, responses, runtime)?,
        };
        let right_progress = match right_suspension {
            Progress::Complete(output) => Progress::Complete(output),
            Progress::Suspended(inner) => self.1.resume(inner, responses, runtime)?,
        };
        match (left_progress, right_progress) {
            (Progress::Complete(left_output), Progress::Complete(right_output)) => {
                Ok(Progress::Complete((left_output, right_output)))
            }
            (left, right) => Ok(Progress::Suspended((left, right))),
        }
    }
}
