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
            Progress::Suspended(sa) => Ok(Progress::Suspended(Either::Left(sa))),
            Progress::Complete(mid) => match self.1.start(mid, runtime)? {
                Progress::Suspended(sb) => Ok(Progress::Suspended(Either::Right(sb))),
                Progress::Complete(out) => Ok(Progress::Complete(out)),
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
            Either::Left(sa) => match self.0.resume(sa, responses, runtime)? {
                Progress::Suspended(next_sa) => Ok(Progress::Suspended(Either::Left(next_sa))),
                Progress::Complete(mid) => match self.1.start(mid, runtime)? {
                    Progress::Suspended(sb) => Ok(Progress::Suspended(Either::Right(sb))),
                    Progress::Complete(out) => Ok(Progress::Complete(out)),
                },
            },
            Either::Right(sb) => match self.1.resume(sb, responses, runtime)? {
                Progress::Suspended(next_sb) => Ok(Progress::Suspended(Either::Right(next_sb))),
                Progress::Complete(out) => Ok(Progress::Complete(out)),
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
            Either::Left(i) => match self.0.start(i, runtime)? {
                Progress::Complete(o) => Ok(Progress::Complete(o)),
                Progress::Suspended(sa) => Ok(Progress::Suspended(Either::Left(sa))),
            },
            Either::Right(j) => match self.1.start(j, runtime)? {
                Progress::Complete(o) => Ok(Progress::Complete(o)),
                Progress::Suspended(sb) => Ok(Progress::Suspended(Either::Right(sb))),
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
            Either::Left(sa) => match self.0.resume(sa, responses, runtime)? {
                Progress::Complete(o) => Ok(Progress::Complete(o)),
                Progress::Suspended(next_sa) => Ok(Progress::Suspended(Either::Left(next_sa))),
            },
            Either::Right(sb) => match self.1.resume(sb, responses, runtime)? {
                Progress::Complete(o) => Ok(Progress::Complete(o)),
                Progress::Suspended(next_sb) => Ok(Progress::Suspended(Either::Right(next_sb))),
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
        let (ctx, inner) = input;
        match self.0.start(inner, runtime)? {
            Progress::Complete(out) => Ok(Progress::Complete((ctx, out))),
            Progress::Suspended(sa) => Ok(Progress::Suspended((ctx, sa))),
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let (ctx, sa) = suspension;
        match self.0.resume(sa, responses, runtime)? {
            Progress::Complete(out) => Ok(Progress::Complete((ctx, out))),
            Progress::Suspended(next_sa) => Ok(Progress::Suspended((ctx, next_sa))),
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

/// Advances independent children in input order, saving completed outputs and resuming only suspended ones.
pub struct Traverse<A>(pub A);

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
        let mut rev = reverse_vec(inputs);
        let mut states: Vec<Progress<A::Output, A::Suspension>> = Vec::with_capacity(rev.len());
        let mut any_suspended = false;
        let mut err: Option<Err> = None;
        while let Some(item) = rev.pop() {
            if err.is_none() {
                match self.0.start(item, runtime) {
                    Ok(step) => {
                        if matches!(step, Progress::Suspended(_)) {
                            any_suspended = true;
                        }
                        states.push(step);
                    }
                    Err(e) => {
                        err = Some(e);
                    }
                }
            }
        }
        if let Some(e) = err {
            return Err(e);
        }
        finalize_traverse(states, any_suspended)
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let mut rev = reverse_vec(suspension);
        let mut states: Vec<Progress<A::Output, A::Suspension>> = Vec::with_capacity(rev.len());
        let mut any_suspended = false;
        let mut err: Option<Err> = None;
        while let Some(state) = rev.pop() {
            if err.is_none() {
                match state {
                    Progress::Complete(out) => states.push(Progress::Complete(out)),
                    Progress::Suspended(sa) => match self.0.resume(sa, responses, runtime) {
                        Ok(step) => {
                            if matches!(step, Progress::Suspended(_)) {
                                any_suspended = true;
                            }
                            states.push(step);
                        }
                        Err(e) => {
                            err = Some(e);
                        }
                    },
                }
            }
        }
        if let Some(e) = err {
            return Err(e);
        }
        finalize_traverse(states, any_suspended)
    }
}

fn wrap_outputs_as_complete<O, S>(outputs: Vec<O>) -> Vec<Progress<O, S>> {
    let mut rev = reverse_vec(outputs);
    let mut rest: Vec<Progress<O, S>> = Vec::with_capacity(rev.len());
    while let Some(o) = rev.pop() {
        rest.push(Progress::Complete(o));
    }
    rest
}

type TraverseProgress<O, S> = Progress<Vec<O>, Vec<Progress<O, S>>>;

fn finalize_traverse<O, S, E>(
    states: Vec<Progress<O, S>>,
    any_suspended: bool,
) -> Result<TraverseProgress<O, S>, E> {
    if any_suspended {
        return Ok(Progress::Suspended(states));
    }
    let mut rev = reverse_vec(states);
    let mut outputs: Vec<O> = Vec::with_capacity(rev.len());
    let mut suspended: Option<Vec<Progress<O, S>>> = None;
    while let Some(state) = rev.pop() {
        match &mut suspended {
            Some(rest) => rest.push(state),
            None => match state {
                Progress::Complete(o) => outputs.push(o),
                Progress::Suspended(s) => {
                    #[expect(clippy::mem_replace_with_default)]
                    let prev = core::mem::replace(&mut outputs, Vec::new());
                    let mut rest = wrap_outputs_as_complete(prev);
                    rest.push(Progress::Suspended(s));
                    suspended = Some(rest);
                }
            },
        }
    }
    match suspended {
        Some(rest) => Ok(Progress::Suspended(rest)),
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
    let mut current: Option<S> = Some(initial_state);
    let mut finished: Option<LoopStepResult<S, O, A::Suspension, Err>> = None;
    while let Some(state) = current.take() {
        match remaining.checked_sub(1) {
            None => {
                finished = Some(Ok(Progress::Complete(LoopOutcome::LimitReached(state))));
            }
            Some(next_remaining) => {
                remaining = next_remaining;
                match body.start(state, runtime) {
                    Err(e) => {
                        finished = Some(Err(e));
                    }
                    Ok(Progress::Suspended(inner)) => {
                        finished =
                            Some(Ok(Progress::Suspended(LoopSuspension { remaining, inner })));
                    }
                    Ok(Progress::Complete(LoopControl::Break(out))) => {
                        finished = Some(Ok(Progress::Complete(LoopOutcome::Completed(out))));
                    }
                    Ok(Progress::Complete(LoopControl::Continue(next_state))) => {
                        current = Some(next_state);
                    }
                }
            }
        }
    }
    match finished {
        Some(res) => res,
        None => {
            // Unreachable because `current` starts as `Some` and only becomes `None` when `finished` is set.
            unreachable!()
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
            Progress::Complete(LoopControl::Break(out)) => {
                Ok(Progress::Complete(LoopOutcome::Completed(out)))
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
        let (i, j) = input;
        let pa = self.0.start(i, runtime)?;
        let pb = self.1.start(j, runtime)?;
        match (pa, pb) {
            (Progress::Complete(oa), Progress::Complete(ob)) => Ok(Progress::Complete((oa, ob))),
            (left, right) => Ok(Progress::Suspended((left, right))),
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &Resp,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, Err> {
        let (sa, sb) = suspension;
        let pa = match sa {
            Progress::Complete(oa) => Progress::Complete(oa),
            Progress::Suspended(inner) => self.0.resume(inner, responses, runtime)?,
        };
        let pb = match sb {
            Progress::Complete(ob) => Progress::Complete(ob),
            Progress::Suspended(inner) => self.1.resume(inner, responses, runtime)?,
        };
        match (pa, pb) {
            (Progress::Complete(oa), Progress::Complete(ob)) => Ok(Progress::Complete((oa, ob))),
            (left, right) => Ok(Progress::Suspended((left, right))),
        }
    }
}
