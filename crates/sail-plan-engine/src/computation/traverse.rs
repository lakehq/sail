// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::computation::{Computation, Progress, Runtime};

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
