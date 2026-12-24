// SPDX-License-Identifier: Apache-2.0

mod branch;
mod r#loop;
mod pure;
mod then;
mod traverse;
mod with_context;

pub use crate::computation::branch::Branch;
pub use crate::computation::r#loop::{Loop, LoopControl, LoopOutcome};
pub use crate::computation::pure::{Pure, PureStep};
pub use crate::computation::then::Then;
pub use crate::computation::traverse::Traverse;
pub use crate::computation::with_context::WithContext;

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
