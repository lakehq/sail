// SPDX-License-Identifier: Apache-2.0

use crate::computation::{Computation, Never, Progress, Runtime};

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
