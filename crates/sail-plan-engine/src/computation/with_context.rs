// SPDX-License-Identifier: Apache-2.0

use crate::computation::{Computation, Progress, Runtime};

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
