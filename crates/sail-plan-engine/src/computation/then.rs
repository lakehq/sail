// SPDX-License-Identifier: Apache-2.0

use crate::computation::{Computation, Either, Progress, Runtime};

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
