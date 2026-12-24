// SPDX-License-Identifier: Apache-2.0

use crate::computation::{Computation, Either, Progress, Runtime};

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
