// SPDX-License-Identifier: Apache-2.0

use core::marker::PhantomData;

use crate::error::PlanResult;
use crate::graph::PlanGraph;

/// Pure, terminating constraint predicate over a `PlanGraph`.
pub trait Constraint {
    fn holds(graph: &PlanGraph) -> bool;
}

/// A constraint that held before the rewrite must still hold afterwards.
pub fn preserves<C: Constraint>(before: &PlanGraph, after: &PlanGraph) -> bool {
    !C::holds(before) || C::holds(after)
}

/// Compile-time witness that plan marker `M` guarantees constraint `C`.
pub trait Satisfies<C: Constraint> {}

/// Synchronous graph transformation with declared static contract predicates.
pub trait Rule {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph>;
    fn requires(graph: &PlanGraph) -> bool;
    fn ensures(graph: &PlanGraph) -> bool;
    fn preserves(before: &PlanGraph, after: &PlanGraph) -> bool;
}

/// Rule variant that reports whether applying the transformation modified the graph.
pub trait TrackedRule: Rule {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)>;
}

/// Witness that rule `R` can be applied to a plan carrying marker `M`.
pub trait Applicable<M>: Rule {}

/// Witness that applying rule `R` to a plan carrying marker `M` establishes constraint `C`.
pub trait Provides<M, C: Constraint>: Rule {}

/// Marker for a storage-checked graph with no semantic guarantees yet.
pub struct Initial;

/// Marker produced by applying rule `R` to a plan carrying marker `M`.
pub struct After<R, M>(PhantomData<(R, M)>);

impl<R, M, C: Constraint> Satisfies<C> for After<R, M> where R: Provides<M, C> {}

/// Marker exposing only constraints guaranteed by both `L` and `R`.
pub struct Intersection<L, R>(PhantomData<(L, R)>);

impl<L, R, C: Constraint> Satisfies<C> for Intersection<L, R>
where
    L: Satisfies<C>,
    R: Satisfies<C>,
{
}
