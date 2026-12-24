// SPDX-License-Identifier: Apache-2.0

use core::marker::PhantomData;

use sail_plan_core::boundary::check_input_boundary;
use sail_plan_core::constraint::{
    ColumnSlotsBound, ColumnsResolved, Decorrelated, Desugared, DomainsConsistent, EffectsPlanned,
    ExchangesValid, FunctionsResolved, InputSyntaxValid, PhysicalRequirementsMet,
    PhysicalStrategiesSelected, SourcesPrepared, WellTyped,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::rule::{After, Applicable, Initial, Intersection, Rule, Satisfies};

use crate::computation::{Computation, Never, Progress};
use crate::runtime::{PlanningRuntime, ResponseBatch};

/// Opaque analyzed plan produced only after the analysis schedule discharges its contracts.
#[derive(Debug, Clone)]
pub struct AnalyzedPlan {
    graph: PlanGraph,
}

impl AnalyzedPlan {
    pub(crate) fn from_plan<M>(plan: Plan<M>) -> Self
    where
        M: Satisfies<Desugared>
            + Satisfies<ColumnsResolved>
            + Satisfies<FunctionsResolved>
            + Satisfies<WellTyped>,
    {
        Self {
            graph: plan.into_graph(),
        }
    }

    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn into_graph(self) -> PlanGraph {
        self.graph
    }
}

/// Opaque dispatch plan erased only after the schedule discharges all twelve dispatch constraints.
#[derive(Debug, Clone)]
pub struct DispatchPlan {
    graph: PlanGraph,
}

impl DispatchPlan {
    pub(crate) fn from_plan<M>(plan: Plan<M>) -> Self
    where
        M: Satisfies<Desugared>
            + Satisfies<ColumnsResolved>
            + Satisfies<FunctionsResolved>
            + Satisfies<WellTyped>
            + Satisfies<Decorrelated>
            + Satisfies<SourcesPrepared>
            + Satisfies<EffectsPlanned>
            + Satisfies<DomainsConsistent>
            + Satisfies<PhysicalStrategiesSelected>
            + Satisfies<PhysicalRequirementsMet>
            + Satisfies<ExchangesValid>
            + Satisfies<ColumnSlotsBound>,
    {
        Self {
            graph: plan.into_graph(),
        }
    }

    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn into_graph(self) -> PlanGraph {
        self.graph
    }
}

/// Typed plan pairing a `PlanGraph` with a compile-time marker `M`.
/// Only the schedule module can construct, transform, or erase a typed plan.
pub(crate) struct Plan<M = Initial> {
    graph: PlanGraph,
    marker: PhantomData<M>,
}

impl Plan<Initial> {
    pub(crate) fn from_validated_input(graph: PlanGraph) -> PlanResult<Plan<InputValidatedMarker>> {
        check_input_boundary(&graph)?;
        let graph = graph.compact()?;
        Ok(Plan {
            graph,
            marker: PhantomData,
        })
    }
}

impl<M> Plan<M> {
    pub(crate) fn apply<R: Applicable<M>>(self, rule: &R) -> PlanResult<Plan<After<R, M>>> {
        let graph = <R as Rule>::apply(rule, self.graph)?;
        Ok(Plan {
            graph,
            marker: PhantomData,
        })
    }

    pub(crate) fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub(crate) fn into_graph(self) -> PlanGraph {
        self.graph
    }

    pub(crate) fn summarize<S>(self) -> Plan<S> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }

    pub(crate) fn into_intersection_left<N>(self) -> Plan<Intersection<M, N>> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }

    pub(crate) fn into_intersection_right<L>(self) -> Plan<Intersection<L, M>> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }
}

/// Checkpoint summary marker after input boundary validation.
pub(crate) struct InputValidatedMarker;

impl Satisfies<InputSyntaxValid> for InputValidatedMarker {}

/// Checkpoint summary marker after desugaring and column resolution.
pub(crate) struct ColumnsResolvedMarker;

impl Satisfies<Desugared> for ColumnsResolvedMarker {}
impl Satisfies<ColumnsResolved> for ColumnsResolvedMarker {}

/// Checkpoint summary marker after analysis completes.
pub(crate) struct AnalyzedMarker;

impl Satisfies<Desugared> for AnalyzedMarker {}
impl Satisfies<ColumnsResolved> for AnalyzedMarker {}
impl Satisfies<FunctionsResolved> for AnalyzedMarker {}
impl Satisfies<WellTyped> for AnalyzedMarker {}

/// Checkpoint summary marker preserved across logical optimization iterations.
pub(crate) struct LogicalInvariant;

impl Satisfies<Desugared> for LogicalInvariant {}
impl Satisfies<ColumnsResolved> for LogicalInvariant {}
impl Satisfies<FunctionsResolved> for LogicalInvariant {}
impl Satisfies<WellTyped> for LogicalInvariant {}
impl Satisfies<Decorrelated> for LogicalInvariant {}

pub(crate) fn summarize_input_validated<M>(plan: Plan<M>) -> Plan<InputValidatedMarker>
where
    M: Satisfies<InputSyntaxValid>,
{
    plan.summarize()
}

pub(crate) fn summarize_columns_resolved<M>(plan: Plan<M>) -> Plan<ColumnsResolvedMarker>
where
    M: Satisfies<Desugared> + Satisfies<ColumnsResolved>,
{
    plan.summarize()
}

pub(crate) fn summarize_analyzed<M>(plan: Plan<M>) -> Plan<AnalyzedMarker>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>,
{
    plan.summarize()
}

pub(crate) fn summarize_logical_invariant<M>(plan: Plan<M>) -> Plan<LogicalInvariant>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<Decorrelated>,
{
    plan.summarize()
}

/// Lifts a `Rule` into a synchronous computation charging the rewrite budget.
pub(crate) struct Apply<R>(pub(crate) R);

impl<M, R> Computation<Plan<M>, PlanningRuntime, ResponseBatch, PlanError> for Apply<R>
where
    R: Applicable<M>,
{
    type Output = Plan<After<R, M>>;
    type Suspension = Never;

    fn start(
        &self,
        input: Plan<M>,
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        runtime.charge_rewrite()?;
        let next = input.apply(&self.0)?;
        Ok(Progress::Complete(next))
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        _responses: &ResponseBatch,
        _runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        match suspension {}
    }
}

/// Runs `inner` when `enabled` is true, otherwise passes `Plan<M>` through, joining into `Intersection<M, N>`.
pub(crate) struct Optional<A> {
    pub(crate) enabled: bool,
    pub(crate) inner: A,
}

impl<M, N, A> Computation<Plan<M>, PlanningRuntime, ResponseBatch, PlanError> for Optional<A>
where
    A: Computation<Plan<M>, PlanningRuntime, ResponseBatch, PlanError, Output = Plan<N>>,
{
    type Output = Plan<Intersection<M, N>>;
    type Suspension = A::Suspension;

    fn start(
        &self,
        input: Plan<M>,
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        if !self.enabled {
            return Ok(Progress::Complete(input.into_intersection_left()));
        }
        match self.inner.start(input, runtime)? {
            Progress::Complete(output) => Ok(Progress::Complete(output.into_intersection_right())),
            Progress::Suspended(suspension) => Ok(Progress::Suspended(suspension)),
        }
    }

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &ResponseBatch,
        runtime: &mut PlanningRuntime,
    ) -> Result<Progress<Self::Output, Self::Suspension>, PlanError> {
        match self.inner.resume(suspension, responses, runtime)? {
            Progress::Complete(output) => Ok(Progress::Complete(output.into_intersection_right())),
            Progress::Suspended(suspension) => Ok(Progress::Suspended(suspension)),
        }
    }
}
