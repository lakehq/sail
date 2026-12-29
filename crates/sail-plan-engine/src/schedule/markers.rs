// SPDX-License-Identifier: Apache-2.0

use core::marker::PhantomData;

use sail_plan_core::boundary::{check_dispatch_constraints, check_input_boundary};
use sail_plan_core::constraint::{
    ColumnSlotsBound, ColumnsResolved, Decorrelated, Desugared, DomainsConsistent, EffectsPlanned,
    ExchangesValid, FunctionsResolved, InputSyntaxValid, PhysicalRequirementsMet,
    PhysicalStrategiesSelected, SourcesPrepared, WellTyped,
};
use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::rule::{After, Applicable, Initial, Rule, Satisfies, TrackedRule};

/// Opaque analyzed plan produced only after the analysis schedule discharges its contracts.
#[cfg_attr(not(lean), derive(Debug, Clone))]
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

    pub(crate) fn into_plan(self) -> Plan<AnalyzedMarker> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }
}

/// Opaque physical plan erased only after the schedule discharges all twelve dispatch constraints
/// or after validating an untrusted imported graph at the trust boundary.
#[cfg_attr(not(lean), derive(Debug, Clone))]
pub struct PhysicalPlan {
    graph: PlanGraph,
}

impl PhysicalPlan {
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

    /// Validates an externally supplied `PlanGraph` at the untrusted import boundary before
    /// constructing an opaque `PhysicalPlan`.
    pub fn try_from_imported_graph(graph: PlanGraph) -> PlanResult<Self> {
        if !graph.is_valid_storage() {
            return Err(sail_plan_core::error::PlanError::InvalidStorage {
                origin: sail_plan_core::graph::Origin::none(),
            });
        }
        check_dispatch_constraints(&graph)?;
        Ok(Self { graph })
    }

    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn into_graph(self) -> PlanGraph {
        self.graph
    }

    /// Returns the authoritative root execution placement planned for this physical plan.
    pub fn root_placement(&self) -> sail_plan_core::graph::TaskPlacement {
        self.graph.root_placement()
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

    pub(crate) fn apply_tracked<R: Applicable<M> + TrackedRule>(
        self,
        rule: &R,
    ) -> PlanResult<(Plan<After<R, M>>, bool)> {
        let (graph, changed) = <R as TrackedRule>::apply_tracked(rule, self.graph)?;
        Ok((
            Plan {
                graph,
                marker: PhantomData,
            },
            changed,
        ))
    }

    pub(crate) fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub(crate) fn into_graph(self) -> PlanGraph {
        self.graph
    }

    /// Re-wraps an analyzed plan after applying a metadata-only `ImportCommandAnalysis` that
    /// introduces no new unresolved expressions, relations, schema overrides, or deferred modes.
    pub(crate) fn apply_final_command_analysis(
        self,
        rule: &sail_plan_analyzer::analysis::ImportCommandAnalysis,
    ) -> PlanResult<Self> {
        if !all_final_command_analyses_metadata_only(&self.graph, rule.entries.as_slice()) {
            return Err(sail_plan_core::error::PlanError::InvalidResponse {
                origin: sail_plan_core::graph::Origin::none(),
            });
        }
        let graph =
            <sail_plan_analyzer::analysis::ImportCommandAnalysis as Rule>::apply(rule, self.graph)?;
        Ok(Plan {
            graph,
            marker: PhantomData,
        })
    }

    /// Applies a re-entering `ImportCommandAnalysis` without discarding the already-validated
    /// graph boundary or re-compacting the whole graph.
    pub(crate) fn apply_command_analysis_for_reanalysis(
        self,
        rule: &sail_plan_analyzer::analysis::ImportCommandAnalysis,
    ) -> PlanResult<Plan<InputValidatedMarker>> {
        let graph =
            <sail_plan_analyzer::analysis::ImportCommandAnalysis as Rule>::apply(rule, self.graph)?;
        Ok(Plan {
            graph,
            marker: PhantomData,
        })
    }

    /// Applies host-reported driver-handle requirements from `PrepareCommand` responses to the
    /// prepared commands before `PlanEffects` selects execution placement.
    pub(crate) fn apply_command_preparations(
        mut self,
        updates: &[(
            sail_plan_core::graph::CommandId,
            crate::runtime::CommandPrepareResponse,
        )],
    ) -> PlanResult<Self> {
        let mut i = 0usize;
        while i < updates.len() {
            let (command_id, response) = updates[i];
            let Some(command) = self.graph.command_mut(command_id) else {
                return Err(sail_plan_core::error::PlanError::InvalidIndex {
                    origin: sail_plan_core::graph::Origin::none(),
                });
            };
            if let Some(requires_driver_handle) = response.requires_driver_handle {
                command.requires_driver_handle = requires_driver_handle;
            }
            i += 1;
        }
        Ok(self)
    }

    pub(crate) fn summarize<S>(self) -> Plan<S> {
        Plan {
            graph: self.graph,
            marker: PhantomData,
        }
    }
}

fn is_final_command_analysis_metadata_only(
    graph: &PlanGraph,
    entry: &sail_plan_analyzer::analysis::CommandAnalysisEntry,
) -> bool {
    let Some(command) = graph.command(entry.command) else {
        return false;
    };
    if command.defer_command_expressions {
        return false;
    }
    let analysis = &entry.analysis;
    if analysis.needs_reanalysis {
        return false;
    }
    if !analysis.dynamic_expressions.is_empty() {
        return false;
    }
    if !analysis.extra_executable_inputs.is_empty() {
        return false;
    }
    if analysis.insert_mode_override.is_some() {
        return false;
    }
    if analysis.target_relation_schema_override.is_some() {
        return false;
    }
    if analysis.schema_bindings.is_some() {
        return false;
    }
    if analysis.defer_command_expressions.is_some() {
        return false;
    }
    true
}

fn all_final_command_analyses_metadata_only(
    graph: &PlanGraph,
    entries: &[sail_plan_analyzer::analysis::CommandAnalysisEntry],
) -> bool {
    let mut i = 0usize;
    let mut ok = true;
    while i < entries.len() {
        if !is_final_command_analysis_metadata_only(graph, &entries[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

pub(crate) struct InputValidatedMarker;
impl Satisfies<InputSyntaxValid> for InputValidatedMarker {}

pub(crate) struct DesugaredMarker;
impl Satisfies<Desugared> for DesugaredMarker {}

pub(crate) struct ColumnsResolvedMarker;
impl Satisfies<Desugared> for ColumnsResolvedMarker {}
impl Satisfies<ColumnsResolved> for ColumnsResolvedMarker {}

pub(crate) struct FunctionsResolvedMarker;
impl Satisfies<Desugared> for FunctionsResolvedMarker {}
impl Satisfies<ColumnsResolved> for FunctionsResolvedMarker {}
impl Satisfies<FunctionsResolved> for FunctionsResolvedMarker {}

pub(crate) struct AnalyzedMarker;
impl Satisfies<Desugared> for AnalyzedMarker {}
impl Satisfies<ColumnsResolved> for AnalyzedMarker {}
impl Satisfies<FunctionsResolved> for AnalyzedMarker {}
impl Satisfies<WellTyped> for AnalyzedMarker {}

pub(crate) struct LogicalInvariant;
impl Satisfies<Desugared> for LogicalInvariant {}
impl Satisfies<ColumnsResolved> for LogicalInvariant {}
impl Satisfies<FunctionsResolved> for LogicalInvariant {}
impl Satisfies<WellTyped> for LogicalInvariant {}
impl Satisfies<Decorrelated> for LogicalInvariant {}

pub(crate) struct SourcesPreparedMarker;
impl Satisfies<Desugared> for SourcesPreparedMarker {}
impl Satisfies<ColumnsResolved> for SourcesPreparedMarker {}
impl Satisfies<FunctionsResolved> for SourcesPreparedMarker {}
impl Satisfies<WellTyped> for SourcesPreparedMarker {}
impl Satisfies<Decorrelated> for SourcesPreparedMarker {}
impl Satisfies<SourcesPrepared> for SourcesPreparedMarker {}

pub(crate) struct EffectsPlannedMarker;
impl Satisfies<Desugared> for EffectsPlannedMarker {}
impl Satisfies<ColumnsResolved> for EffectsPlannedMarker {}
impl Satisfies<FunctionsResolved> for EffectsPlannedMarker {}
impl Satisfies<WellTyped> for EffectsPlannedMarker {}
impl Satisfies<Decorrelated> for EffectsPlannedMarker {}
impl Satisfies<SourcesPrepared> for EffectsPlannedMarker {}
impl Satisfies<EffectsPlanned> for EffectsPlannedMarker {}

pub(crate) struct DomainsConsistentMarker;
impl Satisfies<Desugared> for DomainsConsistentMarker {}
impl Satisfies<ColumnsResolved> for DomainsConsistentMarker {}
impl Satisfies<FunctionsResolved> for DomainsConsistentMarker {}
impl Satisfies<WellTyped> for DomainsConsistentMarker {}
impl Satisfies<Decorrelated> for DomainsConsistentMarker {}
impl Satisfies<SourcesPrepared> for DomainsConsistentMarker {}
impl Satisfies<EffectsPlanned> for DomainsConsistentMarker {}
impl Satisfies<DomainsConsistent> for DomainsConsistentMarker {}

pub(crate) struct StrategiesSelectedMarker;
impl Satisfies<Desugared> for StrategiesSelectedMarker {}
impl Satisfies<ColumnsResolved> for StrategiesSelectedMarker {}
impl Satisfies<FunctionsResolved> for StrategiesSelectedMarker {}
impl Satisfies<WellTyped> for StrategiesSelectedMarker {}
impl Satisfies<Decorrelated> for StrategiesSelectedMarker {}
impl Satisfies<SourcesPrepared> for StrategiesSelectedMarker {}
impl Satisfies<EffectsPlanned> for StrategiesSelectedMarker {}
impl Satisfies<DomainsConsistent> for StrategiesSelectedMarker {}
impl Satisfies<PhysicalStrategiesSelected> for StrategiesSelectedMarker {}

pub(crate) struct RequirementsMetMarker;
impl Satisfies<Desugared> for RequirementsMetMarker {}
impl Satisfies<ColumnsResolved> for RequirementsMetMarker {}
impl Satisfies<FunctionsResolved> for RequirementsMetMarker {}
impl Satisfies<WellTyped> for RequirementsMetMarker {}
impl Satisfies<Decorrelated> for RequirementsMetMarker {}
impl Satisfies<SourcesPrepared> for RequirementsMetMarker {}
impl Satisfies<EffectsPlanned> for RequirementsMetMarker {}
impl Satisfies<DomainsConsistent> for RequirementsMetMarker {}
impl Satisfies<PhysicalStrategiesSelected> for RequirementsMetMarker {}
impl Satisfies<PhysicalRequirementsMet> for RequirementsMetMarker {}

pub(crate) struct ExchangesValidMarker;
impl Satisfies<Desugared> for ExchangesValidMarker {}
impl Satisfies<ColumnsResolved> for ExchangesValidMarker {}
impl Satisfies<FunctionsResolved> for ExchangesValidMarker {}
impl Satisfies<WellTyped> for ExchangesValidMarker {}
impl Satisfies<Decorrelated> for ExchangesValidMarker {}
impl Satisfies<SourcesPrepared> for ExchangesValidMarker {}
impl Satisfies<EffectsPlanned> for ExchangesValidMarker {}
impl Satisfies<DomainsConsistent> for ExchangesValidMarker {}
impl Satisfies<PhysicalStrategiesSelected> for ExchangesValidMarker {}
impl Satisfies<PhysicalRequirementsMet> for ExchangesValidMarker {}
impl Satisfies<ExchangesValid> for ExchangesValidMarker {}

pub(crate) fn summarize_input_validated<M>(plan: Plan<M>) -> Plan<InputValidatedMarker>
where
    M: Satisfies<InputSyntaxValid>,
{
    plan.summarize()
}

pub(crate) fn summarize_desugared<M>(plan: Plan<M>) -> Plan<DesugaredMarker>
where
    M: Satisfies<Desugared>,
{
    plan.summarize()
}

pub(crate) fn summarize_columns_resolved<M>(plan: Plan<M>) -> Plan<ColumnsResolvedMarker>
where
    M: Satisfies<Desugared> + Satisfies<ColumnsResolved>,
{
    plan.summarize()
}

pub(crate) fn summarize_functions_resolved<M>(plan: Plan<M>) -> Plan<FunctionsResolvedMarker>
where
    M: Satisfies<Desugared> + Satisfies<ColumnsResolved> + Satisfies<FunctionsResolved>,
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

pub(crate) fn summarize_sources_prepared<M>(plan: Plan<M>) -> Plan<SourcesPreparedMarker>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<Decorrelated>
        + Satisfies<SourcesPrepared>,
{
    plan.summarize()
}

pub(crate) fn summarize_effects_planned<M>(plan: Plan<M>) -> Plan<EffectsPlannedMarker>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<Decorrelated>
        + Satisfies<SourcesPrepared>
        + Satisfies<EffectsPlanned>,
{
    plan.summarize()
}

pub(crate) fn summarize_domains_consistent<M>(plan: Plan<M>) -> Plan<DomainsConsistentMarker>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<Decorrelated>
        + Satisfies<SourcesPrepared>
        + Satisfies<EffectsPlanned>
        + Satisfies<DomainsConsistent>,
{
    plan.summarize()
}

pub(crate) fn summarize_strategies_selected<M>(plan: Plan<M>) -> Plan<StrategiesSelectedMarker>
where
    M: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<Decorrelated>
        + Satisfies<SourcesPrepared>
        + Satisfies<EffectsPlanned>
        + Satisfies<DomainsConsistent>
        + Satisfies<PhysicalStrategiesSelected>,
{
    plan.summarize()
}

pub(crate) fn summarize_requirements_met<M>(plan: Plan<M>) -> Plan<RequirementsMetMarker>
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
        + Satisfies<PhysicalRequirementsMet>,
{
    plan.summarize()
}

pub(crate) fn summarize_exchanges_valid<M>(plan: Plan<M>) -> Plan<ExchangesValidMarker>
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
        + Satisfies<ExchangesValid>,
{
    plan.summarize()
}
