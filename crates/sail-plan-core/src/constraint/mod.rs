// SPDX-License-Identifier: Apache-2.0

pub mod binding;
pub mod exchanges;
pub mod fragment;
pub mod strategies;
pub mod syntax;
pub mod typing;

use crate::graph::PlanGraph;
use crate::rule::Constraint;

/// Entry constraint validating frontend syntax and rejecting injected runtime state.
pub struct InputSyntaxValid;

impl Constraint for InputSyntaxValid {
    fn holds(graph: &PlanGraph) -> bool {
        syntax::input_syntax_valid(graph)
    }
}

/// All surface syntax, including wildcards and aliases, has been lowered.
pub struct Desugared;

impl Constraint for Desugared {
    fn holds(graph: &PlanGraph) -> bool {
        syntax::desugared(graph)
    }
}

/// Each column refers to a visible input or lexical binding.
pub struct ColumnsResolved;

impl Constraint for ColumnsResolved {
    fn holds(graph: &PlanGraph) -> bool {
        typing::columns_resolved(graph)
    }
}

/// Each remaining call has a definition, canonical arguments, and explicit coercions.
pub struct FunctionsResolved;

impl Constraint for FunctionsResolved {
    fn holds(graph: &PlanGraph) -> bool {
        syntax::functions_resolved(graph)
    }
}

/// Fields, schemas, nullability, collation, and metadata agree.
pub struct WellTyped;

impl Constraint for WellTyped {
    fn holds(graph: &PlanGraph) -> bool {
        typing::well_typed(graph)
    }
}

/// No outer references or unresolved subqueries remain.
pub struct Decorrelated;

impl Constraint for Decorrelated {
    fn holds(graph: &PlanGraph) -> bool {
        syntax::decorrelated(graph)
    }
}

/// Scans have valid sources, snapshot decisions, and read specifications.
pub struct SourcesPrepared;

impl Constraint for SourcesPrepared {
    fn holds(graph: &PlanGraph) -> bool {
        strategies::sources_prepared(graph)
    }
}

/// Commands, writes, checkpoints, and barriers declare their dependencies and execution policies.
pub struct EffectsPlanned;

impl Constraint for EffectsPlanned {
    fn holds(graph: &PlanGraph) -> bool {
        syntax::effects_planned(graph)
    }
}

/// Batch and flow inputs match their consumers with explicit conversions.
pub struct DomainsConsistent;

impl Constraint for DomainsConsistent {
    fn holds(graph: &PlanGraph) -> bool {
        strategies::domains_consistent(graph)
    }
}

/// Every required strategy and state layout is locally legal.
pub struct PhysicalStrategiesSelected;

impl Constraint for PhysicalStrategiesSelected {
    fn holds(graph: &PlanGraph) -> bool {
        strategies::physical_strategies_selected(graph)
    }
}

/// Inputs meet ordering, distribution, and alignment requirements.
pub struct PhysicalRequirementsMet;

impl Constraint for PhysicalRequirementsMet {
    fn holds(graph: &PlanGraph) -> bool {
        strategies::physical_requirements_met(graph)
    }
}

/// Exchange endpoints agree on routing, placement, sharing, blocking, and limits.
pub struct ExchangesValid;

impl Constraint for ExchangesValid {
    fn holds(graph: &PlanGraph) -> bool {
        exchanges::exchanges_valid(graph)
    }
}

/// Every physical reference identifies the correct input index, position, and field.
pub struct ColumnSlotsBound;

impl Constraint for ColumnSlotsBound {
    fn holds(graph: &PlanGraph) -> bool {
        binding::column_slots_bound(graph)
    }
}
