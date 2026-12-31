// SPDX-License-Identifier: Apache-2.0

mod align;
mod plan;
mod validate;

pub(crate) use align::{
    MergeExplicitAlignmentContext, validate_and_align_explicit_merge_assignment_types,
};
pub(crate) use plan::{
    MergeEvolutionTargetContext, finalize_evolved_merge_target_schema, plan_merge_evolution_steps,
};
pub(crate) use validate::{
    MergeAssignmentKind, MergeEvolutionAssignment, resolve_merge_star_fields,
};
