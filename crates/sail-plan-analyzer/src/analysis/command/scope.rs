// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CommandId, ExpressionScope, Origin, PlanGraph, RelationId, RelationSchema, ScopeInput,
};
use sail_plan_core::rewrite::require_mapped_relation;

/// Builds a combined `RelationSchema` by concatenating `left` attributes followed by `right`
/// attributes in order.
pub fn combine_relation_schemas(left: &RelationSchema, right: &RelationSchema) -> RelationSchema {
    let mut attributes = Vec::with_capacity(left.attributes.len() + right.attributes.len());
    let mut i = 0usize;
    while i < left.attributes.len() {
        attributes.push(left.attributes[i].clone());
        i += 1;
    }
    let mut j = 0usize;
    while j < right.attributes.len() {
        attributes.push(right.attributes[j].clone());
        j += 1;
    }
    RelationSchema::new(attributes)
}

/// Resolves one `ScopeInput` into its visible `RelationSchema`.
/// For `ScopeInput::Schema`, falls back to the command primary input relation when no schema
/// binding was populated (for example creating a new path target).
fn resolve_single_scope_input(
    graph: &PlanGraph,
    command_id: CommandId,
    mapped: Option<&[Option<RelationId>]>,
    input: ScopeInput,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    match input {
        ScopeInput::Relation(relation_id) => {
            let effective = match mapped {
                Some(map) => require_mapped_relation(map, relation_id, origin)?,
                None => relation_id,
            };
            Ok(graph.require_relation_schema(effective, origin)?.clone())
        }
        ScopeInput::Schema { index, .. } => {
            if let Some(binding) = graph.command_schema_binding(command_id, index) {
                return Ok(binding.schema.clone());
            }
            if let Some(primary) = command_primary_input(graph, command_id) {
                let effective = match mapped {
                    Some(map) => require_mapped_relation(map, primary, origin)?,
                    None => primary,
                };
                if let Some(schema) = graph.relation_schema(effective) {
                    return Ok(schema.clone());
                }
            }
            Ok(RelationSchema::new(Vec::new()))
        }
    }
}

/// Materializes the visible `RelationSchema` for any derived `ExpressionScope` owned by
/// `command_id`, supporting zero, one, or multiple relational and schema-only inputs.
pub fn resolve_expression_scope_schema(
    graph: &PlanGraph,
    command_id: CommandId,
    mapped: Option<&[Option<RelationId>]>,
    scope: &ExpressionScope,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    if scope.inputs.is_empty() {
        return Ok(RelationSchema::new(Vec::new()));
    }
    let mut combined =
        resolve_single_scope_input(graph, command_id, mapped, scope.inputs[0], origin)?;
    let mut i = 1usize;
    while i < scope.inputs.len() {
        let next = resolve_single_scope_input(graph, command_id, mapped, scope.inputs[i], origin)?;
        combined = combine_relation_schemas(&combined, &next);
        i += 1;
    }
    Ok(combined)
}

/// Returns the first structural input relation of `command_id`, if any.
pub fn command_primary_input(graph: &PlanGraph, command_id: CommandId) -> Option<RelationId> {
    let command = graph.command(command_id)?;
    let mut inputs = Vec::new();
    command.push_input_relations(&mut inputs);
    if inputs.is_empty() {
        None
    } else {
        Some(inputs[0])
    }
}
