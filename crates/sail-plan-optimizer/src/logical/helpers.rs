// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::remap::{
    GraphIdMaps, clear_aggregate_slot_mapping, is_analyzed_expression_kind,
    is_analyzed_logical_relation_kind, is_leaf_relation_kind, remap_expression_kind,
    remap_relation_kind,
};
use sail_plan_core::graph::{
    Expression, ExpressionId, ExpressionKind, Origin, PlanGraph, Relation, RelationId,
};

/// Rebuilds a relation with all of its child `RelationId` inputs remapped through `mapped`.
pub(crate) fn remap_relation_children(
    graph: &mut PlanGraph,
    id: RelationId,
    relation: Relation,
    mapped: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let origin = relation.origin;
    if is_leaf_relation_kind(&relation.kind) {
        return Ok(id);
    }
    if !is_analyzed_logical_relation_kind(&relation.kind) {
        return Err(PlanError::ConstraintViolation { origin });
    }
    let mut kind =
        remap_relation_kind(&relation.kind, GraphIdMaps::relations_only(mapped), origin)?;
    clear_aggregate_slot_mapping(&mut kind);
    graph.add_relation_detached(Relation {
        kind,
        schema: relation.schema,
        origin,
    })
}

/// Rebuilds an analyzed `ExpressionKind` with all child `ExpressionId` values remapped through
/// `mapped`.
pub(crate) fn rebuild_analyzed_expression_kind(
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionKind> {
    if !is_analyzed_expression_kind(&kind) {
        return Err(PlanError::ConstraintViolation { origin });
    }
    remap_expression_kind(&kind, GraphIdMaps::expressions_only(mapped), origin)
}

pub(crate) fn rebuild_analyzed_expression(
    graph: &mut PlanGraph,
    expression: Expression,
    mapped: &[Option<ExpressionId>],
) -> PlanResult<ExpressionId> {
    let origin = expression.origin;
    let kind = rebuild_analyzed_expression_kind(expression.kind, mapped, origin)?;
    graph.add_expression(Expression {
        kind,
        field: expression.field,
        properties: expression.properties,
        origin,
    })
}
