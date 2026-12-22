// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{DataType, Field};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CastExpression, Expression, ExpressionKind, ExpressionProperties, FunctionCall,
    SelectItem, UnaryOperator,
};
use sail_plan_core::graph::id::{DataTypeId, ExpressionId, RelationId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::graph::value::{TypedValue, Value};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, is_pure_total_expression, lookup_mapped_expression,
    lookup_mapped_relation, remap_call_arguments, rewrite_expression, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Simplifies boolean predicates while preserving SQL three-valued logic, nullability, and errors.
#[rule(
    method = simplify,
    requires(WellTyped),
    ensures(WellTyped),
    preserves(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
    ),
)]
pub struct SimplifyPredicates;

struct SimplifyPredicatesRewriter {
    boolean_type: DataTypeId,
}

impl RelationRewriter for SimplifyPredicatesRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                let predicate = simplify_expression(graph, filter.predicate, self.boolean_type)?;
                // Drop a trivial `WHERE true` filter.
                if boolean_literal_value(graph, predicate) == Some(true) {
                    Ok(mapped_input)
                } else {
                    graph.append_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate,
                        }),
                        schema: relation.schema,
                        origin: relation.origin,
                    })
                }
            }
            RelationKind::Project(project) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, project.input, relation.origin)?;
                let items =
                    simplify_project_items(graph, project.items.as_slice(), self.boolean_type)?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => Ok(relation_id),
        }
    }
}

impl SimplifyPredicates {
    fn simplify(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let mut rewriter = SimplifyPredicatesRewriter { boolean_type };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn simplify_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    boolean_type: DataTypeId,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expr,
            alias,
            metadata,
        } => {
            let simplified = simplify_expression(graph, *expr, boolean_type)?;
            // Keep simplified expression only if it preserves the exact output nullability
            // so `WellTyped` on `Project` remains satisfied without altering public schema.
            let original_field = graph.expression_field(*expr).cloned();
            let simplified_field = graph.expression_field(simplified).cloned();
            let expression = match (original_field, simplified_field) {
                (Some(original_field), Some(simplified_field))
                    if original_field.data_type == simplified_field.data_type
                        && original_field.nullable == simplified_field.nullable =>
                {
                    simplified
                }
                _ => *expr,
            };
            Ok(SelectItem::Expression {
                expr: expression,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        SelectItem::Wildcard { qualifier } => Ok(SelectItem::Wildcard {
            qualifier: qualifier.clone(),
        }),
    }
}

fn simplify_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    boolean_type: DataTypeId,
) -> PlanResult<Vec<SelectItem>> {
    let mut simplified_items = Vec::with_capacity(items.len());
    for item in items {
        simplified_items.push(simplify_one_project_item(graph, item, boolean_type)?);
    }
    Ok(simplified_items)
}

fn boolean_literal_value(graph: &PlanGraph, expression_id: ExpressionId) -> Option<bool> {
    let expression = graph.expression(expression_id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    let value = graph.value(value_id)?;
    match value {
        Value::Boolean(boolean) => Some(*boolean),
        _ => None,
    }
}

fn is_null_literal(graph: &PlanGraph, expression_id: ExpressionId) -> bool {
    let Some(expression) = graph.expression(expression_id) else {
        return false;
    };
    match expression.kind {
        ExpressionKind::Literal(typed_value) => typed_value.value.is_none(),
        _ => false,
    }
}

fn inner_not_child(graph: &PlanGraph, expression_id: ExpressionId) -> Option<ExpressionId> {
    let inner = graph.expression(expression_id)?;
    match inner.kind {
        ExpressionKind::Unary {
            op: UnaryOperator::Not,
            expr: grandchild,
        } => Some(grandchild),
        _ => None,
    }
}

fn append_boolean_literal(
    graph: &mut PlanGraph,
    value: bool,
    boolean_type: DataTypeId,
    field: Field,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let value_id = graph.add_value(Value::Boolean(value))?;
    graph.append_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(value_id),
        }),
        field: Deferred::Ready(Field {
            name: field.name,
            data_type: boolean_type,
            nullable: false,
            metadata: field.metadata,
        }),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })
}

struct SimplifyExpressionRewriter {
    boolean_type: DataTypeId,
}

impl ExpressionRewriter for SimplifyExpressionRewriter {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let Deferred::Ready(field) = expression.field else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        match expression.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => Ok(id),
            ExpressionKind::Unary { op, expr: child } => {
                let child = lookup_mapped_expression(mapped, child, origin)?;
                simplify_unary(
                    graph,
                    op,
                    child,
                    self.boolean_type,
                    field,
                    expression.properties,
                    origin,
                )
            }
            ExpressionKind::Binary { op, left, right } => {
                let left = lookup_mapped_expression(mapped, left, origin)?;
                let right = lookup_mapped_expression(mapped, right, origin)?;
                simplify_binary(
                    graph,
                    op,
                    left,
                    right,
                    self.boolean_type,
                    field,
                    expression.properties,
                    origin,
                )
            }
            ExpressionKind::Cast(cast) => {
                let child = lookup_mapped_expression(mapped, cast.expr, origin)?;
                graph.append_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expr: child,
                        target_type: cast.target_type,
                        naming: cast.naming,
                        is_try: cast.is_try,
                    }),
                    field: Deferred::Ready(field),
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::FunctionCall(call) => {
                let arguments = remap_call_arguments(call.arguments.as_slice(), mapped, origin)?;
                graph.append_expression(Expression {
                    kind: ExpressionKind::FunctionCall(FunctionCall {
                        site: call.site,
                        function: call.function,
                        arguments,
                    }),
                    field: Deferred::Ready(field),
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                Err(PlanError::ConstraintViolation { origin })
            }
        }
    }
}

fn is_non_null_pure_total(graph: &PlanGraph, id: ExpressionId) -> bool {
    let nullable = match graph.expression_field(id) {
        Some(field) => field.nullable,
        None => return false,
    };
    !nullable && is_pure_total_expression(graph, id)
}

fn simplify_unary(
    graph: &mut PlanGraph,
    operator: UnaryOperator,
    child: ExpressionId,
    boolean_type: DataTypeId,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match operator {
        UnaryOperator::Not => {
            if let Some(boolean) = boolean_literal_value(graph, child) {
                append_boolean_literal(graph, !boolean, boolean_type, field, origin)
            } else if let Some(grandchild) = inner_not_child(graph, child) {
                Ok(grandchild)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary {
                        op: operator,
                        expr: child,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        UnaryOperator::IsNull => {
            if is_null_literal(graph, child) {
                append_boolean_literal(graph, true, boolean_type, field, origin)
            } else if is_non_null_pure_total(graph, child) {
                append_boolean_literal(graph, false, boolean_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary {
                        op: operator,
                        expr: child,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        UnaryOperator::IsNotNull => {
            if is_null_literal(graph, child) {
                append_boolean_literal(graph, false, boolean_type, field, origin)
            } else if is_non_null_pure_total(graph, child) {
                append_boolean_literal(graph, true, boolean_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary {
                        op: operator,
                        expr: child,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        _ => graph.append_expression(Expression {
            kind: ExpressionKind::Unary {
                op: operator,
                expr: child,
            },
            field: Deferred::Ready(field),
            properties,
            origin,
        }),
    }
}

fn simplify_binary(
    graph: &mut PlanGraph,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    boolean_type: DataTypeId,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match operator {
        BinaryOperator::And => {
            let left_value = boolean_literal_value(graph, left);
            let right_value = boolean_literal_value(graph, right);
            if left_value == Some(true) {
                Ok(right)
            } else if right_value == Some(true) {
                Ok(left)
            } else if (left_value == Some(false) && is_pure_total_expression(graph, right))
                || (right_value == Some(false) && is_pure_total_expression(graph, left))
            {
                // SQL 3-valued logic: `NULL AND false` is `false`.
                append_boolean_literal(graph, false, boolean_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Binary {
                        op: operator,
                        left,
                        right,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        BinaryOperator::Or => {
            let left_value = boolean_literal_value(graph, left);
            let right_value = boolean_literal_value(graph, right);
            if left_value == Some(false) {
                Ok(right)
            } else if right_value == Some(false) {
                Ok(left)
            } else if (left_value == Some(true) && is_pure_total_expression(graph, right))
                || (right_value == Some(true) && is_pure_total_expression(graph, left))
            {
                // SQL 3-valued logic: `NULL OR true` is `true`.
                append_boolean_literal(graph, true, boolean_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Binary {
                        op: operator,
                        left,
                        right,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        _ => graph.append_expression(Expression {
            kind: ExpressionKind::Binary {
                op: operator,
                left,
                right,
            },
            field: Deferred::Ready(field),
            properties,
            origin,
        }),
    }
}

fn simplify_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    boolean_type: DataTypeId,
) -> PlanResult<ExpressionId> {
    let mut rewriter = SimplifyExpressionRewriter { boolean_type };
    rewrite_expression(graph, root, false, &mut rewriter)
}
