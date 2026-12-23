// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CastExpression, DataType, DataTypeId, Deferred, Expression, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, Filter, FunctionCall, Origin, PlanGraph, Project,
    Relation, RelationId, RelationKind, SelectItem, TypedValue, UnaryOperator, Value,
};
use sail_plan_core::rewrite::expression::{
    ExpressionRewriter, remap_call_arguments, require_mapped_expression, rewrite_expression,
};
use sail_plan_core::rewrite::predicate::is_pure_total_expression;
use sail_plan_core::rewrite::relation::{
    RelationRewriter, require_mapped_relation, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Simplifies boolean predicates while preserving SQL three-valued logic, nullability, and errors.
#[rule(
    method = run,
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

impl SimplifyPredicates {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let mut rewriter = SimplifyPredicatesRelationRewriter { boolean_type };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

struct SimplifyPredicatesRelationRewriter {
    boolean_type: DataTypeId,
}

impl RelationRewriter for SimplifyPredicatesRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Filter(filter) => {
                let mapped_input =
                    require_mapped_relation(relation_map, filter.input, relation.origin)?;
                let predicate = self.simplify_expression(graph, filter.predicate)?;
                // Drop a trivial `WHERE true` filter.
                if boolean_literal_value(graph, predicate) == Some(true) {
                    Ok(mapped_input)
                } else {
                    graph.add_relation_detached(Relation {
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
                    require_mapped_relation(relation_map, project.input, relation.origin)?;
                let items = self.simplify_project_items(graph, project.items.as_slice())?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => Ok(id),
        }
    }
}

impl SimplifyPredicatesRelationRewriter {
    fn simplify_project_items(
        &self,
        graph: &mut PlanGraph,
        items: &[SelectItem],
    ) -> PlanResult<Vec<SelectItem>> {
        let mut simplified_items = Vec::with_capacity(items.len());
        for item in items {
            simplified_items.push(self.simplify_project_item(graph, item)?);
        }
        Ok(simplified_items)
    }

    fn simplify_project_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
    ) -> PlanResult<SelectItem> {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let simplified = self.simplify_expression(graph, *expression)?;
                // Keep simplified expression only if it preserves the exact output nullability
                // so `WellTyped` on `Project` remains satisfied without altering public schema.
                let original_field = graph.expression_field(*expression).cloned();
                let simplified_field = graph.expression_field(simplified).cloned();
                let expression = match (original_field, simplified_field) {
                    (Some(original_field), Some(simplified_field))
                        if original_field.data_type == simplified_field.data_type
                            && original_field.nullable == simplified_field.nullable =>
                    {
                        simplified
                    }
                    _ => *expression,
                };
                Ok(SelectItem::Expression {
                    expression,
                    alias: *alias,
                    metadata: metadata.clone(),
                })
            }
            SelectItem::Wildcard { qualifier } => Ok(SelectItem::Wildcard {
                qualifier: qualifier.clone(),
            }),
        }
    }

    fn simplify_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = SimplifyPredicatesExpressionRewriter {
            boolean_type: self.boolean_type,
        };
        rewrite_expression(graph, root, false, &mut rewriter)
    }
}

struct SimplifyPredicatesExpressionRewriter {
    boolean_type: DataTypeId,
}

impl ExpressionRewriter for SimplifyPredicatesExpressionRewriter {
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
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let child = require_mapped_expression(mapped, child, origin)?;
                self.simplify_unary(graph, operator, child, field, expression.properties, origin)
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let left = require_mapped_expression(mapped, left, origin)?;
                let right = require_mapped_expression(mapped, right, origin)?;
                self.simplify_binary(
                    graph,
                    operator,
                    left,
                    right,
                    field,
                    expression.properties,
                    origin,
                )
            }
            ExpressionKind::Cast(cast) => {
                let child = require_mapped_expression(mapped, cast.expression, origin)?;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: child,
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
                graph.add_expression(Expression {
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

impl SimplifyPredicatesExpressionRewriter {
    fn simplify_unary(
        &self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        match operator {
            UnaryOperator::Not => {
                if let Some(boolean) = boolean_literal_value(graph, child) {
                    self.add_boolean_literal(graph, !boolean, field, origin)
                } else if let Some(grandchild) = inner_not_child(graph, child) {
                    Ok(grandchild)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNull => {
                if is_null_literal(graph, child) {
                    self.add_boolean_literal(graph, true, field, origin)
                } else if is_non_null_pure_total(graph, child) {
                    self.add_boolean_literal(graph, false, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNotNull => {
                if is_null_literal(graph, child) {
                    self.add_boolean_literal(graph, false, field, origin)
                } else if is_non_null_pure_total(graph, child) {
                    self.add_boolean_literal(graph, true, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            _ => graph.add_expression(Expression {
                kind: ExpressionKind::Unary {
                    operator,
                    expression: child,
                },
                field: Deferred::Ready(field),
                properties,
                origin,
            }),
        }
    }

    fn simplify_binary(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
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
                    self.add_boolean_literal(graph, false, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Binary {
                            operator,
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
                    self.add_boolean_literal(graph, true, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Binary {
                            operator,
                            left,
                            right,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            _ => graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator,
                    left,
                    right,
                },
                field: Deferred::Ready(field),
                properties,
                origin,
            }),
        }
    }

    fn add_boolean_literal(
        &self,
        graph: &mut PlanGraph,
        value: bool,
        field: Field,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let value_id = graph.add_value(Value::Boolean(value))?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: self.boolean_type,
                value: Some(value_id),
            }),
            field: Deferred::Ready(Field {
                name: field.name,
                data_type: self.boolean_type,
                nullable: false,
                metadata: field.metadata,
            }),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })
    }
}

fn boolean_literal_value(graph: &PlanGraph, id: ExpressionId) -> Option<bool> {
    let expression = graph.expression(id)?;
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

fn is_null_literal(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expression) = graph.expression(id) else {
        return false;
    };
    match expression.kind {
        ExpressionKind::Literal(typed_value) => typed_value.value.is_none(),
        _ => false,
    }
}

fn inner_not_child(graph: &PlanGraph, id: ExpressionId) -> Option<ExpressionId> {
    let inner = graph.expression(id)?;
    match inner.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: grandchild,
        } => Some(grandchild),
        _ => None,
    }
}

fn is_non_null_pure_total(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(id) else {
        return false;
    };
    !field.nullable && is_pure_total_expression(graph, id)
}
