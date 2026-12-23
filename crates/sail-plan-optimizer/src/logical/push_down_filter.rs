// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AttributeId, CastExpression, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, Filter, FunctionCall, Origin, PlanGraph, Project, Relation,
    RelationId, RelationKind, RelationSchema, SelectItem, SymbolId,
};
use sail_plan_core::rewrite::expression::{
    ExpressionRewriter, collect_referenced_attributes, remap_call_arguments,
    require_mapped_expression, rewrite_expression,
};
use sail_plan_core::rewrite::predicate::{combine_and, is_pure_total_expression};
use sail_plan_core::rewrite::relation::{
    RelationRewriter, require_mapped_relation, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Combines adjacent filters and pushes pure, total filters below projections when all referenced
/// attributes map directly to pass-through input columns.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct PushDownFilter;

impl PushDownFilter {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let default_name = graph.intern_symbol("and")?;
        let mut rewriter = PushDownFilterRelationRewriter {
            boolean_type,
            default_name,
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

struct PushDownFilterRelationRewriter {
    boolean_type: DataTypeId,
    default_name: SymbolId,
}

impl RelationRewriter for PushDownFilterRelationRewriter {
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
                let Some(child) = graph.relation(mapped_input) else {
                    return Err(PlanError::InvalidIndex {
                        origin: relation.origin,
                    });
                };
                let child = child.clone();
                match child.kind {
                    RelationKind::Filter(inner_filter) => {
                        let combined = combine_and(
                            graph,
                            inner_filter.predicate,
                            filter.predicate,
                            self.boolean_type,
                            self.default_name,
                            relation.origin,
                        )?;
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Filter(Filter {
                                input: inner_filter.input,
                                predicate: combined,
                            }),
                            schema: child.schema,
                            origin: relation.origin,
                        })
                    }
                    RelationKind::Project(project) => {
                        let substitution = if is_pure_total_expression(graph, filter.predicate) {
                            build_passthrough_substitution(
                                graph,
                                &project,
                                child.schema.as_ready(),
                                filter.predicate,
                            )?
                        } else {
                            None
                        };
                        if let Some(substitution) = substitution {
                            let predicate = substitute_attributes(
                                graph,
                                filter.predicate,
                                substitution.as_slice(),
                            )?;
                            let grandchild_schema = graph
                                .require_relation_schema(project.input, relation.origin)?
                                .clone();
                            let pushed_filter_id = graph.add_relation_detached(Relation {
                                kind: RelationKind::Filter(Filter {
                                    input: project.input,
                                    predicate,
                                }),
                                schema: Deferred::Ready(grandchild_schema),
                                origin: relation.origin,
                            })?;
                            graph.add_relation_detached(Relation {
                                kind: RelationKind::Project(Project {
                                    input: pushed_filter_id,
                                    items: project.items,
                                }),
                                schema: child.schema,
                                origin: child.origin,
                            })
                        } else {
                            graph.add_relation_detached(Relation {
                                kind: RelationKind::Filter(Filter {
                                    input: mapped_input,
                                    predicate: filter.predicate,
                                }),
                                schema: relation.schema,
                                origin: relation.origin,
                            })
                        }
                    }
                    _ => graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin: relation.origin,
                    }),
                }
            }
            RelationKind::Project(project) => {
                let mapped_input =
                    require_mapped_relation(relation_map, project.input, relation.origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: project.items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => Ok(id),
        }
    }
}

struct PushDownFilterExpressionRewriter<'a> {
    substitution: &'a [(AttributeId, AttributeId)],
}

impl ExpressionRewriter for PushDownFilterExpressionRewriter<'_> {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let kind = match expression.kind {
            ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(typed_value),
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                let replaced = find_substitution(self.substitution, attribute_id);
                ExpressionKind::Column(ColumnReference::Resolved(replaced))
            }
            ExpressionKind::Column(other) => ExpressionKind::Column(other),
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => ExpressionKind::Unary {
                operator,
                expression: require_mapped_expression(mapped, child, origin)?,
            },
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => ExpressionKind::Binary {
                operator,
                left: require_mapped_expression(mapped, left, origin)?,
                right: require_mapped_expression(mapped, right, origin)?,
            },
            ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
                expression: require_mapped_expression(mapped, cast.expression, origin)?,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            ExpressionKind::FunctionCall(call) => {
                let arguments = remap_call_arguments(call.arguments.as_slice(), mapped, origin)?;
                ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: call.function,
                    arguments,
                })
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                return Err(PlanError::ConstraintViolation { origin });
            }
        };
        graph.add_expression(Expression {
            kind,
            field: expression.field,
            properties: expression.properties,
            origin,
        })
    }
}

fn build_passthrough_substitution(
    graph: &PlanGraph,
    project: &Project,
    project_schema: Option<&RelationSchema>,
    predicate: ExpressionId,
) -> PlanResult<Option<Vec<(AttributeId, AttributeId)>>> {
    let Some(schema) = project_schema else {
        return Ok(None);
    };
    let needed = collect_referenced_attributes(graph, predicate)?;
    let mut substitution = Vec::with_capacity(needed.len());
    for attribute_id in needed {
        let Some(source_attribute) =
            resolve_passthrough_attribute(graph, project, schema, attribute_id)
        else {
            return Ok(None);
        };
        substitution.push((attribute_id, source_attribute));
    }
    Ok(Some(substitution))
}

fn resolve_passthrough_attribute(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    id: AttributeId,
) -> Option<AttributeId> {
    let position = schema.find_position(id)? as usize;
    let item = project.items.get(position)?;
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let expression = graph.expression(*expression)?;
    match expression.kind {
        ExpressionKind::Column(ColumnReference::Resolved(source_attribute)) => {
            Some(source_attribute)
        }
        _ => None,
    }
}

fn substitute_attributes(
    graph: &mut PlanGraph,
    root: ExpressionId,
    substitution: &[(AttributeId, AttributeId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = PushDownFilterExpressionRewriter { substitution };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn find_substitution(
    substitution: &[(AttributeId, AttributeId)],
    target: AttributeId,
) -> AttributeId {
    for &(from, to) in substitution {
        if from == target {
            return to;
        }
    }
    target
}
