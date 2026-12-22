// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{RelationSchema, Schema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall, InputSlot,
    SelectItem,
};
use sail_plan_core::graph::id::{ExpressionId, InputIndex, RelationId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{
    ExchangeDistribution, ExchangeRead, ExchangeWrite, Filter, Project, PushedFilter, Relation,
    RelationKind, Scan, ScanRead,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, lookup_mapped_expression, lookup_mapped_relation,
    remap_call_arguments, rewrite_expression, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Last structural rewrite turning every physical column reference into a bound `InputSlot`.
#[rule(
    method = bind_columns,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
        ExchangesValid,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
        ExchangesValid,
        ColumnSlotsBound,
    ),
    preserves(),
)]
pub struct BindColumns;

struct BindColumnsRelationRewriter;

impl RelationRewriter for BindColumnsRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource {
                        origin: relation.origin,
                    });
                };
                let source_schema = graph
                    .require_source(source_id, relation.origin)?
                    .schema
                    .clone();
                let Deferred::Ready(read) = scan.read else {
                    return Err(PlanError::ConstraintViolation {
                        origin: relation.origin,
                    });
                };
                let pushed_filters =
                    bind_pushed_filters(graph, read.pushed_filters.as_slice(), &source_schema)?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Scan(Scan {
                        site: scan.site,
                        source: scan.source,
                        snapshot: scan.snapshot,
                        read: Deferred::Ready(ScanRead {
                            projection: read.projection,
                            pushed_filters,
                            partition_count: read.partition_count,
                        }),
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let predicate =
                    bind_expression_to_relation(graph, filter.predicate, &child_schema)?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, project.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let items = bind_project_items(
                    graph,
                    project.items.as_slice(),
                    &child_schema,
                    relation.origin,
                )?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            RelationKind::ExchangeWrite(write) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, write.input, relation.origin)?;
                let distribution = match write.distribution {
                    ExchangeDistribution::Single => ExchangeDistribution::Single,
                    ExchangeDistribution::RoundRobin { partitions } => {
                        ExchangeDistribution::RoundRobin { partitions }
                    }
                    ExchangeDistribution::Hash { keys, partitions } => {
                        let child_schema = graph
                            .require_relation_schema(mapped_input, relation.origin)?
                            .clone();
                        let keys = bind_key_expressions(graph, keys.as_slice(), &child_schema)?;
                        ExchangeDistribution::Hash { keys, partitions }
                    }
                };
                graph.append_relation_detached(Relation {
                    kind: RelationKind::ExchangeWrite(ExchangeWrite {
                        input: mapped_input,
                        distribution,
                        mode: write.mode,
                        placement: write.placement,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            RelationKind::ExchangeRead(read) => {
                let producer =
                    lookup_mapped_relation(relation_map, read.producer, relation.origin)?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::ExchangeRead(ExchangeRead {
                        producer,
                        mode: read.mode,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            RelationKind::Empty(_) | RelationKind::FragmentInput(_) => Ok(relation_id),
            RelationKind::SubqueryAlias(_) => Err(PlanError::ConstraintViolation {
                origin: relation.origin,
            }),
        }
    }
}

impl BindColumns {
    fn bind_columns(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = BindColumnsRelationRewriter;
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn bind_pushed_filters(
    graph: &PlanGraph,
    pushed: &[PushedFilter],
    source_schema: &Schema,
) -> PlanResult<Vec<PushedFilter>> {
    let mut bound = Vec::with_capacity(pushed.len());
    for filter in pushed {
        let expression = verify_source_bound_expression(graph, filter.expr, source_schema)?;
        bound.push(PushedFilter {
            expr: expression,
            exact: filter.exact,
        });
    }
    Ok(bound)
}

fn bind_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<SelectItem> {
    let SelectItem::Expression {
        expr,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let expression = bind_expression_to_relation(graph, *expr, child_schema)?;
    Ok(SelectItem::Expression {
        expr: expression,
        alias: *alias,
        metadata: metadata.clone(),
    })
}

fn bind_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut bound_items = Vec::with_capacity(items.len());
    for item in items {
        bound_items.push(bind_one_project_item(graph, item, child_schema, origin)?);
    }
    Ok(bound_items)
}

fn bind_key_expressions(
    graph: &mut PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<ExpressionId>> {
    let mut bound_keys = Vec::with_capacity(keys.len());
    for &key in keys {
        bound_keys.push(bind_expression_to_relation(graph, key, child_schema)?);
    }
    Ok(bound_keys)
}

struct BindExpressionRewriter<'a> {
    child_schema: &'a RelationSchema,
}

impl ExpressionRewriter for BindExpressionRewriter<'_> {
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
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    let Some(position) = self.child_schema.position_of(attribute_id) else {
                        return Err(PlanError::UnresolvedColumn { origin });
                    };
                    let Some(child_attribute) = self.child_schema.attributes.get(position as usize)
                    else {
                        return Err(PlanError::InvalidIndex { origin });
                    };
                    let Some(field) = expression.field.as_ready() else {
                        return Err(PlanError::ConstraintViolation { origin });
                    };
                    if child_attribute.field.data_type != field.data_type
                        || child_attribute.field.nullable != field.nullable
                    {
                        return Err(PlanError::TypeMismatch { origin });
                    }
                    ExpressionKind::Column(ColumnReference::Bound {
                        attribute: attribute_id,
                        slot: InputSlot {
                            input: InputIndex(0),
                            position,
                        },
                    })
                }
                ColumnReference::Unresolved(_) => {
                    return Err(PlanError::UnresolvedColumn { origin });
                }
            },
            ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
                op,
                expr: lookup_mapped_expression(mapped, child, origin)?,
            },
            ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
                op,
                left: lookup_mapped_expression(mapped, left, origin)?,
                right: lookup_mapped_expression(mapped, right, origin)?,
            },
            ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
                expr: lookup_mapped_expression(mapped, cast.expr, origin)?,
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
        graph.append_expression(Expression {
            kind,
            field: expression.field,
            properties: expression.properties,
            origin,
        })
    }
}

fn bind_expression_to_relation(
    graph: &mut PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindExpressionRewriter { child_schema };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn verify_source_bound_one(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    source_schema: &Schema,
    stack: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let expression = graph.require_expression(expression_id, Origin::none())?;
    let origin = expression.origin;
    match &expression.kind {
        ExpressionKind::Column(ColumnReference::Bound { slot, .. }) => {
            if slot.input.0 != 0 {
                return Err(PlanError::InvalidIndex { origin });
            }
            let Some(source_field) = source_schema.fields.get(slot.position as usize) else {
                return Err(PlanError::InvalidIndex { origin });
            };
            let Some(field) = expression.field.as_ready() else {
                return Err(PlanError::ConstraintViolation { origin });
            };
            if source_field.data_type != field.data_type || source_field.nullable != field.nullable
            {
                return Err(PlanError::TypeMismatch { origin });
            }
            Ok(())
        }
        ExpressionKind::Column(_) => Err(PlanError::UnresolvedColumn { origin }),
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            Err(PlanError::ConstraintViolation { origin })
        }
        _ => {
            expression.push_children(stack);
            Ok(())
        }
    }
}

fn verify_source_bound_expression(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> PlanResult<ExpressionId> {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
    while let Some(expression_id) = stack.pop() {
        if visits >= max_visits {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        visits += 1;
        verify_source_bound_one(graph, expression_id, source_schema, &mut stack)?;
    }
    Ok(root)
}
