// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, ColumnReference, Deferred, Distinct, ExchangeDistribution, ExchangeRead,
    ExchangeWrite, Expression, ExpressionId, ExpressionKind, Filter, Generate, InputIndex,
    InputSlot, Join, JoinCondition, JoinKeyPair, Origin, PlanGraph, Project, PushedFilter,
    Relation, RelationId, RelationKind, RelationSchema, Repartition, RepartitionKind, Scan,
    ScanRead, Schema, SelectItem, Sort, SortOrderExpr, Values, WindowItem, WindowRelation,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_relation, rewrite_expression,
    rewrite_relations,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Last structural rewrite turning every physical column reference into a bound `InputSlot`.
#[rule(
    method = run,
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

impl BindColumns {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = BindColumnsRelationRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct BindColumnsRelationRewriter;

impl RelationRewriter for BindColumnsRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource { origin });
                };
                let source_schema = graph.require_source(source_id, origin)?.schema.clone();
                let Deferred::Ready(read) = scan.read else {
                    return Err(PlanError::ConstraintViolation { origin });
                };
                let pushed_filters =
                    bind_pushed_filters(graph, read.pushed_filters.as_slice(), &source_schema)?;
                graph.add_relation_detached(Relation {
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
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let predicate =
                    bind_expression_to_relation(graph, filter.predicate, &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let items =
                    bind_project_items(graph, project.items.as_slice(), &child_schema, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let left_schema = graph.require_relation_schema(left, origin)?.clone();
                let right_schema = graph.require_relation_schema(right, origin)?.clone();
                let Deferred::Ready(cond) = join.condition else {
                    return Err(PlanError::ConstraintViolation { origin });
                };
                let equi_keys = bind_join_keys(
                    graph,
                    cond.equi_keys.as_slice(),
                    &left_schema,
                    &right_schema,
                )?;
                let filter = match cond.filter {
                    Some(f) => Some(bind_expression_to_two_relations(
                        graph,
                        f,
                        &left_schema,
                        &right_schema,
                    )?),
                    None => None,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter,
                            null_aware: cond.null_aware,
                        }),
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Aggregate(agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let grouping = bind_key_expressions(graph, agg.grouping.as_slice(), &child_schema)?;
                let aggregates =
                    bind_key_expressions(graph, agg.aggregates.as_slice(), &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: mapped_input,
                        grouping,
                        aggregates,
                        aggregate_aliases: agg.aggregate_aliases,
                        having: None,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: agg.mode,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Window(window) => {
                let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let items = bind_window_items(graph, window.items.as_slice(), &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Sort(sort) => {
                let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let order = bind_sort_orders(graph, sort.order.as_slice(), &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input: mapped_input,
                        order,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Distinct(distinct) => {
                let mapped_input = require_mapped_relation(mapped, distinct.input, origin)?;
                let on_exprs = match distinct.on_exprs {
                    Some(exprs) => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        Some(bind_key_expressions(
                            graph,
                            exprs.as_slice(),
                            &child_schema,
                        )?)
                    }
                    None => None,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Distinct(Distinct {
                        input: mapped_input,
                        on_exprs,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Generate(generate) => {
                let mapped_input = require_mapped_relation(mapped, generate.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let generator =
                    bind_expression_to_relation(graph, generate.generator, &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Generate(Generate {
                        input: mapped_input,
                        generator,
                        outer: generate.outer,
                        qualifier: generate.qualifier,
                        column_names: generate.column_names,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Repartition(rep) => {
                let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
                let kind = match rep.kind {
                    RepartitionKind::Hash(exprs) => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        RepartitionKind::Hash(bind_key_expressions(
                            graph,
                            exprs.as_slice(),
                            &child_schema,
                        )?)
                    }
                    other => other,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: mapped_input,
                        kind,
                        num_partitions: rep.num_partitions,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Values(values) => {
                let empty_schema = RelationSchema::new(Vec::new());
                let rows = bind_value_rows(graph, values.rows.as_slice(), &empty_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Values(Values { rows }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::ExchangeWrite(write) => {
                let mapped_input = require_mapped_relation(mapped, write.input, origin)?;
                let distribution = match write.distribution {
                    ExchangeDistribution::Single => ExchangeDistribution::Single,
                    ExchangeDistribution::RoundRobin { partitions } => {
                        ExchangeDistribution::RoundRobin { partitions }
                    }
                    ExchangeDistribution::Hash { keys, partitions } => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        let keys = bind_key_expressions(graph, keys.as_slice(), &child_schema)?;
                        ExchangeDistribution::Hash { keys, partitions }
                    }
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::ExchangeWrite(ExchangeWrite {
                        input: mapped_input,
                        distribution,
                        mode: write.mode,
                        placement: write.placement,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::ExchangeRead(read) => {
                let producer = require_mapped_relation(mapped, read.producer, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::ExchangeRead(ExchangeRead {
                        producer,
                        mode: read.mode,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

struct BindColumnsExpressionRewriter<'a> {
    left_schema: &'a RelationSchema,
    right_schema: Option<&'a RelationSchema>,
}

impl ExpressionRewriter for BindColumnsExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    let (input_idx, position, child_attribute) =
                        find_bound_slot(self.left_schema, self.right_schema, attribute_id, origin)?;
                    let Some(field) = expression.field.as_ready() else {
                        return Err(PlanError::ConstraintViolation { origin });
                    };
                    if child_attribute.field.data_type != field.data_type
                        || child_attribute.field.nullable != field.nullable
                    {
                        return Err(PlanError::TypeMismatch { origin });
                    }
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Bound {
                            attribute: attribute_id,
                            slot: InputSlot {
                                input: InputIndex(input_idx),
                                position,
                            },
                        }),
                        field: expression.field,
                        properties: expression.properties,
                        origin,
                    })
                }
                ColumnReference::Unresolved(_) => Err(PlanError::UnresolvedColumn { origin }),
            },
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn find_bound_slot<'a>(
    left_schema: &'a RelationSchema,
    right_schema: Option<&'a RelationSchema>,
    attribute_id: sail_plan_core::graph::AttributeId,
    origin: Origin,
) -> PlanResult<(u32, u32, &'a sail_plan_core::graph::Attribute)> {
    if let Some(position) = left_schema.find_position(attribute_id)
        && let Some(attr) = left_schema.attributes.get(position as usize)
    {
        return Ok((0, position, attr));
    }
    if let Some(right) = right_schema
        && let Some(position) = right.find_position(attribute_id)
        && let Some(attr) = right.attributes.get(position as usize)
    {
        return Ok((1, position, attr));
    }
    Err(PlanError::UnresolvedColumn { origin })
}

fn bind_pushed_filters(
    graph: &PlanGraph,
    pushed: &[PushedFilter],
    source_schema: &Schema,
) -> PlanResult<Vec<PushedFilter>> {
    let mut bound = Vec::with_capacity(pushed.len());
    for filter in pushed {
        let expression = verify_source_bound_expression(graph, filter.expression, source_schema)?;
        bound.push(PushedFilter {
            expression,
            exact: filter.exact,
        });
    }
    Ok(bound)
}

fn bind_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut bound_items = Vec::with_capacity(items.len());
    for item in items {
        bound_items.push(bind_project_item(graph, item, child_schema, origin)?);
    }
    Ok(bound_items)
}

fn bind_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<SelectItem> {
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let expression = bind_expression_to_relation(graph, *expression, child_schema)?;
    Ok(SelectItem::Expression {
        expression,
        alias: *alias,
        metadata: metadata.clone(),
    })
}

fn bind_join_keys(
    graph: &mut PlanGraph,
    keys: &[JoinKeyPair],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    for pair in keys {
        out.push(JoinKeyPair {
            left: bind_expression_to_relation(graph, pair.left, left_schema)?,
            right: bind_expression_to_relation(graph, pair.right, right_schema)?,
            null_safe: pair.null_safe,
        });
    }
    Ok(out)
}

fn bind_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(WindowItem {
            expression: bind_expression_to_relation(graph, item.expression, child_schema)?,
            alias: item.alias,
        });
    }
    Ok(out)
}

fn bind_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpr],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpr {
            expression: bind_expression_to_relation(graph, order.expression, child_schema)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

fn bind_value_rows(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    empty_schema: &RelationSchema,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(bind_key_expressions(graph, row.as_slice(), empty_schema)?);
    }
    Ok(out)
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

fn bind_expression_to_relation(
    graph: &mut PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindColumnsExpressionRewriter {
        left_schema: child_schema,
        right_schema: None,
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn bind_expression_to_two_relations(
    graph: &mut PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindColumnsExpressionRewriter {
        left_schema,
        right_schema: Some(right_schema),
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn verify_source_bound_expression(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> PlanResult<ExpressionId> {
    let mut stack = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits = 0;
    while let Some(expression_id) = stack.pop() {
        if visits >= max_visits {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        visits += 1;
        verify_source_bound_node(graph, expression_id, source_schema, &mut stack)?;
    }
    Ok(root)
}

fn verify_source_bound_node(
    graph: &PlanGraph,
    id: ExpressionId,
    source_schema: &Schema,
    stack: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let expression = graph.require_expression(id, Origin::none())?;
    let origin = expression.origin;
    if expression.is_surface_syntax() {
        return Err(PlanError::ConstraintViolation { origin });
    }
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
        _ => {
            expression.push_children(stack);
            Ok(())
        }
    }
}
