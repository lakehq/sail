// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateOutputSlot, AggregateSlotMapping, ColumnReference, CommandExprItem,
    CommandExprScope, CommandId, CommandKind, Deferred, Distinct, DmlCommand, DmlExprScope,
    ExchangeDistribution, ExchangeRead, ExchangeWrite, Expression, ExpressionId, ExpressionKind,
    Filter, FunctionKind, Generate, GroupingSetExpr, InputIndex, InputSlot, Join, JoinCondition,
    JoinKeyPair, Origin, PlanGraph, Project, PushedFilter, Relation, RelationId, RelationKind,
    RelationSchema, Repartition, RepartitionKind, Scan, ScanRead, Schema, SelectItem, Sort,
    SortOrderExpr, Values, WindowItem, WindowRelation, expr_is_deterministic_for_grouping,
    exprs_equal_bound,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_relation, rewrite_expression,
    rewrite_relations, rewrite_relations_without_compact, set_mapped_relation_root,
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
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let cmd_ids = reachable_commands_with_expressions(&graph);
        let mut rewriter = BindColumnsRelationRewriter;
        if !cmd_ids.is_empty() {
            let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
            set_mapped_relation_root(&mut graph, mapped.as_slice())?;
            bind_commands_columns(&mut graph, cmd_ids.as_slice())?;
            graph.compact()
        } else {
            rewrite_relations(graph, &mut rewriter)
        }
    }
}

fn bind_commands_columns(graph: &mut PlanGraph, cmd_ids: &[CommandId]) -> PlanResult<()> {
    let mut i = 0usize;
    while i < cmd_ids.len() {
        bind_command_columns(graph, cmd_ids[i])?;
        i += 1;
    }
    Ok(())
}

fn is_skipped_if_exists_check_constraint(command: &sail_plan_core::graph::Command) -> bool {
    matches!(
        &command.kind,
        CommandKind::Catalog(sail_plan_core::graph::CatalogCommand::AlterTable {
            if_exists: true,
            operation: sail_plan_core::graph::AlterTableOpCmd::AddCheckConstraint { .. },
            ..
        })
    ) && command.expression_target_schema.is_none()
}

fn reachable_commands_with_expressions(graph: &PlanGraph) -> Vec<CommandId> {
    let reachable = graph.reachable_commands();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let cmd = &graph.commands()[i];
            if !is_skipped_if_exists_check_constraint(cmd) {
                let mut exprs = Vec::new();
                cmd.push_scoped_expressions(&mut exprs);
                if !exprs.is_empty() {
                    out.push(CommandId(i as u32));
                }
            }
        }
        i += 1;
    }
    out
}

fn bind_command_expr_item(
    graph: &mut PlanGraph,
    item: CommandExprItem,
    empty_schema: &RelationSchema,
    target_schema: &RelationSchema,
    source_schema: &Option<RelationSchema>,
    combined_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    match item.scope {
        CommandExprScope::Scalar => {
            bind_expression_to_relation(graph, item.expression, empty_schema)
        }
        CommandExprScope::TargetTable | CommandExprScope::Dml(DmlExprScope::Target) => {
            bind_expression_to_relation(graph, item.expression, target_schema)
        }
        CommandExprScope::TargetAndInput { .. }
        | CommandExprScope::Dml(DmlExprScope::TargetAndSource) => {
            bind_expression_to_relation(graph, item.expression, combined_schema)
        }
        CommandExprScope::Dml(DmlExprScope::Source) => match source_schema {
            Some(src) => bind_expression_to_relation(graph, item.expression, src),
            None => bind_expression_to_relation(graph, item.expression, target_schema),
        },
    }
}

fn bind_command_expr_items(
    graph: &mut PlanGraph,
    items: &[CommandExprItem],
    empty_schema: &RelationSchema,
    target_schema: &RelationSchema,
    source_schema: &Option<RelationSchema>,
    combined_schema: &RelationSchema,
    expr_map: &mut [Option<ExpressionId>],
) -> PlanResult<()> {
    let mut idx = 0usize;
    while idx < items.len() {
        let item = items[idx];
        let bound_expr = bind_command_expr_item(
            graph,
            item,
            empty_schema,
            target_schema,
            source_schema,
            combined_schema,
        )?;
        let slot_idx = item.expression.0 as usize;
        if slot_idx < expr_map.len() {
            expr_map[slot_idx] = Some(bound_expr);
        }
        idx += 1;
    }
    Ok(())
}

fn bind_command_columns(graph: &mut PlanGraph, cmd_id: CommandId) -> PlanResult<()> {
    let Some(command) = graph.command(cmd_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = command.origin;
    let mut items: Vec<CommandExprItem> = Vec::new();
    command.push_scoped_expressions(&mut items);
    if items.is_empty() {
        return Ok(());
    }
    let (target_schema, source_schema, combined_schema) =
        build_command_bind_schemas(graph, &command, origin)?;
    let empty_schema = RelationSchema::new(Vec::new());
    let orig_expr_len = graph.expressions().len();
    let mut expr_map: Vec<Option<ExpressionId>> = Vec::with_capacity(orig_expr_len);
    let mut i = 0usize;
    while i < orig_expr_len {
        expr_map.push(Some(ExpressionId(i as u32)));
        i += 1;
    }
    bind_command_expr_items(
        graph,
        items.as_slice(),
        &empty_schema,
        &target_schema,
        &source_schema,
        &combined_schema,
        expr_map.as_mut_slice(),
    )?;
    let remapped = command.remap_expressions(expr_map.as_slice())?;
    if let Some(slot) = graph.command_mut(cmd_id) {
        slot.kind = remapped;
    }
    Ok(())
}

fn resolve_command_bind_target_schema(
    target: &Option<RelationSchema>,
    input: &Option<RelationSchema>,
) -> RelationSchema {
    if let Some(s) = target {
        return s.clone();
    }
    if let Some(s) = input {
        return s.clone();
    }
    RelationSchema::new(Vec::new())
}

fn build_command_bind_schemas(
    graph: &PlanGraph,
    command: &sail_plan_core::graph::Command,
    origin: Origin,
) -> PlanResult<(RelationSchema, Option<RelationSchema>, RelationSchema)> {
    if let CommandKind::Dml(dml) = &command.kind {
        let (target, source) = match dml {
            DmlCommand::Delete { target, .. } | DmlCommand::Update { target, .. } => {
                (*target, None)
            }
            DmlCommand::Merge { target, source, .. } => (*target, Some(*source)),
            DmlCommand::ScopedExpressions { target, source, .. } => (*target, *source),
        };
        let target_schema = graph.require_relation_schema(target, origin)?.clone();
        let source_schema = match source {
            Some(src) => Some(graph.require_relation_schema(src, origin)?.clone()),
            None => None,
        };
        let combined_schema = match &source_schema {
            Some(src) => combine_schemas_for_dml(&target_schema, src),
            None => target_schema.clone(),
        };
        return Ok((target_schema, source_schema, combined_schema));
    }
    let mut inputs = Vec::new();
    command.push_input_relations(&mut inputs);
    let input_schema = if inputs.is_empty() {
        None
    } else {
        Some(graph.require_relation_schema(inputs[0], origin)?.clone())
    };
    let target_schema =
        resolve_command_bind_target_schema(&command.expression_target_schema, &input_schema);
    let combined_schema = match &input_schema {
        Some(src) => combine_schemas_for_dml(&target_schema, src),
        None => target_schema.clone(),
    };
    Ok((target_schema, input_schema, combined_schema))
}

fn combine_schemas_for_dml(target: &RelationSchema, source: &RelationSchema) -> RelationSchema {
    let mut attributes = Vec::with_capacity(target.attributes.len() + source.attributes.len());
    for attr in &target.attributes {
        attributes.push(attr.clone());
    }
    for attr in &source.attributes {
        attributes.push(attr.clone());
    }
    RelationSchema::new(attributes)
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
                let schema_group_count = match &relation.schema {
                    Deferred::Ready(s) if s.attributes.len() >= aggregates.len() => {
                        s.attributes.len() - aggregates.len()
                    }
                    _ => 0,
                };
                let slot_mapping = build_aggregate_slot_mapping(
                    graph,
                    grouping.as_slice(),
                    aggregates.as_slice(),
                    agg.with_grouping_expressions,
                    schema_group_count,
                    origin,
                )?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: mapped_input,
                        grouping,
                        aggregates,
                        aggregate_aliases: agg.aggregate_aliases,
                        having: None,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: agg.mode,
                        slot_mapping: Some(slot_mapping),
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

struct VerifySourceBoundVisitor<'a> {
    source_schema: &'a Schema,
}

impl sail_plan_core::rewrite::ExpressionVisitor for VerifySourceBoundVisitor<'_> {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        let origin = expression.origin;
        if expression.is_surface_syntax() {
            return Err(PlanError::ConstraintViolation { origin });
        }
        match &expression.kind {
            ExpressionKind::Column(ColumnReference::Bound { slot, .. }) => {
                if slot.input.0 != 0 {
                    return Err(PlanError::InvalidIndex { origin });
                }
                let Some(source_field) = self.source_schema.fields.get(slot.position as usize)
                else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let Some(field) = expression.field.as_ready() else {
                    return Err(PlanError::ConstraintViolation { origin });
                };
                if source_field.data_type != field.data_type
                    || source_field.nullable != field.nullable
                {
                    return Err(PlanError::TypeMismatch { origin });
                }
                Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
            }
            ExpressionKind::Column(_) => Err(PlanError::UnresolvedColumn { origin }),
            _ => Ok(sail_plan_core::rewrite::WalkControl::Continue),
        }
    }
}

fn verify_source_bound_expression(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> PlanResult<ExpressionId> {
    let mut visitor = VerifySourceBoundVisitor { source_schema };
    sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor)?;
    Ok(root)
}

const MAX_CUBE_DIMENSIONS: usize = 20;
const MAX_GROUPING_SET_MASKS: usize = 1 << 20;

fn build_aggregate_slot_mapping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    aggregates: &[ExpressionId],
    with_grouping_expressions: bool,
    schema_group_count: usize,
    origin: Origin,
) -> PlanResult<AggregateSlotMapping> {
    let mut flat_group_exprs: Vec<ExpressionId> = Vec::new();
    let mut current_masks: Vec<Vec<bool>> = vec![Vec::new()];
    let mut has_grouping_set_expr = false;

    let mut i = 0usize;
    while i < grouping.len() {
        let expr_id = grouping[i];
        step_group_expr(
            graph,
            expr_id,
            &mut flat_group_exprs,
            &mut current_masks,
            &mut has_grouping_set_expr,
            origin,
        )?;
        i += 1;
    }

    if current_masks.is_empty() {
        current_masks.push(vec![false; flat_group_exprs.len()]);
    }
    if current_masks.len() > 1 {
        has_grouping_set_expr = true;
    }
    let has_grouping_sets = has_grouping_set_expr;
    let grouping_fn_arg_slots = resolve_grouping_fn_arg_slots(
        graph,
        aggregates,
        flat_group_exprs.as_slice(),
        has_grouping_sets,
    );
    let mut output_slots = Vec::with_capacity(
        (if with_grouping_expressions {
            flat_group_exprs.len()
        } else {
            0
        }) + aggregates.len(),
    );
    if with_grouping_expressions {
        let use_dedup_output =
            schema_group_count > 0 && schema_group_count < flat_group_exprs.len();
        let mut g = 0usize;
        let mut emitted = 0usize;
        while g < flat_group_exprs.len() {
            let duplicate_prev = use_dedup_output
                && has_prior_structurally_equal_expr(
                    graph,
                    flat_group_exprs.as_slice(),
                    g,
                    flat_group_exprs[g],
                );
            if !duplicate_prev && (!use_dedup_output || emitted < schema_group_count) {
                output_slots.push(AggregateOutputSlot::GroupingExpr(g as u32));
                emitted += 1;
            }
            g += 1;
        }
    }
    let mut a = 0usize;
    while a < aggregates.len() {
        output_slots.push(AggregateOutputSlot::AggregateExpr(a as u32));
        a += 1;
    }

    Ok(AggregateSlotMapping {
        flat_group_exprs,
        grouping_set_masks: current_masks,
        has_grouping_sets,
        grouping_fn_arg_slots,
        output_slots,
    })
}

fn has_prior_structurally_equal_expr(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    limit: usize,
    needle: ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < limit {
        if sail_plan_core::graph::exprs_equal_bound_display_key(graph, exprs[i], needle) {
            return true;
        }
        i += 1;
    }
    false
}

fn step_group_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    flat_group_exprs: &mut Vec<ExpressionId>,
    current_masks: &mut Vec<Vec<bool>>,
    has_grouping_set_expr: &mut bool,
    origin: Origin,
) -> PlanResult<()> {
    let Some(expr) = graph.expression(expr_id) else {
        flat_group_exprs.push(expr_id);
        append_false_to_masks(current_masks);
        return Ok(());
    };
    if let ExpressionKind::GroupingSet(gs) = &expr.kind {
        *has_grouping_set_expr = true;
        let (sub_ids, sub_masks) = expand_grouping_set_masks(graph, gs, expr.origin)?;
        *current_masks =
            cross_product_masks(current_masks.as_slice(), sub_masks.as_slice(), origin)?;
        append_expr_ids(flat_group_exprs, sub_ids.as_slice());
    } else {
        flat_group_exprs.push(expr_id);
        append_false_to_masks(current_masks);
    }
    Ok(())
}

fn append_expr_ids(dst: &mut Vec<ExpressionId>, src: &[ExpressionId]) {
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i]);
        i += 1;
    }
}

fn append_false_to_masks(masks: &mut [Vec<bool>]) {
    let mut i = 0usize;
    while i < masks.len() {
        masks[i].push(false);
        i += 1;
    }
}

fn cross_product_masks(
    left: &[Vec<bool>],
    right: &[Vec<bool>],
    origin: Origin,
) -> PlanResult<Vec<Vec<bool>>> {
    let left_len = left.len();
    let right_len = right.len();
    if left_len > 0 && right_len > MAX_GROUPING_SET_MASKS / left_len {
        return Err(PlanError::ConstraintViolation { origin });
    }
    let total = left_len * right_len;
    let mut out = Vec::with_capacity(total);
    let mut i = 0usize;
    while i < left_len {
        append_combined_masks(&mut out, left[i].as_slice(), right);
        i += 1;
    }
    Ok(out)
}

fn append_combined_masks(out: &mut Vec<Vec<bool>>, base: &[bool], right: &[Vec<bool>]) {
    let mut j = 0usize;
    while j < right.len() {
        let mut combined = Vec::with_capacity(base.len() + right[j].len());
        append_bools(&mut combined, base);
        append_bools(&mut combined, right[j].as_slice());
        out.push(combined);
        j += 1;
    }
}

fn append_bools(dst: &mut Vec<bool>, src: &[bool]) {
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i]);
        i += 1;
    }
}

fn expand_grouping_set_masks(
    graph: &PlanGraph,
    gs: &GroupingSetExpr,
    origin: Origin,
) -> PlanResult<(Vec<ExpressionId>, Vec<Vec<bool>>)> {
    match gs {
        GroupingSetExpr::Rollup(items) => {
            let n = items.len();
            if n >= MAX_GROUPING_SET_MASKS {
                return Err(PlanError::ConstraintViolation { origin });
            }
            let mut masks = Vec::with_capacity(n + 1);
            let mut step = 0usize;
            while step <= n {
                let keep = n - step;
                masks.push(build_prefix_mask(n, keep));
                step += 1;
            }
            Ok((items.clone(), masks))
        }
        GroupingSetExpr::Cube(items) => {
            let n = items.len();
            if n > MAX_CUBE_DIMENSIONS {
                return Err(PlanError::ConstraintViolation { origin });
            }
            let total = 1usize << n;
            let mut masks = Vec::with_capacity(total);
            let mut bits = 0usize;
            while bits < total {
                masks.push(build_cube_mask(n, bits));
                bits += 1;
            }
            Ok((items.clone(), masks))
        }
        GroupingSetExpr::GroupingSets(sets) => {
            if sets.len() > MAX_GROUPING_SET_MASKS {
                return Err(PlanError::ConstraintViolation { origin });
            }
            let mut unique_ids: Vec<ExpressionId> = Vec::new();
            let mut occurrence_slots: Vec<Vec<usize>> = Vec::with_capacity(sets.len());
            let mut s = 0usize;
            while s < sets.len() {
                let slots = collect_grouping_set_occurrence_slots(
                    graph,
                    sets[s].as_slice(),
                    &mut unique_ids,
                );
                occurrence_slots.push(slots);
                s += 1;
            }
            let num_slots = unique_ids.len();
            let mut masks = Vec::with_capacity(sets.len());
            let mut m = 0usize;
            while m < occurrence_slots.len() {
                masks.push(build_mask_from_slots(
                    num_slots,
                    occurrence_slots[m].as_slice(),
                ));
                m += 1;
            }
            Ok((unique_ids, masks))
        }
    }
}

fn build_prefix_mask(n: usize, keep: usize) -> Vec<bool> {
    let mut mask = vec![true; n];
    let mut i = 0usize;
    while i < keep && i < n {
        mask[i] = false;
        i += 1;
    }
    mask
}

fn build_cube_mask(n: usize, bits: usize) -> Vec<bool> {
    let mut mask = Vec::with_capacity(n);
    let mut bit = 0usize;
    while bit < n {
        mask.push(((bits >> bit) & 1) == 1);
        bit += 1;
    }
    mask
}

fn find_first_shareable_bound_expr_pos(
    graph: &PlanGraph,
    haystack: &[ExpressionId],
    needle: ExpressionId,
) -> Option<usize> {
    let mut i = 0usize;
    while i < haystack.len() {
        if expr_is_deterministic_for_grouping(graph, haystack[i])
            && exprs_equal_bound(graph, haystack[i], needle)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_exact_expr_pos(haystack: &[ExpressionId], needle: ExpressionId) -> Option<usize> {
    let mut i = 0usize;
    while i < haystack.len() {
        if haystack[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_last_bound_expr_pos(
    graph: &PlanGraph,
    haystack: &[ExpressionId],
    needle: ExpressionId,
) -> Option<usize> {
    let mut i = haystack.len();
    while i > 0 {
        i -= 1;
        if exprs_equal_bound(graph, haystack[i], needle) {
            return Some(i);
        }
    }
    None
}

fn collect_grouping_set_occurrence_slots(
    graph: &PlanGraph,
    set: &[ExpressionId],
    unique_ids: &mut Vec<ExpressionId>,
) -> Vec<usize> {
    let mut slots = Vec::with_capacity(set.len());
    let mut i = 0usize;
    while i < set.len() {
        let id = set[i];
        let slot = if expr_is_deterministic_for_grouping(graph, id) {
            match find_first_shareable_bound_expr_pos(graph, unique_ids.as_slice(), id) {
                Some(pos) => pos,
                None => {
                    let pos = unique_ids.len();
                    unique_ids.push(id);
                    pos
                }
            }
        } else {
            let pos = unique_ids.len();
            unique_ids.push(id);
            pos
        };
        slots.push(slot);
        i += 1;
    }
    slots
}

fn build_mask_from_slots(num_slots: usize, active_slots: &[usize]) -> Vec<bool> {
    let mut mask = vec![true; num_slots];
    let mut i = 0usize;
    while i < active_slots.len() {
        let pos = active_slots[i];
        if pos < num_slots {
            mask[pos] = false;
        }
        i += 1;
    }
    mask
}

fn resolve_grouping_fn_arg_slots(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
    flat_group_exprs: &[ExpressionId],
    has_grouping_sets: bool,
) -> Vec<Option<Vec<u32>>> {
    let mut out = Vec::with_capacity(aggregates.len());
    let mut i = 0usize;
    while i < aggregates.len() {
        let entry = if has_grouping_sets {
            resolve_one_grouping_fn_slots(graph, aggregates[i], flat_group_exprs)
        } else {
            None
        };
        out.push(entry);
        i += 1;
    }
    out
}

fn resolve_one_grouping_fn_slots(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    flat_group_exprs: &[ExpressionId],
) -> Option<Vec<u32>> {
    let arg_ids = extract_grouping_fn_arg_ids(graph, expr_id)?;
    resolve_arg_ids_to_group_slots(graph, arg_ids.as_slice(), flat_group_exprs)
}

fn extract_grouping_fn_arg_ids(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Vec<ExpressionId>> {
    let (fn_id, arg_ids) = extract_ready_call_fn_and_args(graph, expr_id)?;
    if is_grouping_fn_id(graph, fn_id) {
        Some(arg_ids)
    } else {
        None
    }
}

fn extract_ready_call_fn_and_args(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(sail_plan_core::graph::FunctionId, Vec<ExpressionId>)> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    let mut arg_ids = Vec::with_capacity(call.arguments.len());
    let mut j = 0usize;
    while j < call.arguments.len() {
        arg_ids.push(call.arguments[j].expression);
        j += 1;
    }
    Some((fn_id, arg_ids))
}

fn is_grouping_fn_id(graph: &PlanGraph, fn_id: sail_plan_core::graph::FunctionId) -> bool {
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    if def.kind != FunctionKind::Aggregate {
        return false;
    }
    let Some(name) = graph.symbols().get(def.key.name) else {
        return false;
    };
    name == "grouping" || name == "grouping_id"
}

fn resolve_arg_ids_to_group_slots(
    graph: &PlanGraph,
    arg_ids: &[ExpressionId],
    flat_group_exprs: &[ExpressionId],
) -> Option<Vec<u32>> {
    let mut slots = Vec::with_capacity(arg_ids.len());
    let mut j = 0usize;
    while j < arg_ids.len() {
        let pos = match find_exact_expr_pos(flat_group_exprs, arg_ids[j]) {
            Some(p) => p,
            None => find_last_bound_expr_pos(graph, flat_group_exprs, arg_ids[j])?,
        };
        slots.push(pos as u32);
        j += 1;
    }
    Some(slots)
}
