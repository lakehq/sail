// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::constraint::typing::{is_command_expressions_skipped, resolve_command_scope_schema};
use crate::graph::{
    ColumnReference, Command, Deferred, ExchangeDistribution, ExpressionId, ExpressionKind,
    JoinKeyPair, PlanGraph, PushedFilter, Relation, RelationKind, RelationSchema, RepartitionKind,
    Schema, ScopedExpression, SelectItem, SortOrderExpression, WindowItem,
};
use crate::rule::Constraint;

/// Every physical reference identifies the correct input index, position, and field.
pub struct ColumnSlotsBound;

impl Constraint for ColumnSlotsBound {
    fn holds(graph: &PlanGraph) -> bool {
        are_column_slots_bound(graph)
    }
}

/// Checks that every physical column reference is bound to the exact input index, position,
/// attribute identity, and field type and nullability.
pub fn are_column_slots_bound(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !are_relation_slots_bound(graph, relation) {
            return false;
        }
    }
    are_command_slots_bound(graph)
}

fn are_single_command_slots_bound(graph: &PlanGraph, command: &Command) -> bool {
    if is_command_expressions_skipped(command) {
        return true;
    }
    let mut items: Vec<ScopedExpression> = Vec::new();
    command.push_scoped_expressions(&mut items);
    let mut i = 0usize;
    let mut ok = true;
    while i < items.len() {
        let item_ok = match resolve_command_scope_schema(graph, command, &items[i].scope) {
            Some(active_schema) => {
                is_expression_bound_to_relation(graph, items[i].expression, &active_schema)
            }
            None => false,
        };
        if !item_ok {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn are_command_slots_bound(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_commands();
    let commands = graph.commands();
    let mut i = 0usize;
    let mut ok = true;
    while i < commands.len() {
        if i < reachable.len()
            && reachable[i]
            && !are_single_command_slots_bound(graph, &commands[i])
        {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn are_relation_slots_bound(graph: &PlanGraph, relation: &Relation) -> bool {
    if relation.kind.is_surface_syntax() {
        return false;
    }
    match &relation.kind {
        RelationKind::Filter(filter) => {
            let Some(child_schema) = graph.relation_schema(filter.input) else {
                return false;
            };
            is_expression_bound_to_relation(graph, filter.predicate, child_schema)
        }
        RelationKind::Project(project) => {
            let Some(child_schema) = graph.relation_schema(project.input) else {
                return false;
            };
            are_project_items_bound(graph, project.items.as_slice(), child_schema)
        }
        RelationKind::Join(join) => {
            let Some(left_schema) = graph.relation_schema(join.left) else {
                return false;
            };
            let Some(right_schema) = graph.relation_schema(join.right) else {
                return false;
            };
            let Deferred::Ready(condition) = &join.condition else {
                return false;
            };
            if !are_join_keys_bound(
                graph,
                condition.equi_keys.as_slice(),
                left_schema,
                right_schema,
            ) {
                return false;
            }
            match condition.filter {
                Some(filter) => {
                    is_expression_bound_to_two_relations(graph, filter, left_schema, right_schema)
                }
                None => true,
            }
        }
        RelationKind::Aggregate(agg) => {
            let Some(child_schema) = graph.relation_schema(agg.input) else {
                return false;
            };
            let Some(mapping) = &agg.slot_mapping else {
                return false;
            };
            are_expression_list_bound(graph, agg.grouping.as_slice(), child_schema)
                && are_expression_list_bound(graph, agg.aggregates.as_slice(), child_schema)
                && are_expression_list_bound(
                    graph,
                    mapping.flat_group_expressions.as_slice(),
                    child_schema,
                )
        }
        RelationKind::Window(window) => {
            let Some(child_schema) = graph.relation_schema(window.input) else {
                return false;
            };
            are_window_items_bound(graph, window.items.as_slice(), child_schema)
        }
        RelationKind::PartitionedTopK(top_k) => {
            let Some(child_schema) = graph.relation_schema(top_k.input) else {
                return false;
            };
            are_expression_list_bound(graph, top_k.partition_by.as_slice(), child_schema)
                && are_sort_orders_bound(graph, top_k.order_by.as_slice(), child_schema)
        }
        RelationKind::Sort(sort) => {
            let Some(child_schema) = graph.relation_schema(sort.input) else {
                return false;
            };
            are_sort_orders_bound(graph, sort.order.as_slice(), child_schema)
        }
        RelationKind::Distinct(distinct) => {
            let Some(child_schema) = graph.relation_schema(distinct.input) else {
                return false;
            };
            match &distinct.on_expressions {
                Some(exprs) => are_expression_list_bound(graph, exprs.as_slice(), child_schema),
                None => true,
            }
        }
        RelationKind::Generate(generate) => {
            let Some(child_schema) = graph.relation_schema(generate.input) else {
                return false;
            };
            is_expression_bound_to_relation(graph, generate.generator, child_schema)
        }
        RelationKind::Repartition(repartition) => match &repartition.kind {
            RepartitionKind::Hash(exprs)
            | RepartitionKind::OptimizerHash { keys: exprs, .. }
            | RepartitionKind::KeyDistribution(exprs) => {
                let Some(child_schema) = graph.relation_schema(repartition.input) else {
                    return false;
                };
                are_expression_list_bound(graph, exprs.as_slice(), child_schema)
            }
            RepartitionKind::Range { order }
            | RepartitionKind::SortPreservingMerge { order, .. } => {
                let Some(child_schema) = graph.relation_schema(repartition.input) else {
                    return false;
                };
                are_sort_orders_bound(graph, order.as_slice(), child_schema)
            }
            RepartitionKind::RoundRobin
            | RepartitionKind::Coalesce
            | RepartitionKind::OptimizerRoundRobin
            | RepartitionKind::LoweredCoalesce
            | RepartitionKind::Single { .. } => true,
        },
        RelationKind::Values(values) => {
            let empty_schema = RelationSchema::new(Vec::new());
            are_value_rows_bound(graph, values.rows.as_slice(), &empty_schema)
        }
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Pending(_) => true,
            Deferred::Ready(read) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return false;
                };
                let Some(source) = graph.resources().source(source_id) else {
                    return false;
                };
                are_pushed_filters_bound(graph, read.pushed_filters.as_slice(), &source.schema)
            }
        },
        RelationKind::ExchangeWrite(write) => match &write.distribution {
            ExchangeDistribution::Hash { keys, .. } => {
                let Some(child_schema) = graph.relation_schema(write.input) else {
                    return false;
                };
                are_expression_list_bound(graph, keys.as_slice(), child_schema)
            }
            _ => true,
        },
        RelationKind::SeededRandom(node) => match graph.relation_schema(node.input) {
            Some(child_schema) => {
                are_seeded_random_columns_bound(graph, node.columns.as_slice(), child_schema)
            }
            None => false,
        },
        RelationKind::Limit(_)
        | RelationKind::LocalLimit(_)
        | RelationKind::Buffer(_)
        | RelationKind::Cooperative(_)
        | RelationKind::SetOperation(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::Sample(_)
        | RelationKind::Tail(_)
        | RelationKind::MonotonicId(_)
        | RelationKind::SparkPartitionId(_)
        | RelationKind::SchemaPivot(_)
        | RelationKind::Extension(_)
        | RelationKind::SharedCteRef(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => true,
        _ => false,
    }
}

fn are_seeded_random_columns_bound(
    graph: &PlanGraph,
    columns: &[crate::graph::SeededRandomColumn],
    child_schema: &RelationSchema,
) -> bool {
    let mut i = 0usize;
    while i < columns.len() {
        if !is_expression_bound_to_relation(graph, columns[i].expression, child_schema) {
            return false;
        }
        i += 1;
    }
    true
}

fn are_join_keys_bound(
    graph: &PlanGraph,
    keys: &[JoinKeyPair],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> bool {
    for pair in keys {
        if !is_expression_bound_to_relation(graph, pair.left, left_schema)
            || !is_expression_bound_to_relation(graph, pair.right, right_schema)
        {
            return false;
        }
    }
    true
}

fn are_window_items_bound(
    graph: &PlanGraph,
    items: &[WindowItem],
    child_schema: &RelationSchema,
) -> bool {
    for item in items {
        if !is_expression_bound_to_relation(graph, item.expression, child_schema) {
            return false;
        }
    }
    true
}

fn are_sort_orders_bound(
    graph: &PlanGraph,
    orders: &[SortOrderExpression],
    child_schema: &RelationSchema,
) -> bool {
    for order in orders {
        if !is_expression_bound_to_relation(graph, order.expression, child_schema) {
            return false;
        }
    }
    true
}

fn are_value_rows_bound(
    graph: &PlanGraph,
    rows: &[Vec<ExpressionId>],
    empty_schema: &RelationSchema,
) -> bool {
    for row in rows {
        if !are_expression_list_bound(graph, row.as_slice(), empty_schema) {
            return false;
        }
    }
    true
}

fn are_project_items_bound(
    graph: &PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
) -> bool {
    for item in items {
        if !is_select_item_bound(graph, item, child_schema) {
            return false;
        }
    }
    true
}

fn is_select_item_bound(
    graph: &PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
) -> bool {
    match item {
        SelectItem::Expression { expression, .. } => {
            is_expression_bound_to_relation(graph, *expression, child_schema)
        }
        SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => false,
    }
}

fn are_pushed_filters_bound(
    graph: &PlanGraph,
    filters: &[PushedFilter],
    source_schema: &Schema,
) -> bool {
    for filter in filters {
        if !is_expression_bound_to_source(graph, filter.expression, source_schema) {
            return false;
        }
    }
    true
}

fn are_expression_list_bound(
    graph: &PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> bool {
    for &key in keys {
        if !is_expression_bound_to_relation(graph, key, child_schema) {
            return false;
        }
    }
    true
}

fn is_expression_bound_to_relation(
    graph: &PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        if expression.is_surface_syntax() {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Bound { attribute, slot } => {
                    let position = slot.position as usize;
                    if slot.input.0 != 0 {
                        return false;
                    }
                    let Some(child_attribute) = child_schema.attributes.get(position) else {
                        return false;
                    };
                    let Some(field) = expression.field.as_ready() else {
                        return false;
                    };
                    if child_attribute.id != *attribute
                        || child_attribute.field.data_type != field.data_type
                        || child_attribute.field.nullable != field.nullable
                    {
                        return false;
                    }
                }
                ColumnReference::Unresolved(_) | ColumnReference::Resolved(_) => return false,
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn is_expression_bound_to_two_relations(
    graph: &PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        if expression.is_surface_syntax() {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Bound { attribute, slot } => {
                    let position = slot.position as usize;
                    let schema = if slot.input.0 == 0 {
                        left_schema
                    } else if slot.input.0 == 1 {
                        right_schema
                    } else {
                        return false;
                    };
                    let Some(child_attribute) = schema.attributes.get(position) else {
                        return false;
                    };
                    let Some(field) = expression.field.as_ready() else {
                        return false;
                    };
                    if child_attribute.id != *attribute
                        || child_attribute.field.data_type != field.data_type
                        || child_attribute.field.nullable != field.nullable
                    {
                        return false;
                    }
                }
                ColumnReference::Unresolved(_) | ColumnReference::Resolved(_) => return false,
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn is_expression_bound_to_source(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        if expression.is_surface_syntax() {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Bound { slot, .. } => {
                    let position = slot.position as usize;
                    if slot.input.0 != 0 {
                        return false;
                    }
                    let Some(source_field) = source_schema.fields.get(position) else {
                        return false;
                    };
                    let Some(field) = expression.field.as_ready() else {
                        return false;
                    };
                    if source_field.data_type != field.data_type
                        || source_field.nullable != field.nullable
                    {
                        return false;
                    }
                }
                ColumnReference::Unresolved(_) | ColumnReference::Resolved(_) => return false,
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}
