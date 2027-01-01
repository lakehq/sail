// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::{
    Attribute, BinaryOperator, BinaryOperatorKind, ColumnReference, Command, DataType, Deferred,
    ExchangeDistribution, Expression, ExpressionId, ExpressionKind, ExpressionScope, Field,
    JoinKeyPair, PlanGraph, PushedFilter, Relation, RelationKind, RelationSchema, RepartitionKind,
    Schema, ScopeInput, ScopedExpression, SelectItem, SortOrderExpression, TypedValue,
    UnaryOperator, WindowItem,
};
use crate::rule::Constraint;

/// Each column refers to a visible input or lexical binding.
pub struct ColumnsResolved;

impl Constraint for ColumnsResolved {
    fn holds(graph: &PlanGraph) -> bool {
        are_columns_resolved(graph)
    }
}

/// Fields, schemas, nullability, collation, and metadata agree.
pub struct WellTyped;

impl Constraint for WellTyped {
    fn holds(graph: &PlanGraph) -> bool {
        is_well_typed(graph)
    }
}

/// Checks that every column in reachable expressions refers to a visible input attribute.
pub fn are_columns_resolved(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !are_relation_columns_resolved(graph, relation) {
            return false;
        }
    }
    are_command_columns_resolved(graph)
}

pub(crate) fn is_command_expressions_skipped(command: &Command) -> bool {
    command.is_skipped_if_exists_check_constraint()
}

fn append_relation_schema_attributes(dst: &mut Vec<Attribute>, src: &RelationSchema) {
    crate::graph::remap::append_cloned(dst, src.attributes.as_slice());
}

fn resolve_command_scope_input(
    graph: &PlanGraph,
    command: &Command,
    input: ScopeInput,
) -> Option<RelationSchema> {
    match input {
        ScopeInput::Relation(rel_id) => graph.relation_schema(rel_id).cloned(),
        ScopeInput::Schema { index, .. } => {
            let idx = index as usize;
            if idx < command.schema_bindings.len() {
                Some(command.schema_bindings[idx].schema.clone())
            } else {
                None
            }
        }
    }
}

pub(crate) fn resolve_command_scope_schema(
    graph: &PlanGraph,
    command: &Command,
    scope: &ExpressionScope,
) -> Option<RelationSchema> {
    if scope.inputs.is_empty() {
        return Some(RelationSchema::new(Vec::new()));
    }
    let mut combined = Vec::new();
    let mut i = 0usize;
    while i < scope.inputs.len() {
        let part = resolve_command_scope_input(graph, command, scope.inputs[i])?;
        append_relation_schema_attributes(&mut combined, &part);
        i += 1;
    }
    Some(RelationSchema::new(combined))
}

fn are_single_command_columns_resolved(graph: &PlanGraph, command: &Command) -> bool {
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
                are_expression_columns_visible(graph, items[i].expression, &active_schema)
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

fn are_command_columns_resolved(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_commands();
    let commands = graph.commands();
    let mut i = 0usize;
    let mut ok = true;
    while i < commands.len() {
        if i < reachable.len()
            && reachable[i]
            && !are_single_command_columns_resolved(graph, &commands[i])
        {
            ok = false;
        }
        i += 1;
    }
    ok
}

/// Checks that all reachable expressions and relations have consistent fields, schemas, types,
/// nullability, and metadata.
pub fn is_well_typed(graph: &PlanGraph) -> bool {
    graph.is_valid_storage() && are_expressions_well_typed(graph) && are_relations_well_typed(graph)
}

pub(crate) fn are_pushed_filters_boolean(graph: &PlanGraph, filters: &[PushedFilter]) -> bool {
    for filter in filters {
        if !is_boolean_expression(graph, filter.expression) {
            return false;
        }
    }
    true
}

fn are_relation_columns_resolved(graph: &PlanGraph, relation: &Relation) -> bool {
    if !relation.schema.is_ready() {
        return false;
    }
    match &relation.kind {
        RelationKind::Filter(filter) => match graph.relation_schema(filter.input) {
            Some(child_schema) => {
                are_expression_columns_visible(graph, filter.predicate, child_schema)
            }
            None => false,
        },
        RelationKind::Project(project) => match graph.relation_schema(project.input) {
            Some(child_schema) => {
                are_project_items_columns_visible(graph, project.items.as_slice(), child_schema)
            }
            None => false,
        },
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
            if !are_join_keys_columns_visible(
                graph,
                condition.equi_keys.as_slice(),
                left_schema,
                right_schema,
            ) {
                return false;
            }
            match condition.filter {
                Some(filter) => {
                    are_expression_columns_visible_in_two(graph, filter, left_schema, right_schema)
                }
                None => true,
            }
        }
        RelationKind::Aggregate(agg) => {
            let Some(child_schema) = graph.relation_schema(agg.input) else {
                return false;
            };
            are_expression_list_columns_visible(graph, agg.grouping.as_slice(), child_schema)
                && are_expression_list_columns_visible(
                    graph,
                    agg.aggregates.as_slice(),
                    child_schema,
                )
        }
        RelationKind::Window(window) => {
            let Some(child_schema) = graph.relation_schema(window.input) else {
                return false;
            };
            are_window_items_columns_visible(graph, window.items.as_slice(), child_schema)
        }
        RelationKind::PartitionedTopK(top_k) => {
            let Some(child_schema) = graph.relation_schema(top_k.input) else {
                return false;
            };
            are_expression_list_columns_visible(graph, top_k.partition_by.as_slice(), child_schema)
                && are_sort_orders_columns_visible(graph, top_k.order_by.as_slice(), child_schema)
        }
        RelationKind::Sort(sort) => {
            let Some(child_schema) = graph.relation_schema(sort.input) else {
                return false;
            };
            are_sort_orders_columns_visible(graph, sort.order.as_slice(), child_schema)
        }
        RelationKind::OutputRequirement(req) => {
            let Some(child_schema) = graph.relation_schema(req.input) else {
                return false;
            };
            are_sort_orders_columns_visible(graph, req.ordering.as_slice(), child_schema)
        }
        RelationKind::Distinct(distinct) => {
            let Some(child_schema) = graph.relation_schema(distinct.input) else {
                return false;
            };
            match &distinct.on_expressions {
                Some(on_expressions) => are_expression_list_columns_visible(
                    graph,
                    on_expressions.as_slice(),
                    child_schema,
                ),
                None => true,
            }
        }
        RelationKind::Generate(generate) => {
            let Some(child_schema) = graph.relation_schema(generate.input) else {
                return false;
            };
            are_expression_columns_visible(graph, generate.generator, child_schema)
        }
        RelationKind::Repartition(repartition) => match &repartition.kind {
            RepartitionKind::Hash(exprs)
            | RepartitionKind::OptimizerHash { keys: exprs, .. }
            | RepartitionKind::KeyDistribution(exprs) => {
                let Some(child_schema) = graph.relation_schema(repartition.input) else {
                    return false;
                };
                are_expression_list_columns_visible(graph, exprs.as_slice(), child_schema)
            }
            RepartitionKind::Range { order }
            | RepartitionKind::SortPreservingMerge { order, .. } => {
                let Some(child_schema) = graph.relation_schema(repartition.input) else {
                    return false;
                };
                are_sort_orders_columns_visible(graph, order.as_slice(), child_schema)
            }
            RepartitionKind::RoundRobin
            | RepartitionKind::Coalesce
            | RepartitionKind::OptimizerRoundRobin
            | RepartitionKind::LoweredCoalesce
            | RepartitionKind::Single { .. } => true,
        },
        RelationKind::Values(values) => {
            let empty_schema = RelationSchema::new(Vec::new());
            are_value_rows_columns_visible(graph, values.rows.as_slice(), &empty_schema)
        }
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Pending(_) => true,
            Deferred::Ready(read) => match scan.source {
                Deferred::Ready(source_id) => match graph.resources().source(source_id) {
                    Some(source) => are_pushed_filters_columns_resolved(
                        graph,
                        read.pushed_filters.as_slice(),
                        source.schema.fields.len(),
                    ),
                    None => false,
                },
                Deferred::Pending(_) => false,
            },
        },
        RelationKind::ExchangeWrite(write) => match &write.distribution {
            ExchangeDistribution::Hash { keys, .. } => match graph.relation_schema(write.input) {
                Some(child_schema) => {
                    are_expression_list_columns_visible(graph, keys.as_slice(), child_schema)
                }
                None => false,
            },
            _ => true,
        },
        RelationKind::LateralJoin(join) => {
            let Some(left_schema) = graph.relation_schema(join.left) else {
                return false;
            };
            let Some(right_schema) = graph.relation_schema(join.right) else {
                return false;
            };
            if let Some(cond) = join.condition {
                are_expression_columns_visible_in_two(graph, cond, left_schema, right_schema)
            } else {
                true
            }
        }
        RelationKind::SeededRandom(node) => match graph.relation_schema(node.input) {
            Some(child_schema) => {
                are_seeded_random_columns_visible(graph, node.columns.as_slice(), child_schema)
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
        kind if kind.is_surface_syntax() => false,
        _ => false,
    }
}

fn are_seeded_random_columns_visible(
    graph: &PlanGraph,
    columns: &[crate::graph::SeededRandomColumn],
    child_schema: &RelationSchema,
) -> bool {
    let mut i = 0usize;
    while i < columns.len() {
        if !are_expression_columns_visible(graph, columns[i].expression, child_schema) {
            return false;
        }
        i += 1;
    }
    true
}

fn are_join_keys_columns_visible(
    graph: &PlanGraph,
    keys: &[JoinKeyPair],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> bool {
    for pair in keys {
        if !are_expression_columns_visible(graph, pair.left, left_schema)
            || !are_expression_columns_visible(graph, pair.right, right_schema)
        {
            return false;
        }
    }
    true
}

fn are_window_items_columns_visible(
    graph: &PlanGraph,
    items: &[WindowItem],
    child_schema: &RelationSchema,
) -> bool {
    for item in items {
        if !are_expression_columns_visible(graph, item.expression, child_schema) {
            return false;
        }
    }
    true
}

fn are_sort_orders_columns_visible(
    graph: &PlanGraph,
    orders: &[SortOrderExpression],
    child_schema: &RelationSchema,
) -> bool {
    for order in orders {
        if !are_expression_columns_visible(graph, order.expression, child_schema) {
            return false;
        }
    }
    true
}

fn are_value_rows_columns_visible(
    graph: &PlanGraph,
    rows: &[Vec<ExpressionId>],
    empty_schema: &RelationSchema,
) -> bool {
    for row in rows {
        if !are_expression_list_columns_visible(graph, row.as_slice(), empty_schema) {
            return false;
        }
    }
    true
}

fn are_project_items_columns_visible(
    graph: &PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
) -> bool {
    for item in items {
        if !are_select_item_columns_visible(graph, item, child_schema) {
            return false;
        }
    }
    true
}

fn are_select_item_columns_visible(
    graph: &PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
) -> bool {
    match item {
        SelectItem::Expression { expression, .. } => {
            are_expression_columns_visible(graph, *expression, child_schema)
        }
        SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => false,
    }
}

fn are_pushed_filters_columns_resolved(
    graph: &PlanGraph,
    filters: &[PushedFilter],
    source_field_count: usize,
) -> bool {
    for filter in filters {
        if !are_expression_columns_resolved_for_source(graph, filter.expression, source_field_count)
        {
            return false;
        }
    }
    true
}

fn are_expression_list_columns_visible(
    graph: &PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> bool {
    for &key in keys {
        if !are_expression_columns_visible(graph, key, child_schema) {
            return false;
        }
    }
    true
}

fn are_expression_columns_visible(
    graph: &PlanGraph,
    root: ExpressionId,
    input: &RelationSchema,
) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(_) => return false,
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    if input.find_attribute(*attribute_id).is_none() {
                        return false;
                    }
                }
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn are_expression_columns_visible_in_two(
    graph: &PlanGraph,
    root: ExpressionId,
    left: &RelationSchema,
    right: &RelationSchema,
) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(_) => return false,
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    if left.find_attribute(*attribute_id).is_none()
                        && right.find_attribute(*attribute_id).is_none()
                    {
                        return false;
                    }
                }
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn are_expression_columns_resolved_for_source(
    graph: &PlanGraph,
    root: ExpressionId,
    source_field_count: usize,
) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(_) => return false,
                ColumnReference::Resolved(_) => {}
                ColumnReference::Bound { slot, .. } => {
                    if slot.input.0 != 0 || (slot.position as usize) >= source_field_count {
                        return false;
                    }
                }
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn are_expressions_well_typed(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_analyzed_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_expression_well_typed(graph, expression) {
            return false;
        }
    }
    true
}

fn is_expression_well_typed(graph: &PlanGraph, expression: &Expression) -> bool {
    if expression.is_surface_syntax() {
        return false;
    }
    let Some(field) = expression.field.as_ready() else {
        return false;
    };
    if !expression.properties.is_ready() {
        return false;
    }
    let Some(data_type) = graph.data_type(field.data_type) else {
        return false;
    };
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => is_literal_well_typed(typed_value, field),
        ExpressionKind::Column(_)
        | ExpressionKind::OuterReference { .. }
        | ExpressionKind::FunctionCall(_)
        | ExpressionKind::Case(_)
        | ExpressionKind::InList(_)
        | ExpressionKind::Like(_)
        | ExpressionKind::GetStructField(_)
        | ExpressionKind::ExtractValue { .. }
        | ExpressionKind::UpdateFields(_)
        | ExpressionKind::Window(_)
        | ExpressionKind::Lambda(_)
        | ExpressionKind::LambdaVariable { .. }
        | ExpressionKind::GroupingSet(_)
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::Wildcard { .. }
        | ExpressionKind::DefaultColumnValue
        | ExpressionKind::TableArgument { .. } => true,
        ExpressionKind::Unary {
            operator,
            expression: child_id,
        } => is_unary_well_typed(graph, *operator, *child_id, field, data_type),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => is_binary_well_typed(graph, *operator, *left, *right, field, data_type),
        ExpressionKind::Cast(cast) => field.data_type == cast.target_type,
        _ => false,
    }
}

fn is_literal_well_typed(typed_value: &TypedValue, field: &Field) -> bool {
    if typed_value.data_type != field.data_type {
        return false;
    }
    match typed_value.value {
        None => field.nullable,
        Some(_) => true,
    }
}

fn is_unary_well_typed(
    graph: &PlanGraph,
    operator: UnaryOperator,
    child_id: ExpressionId,
    field: &Field,
    data_type: &DataType,
) -> bool {
    let Some(child_field) = graph.expression_field(child_id) else {
        return false;
    };
    let Some(child_data_type) = graph.data_type(child_field.data_type) else {
        return false;
    };
    match operator {
        UnaryOperator::Not => {
            *data_type == DataType::Boolean
                && *child_data_type == DataType::Boolean
                && field.nullable == child_field.nullable
        }
        UnaryOperator::IsNull
        | UnaryOperator::IsNotNull
        | UnaryOperator::IsUnknown
        | UnaryOperator::IsNotUnknown => *data_type == DataType::Boolean && !field.nullable,
        UnaryOperator::IsTrue
        | UnaryOperator::IsNotTrue
        | UnaryOperator::IsFalse
        | UnaryOperator::IsNotFalse => {
            *data_type == DataType::Boolean
                && *child_data_type == DataType::Boolean
                && !field.nullable
        }
        UnaryOperator::Negate | UnaryOperator::BitwiseNot => {
            field.data_type == child_field.data_type && field.nullable == child_field.nullable
        }
    }
}

fn is_binary_well_typed(
    graph: &PlanGraph,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    field: &Field,
    data_type: &DataType,
) -> bool {
    let Some(left_field) = graph.expression_field(left) else {
        return false;
    };
    let Some(right_field) = graph.expression_field(right) else {
        return false;
    };
    let Some(left_data_type) = graph.data_type(left_field.data_type) else {
        return false;
    };
    let Some(right_data_type) = graph.data_type(right_field.data_type) else {
        return false;
    };
    match operator.kind() {
        BinaryOperatorKind::Logical => {
            *data_type == DataType::Boolean
                && *left_data_type == DataType::Boolean
                && *right_data_type == DataType::Boolean
        }
        BinaryOperatorKind::Comparison => {
            *data_type == DataType::Boolean && left_field.data_type == right_field.data_type
        }
        BinaryOperatorKind::NullSafeComparison => {
            *data_type == DataType::Boolean
                && !field.nullable
                && left_field.data_type == right_field.data_type
        }
        BinaryOperatorKind::Arithmetic => {
            // Decimal, temporal, and interval arithmetic may produce a result type distinct from
            // the input types (e.g. Date32 + Interval -> Timestamp, Decimal precision scaling).
            true
        }
        BinaryOperatorKind::Bitwise | BinaryOperatorKind::StringConcat => true,
        BinaryOperatorKind::Regex => *data_type == DataType::Boolean,
    }
}

fn are_relations_well_typed(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_relation_well_typed(graph, relation) {
            return false;
        }
    }
    true
}

fn is_relation_well_typed(graph: &PlanGraph, relation: &Relation) -> bool {
    if relation.kind.is_surface_syntax() {
        return false;
    }
    let Some(schema) = relation.schema.as_ready() else {
        return false;
    };
    match &relation.kind {
        RelationKind::Filter(filter) => {
            let Some(child_schema) = graph.relation_schema(filter.input) else {
                return false;
            };
            if schema != child_schema {
                return false;
            }
            is_boolean_expression(graph, filter.predicate)
        }
        RelationKind::Project(project) => {
            are_project_items_well_typed(graph, project.items.as_slice(), schema)
        }
        RelationKind::Scan(scan) => match scan.source {
            Deferred::Pending(_) => true,
            Deferred::Ready(source_id) => {
                let Some(source) = graph.resources().source(source_id) else {
                    return false;
                };
                match &scan.read {
                    Deferred::Pending(_) => {
                        are_schema_fields_matching(schema, &source.schema, None)
                    }
                    Deferred::Ready(read) => {
                        let projection = read.projection.as_deref();
                        are_schema_fields_matching(schema, &source.schema, projection)
                            && are_pushed_filters_boolean(graph, read.pushed_filters.as_slice())
                    }
                }
            }
        },
        RelationKind::Join(join) => {
            let Deferred::Ready(cond) = &join.condition else {
                return false;
            };
            if let Some(filter) = cond.filter
                && !is_boolean_expression(graph, filter)
            {
                return false;
            }
            true
        }
        RelationKind::Empty(empty) => !empty.produce_one_row || schema.attributes.is_empty(),
        RelationKind::ExchangeWrite(write) => match graph.relation_schema(write.input) {
            Some(child_schema) => schema == child_schema,
            None => false,
        },
        RelationKind::ExchangeRead(read) => match graph.relation_schema(read.producer) {
            Some(producer_schema) => schema.to_schema() == producer_schema.to_schema(),
            None => false,
        },
        RelationKind::Aggregate(_)
        | RelationKind::Window(_)
        | RelationKind::PartitionedTopK(_)
        | RelationKind::Sort(_)
        | RelationKind::Limit(_)
        | RelationKind::LocalLimit(_)
        | RelationKind::Distinct(_)
        | RelationKind::SetOperation(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Generate(_)
        | RelationKind::LateralJoin(_)
        | RelationKind::Repartition(_)
        | RelationKind::Buffer(_)
        | RelationKind::Cooperative(_)
        | RelationKind::OutputRequirement(_)
        | RelationKind::Sample(_)
        | RelationKind::Tail(_)
        | RelationKind::MonotonicId(_)
        | RelationKind::SparkPartitionId(_)
        | RelationKind::SeededRandom(_)
        | RelationKind::SchemaPivot(_)
        | RelationKind::Extension(_)
        | RelationKind::SharedCteRef(_)
        | RelationKind::FragmentInput(_) => true,
        _ => false,
    }
}

fn is_boolean_expression(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(id) else {
        return false;
    };
    matches!(graph.data_type(field.data_type), Some(DataType::Boolean))
}

fn are_project_items_well_typed(
    graph: &PlanGraph,
    items: &[SelectItem],
    schema: &RelationSchema,
) -> bool {
    if items.len() != schema.attributes.len() {
        return false;
    }
    for (i, item) in items.iter().enumerate() {
        if !is_project_item_well_typed(graph, item, &schema.attributes[i]) {
            return false;
        }
    }
    true
}

fn is_project_item_well_typed(graph: &PlanGraph, item: &SelectItem, output: &Attribute) -> bool {
    match item {
        SelectItem::Expression { expression, .. } => match graph.expression_field(*expression) {
            Some(field) => {
                output.field.data_type == field.data_type && output.field.nullable == field.nullable
            }
            None => false,
        },
        SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => false,
    }
}

fn are_schema_fields_matching(
    relation_schema: &RelationSchema,
    source_schema: &Schema,
    projection: Option<&[u32]>,
) -> bool {
    if relation_schema.metadata != source_schema.metadata {
        return false;
    }
    match projection {
        None => are_all_schema_fields_matching(relation_schema, source_schema),
        Some(indices) => {
            are_projected_schema_fields_matching(relation_schema, source_schema, indices)
        }
    }
}

fn are_all_schema_fields_matching(
    relation_schema: &RelationSchema,
    source_schema: &Schema,
) -> bool {
    if relation_schema.attributes.len() != source_schema.fields.len() {
        return false;
    }
    for (i, attribute) in relation_schema.attributes.iter().enumerate() {
        if attribute.field != source_schema.fields[i] {
            return false;
        }
    }
    true
}

fn are_projected_schema_fields_matching(
    relation_schema: &RelationSchema,
    source_schema: &Schema,
    indices: &[u32],
) -> bool {
    if relation_schema.attributes.len() != indices.len() {
        return false;
    }
    for (i, &position) in indices.iter().enumerate() {
        let Some(source_field) = source_schema.fields.get(position as usize) else {
            return false;
        };
        if relation_schema.attributes[i].field != *source_field {
            return false;
        }
    }
    true
}
