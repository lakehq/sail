// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::constraint::{ColumnsResolved, WellTyped};
use crate::graph::{
    Attribute, BinaryOperator, ColumnReference, DataType, Deferred, ExchangeDistribution,
    Expression, ExpressionId, ExpressionKind, Field, PlanGraph, PushedFilter, Relation,
    RelationKind, RelationSchema, Schema, SelectItem, TypedValue, UnaryOperator,
};
use crate::rule::Constraint;

impl Constraint for ColumnsResolved {
    fn holds(graph: &PlanGraph) -> bool {
        are_columns_resolved(graph)
    }
}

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
    true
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
                    are_hash_keys_columns_visible(graph, keys.as_slice(), child_schema)
                }
                None => false,
            },
            _ => true,
        },
        RelationKind::SubqueryAlias(_)
        | RelationKind::Empty(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => true,
    }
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
        SelectItem::Wildcard { .. } => false,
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

fn are_hash_keys_columns_visible(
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
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_expression_well_typed(graph, expression) {
            return false;
        }
    }
    true
}

fn is_expression_well_typed(graph: &PlanGraph, expression: &Expression) -> bool {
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
        ExpressionKind::Column(_) | ExpressionKind::FunctionCall(_) => true,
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
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => false,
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
        UnaryOperator::IsNull | UnaryOperator::IsNotNull => {
            *data_type == DataType::Boolean && !field.nullable
        }
        UnaryOperator::IsTrue
        | UnaryOperator::IsNotTrue
        | UnaryOperator::IsFalse
        | UnaryOperator::IsNotFalse => {
            *data_type == DataType::Boolean
                && *child_data_type == DataType::Boolean
                && !field.nullable
        }
        UnaryOperator::Negate => {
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
    match operator {
        BinaryOperator::And | BinaryOperator::Or => {
            *data_type == DataType::Boolean
                && *left_data_type == DataType::Boolean
                && *right_data_type == DataType::Boolean
        }
        BinaryOperator::Equal
        | BinaryOperator::NotEqual
        | BinaryOperator::LessThan
        | BinaryOperator::LessThanOrEqual
        | BinaryOperator::GreaterThan
        | BinaryOperator::GreaterThanOrEqual => {
            *data_type == DataType::Boolean && left_field.data_type == right_field.data_type
        }
        BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom => {
            *data_type == DataType::Boolean
                && !field.nullable
                && left_field.data_type == right_field.data_type
        }
        BinaryOperator::Add
        | BinaryOperator::Subtract
        | BinaryOperator::Multiply
        | BinaryOperator::Divide
        | BinaryOperator::Modulo => {
            left_field.data_type == right_field.data_type && field.data_type == left_field.data_type
        }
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
        RelationKind::Empty(_) => schema.attributes.is_empty(),
        RelationKind::ExchangeWrite(write) => match graph.relation_schema(write.input) {
            Some(child_schema) => schema == child_schema,
            None => false,
        },
        RelationKind::ExchangeRead(read) => match graph.relation_schema(read.producer) {
            Some(producer_schema) => schema.to_schema() == producer_schema.to_schema(),
            None => false,
        },
        RelationKind::FragmentInput(_) => true,
        RelationKind::SubqueryAlias(_) => false,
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
        SelectItem::Wildcard { .. } => false,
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
