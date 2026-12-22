// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::data_type::{Attribute, DataType, Field, RelationSchema, Schema};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    BinaryOperator, ColumnReference, Expression, ExpressionKind, SelectItem, UnaryOperator,
};
use crate::graph::id::ExpressionId;
use crate::graph::relation::{ExchangeDistribution, PushedFilter, Relation, RelationKind};
use crate::graph::value::TypedValue;

fn select_item_columns_visible(
    graph: &PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
) -> bool {
    match item {
        SelectItem::Expression { expr, .. } => {
            expression_columns_visible(graph, *expr, child_schema)
        }
        SelectItem::Wildcard { .. } => false,
    }
}

fn project_items_columns_visible(
    graph: &PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
) -> bool {
    for item in items {
        if !select_item_columns_visible(graph, item, child_schema) {
            return false;
        }
    }
    true
}

fn pushed_filters_columns_resolved(
    graph: &PlanGraph,
    filters: &[PushedFilter],
    source_field_count: usize,
) -> bool {
    for filter in filters {
        if !expression_columns_resolved_for_source(graph, filter.expr, source_field_count) {
            return false;
        }
    }
    true
}

fn hash_keys_columns_visible(
    graph: &PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> bool {
    for &key in keys {
        if !expression_columns_visible(graph, key, child_schema) {
            return false;
        }
    }
    true
}

fn relation_columns_resolved(graph: &PlanGraph, relation: &Relation) -> bool {
    if !relation.schema.is_ready() {
        return false;
    }
    match &relation.kind {
        RelationKind::Filter(filter) => match graph.relation_schema(filter.input) {
            Some(child_schema) => expression_columns_visible(graph, filter.predicate, child_schema),
            None => false,
        },
        RelationKind::Project(project) => match graph.relation_schema(project.input) {
            Some(child_schema) => {
                project_items_columns_visible(graph, project.items.as_slice(), child_schema)
            }
            None => false,
        },
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Pending(_) => true,
            Deferred::Ready(read) => match scan.source {
                Deferred::Ready(source_id) => match graph.resources().source(source_id) {
                    Some(source) => pushed_filters_columns_resolved(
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
                    hash_keys_columns_visible(graph, keys.as_slice(), child_schema)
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

/// Checks that every column in reachable expressions refers to a visible input attribute.
pub fn columns_resolved(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_columns_resolved(graph, relation) {
            return false;
        }
    }
    true
}

fn expression_columns_visible(
    graph: &PlanGraph,
    root: ExpressionId,
    input: &RelationSchema,
) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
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
                    if input.attribute(*attribute_id).is_none() {
                        return false;
                    }
                }
            },
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn expression_columns_resolved_for_source(
    graph: &PlanGraph,
    root: ExpressionId,
    source_field_count: usize,
) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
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

fn unary_well_typed(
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

fn binary_well_typed(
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
        BinaryOperator::Eq
        | BinaryOperator::NotEq
        | BinaryOperator::Lt
        | BinaryOperator::LtEq
        | BinaryOperator::Gt
        | BinaryOperator::GtEq => {
            *data_type == DataType::Boolean && left_field.data_type == right_field.data_type
        }
        BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom => {
            *data_type == DataType::Boolean
                && !field.nullable
                && left_field.data_type == right_field.data_type
        }
        BinaryOperator::Add
        | BinaryOperator::Sub
        | BinaryOperator::Mul
        | BinaryOperator::Div
        | BinaryOperator::Mod => {
            left_field.data_type == right_field.data_type && field.data_type == left_field.data_type
        }
    }
}

fn literal_well_typed(typed_value: &TypedValue, field: &Field) -> bool {
    if typed_value.data_type != field.data_type {
        return false;
    }
    match typed_value.value {
        None => field.nullable,
        Some(_) => true,
    }
}

fn expression_well_typed(graph: &PlanGraph, expression: &Expression) -> bool {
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
        ExpressionKind::Literal(typed_value) => literal_well_typed(typed_value, field),
        ExpressionKind::Column(_) | ExpressionKind::FunctionCall(_) => true,
        ExpressionKind::Unary { op, expr: child_id } => {
            unary_well_typed(graph, *op, *child_id, field, data_type)
        }
        ExpressionKind::Binary { op, left, right } => {
            binary_well_typed(graph, *op, *left, *right, field, data_type)
        }
        ExpressionKind::Cast(cast) => field.data_type == cast.target_type,
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => false,
    }
}

fn project_item_well_typed(graph: &PlanGraph, item: &SelectItem, output: &Attribute) -> bool {
    match item {
        SelectItem::Expression { expr, .. } => match graph.expression_field(*expr) {
            Some(field) => {
                output.field.data_type == field.data_type && output.field.nullable == field.nullable
            }
            None => false,
        },
        SelectItem::Wildcard { .. } => false,
    }
}

fn project_items_well_typed(
    graph: &PlanGraph,
    items: &[SelectItem],
    schema: &RelationSchema,
) -> bool {
    if items.len() != schema.attributes.len() {
        return false;
    }
    for (i, item) in items.iter().enumerate() {
        if !project_item_well_typed(graph, item, &schema.attributes[i]) {
            return false;
        }
    }
    true
}

fn expression_is_boolean(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(id) else {
        return false;
    };
    matches!(graph.data_type(field.data_type), Some(DataType::Boolean))
}

pub(crate) fn pushed_filters_boolean(graph: &PlanGraph, filters: &[PushedFilter]) -> bool {
    for filter in filters {
        if !expression_is_boolean(graph, filter.expr) {
            return false;
        }
    }
    true
}

fn relation_well_typed(graph: &PlanGraph, relation: &Relation) -> bool {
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
            expression_is_boolean(graph, filter.predicate)
        }
        RelationKind::Project(project) => {
            project_items_well_typed(graph, project.items.as_slice(), schema)
        }
        RelationKind::Scan(scan) => match scan.source {
            Deferred::Pending(_) => true,
            Deferred::Ready(source_id) => {
                let Some(source) = graph.resources().source(source_id) else {
                    return false;
                };
                match &scan.read {
                    Deferred::Pending(_) => schema_fields_match(schema, &source.schema, None),
                    Deferred::Ready(read) => {
                        let projection = read.projection.as_deref();
                        schema_fields_match(schema, &source.schema, projection)
                            && pushed_filters_boolean(graph, read.pushed_filters.as_slice())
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

fn expressions_well_typed(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !expression_well_typed(graph, expression) {
            return false;
        }
    }
    true
}

fn relations_well_typed(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_well_typed(graph, relation) {
            return false;
        }
    }
    true
}

/// Checks that all reachable expressions and relations have consistent fields, schemas, types,
/// nullability, and metadata.
pub fn well_typed(graph: &PlanGraph) -> bool {
    graph.validate_storage() && expressions_well_typed(graph) && relations_well_typed(graph)
}

fn schema_fields_match_all(relation_schema: &RelationSchema, source_schema: &Schema) -> bool {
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

fn schema_fields_match_projected(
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

fn schema_fields_match(
    relation_schema: &RelationSchema,
    source_schema: &Schema,
    projection: Option<&[u32]>,
) -> bool {
    if relation_schema.metadata != source_schema.metadata {
        return false;
    }
    match projection {
        None => schema_fields_match_all(relation_schema, source_schema),
        Some(indices) => schema_fields_match_projected(relation_schema, source_schema, indices),
    }
}
