// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::data_type::{RelationSchema, Schema};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{ColumnReference, ExpressionKind, SelectItem};
use crate::graph::id::ExpressionId;
use crate::graph::relation::{ExchangeDistribution, PushedFilter, Relation, RelationKind};

fn select_item_bound(graph: &PlanGraph, item: &SelectItem, child_schema: &RelationSchema) -> bool {
    match item {
        SelectItem::Expression { expr, .. } => {
            expression_bound_to_relation(graph, *expr, child_schema)
        }
        SelectItem::Wildcard { .. } => false,
    }
}

fn project_items_bound(
    graph: &PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
) -> bool {
    for item in items {
        if !select_item_bound(graph, item, child_schema) {
            return false;
        }
    }
    true
}

fn pushed_filters_bound(
    graph: &PlanGraph,
    filters: &[PushedFilter],
    source_schema: &Schema,
) -> bool {
    for filter in filters {
        if !expression_bound_to_source(graph, filter.expr, source_schema) {
            return false;
        }
    }
    true
}

fn hash_keys_bound(
    graph: &PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> bool {
    for &key in keys {
        if !expression_bound_to_relation(graph, key, child_schema) {
            return false;
        }
    }
    true
}

fn relation_slots_bound(graph: &PlanGraph, relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::Filter(filter) => {
            let Some(child_schema) = graph.relation_schema(filter.input) else {
                return false;
            };
            expression_bound_to_relation(graph, filter.predicate, child_schema)
        }
        RelationKind::Project(project) => {
            let Some(child_schema) = graph.relation_schema(project.input) else {
                return false;
            };
            project_items_bound(graph, project.items.as_slice(), child_schema)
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
                pushed_filters_bound(graph, read.pushed_filters.as_slice(), &source.schema)
            }
        },
        RelationKind::ExchangeWrite(write) => match &write.distribution {
            ExchangeDistribution::Hash { keys, .. } => {
                let Some(child_schema) = graph.relation_schema(write.input) else {
                    return false;
                };
                hash_keys_bound(graph, keys.as_slice(), child_schema)
            }
            _ => true,
        },
        RelationKind::Empty(_) | RelationKind::ExchangeRead(_) | RelationKind::FragmentInput(_) => {
            true
        }
        RelationKind::SubqueryAlias(_) => false,
    }
}

/// Checks that every physical column reference is bound to the exact input index, position,
/// attribute identity, and field type and nullability.
pub fn column_slots_bound(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_slots_bound(graph, relation) {
            return false;
        }
    }
    true
}

fn expression_bound_to_relation(
    graph: &PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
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
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => return false,
            _ => expression.push_children(&mut stack),
        }
    }
    true
}

fn expression_bound_to_source(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    while let Some(expression_id) = stack.pop() {
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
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
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => return false,
            _ => expression.push_children(&mut stack),
        }
    }
    true
}
