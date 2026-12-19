// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::data_type::{RelationSchema, Schema};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{CallArgument, ColumnReference, ExpressionKind, SelectItem};
use crate::graph::id::ExpressionId;
use crate::graph::relation::{ExchangeDistribution, PushedFilter, Relation, RelationKind};

fn push_call_args(args: &[CallArgument], stack: &mut Vec<ExpressionId>) {
    let mut i: usize = 0;
    while i < args.len() {
        stack.push(args[i].expr);
        i += 1;
    }
}

fn select_item_bound(graph: &PlanGraph, item: &SelectItem, child_schema: &RelationSchema) -> bool {
    match item {
        SelectItem::Expression { expr, .. } => expr_bound_to_relation(graph, *expr, child_schema),
        SelectItem::Wildcard { .. } => false,
    }
}

fn project_items_bound(
    graph: &PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < items.len() && ok {
        if !select_item_bound(graph, &items[i], child_schema) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn pushed_filters_bound(
    graph: &PlanGraph,
    filters: &[PushedFilter],
    source_schema: &Schema,
) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < filters.len() && ok {
        if !expr_bound_to_source(graph, filters[i].expr, source_schema) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn hash_keys_bound(
    graph: &PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < keys.len() && ok {
        if !expr_bound_to_relation(graph, keys[i], child_schema) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn relation_slots_bound(graph: &PlanGraph, rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::Filter(filter) => {
            let Some(child) = graph.relation(filter.input) else {
                return false;
            };
            let Some(child_schema) = child.schema.as_ready() else {
                return false;
            };
            expr_bound_to_relation(graph, filter.predicate, child_schema)
        }
        RelationKind::Project(project) => {
            let Some(child) = graph.relation(project.input) else {
                return false;
            };
            let Some(child_schema) = child.schema.as_ready() else {
                return false;
            };
            project_items_bound(graph, project.items.as_slice(), child_schema)
        }
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Pending(_) => true,
            Deferred::Ready(read) => {
                let Deferred::Ready(sid) = scan.source else {
                    return false;
                };
                let Some(source_def) = graph.resources().source(sid) else {
                    return false;
                };
                pushed_filters_bound(graph, read.pushed_filters.as_slice(), &source_def.schema)
            }
        },
        RelationKind::ExchangeWrite(write) => match &write.distribution {
            ExchangeDistribution::Hash { keys, .. } => {
                let Some(child) = graph.relation(write.input) else {
                    return false;
                };
                let Some(child_schema) = child.schema.as_ready() else {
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
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_slots_bound(graph, &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn expr_bound_to_relation(
    graph: &PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let mut ok = true;
    while ok {
        let Some(eid) = stack.pop() else {
            break;
        };
        match graph.expression(eid) {
            None => ok = false,
            Some(expr) => match &expr.kind {
                ExpressionKind::Literal(_) => {}
                ExpressionKind::Column(col) => match col {
                    ColumnReference::Bound { attribute, slot } => {
                        let pos = slot.position as usize;
                        if slot.input.0 != 0 || pos >= child_schema.attributes.len() {
                            ok = false;
                        } else {
                            let attr = &child_schema.attributes[pos];
                            match expr.field.as_ready() {
                                Some(ef) => {
                                    if attr.id != *attribute
                                        || attr.field.data_type != ef.data_type
                                        || attr.field.nullable != ef.nullable
                                    {
                                        ok = false;
                                    }
                                }
                                None => ok = false,
                            }
                        }
                    }
                    ColumnReference::Unresolved(_) | ColumnReference::Resolved(_) => ok = false,
                },
                ExpressionKind::Unary { expr: child, .. } => stack.push(*child),
                ExpressionKind::Binary { left, right, .. } => {
                    stack.push(*left);
                    stack.push(*right);
                }
                ExpressionKind::Cast(cast) => stack.push(cast.expr),
                ExpressionKind::FunctionCall(call) => {
                    push_call_args(call.arguments.as_slice(), &mut stack);
                }
                ExpressionKind::Alias(_) | ExpressionKind::Between(_) => ok = false,
            },
        }
    }
    ok
}

fn expr_bound_to_source(graph: &PlanGraph, root: ExpressionId, source_schema: &Schema) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let mut ok = true;
    while ok {
        let Some(eid) = stack.pop() else {
            break;
        };
        match graph.expression(eid) {
            None => ok = false,
            Some(expr) => match &expr.kind {
                ExpressionKind::Literal(_) => {}
                ExpressionKind::Column(col) => match col {
                    ColumnReference::Bound { slot, .. } => {
                        let pos = slot.position as usize;
                        if slot.input.0 != 0 || pos >= source_schema.fields.len() {
                            ok = false;
                        } else {
                            let src_field = &source_schema.fields[pos];
                            match expr.field.as_ready() {
                                Some(ef) => {
                                    if src_field.data_type != ef.data_type
                                        || src_field.nullable != ef.nullable
                                    {
                                        ok = false;
                                    }
                                }
                                None => ok = false,
                            }
                        }
                    }
                    ColumnReference::Unresolved(_) | ColumnReference::Resolved(_) => ok = false,
                },
                ExpressionKind::Unary { expr: child, .. } => stack.push(*child),
                ExpressionKind::Binary { left, right, .. } => {
                    stack.push(*left);
                    stack.push(*right);
                }
                ExpressionKind::Cast(cast) => stack.push(cast.expr),
                ExpressionKind::FunctionCall(call) => {
                    push_call_args(call.arguments.as_slice(), &mut stack);
                }
                ExpressionKind::Alias(_) | ExpressionKind::Between(_) => ok = false,
            },
        }
    }
    ok
}
