// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::data_type::{DataType, Field, RelationSchema, Schema};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    BinaryOperator, CallArgument, ColumnReference, Expression, ExpressionKind, SelectItem,
    UnaryOperator,
};
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::relation::{ExchangeDistribution, PushedFilter, Relation, RelationKind};

fn push_call_args(args: &[CallArgument], stack: &mut Vec<ExpressionId>) {
    let mut i: usize = 0;
    while i < args.len() {
        stack.push(args[i].expr);
        i += 1;
    }
}

fn relation_ready_schema(graph: &PlanGraph, id: RelationId) -> Option<&RelationSchema> {
    let rel = graph.relation(id)?;
    rel.schema.as_ready()
}

fn expr_ready_field(graph: &PlanGraph, id: ExpressionId) -> Option<&Field> {
    let expr = graph.expression(id)?;
    expr.field.as_ready()
}

fn select_item_columns_visible(
    graph: &PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
) -> bool {
    match item {
        SelectItem::Expression { expr, .. } => expr_columns_visible(graph, *expr, child_schema),
        SelectItem::Wildcard { .. } => false,
    }
}

fn project_items_columns_visible(
    graph: &PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < items.len() && ok {
        if !select_item_columns_visible(graph, &items[i], child_schema) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn pushed_filters_columns_resolved(
    graph: &PlanGraph,
    filters: &[PushedFilter],
    source_field_count: usize,
) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < filters.len() && ok {
        if !expr_columns_resolved_for_source(graph, filters[i].expr, source_field_count) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn hash_keys_columns_visible(
    graph: &PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < keys.len() && ok {
        if !expr_columns_visible(graph, keys[i], child_schema) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn relation_columns_resolved(graph: &PlanGraph, rel: &Relation) -> bool {
    if !rel.schema.is_ready() {
        return false;
    }
    match &rel.kind {
        RelationKind::Filter(filter) => match relation_ready_schema(graph, filter.input) {
            Some(child_schema) => expr_columns_visible(graph, filter.predicate, child_schema),
            None => false,
        },
        RelationKind::Project(project) => match relation_ready_schema(graph, project.input) {
            Some(child_schema) => {
                project_items_columns_visible(graph, project.items.as_slice(), child_schema)
            }
            None => false,
        },
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Pending(_) => true,
            Deferred::Ready(read) => match scan.source {
                Deferred::Ready(source_id) => match graph.resources().source(source_id) {
                    Some(source_def) => pushed_filters_columns_resolved(
                        graph,
                        read.pushed_filters.as_slice(),
                        source_def.schema.fields.len(),
                    ),
                    None => false,
                },
                Deferred::Pending(_) => false,
            },
        },
        RelationKind::ExchangeWrite(write) => match &write.distribution {
            ExchangeDistribution::Hash { keys, .. } => {
                match relation_ready_schema(graph, write.input) {
                    Some(child_schema) => {
                        hash_keys_columns_visible(graph, keys.as_slice(), child_schema)
                    }
                    None => false,
                }
            }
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
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_columns_resolved(graph, &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn expr_columns_visible(graph: &PlanGraph, root: ExpressionId, input: &RelationSchema) -> bool {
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
                    ColumnReference::Unresolved(_) => ok = false,
                    ColumnReference::Resolved(attr_id)
                    | ColumnReference::Bound {
                        attribute: attr_id, ..
                    } => {
                        if input.attribute(*attr_id).is_none() {
                            ok = false;
                        }
                    }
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
                ExpressionKind::Alias(alias) => stack.push(alias.expr),
                ExpressionKind::Between(between) => {
                    stack.push(between.expr);
                    stack.push(between.low);
                    stack.push(between.high);
                }
            },
        }
    }
    ok
}

fn expr_columns_resolved_for_source(
    graph: &PlanGraph,
    root: ExpressionId,
    source_field_count: usize,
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
                    ColumnReference::Unresolved(_) => ok = false,
                    ColumnReference::Resolved(_) => {}
                    ColumnReference::Bound { slot, .. } => {
                        if slot.input.0 != 0 || (slot.position as usize) >= source_field_count {
                            ok = false;
                        }
                    }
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
                ExpressionKind::Alias(alias) => stack.push(alias.expr),
                ExpressionKind::Between(between) => {
                    stack.push(between.expr);
                    stack.push(between.low);
                    stack.push(between.high);
                }
            },
        }
    }
    ok
}

fn unary_well_typed(
    graph: &PlanGraph,
    op: UnaryOperator,
    child_id: ExpressionId,
    field: &Field,
    dt: &DataType,
) -> bool {
    let Some(child_field) = expr_ready_field(graph, child_id) else {
        return false;
    };
    let Some(child_dt) = graph.data_type(child_field.data_type) else {
        return false;
    };
    match op {
        UnaryOperator::Not => {
            *dt == DataType::Boolean
                && *child_dt == DataType::Boolean
                && field.nullable == child_field.nullable
        }
        UnaryOperator::IsNull | UnaryOperator::IsNotNull => {
            *dt == DataType::Boolean && !field.nullable
        }
        UnaryOperator::IsTrue
        | UnaryOperator::IsNotTrue
        | UnaryOperator::IsFalse
        | UnaryOperator::IsNotFalse => {
            *dt == DataType::Boolean && *child_dt == DataType::Boolean && !field.nullable
        }
        UnaryOperator::Negate => {
            field.data_type == child_field.data_type && field.nullable == child_field.nullable
        }
    }
}

fn binary_well_typed(
    graph: &PlanGraph,
    op: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    field: &Field,
    dt: &DataType,
) -> bool {
    let Some(lf) = expr_ready_field(graph, left) else {
        return false;
    };
    let Some(rf) = expr_ready_field(graph, right) else {
        return false;
    };
    let Some(ldt) = graph.data_type(lf.data_type) else {
        return false;
    };
    let Some(rdt) = graph.data_type(rf.data_type) else {
        return false;
    };
    match op {
        BinaryOperator::And | BinaryOperator::Or => {
            *dt == DataType::Boolean && *ldt == DataType::Boolean && *rdt == DataType::Boolean
        }
        BinaryOperator::Eq
        | BinaryOperator::NotEq
        | BinaryOperator::Lt
        | BinaryOperator::LtEq
        | BinaryOperator::Gt
        | BinaryOperator::GtEq => *dt == DataType::Boolean && lf.data_type == rf.data_type,
        BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom => {
            *dt == DataType::Boolean && !field.nullable && lf.data_type == rf.data_type
        }
        BinaryOperator::Add
        | BinaryOperator::Sub
        | BinaryOperator::Mul
        | BinaryOperator::Div
        | BinaryOperator::Mod => lf.data_type == rf.data_type && field.data_type == lf.data_type,
    }
}

fn literal_well_typed(tv: &crate::graph::value::TypedValue, field: &Field) -> bool {
    if tv.data_type != field.data_type {
        return false;
    }
    match tv.value {
        None => field.nullable,
        Some(_) => true,
    }
}

fn expression_well_typed(graph: &PlanGraph, expr: &Expression) -> bool {
    let Some(field) = expr.field.as_ready() else {
        return false;
    };
    if !expr.properties.is_ready() {
        return false;
    }
    let Some(dt) = graph.data_type(field.data_type) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Literal(tv) => literal_well_typed(tv, field),
        ExpressionKind::Column(_) | ExpressionKind::FunctionCall(_) => true,
        ExpressionKind::Unary { op, expr: child_id } => {
            unary_well_typed(graph, *op, *child_id, field, dt)
        }
        ExpressionKind::Binary { op, left, right } => {
            binary_well_typed(graph, *op, *left, *right, field, dt)
        }
        ExpressionKind::Cast(cast) => field.data_type == cast.target_type,
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => false,
    }
}

fn project_item_well_typed(
    graph: &PlanGraph,
    item: &SelectItem,
    out_attr: &crate::graph::data_type::Attribute,
) -> bool {
    match item {
        SelectItem::Expression { expr, .. } => match expr_ready_field(graph, *expr) {
            Some(ef) => {
                out_attr.field.data_type == ef.data_type && out_attr.field.nullable == ef.nullable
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
    let mut i: usize = 0;
    let mut ok = true;
    while i < items.len() && ok {
        if !project_item_well_typed(graph, &items[i], &schema.attributes[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn pushed_filter_is_boolean(graph: &PlanGraph, pf: &PushedFilter) -> bool {
    match expr_ready_field(graph, pf.expr) {
        Some(pf_field) => graph.data_type(pf_field.data_type) == Some(&DataType::Boolean),
        None => false,
    }
}

fn pushed_filters_boolean(graph: &PlanGraph, filters: &[PushedFilter]) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < filters.len() && ok {
        if !pushed_filter_is_boolean(graph, &filters[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn relation_well_typed(graph: &PlanGraph, rel: &Relation) -> bool {
    let Some(schema) = rel.schema.as_ready() else {
        return false;
    };
    match &rel.kind {
        RelationKind::Filter(filter) => {
            let Some(child_schema) = relation_ready_schema(graph, filter.input) else {
                return false;
            };
            if schema != child_schema {
                return false;
            }
            match expr_ready_field(graph, filter.predicate) {
                Some(pred_field) => {
                    graph.data_type(pred_field.data_type) == Some(&DataType::Boolean)
                }
                None => false,
            }
        }
        RelationKind::Project(project) => {
            project_items_well_typed(graph, project.items.as_slice(), schema)
        }
        RelationKind::Scan(scan) => match scan.source {
            Deferred::Pending(_) => true,
            Deferred::Ready(sid) => {
                let Some(source_def) = graph.resources().source(sid) else {
                    return false;
                };
                match &scan.read {
                    Deferred::Pending(_) => schema_fields_match(schema, &source_def.schema, None),
                    Deferred::Ready(read) => {
                        #[expect(clippy::manual_map)]
                        let proj = match &read.projection {
                            Some(v) => Some(v.as_slice()),
                            None => None,
                        };
                        schema_fields_match(schema, &source_def.schema, proj)
                            && pushed_filters_boolean(graph, read.pushed_filters.as_slice())
                    }
                }
            }
        },
        RelationKind::Empty(_) => schema.attributes.is_empty(),
        RelationKind::ExchangeWrite(write) => match relation_ready_schema(graph, write.input) {
            Some(child_schema) => schema == child_schema,
            None => false,
        },
        RelationKind::ExchangeRead(read) => match relation_ready_schema(graph, read.producer) {
            Some(prod_schema) => schema.to_schema() == prod_schema.to_schema(),
            None => false,
        },
        RelationKind::FragmentInput(_) => true,
        RelationKind::SubqueryAlias(_) => false,
    }
}

fn check_expressions_well_typed(graph: &PlanGraph, expr_reach: &[bool]) -> bool {
    let exprs = graph.expressions();
    let mut eidx: usize = 0;
    let mut ok = true;
    while eidx < exprs.len() && ok {
        let is_reach = eidx < expr_reach.len() && expr_reach[eidx];
        if is_reach && !expression_well_typed(graph, &exprs[eidx]) {
            ok = false;
        }
        eidx += 1;
    }
    ok
}

fn check_relations_well_typed(graph: &PlanGraph, rel_reach: &[bool]) -> bool {
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_well_typed(graph, &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

/// Checks that all reachable expressions and relations have consistent fields, schemas, types,
/// nullability, and metadata.
pub fn well_typed(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let expr_reach = graph.reachable_expressions();
    if !check_expressions_well_typed(graph, expr_reach.as_slice()) {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    check_relations_well_typed(graph, rel_reach.as_slice())
}

fn schema_fields_match_all(rel_schema: &RelationSchema, source_schema: &Schema) -> bool {
    if rel_schema.attributes.len() != source_schema.fields.len() {
        return false;
    }
    let mut i: usize = 0;
    let mut ok = true;
    while i < rel_schema.attributes.len() && ok {
        if rel_schema.attributes[i].field != source_schema.fields[i] {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn schema_fields_match_projected(
    rel_schema: &RelationSchema,
    source_schema: &Schema,
    indices: &[u32],
) -> bool {
    if rel_schema.attributes.len() != indices.len() {
        return false;
    }
    let mut i: usize = 0;
    let mut ok = true;
    while i < indices.len() && ok {
        let pos = indices[i] as usize;
        if pos >= source_schema.fields.len()
            || rel_schema.attributes[i].field != source_schema.fields[pos]
        {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn schema_fields_match(
    rel_schema: &RelationSchema,
    source_schema: &Schema,
    projection: Option<&[u32]>,
) -> bool {
    if rel_schema.metadata != source_schema.metadata {
        return false;
    }
    match projection {
        None => schema_fields_match_all(rel_schema, source_schema),
        Some(indices) => schema_fields_match_projected(rel_schema, source_schema, indices),
    }
}
