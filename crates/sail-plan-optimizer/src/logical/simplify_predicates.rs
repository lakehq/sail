// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::{DataType, Field};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CallArgument, CastExpression, Expression, ExpressionKind, ExpressionProperties,
    FunctionCall, SelectItem, UnaryOperator,
};
use sail_plan_core::graph::id::{DataTypeId, ExpressionId, RelationId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::graph::value::{TypedValue, Value};
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_core::rewrite::is_pure_total_expression;
use sail_plan_macros::rule;

/// Simplifies boolean predicates while preserving SQL three-valued logic, nullability, and errors.
#[rule(
    method = simplify,
    requires(WellTyped),
    ensures(WellTyped),
    preserves(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
    ),
)]
pub struct SimplifyPredicates;

impl SimplifyPredicates {
    fn simplify(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let bool_type = graph.add_data_type(DataType::Boolean)?;
        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];

        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            if ridx < rel_reach.len() && rel_reach[ridx] {
                match simplify_relation(&mut graph, ridx, bool_type, rel_map.as_slice()) {
                    Ok(new_id) => {
                        rel_map[ridx] = Some(new_id);
                    }
                    Err(e) => {
                        err = Some(e);
                    }
                }
            }
            ridx += 1;
        }
        if let Some(e) = err {
            return Err(e);
        }

        if let PlanRoot::Relation(root_rid) = graph.root() {
            let root_idx = root_rid.0 as usize;
            if root_idx < rel_map.len() {
                let mapped_opt = rel_map[root_idx];
                if let Some(mapped) = mapped_opt {
                    graph.select_relation_root(mapped)?;
                }
            }
        }

        graph.compact()
    }
}

fn lookup_rel(
    rel_map: &[Option<RelationId>],
    rid: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let idx = rid.0 as usize;
    if idx < rel_map.len() {
        let entry = rel_map[idx];
        match entry {
            Some(mapped) => Ok(mapped),
            None => Err(PlanError::InvalidIndex { origin }),
        }
    } else {
        Err(PlanError::InvalidIndex { origin })
    }
}

fn simplify_relation(
    graph: &mut PlanGraph,
    ridx: usize,
    bool_type: DataTypeId,
    rel_map: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let rid = RelationId(ridx as u32);
    let Some(rel_ref) = graph.relation(rid) else {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    };
    let rel = rel_ref.clone();
    match rel.kind {
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel(rel_map, filter.input, rel.origin)?;
            let simp_pred = simplify_expr(graph, filter.predicate, bool_type)?;
            // Drop a trivial `WHERE true` filter.
            if is_bool_literal(graph, simp_pred) == Some(true) {
                Ok(mapped_input)
            } else {
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: simp_pred,
                    }),
                    schema: rel.schema,
                    origin: rel.origin,
                })
            }
        }
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel(rel_map, project.input, rel.origin)?;
            let new_items = simplify_project_items(graph, project.items.as_slice(), bool_type)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: new_items,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        _ => Ok(rid),
    }
}

fn expr_ready_field(graph: &PlanGraph, eid: ExpressionId) -> Option<Field> {
    let e = graph.expression(eid)?;
    let f = e.field.as_ready()?;
    Some(f.clone())
}

fn simplify_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    bool_type: DataTypeId,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expr,
            alias,
            metadata,
        } => {
            let simp = simplify_expr(graph, *expr, bool_type)?;
            // Keep simplified expression only if it preserves the exact output nullability
            // so `WellTyped` on `Project` remains satisfied without altering public schema.
            let orig_field = expr_ready_field(graph, *expr);
            let new_field = expr_ready_field(graph, simp);
            let keep = match (orig_field, new_field) {
                (Some(orig_f), Some(new_f))
                    if orig_f.data_type == new_f.data_type && orig_f.nullable == new_f.nullable =>
                {
                    simp
                }
                _ => *expr,
            };
            Ok(SelectItem::Expression {
                expr: keep,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        SelectItem::Wildcard { qualifier } => Ok(SelectItem::Wildcard {
            qualifier: qualifier.clone(),
        }),
    }
}

fn simplify_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    bool_type: DataTypeId,
) -> PlanResult<Vec<SelectItem>> {
    let mut new_items = Vec::with_capacity(items.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < items.len() && err.is_none() {
        match simplify_one_project_item(graph, &items[i], bool_type) {
            Ok(it) => new_items.push(it),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(new_items),
    }
}

fn is_bool_literal(graph: &PlanGraph, eid: ExpressionId) -> Option<bool> {
    let expr = graph.expression(eid)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let vid = tv.value?;
    let val = graph.value(vid)?;
    match val {
        Value::Boolean(b) => Some(*b),
        _ => None,
    }
}

fn is_null_literal(graph: &PlanGraph, eid: ExpressionId) -> bool {
    let Some(expr) = graph.expression(eid) else {
        return false;
    };
    match expr.kind {
        ExpressionKind::Literal(tv) => tv.value.is_none(),
        _ => false,
    }
}

fn inner_not_child(graph: &PlanGraph, eid: ExpressionId) -> Option<ExpressionId> {
    let inner = graph.expression(eid)?;
    match inner.kind {
        ExpressionKind::Unary {
            op: UnaryOperator::Not,
            expr: grand_child,
        } => Some(grand_child),
        _ => None,
    }
}

fn make_bool_literal(
    graph: &mut PlanGraph,
    value: bool,
    bool_type: DataTypeId,
    field: Field,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let vid = graph.add_value(Value::Boolean(value))?;
    graph.append_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: bool_type,
            value: Some(vid),
        }),
        field: Deferred::Ready(Field {
            name: field.name,
            data_type: bool_type,
            nullable: false,
            metadata: field.metadata,
        }),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })
}

fn push_call_args_rev(args: &[CallArgument], stack: &mut Vec<(ExpressionId, bool)>) {
    let mut i = args.len();
    while i > 0 {
        i -= 1;
        stack.push((args[i].expr, false));
    }
}

fn map_call_args(
    args_in: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut args = Vec::with_capacity(args_in.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < args_in.len() && err.is_none() {
        let arg_name = args_in[i].name;
        let arg_expr = args_in[i].expr;
        match lookup_mapped(arg_expr, mapped, origin) {
            Ok(new_expr) => args.push(CallArgument {
                name: arg_name,
                expr: new_expr,
            }),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(args),
    }
}

fn clone_expression(graph: &PlanGraph, eid: ExpressionId) -> PlanResult<Expression> {
    let Some(expr) = graph.expression(eid) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    Ok(expr.clone())
}

fn simplify_step(
    graph: &mut PlanGraph,
    eid: ExpressionId,
    ready: bool,
    bool_type: DataTypeId,
    mapped: &mut [Option<ExpressionId>],
    stack: &mut Vec<(ExpressionId, bool)>,
) -> PlanResult<()> {
    let idx = eid.0 as usize;
    if idx < mapped.len() {
        let existing = mapped[idx];
        if existing.is_some() {
            return Ok(());
        }
    }
    let expr = clone_expression(graph, eid)?;
    if !ready {
        stack.push((eid, true));
        match &expr.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
            ExpressionKind::Unary { expr: child, .. } => stack.push((*child, false)),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push((*right, false));
                stack.push((*left, false));
            }
            ExpressionKind::Cast(cast) => stack.push((cast.expr, false)),
            ExpressionKind::FunctionCall(call) => {
                push_call_args_rev(call.arguments.as_slice(), stack);
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                return Err(PlanError::ConstraintViolation {
                    origin: expr.origin,
                });
            }
        }
        return Ok(());
    }

    let Deferred::Ready(field) = expr.field.clone() else {
        return Err(PlanError::ConstraintViolation {
            origin: expr.origin,
        });
    };
    let new_id = match expr.kind {
        ExpressionKind::Literal(_) | ExpressionKind::Column(_) => eid,
        ExpressionKind::Unary { op, expr: child } => {
            let c = lookup_mapped(child, mapped, expr.origin)?;
            simplify_unary(graph, op, c, bool_type, field, expr.properties, expr.origin)?
        }
        ExpressionKind::Binary { op, left, right } => {
            let l = lookup_mapped(left, mapped, expr.origin)?;
            let r = lookup_mapped(right, mapped, expr.origin)?;
            simplify_binary(
                graph,
                op,
                l,
                r,
                bool_type,
                field,
                expr.properties,
                expr.origin,
            )?
        }
        ExpressionKind::Cast(cast) => {
            let c = lookup_mapped(cast.expr, mapped, expr.origin)?;
            graph.append_expression(Expression {
                kind: ExpressionKind::Cast(CastExpression {
                    expr: c,
                    target_type: cast.target_type,
                    naming: cast.naming,
                    is_try: cast.is_try,
                }),
                field: Deferred::Ready(field),
                properties: expr.properties,
                origin: expr.origin,
            })?
        }
        ExpressionKind::FunctionCall(call) => {
            let args = map_call_args(call.arguments.as_slice(), mapped, expr.origin)?;
            graph.append_expression(Expression {
                kind: ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: call.function,
                    arguments: args,
                }),
                field: Deferred::Ready(field),
                properties: expr.properties,
                origin: expr.origin,
            })?
        }
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            return Err(PlanError::ConstraintViolation {
                origin: expr.origin,
            });
        }
    };
    if idx < mapped.len() {
        mapped[idx] = Some(new_id);
    }
    Ok(())
}

fn simplify_unary(
    graph: &mut PlanGraph,
    op: UnaryOperator,
    c: ExpressionId,
    bool_type: DataTypeId,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match op {
        UnaryOperator::Not => {
            if let Some(b) = is_bool_literal(graph, c) {
                make_bool_literal(graph, !b, bool_type, field, origin)
            } else if let Some(grand_child) = inner_not_child(graph, c) {
                Ok(grand_child)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary { op, expr: c },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        UnaryOperator::IsNull => {
            let non_null_total = match expr_ready_field(graph, c) {
                Some(cf) => !cf.nullable && is_pure_total_expression(graph, c),
                None => false,
            };
            if is_null_literal(graph, c) {
                make_bool_literal(graph, true, bool_type, field, origin)
            } else if non_null_total {
                make_bool_literal(graph, false, bool_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary { op, expr: c },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        UnaryOperator::IsNotNull => {
            let non_null_total = match expr_ready_field(graph, c) {
                Some(cf) => !cf.nullable && is_pure_total_expression(graph, c),
                None => false,
            };
            if is_null_literal(graph, c) {
                make_bool_literal(graph, false, bool_type, field, origin)
            } else if non_null_total {
                make_bool_literal(graph, true, bool_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary { op, expr: c },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        _ => graph.append_expression(Expression {
            kind: ExpressionKind::Unary { op, expr: c },
            field: Deferred::Ready(field),
            properties,
            origin,
        }),
    }
}

fn simplify_binary(
    graph: &mut PlanGraph,
    op: BinaryOperator,
    l: ExpressionId,
    r: ExpressionId,
    bool_type: DataTypeId,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match op {
        BinaryOperator::And => {
            let lb = is_bool_literal(graph, l);
            let rb = is_bool_literal(graph, r);
            if lb == Some(true) {
                Ok(r)
            } else if rb == Some(true) {
                Ok(l)
            } else if (lb == Some(false) && is_pure_total_expression(graph, r))
                || (rb == Some(false) && is_pure_total_expression(graph, l))
            {
                // SQL 3-valued logic: `NULL AND false` is `false`.
                make_bool_literal(graph, false, bool_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Binary {
                        op,
                        left: l,
                        right: r,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        BinaryOperator::Or => {
            let lb = is_bool_literal(graph, l);
            let rb = is_bool_literal(graph, r);
            if lb == Some(false) {
                Ok(r)
            } else if rb == Some(false) {
                Ok(l)
            } else if (lb == Some(true) && is_pure_total_expression(graph, r))
                || (rb == Some(true) && is_pure_total_expression(graph, l))
            {
                // SQL 3-valued logic: `NULL OR true` is `true`.
                make_bool_literal(graph, true, bool_type, field, origin)
            } else {
                graph.append_expression(Expression {
                    kind: ExpressionKind::Binary {
                        op,
                        left: l,
                        right: r,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
        }
        _ => graph.append_expression(Expression {
            kind: ExpressionKind::Binary {
                op,
                left: l,
                right: r,
            },
            field: Deferred::Ready(field),
            properties,
            origin,
        }),
    }
}

fn simplify_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
    bool_type: DataTypeId,
) -> PlanResult<ExpressionId> {
    let orig_len = graph.expressions().len();
    let mut mapped: Vec<Option<ExpressionId>> = vec![None; orig_len];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((root, false));

    let mut err: Option<PlanError> = None;
    while let Some((eid, ready)) = stack.pop() {
        if err.is_none()
            && let Err(e) = simplify_step(
                graph,
                eid,
                ready,
                bool_type,
                mapped.as_mut_slice(),
                &mut stack,
            )
        {
            err = Some(e);
        }
    }
    if let Some(e) = err {
        return Err(e);
    }

    lookup_mapped(root, mapped.as_slice(), Origin::none())
}

fn lookup_mapped(
    id: ExpressionId,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let idx = id.0 as usize;
    if idx < mapped.len() {
        let entry = mapped[idx];
        match entry {
            Some(new_id) => Ok(new_id),
            None => Err(PlanError::InvalidIndex { origin }),
        }
    } else {
        Err(PlanError::InvalidIndex { origin })
    }
}
