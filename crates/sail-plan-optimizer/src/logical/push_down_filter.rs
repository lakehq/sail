// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::{DataType, Field, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CallArgument, CastExpression, ColumnReference, Expression, ExpressionKind,
    ExpressionProperties, FunctionCall, SelectItem,
};
use sail_plan_core::graph::id::{AttributeId, DataTypeId, ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_core::rewrite::{collect_referenced_attributes, is_pure_total_expression};
use sail_plan_macros::rule;

/// Combines adjacent filters and pushes pure, total filters below projections when all referenced
/// attributes map directly to pass-through input columns.
#[rule(
    method = push_down,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct PushDownFilter;

impl PushDownFilter {
    fn push_down(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let bool_type = graph.add_data_type(DataType::Boolean)?;
        let default_name = graph.intern_str("and")?;
        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];

        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            if ridx < rel_reach.len() && rel_reach[ridx] {
                match push_down_relation(
                    &mut graph,
                    ridx,
                    bool_type,
                    default_name,
                    rel_map.as_slice(),
                ) {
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

fn clone_ready_schema(
    graph: &PlanGraph,
    rid: RelationId,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    let Some(rel) = graph.relation(rid) else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(schema) = rel.schema.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    Ok(schema.clone())
}

fn push_down_relation(
    graph: &mut PlanGraph,
    ridx: usize,
    bool_type: DataTypeId,
    default_name: SymbolId,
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
            let Some(child_rel_ref) = graph.relation(mapped_input) else {
                return Err(PlanError::InvalidIndex { origin: rel.origin });
            };
            let child_rel = child_rel_ref.clone();
            match child_rel.kind {
                RelationKind::Filter(inner_filter) => {
                    let combined = combine_and(
                        graph,
                        inner_filter.predicate,
                        filter.predicate,
                        bool_type,
                        default_name,
                        rel.origin,
                    )?;
                    graph.append_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: inner_filter.input,
                            predicate: combined,
                        }),
                        schema: child_rel.schema,
                        origin: rel.origin,
                    })
                }
                RelationKind::Project(project) => {
                    let subst_opt = if is_pure_total_expression(graph, filter.predicate) {
                        build_passthrough_substitution(
                            graph,
                            &project,
                            child_rel.schema.as_ready(),
                            filter.predicate,
                        )?
                    } else {
                        None
                    };
                    if let Some(subst) = subst_opt {
                        let rewritten_pred =
                            substitute_attributes(graph, filter.predicate, subst.as_slice())?;
                        let grandchild_schema =
                            clone_ready_schema(graph, project.input, rel.origin)?;
                        let pushed_filter_id = graph.append_relation_detached(Relation {
                            kind: RelationKind::Filter(Filter {
                                input: project.input,
                                predicate: rewritten_pred,
                            }),
                            schema: Deferred::Ready(grandchild_schema),
                            origin: rel.origin,
                        })?;
                        graph.append_relation_detached(Relation {
                            kind: RelationKind::Project(Project {
                                input: pushed_filter_id,
                                items: project.items,
                            }),
                            schema: child_rel.schema,
                            origin: child_rel.origin,
                        })
                    } else {
                        graph.append_relation_detached(Relation {
                            kind: RelationKind::Filter(Filter {
                                input: mapped_input,
                                predicate: filter.predicate,
                            }),
                            schema: rel.schema,
                            origin: rel.origin,
                        })
                    }
                }
                _ => graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: filter.predicate,
                    }),
                    schema: rel.schema,
                    origin: rel.origin,
                }),
            }
        }
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel(rel_map, project.input, rel.origin)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: project.items,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        _ => Ok(rid),
    }
}

fn expr_field_and_props(
    graph: &PlanGraph,
    eid: ExpressionId,
    origin: Origin,
) -> PlanResult<(Field, ExpressionProperties)> {
    let Some(e) = graph.expression(eid) else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(f) = e.field.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(p) = e.properties.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    Ok((f.clone(), *p))
}

fn combine_and(
    graph: &mut PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    bool_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (lf, lp) = expr_field_and_props(graph, left, origin)?;
    let (rf, rp) = expr_field_and_props(graph, right, origin)?;
    graph.append_expression(Expression {
        kind: ExpressionKind::Binary {
            op: BinaryOperator::And,
            left,
            right,
        },
        field: Deferred::Ready(Field::new(name, bool_type, lf.nullable || rf.nullable)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: lp.volatile || rp.volatile,
            fallible: lp.fallible || rp.fallible,
            constant: lp.constant && rp.constant,
        }),
        origin,
    })
}

fn resolve_passthrough_attr(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    attr_id: AttributeId,
) -> Option<AttributeId> {
    let pos = schema.position_of(attr_id)?;
    let pos_idx = pos as usize;
    if pos_idx >= project.items.len() {
        return None;
    }
    let SelectItem::Expression { expr, .. } = &project.items[pos_idx] else {
        return None;
    };
    let expr_node = graph.expression(*expr)?;
    match expr_node.kind {
        ExpressionKind::Column(ColumnReference::Resolved(src_attr)) => Some(src_attr),
        _ => None,
    }
}

fn build_passthrough_substitution(
    graph: &PlanGraph,
    project: &Project,
    project_schema: Option<&RelationSchema>,
    predicate: ExpressionId,
) -> PlanResult<Option<Vec<(AttributeId, AttributeId)>>> {
    let Some(schema) = project_schema else {
        return Ok(None);
    };
    let needed = collect_referenced_attributes(graph, predicate)?;
    let mut subst: Vec<(AttributeId, AttributeId)> = Vec::new();
    let mut i: usize = 0;
    let mut ok = true;
    while i < needed.len() && ok {
        let attr_id = needed[i];
        match resolve_passthrough_attr(graph, project, schema, attr_id) {
            Some(src_attr) => subst.push((attr_id, src_attr)),
            None => ok = false,
        }
        i += 1;
    }
    if ok { Ok(Some(subst)) } else { Ok(None) }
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

fn substitute_step(
    graph: &mut PlanGraph,
    eid: ExpressionId,
    ready: bool,
    subst: &[(AttributeId, AttributeId)],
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

    let new_kind = match expr.kind {
        ExpressionKind::Literal(tv) => ExpressionKind::Literal(tv),
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
            let replaced = lookup_subst(subst, attr_id);
            ExpressionKind::Column(ColumnReference::Resolved(replaced))
        }
        ExpressionKind::Column(other) => ExpressionKind::Column(other),
        ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
            op,
            expr: lookup_mapped(child, mapped, expr.origin)?,
        },
        ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
            op,
            left: lookup_mapped(left, mapped, expr.origin)?,
            right: lookup_mapped(right, mapped, expr.origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expr: lookup_mapped(cast.expr, mapped, expr.origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::FunctionCall(call) => {
            let args = map_call_args(call.arguments.as_slice(), mapped, expr.origin)?;
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function: call.function,
                arguments: args,
            })
        }
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            return Err(PlanError::ConstraintViolation {
                origin: expr.origin,
            });
        }
    };
    let new_id = graph.append_expression(Expression {
        kind: new_kind,
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })?;
    if idx < mapped.len() {
        mapped[idx] = Some(new_id);
    }
    Ok(())
}

fn substitute_attributes(
    graph: &mut PlanGraph,
    root: ExpressionId,
    subst: &[(AttributeId, AttributeId)],
) -> PlanResult<ExpressionId> {
    let orig_len = graph.expressions().len();
    let mut mapped: Vec<Option<ExpressionId>> = vec![None; orig_len];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((root, false));

    let mut err: Option<PlanError> = None;
    while let Some((eid, ready)) = stack.pop() {
        if err.is_none()
            && let Err(e) =
                substitute_step(graph, eid, ready, subst, mapped.as_mut_slice(), &mut stack)
        {
            err = Some(e);
        }
    }
    if let Some(e) = err {
        return Err(e);
    }

    lookup_mapped(root, mapped.as_slice(), Origin::none())
}

fn lookup_subst(subst: &[(AttributeId, AttributeId)], target: AttributeId) -> AttributeId {
    let mut i: usize = 0;
    let mut result = target;
    let mut found = false;
    while i < subst.len() && !found {
        let pair = subst[i];
        if pair.0 == target {
            result = pair.1;
            found = true;
        }
        i += 1;
    }
    result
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
