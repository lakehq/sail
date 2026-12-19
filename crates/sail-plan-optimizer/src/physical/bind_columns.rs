// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::{RelationSchema, Schema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    CallArgument, CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall,
    InputSlot, SelectItem,
};
use sail_plan_core::graph::id::{ExpressionId, InputIndex, RelationId, SourceId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{
    ExchangeDistribution, ExchangeRead, ExchangeWrite, Filter, Project, PushedFilter, Relation,
    RelationKind, Scan, ScanRead,
};
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_macros::rule;

/// Last structural rewrite turning every physical column reference into a bound `InputSlot`.
#[rule(
    method = bind_columns,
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
    fn bind_columns(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];

        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            if ridx < rel_reach.len() && rel_reach[ridx] {
                match bind_one_relation(&mut graph, ridx, rel_map.as_slice()) {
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

fn clone_source_schema(
    graph: &PlanGraph,
    source_id: SourceId,
    origin: Origin,
) -> PlanResult<Schema> {
    let Some(source_def) = graph.resources().source(source_id) else {
        return Err(PlanError::UnresolvedSource { origin });
    };
    Ok(source_def.schema.clone())
}

fn bind_pushed_filters(
    graph: &PlanGraph,
    pushed: &[PushedFilter],
    source_schema: &Schema,
) -> PlanResult<Vec<PushedFilter>> {
    let mut bound_pushed = Vec::with_capacity(pushed.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < pushed.len() && err.is_none() {
        let pf_expr = pushed[i].expr;
        let pf_exact = pushed[i].exact;
        match verify_source_bound_expr(graph, pf_expr, source_schema) {
            Ok(bound_expr) => bound_pushed.push(PushedFilter {
                expr: bound_expr,
                exact: pf_exact,
            }),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(bound_pushed),
    }
}

fn bind_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<SelectItem> {
    let SelectItem::Expression {
        expr,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let bound_expr = bind_expr_to_relation(graph, *expr, child_schema)?;
    Ok(SelectItem::Expression {
        expr: bound_expr,
        alias: *alias,
        metadata: metadata.clone(),
    })
}

fn bind_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut bound_items = Vec::with_capacity(items.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < items.len() && err.is_none() {
        match bind_one_project_item(graph, &items[i], child_schema, origin) {
            Ok(it) => bound_items.push(it),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(bound_items),
    }
}

fn bind_key_exprs(
    graph: &mut PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<ExpressionId>> {
    let mut bound_keys = Vec::with_capacity(keys.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < keys.len() && err.is_none() {
        match bind_expr_to_relation(graph, keys[i], child_schema) {
            Ok(k) => bound_keys.push(k),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(bound_keys),
    }
}

fn clone_relation_opt(graph: &PlanGraph, rid: RelationId) -> Option<Relation> {
    let rel = graph.relation(rid)?;
    Some(rel.clone())
}

fn bind_one_relation(
    graph: &mut PlanGraph,
    ridx: usize,
    rel_map: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let rid = RelationId(ridx as u32);
    let Some(rel) = clone_relation_opt(graph, rid) else {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    };
    match rel.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Ready(source_id) = scan.source else {
                return Err(PlanError::UnresolvedSource { origin: rel.origin });
            };
            let source_schema = clone_source_schema(graph, source_id, rel.origin)?;
            let Deferred::Ready(read) = scan.read else {
                return Err(PlanError::ConstraintViolation { origin: rel.origin });
            };
            let bound_pushed =
                bind_pushed_filters(graph, read.pushed_filters.as_slice(), &source_schema)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Scan(Scan {
                    site: scan.site,
                    source: scan.source,
                    snapshot: scan.snapshot,
                    read: Deferred::Ready(ScanRead {
                        projection: read.projection,
                        pushed_filters: bound_pushed,
                        partition_count: read.partition_count,
                    }),
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel(rel_map, filter.input, rel.origin)?;
            let child_schema = clone_ready_schema(graph, mapped_input, rel.origin)?;
            let bound_pred = bind_expr_to_relation(graph, filter.predicate, &child_schema)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: mapped_input,
                    predicate: bound_pred,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel(rel_map, project.input, rel.origin)?;
            let child_schema = clone_ready_schema(graph, mapped_input, rel.origin)?;
            let bound_items =
                bind_project_items(graph, project.items.as_slice(), &child_schema, rel.origin)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: bound_items,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        RelationKind::ExchangeWrite(write) => {
            let mapped_input = lookup_rel(rel_map, write.input, rel.origin)?;
            let distribution = match write.distribution {
                ExchangeDistribution::Single => ExchangeDistribution::Single,
                ExchangeDistribution::RoundRobin { partitions } => {
                    ExchangeDistribution::RoundRobin { partitions }
                }
                ExchangeDistribution::Hash { keys, partitions } => {
                    let child_schema = clone_ready_schema(graph, mapped_input, rel.origin)?;
                    let bound_keys = bind_key_exprs(graph, keys.as_slice(), &child_schema)?;
                    ExchangeDistribution::Hash {
                        keys: bound_keys,
                        partitions,
                    }
                }
            };
            graph.append_relation_detached(Relation {
                kind: RelationKind::ExchangeWrite(ExchangeWrite {
                    input: mapped_input,
                    distribution,
                    mode: write.mode,
                    placement: write.placement,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        RelationKind::ExchangeRead(read) => {
            let mapped_prod = lookup_rel(rel_map, read.producer, rel.origin)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::ExchangeRead(ExchangeRead {
                    producer: mapped_prod,
                    mode: read.mode,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        RelationKind::Empty(_) | RelationKind::FragmentInput(_) => Ok(rid),
        RelationKind::SubqueryAlias(_) => {
            Err(PlanError::ConstraintViolation { origin: rel.origin })
        }
    }
}

fn push_call_args_rev(args: &[CallArgument], stack: &mut Vec<(ExpressionId, bool)>) {
    let mut i = args.len();
    while i > 0 {
        i -= 1;
        stack.push((args[i].expr, false));
    }
}

fn push_call_args_fwd(args: &[CallArgument], stack: &mut Vec<ExpressionId>) {
    let mut i: usize = 0;
    while i < args.len() {
        stack.push(args[i].expr);
        i += 1;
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

fn bind_expr_step(
    graph: &mut PlanGraph,
    eid: ExpressionId,
    ready: bool,
    child_schema: &RelationSchema,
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
        ExpressionKind::Column(col) => match col {
            ColumnReference::Resolved(attr_id)
            | ColumnReference::Bound {
                attribute: attr_id, ..
            } => {
                let Some(pos) = child_schema.position_of(attr_id) else {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expr.origin,
                    });
                };
                let pos_idx = pos as usize;
                if pos_idx >= child_schema.attributes.len() {
                    return Err(PlanError::InvalidIndex {
                        origin: expr.origin,
                    });
                }
                let attr_dt = child_schema.attributes[pos_idx].field.data_type;
                let attr_null = child_schema.attributes[pos_idx].field.nullable;
                let Some(ef) = expr.field.as_ready() else {
                    return Err(PlanError::ConstraintViolation {
                        origin: expr.origin,
                    });
                };
                if attr_dt != ef.data_type || attr_null != ef.nullable {
                    return Err(PlanError::TypeMismatch {
                        origin: expr.origin,
                    });
                }
                ExpressionKind::Column(ColumnReference::Bound {
                    attribute: attr_id,
                    slot: InputSlot {
                        input: InputIndex(0),
                        position: pos,
                    },
                })
            }
            ColumnReference::Unresolved(_) => {
                return Err(PlanError::UnresolvedColumn {
                    origin: expr.origin,
                });
            }
        },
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

fn bind_expr_to_relation(
    graph: &mut PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let orig_len = graph.expressions().len();
    let mut mapped: Vec<Option<ExpressionId>> = vec![None; orig_len];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((root, false));

    let mut err: Option<PlanError> = None;
    while let Some((eid, ready)) = stack.pop() {
        if err.is_none()
            && let Err(e) = bind_expr_step(
                graph,
                eid,
                ready,
                child_schema,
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

fn verify_source_bound_one(
    graph: &PlanGraph,
    eid: ExpressionId,
    source_schema: &Schema,
    stack: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let expr = clone_expression(graph, eid)?;
    match &expr.kind {
        ExpressionKind::Literal(_) => Ok(()),
        ExpressionKind::Column(ColumnReference::Bound { slot, .. }) => {
            if slot.input.0 != 0 {
                return Err(PlanError::InvalidIndex {
                    origin: expr.origin,
                });
            }
            let pos_idx = slot.position as usize;
            if pos_idx >= source_schema.fields.len() {
                return Err(PlanError::InvalidIndex {
                    origin: expr.origin,
                });
            }
            let src_dt = source_schema.fields[pos_idx].data_type;
            let src_null = source_schema.fields[pos_idx].nullable;
            let Some(ef) = expr.field.as_ready() else {
                return Err(PlanError::ConstraintViolation {
                    origin: expr.origin,
                });
            };
            if src_dt != ef.data_type || src_null != ef.nullable {
                return Err(PlanError::TypeMismatch {
                    origin: expr.origin,
                });
            }
            Ok(())
        }
        ExpressionKind::Column(_) => Err(PlanError::UnresolvedColumn {
            origin: expr.origin,
        }),
        ExpressionKind::Unary { expr: child, .. } => {
            stack.push(*child);
            Ok(())
        }
        ExpressionKind::Binary { left, right, .. } => {
            stack.push(*left);
            stack.push(*right);
            Ok(())
        }
        ExpressionKind::Cast(cast) => {
            stack.push(cast.expr);
            Ok(())
        }
        ExpressionKind::FunctionCall(call) => {
            push_call_args_fwd(call.arguments.as_slice(), stack);
            Ok(())
        }
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            Err(PlanError::ConstraintViolation {
                origin: expr.origin,
            })
        }
    }
}

fn verify_source_bound_expr(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> PlanResult<ExpressionId> {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
    let mut err: Option<PlanError> = None;
    while let Some(eid) = stack.pop() {
        if err.is_none() {
            if visits >= max_visits {
                err = Some(PlanError::ResourceLimit {
                    origin: Origin::none(),
                });
            } else {
                visits += 1;
                if let Err(e) = verify_source_bound_one(graph, eid, source_schema, &mut stack) {
                    err = Some(e);
                }
            }
        }
    }
    match err {
        Some(e) => Err(e),
        None => Ok(root),
    }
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
