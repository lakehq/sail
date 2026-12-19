// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{Attribute, DataType, Field, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    CallArgument, CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall,
    SelectItem,
};
use sail_plan_core::graph::id::{AttributeId, DataTypeId, ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::Metadata;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_macros::rule;

/// Resolves all column references to visible `AttributeId` bindings and establishes
/// `RelationSchema` for every reachable relation.
#[rule(
    method = resolve_columns,
    requires(Desugared),
    ensures(Desugared, ColumnsResolved),
    preserves(),
)]
pub struct ResolveColumns;

fn lookup_rel_id(
    map: &[Option<RelationId>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let idx = id.0 as usize;
    if idx < map.len() {
        let entry = map[idx];
        match entry {
            Some(r) => Ok(r),
            None => Err(PlanError::InvalidIndex { origin }),
        }
    } else {
        Err(PlanError::InvalidIndex { origin })
    }
}

fn ready_relation_schema(
    graph: &PlanGraph,
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    let Some(rel) = graph.relation(id) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    match rel.schema.as_ready() {
        Some(schema) => Ok(schema.clone()),
        None => Err(PlanError::InvalidStorage { origin }),
    }
}

fn allocate_attrs_from_fields(
    graph: &mut PlanGraph,
    fields: &[Field],
) -> PlanResult<Vec<Attribute>> {
    let mut attrs = Vec::with_capacity(fields.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < fields.len() && err.is_none() {
        match graph.allocate_attribute_id() {
            Ok(attr_id) => attrs.push(Attribute {
                id: attr_id,
                field: fields[i].clone(),
            }),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(attrs),
    }
}

fn get_resolved_col_attr(
    graph: &PlanGraph,
    eid: ExpressionId,
    child_schema: &RelationSchema,
) -> Option<Attribute> {
    let e = graph.expression(eid)?;
    let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = e.kind else {
        return None;
    };
    let attr = child_schema.attribute(attr_id)?;
    Some(attr.clone())
}

fn resolve_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
    position: usize,
    origin: Origin,
    used_ids: &mut Vec<AttributeId>,
) -> PlanResult<(SelectItem, Attribute, bool)> {
    let SelectItem::Expression {
        expr,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let new_expr = resolve_expression_columns(graph, *expr, child_schema, case_sensitive)?;
    let resolved_col_attr = get_resolved_col_attr(graph, new_expr, child_schema);

    let (attr, is_passthrough) = if let Some(in_attr) = resolved_col_attr {
        let out_id = if alias.is_none()
            && metadata.is_none()
            && !contains_attr(used_ids.as_slice(), in_attr.id)
        {
            in_attr.id
        } else {
            graph.allocate_attribute_id()?
        };
        used_ids.push(out_id);
        let name = alias.unwrap_or(in_attr.field.name);
        let field_meta = match metadata {
            Some(m) => m.clone(),
            None => in_attr.field.metadata.clone(),
        };
        (
            Attribute {
                id: out_id,
                field: Field {
                    name,
                    data_type: in_attr.field.data_type,
                    nullable: in_attr.field.nullable,
                    metadata: field_meta,
                },
            },
            true,
        )
    } else {
        let out_id = graph.allocate_attribute_id()?;
        used_ids.push(out_id);
        let name = match alias {
            Some(a) => *a,
            None => derive_fallback_name(graph, position)?,
        };
        let field_meta = match metadata {
            Some(m) => m.clone(),
            None => Metadata::empty(),
        };
        (
            Attribute {
                id: out_id,
                field: Field {
                    name,
                    data_type: placeholder_null_type,
                    nullable: true,
                    metadata: field_meta,
                },
            },
            false,
        )
    };
    Ok((
        SelectItem::Expression {
            expr: new_expr,
            alias: *alias,
            metadata: metadata.clone(),
        },
        attr,
        is_passthrough,
    ))
}

fn resolve_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>, bool)> {
    let mut new_items: Vec<SelectItem> = Vec::with_capacity(items.len());
    let mut out_attrs: Vec<Attribute> = Vec::with_capacity(items.len());
    let mut used_ids: Vec<AttributeId> = Vec::new();
    let mut all_passthrough = true;
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < items.len() && err.is_none() {
        match resolve_one_project_item(
            graph,
            &items[i],
            child_schema,
            case_sensitive,
            placeholder_null_type,
            i,
            origin,
            &mut used_ids,
        ) {
            Ok((ni, attr, passthrough)) => {
                if !passthrough {
                    all_passthrough = false;
                }
                new_items.push(ni);
                out_attrs.push(attr);
            }
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok((new_items, out_attrs, all_passthrough)),
    }
}

fn resolve_one_relation(
    graph: &mut PlanGraph,
    rid: RelationId,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
    rel_map: &mut [Option<RelationId>],
) -> PlanResult<()> {
    let Some(rel_ref) = graph.relation(rid) else {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    };
    let rel = rel_ref.clone();
    let ridx = rid.0 as usize;
    match rel.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Ready(sid) = scan.source else {
                return Err(PlanError::UnresolvedSource { origin: rel.origin });
            };
            let schema = match rel.schema {
                Deferred::Ready(existing) => existing,
                Deferred::Pending(_) => {
                    let Some(source_def_ref) = graph.resources().source(sid) else {
                        return Err(PlanError::UnresolvedSource { origin: rel.origin });
                    };
                    let source_def = source_def_ref.clone();
                    let attrs =
                        allocate_attrs_from_fields(graph, source_def.schema.fields.as_slice())?;
                    RelationSchema {
                        attributes: attrs,
                        metadata: source_def.schema.metadata,
                    }
                }
            };
            if let Some(slot) = graph.relation_mut(rid) {
                slot.schema = Deferred::Ready(schema);
            }
            rel_map[ridx] = Some(rid);
            Ok(())
        }
        RelationKind::Empty(_) => {
            let schema = RelationSchema::new(Vec::new());
            if let Some(slot) = graph.relation_mut(rid) {
                slot.schema = Deferred::Ready(schema);
            }
            rel_map[ridx] = Some(rid);
            Ok(())
        }
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel_id(rel_map, filter.input, rel.origin)?;
            let child_schema = ready_relation_schema(graph, mapped_input, rel.origin)?;
            let new_pred =
                resolve_expression_columns(graph, filter.predicate, &child_schema, case_sensitive)?;
            let new_rel = Relation {
                kind: RelationKind::Filter(Filter {
                    input: mapped_input,
                    predicate: new_pred,
                }),
                schema: Deferred::Ready(child_schema),
                origin: rel.origin,
            };
            let new_id = graph.append_relation_detached(new_rel)?;
            rel_map[ridx] = Some(new_id);
            Ok(())
        }
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel_id(rel_map, project.input, rel.origin)?;
            let child_schema = ready_relation_schema(graph, mapped_input, rel.origin)?;
            let (new_items, out_attrs, all_passthrough) = resolve_project_items(
                graph,
                project.items.as_slice(),
                &child_schema,
                case_sensitive,
                placeholder_null_type,
                rel.origin,
            )?;
            let schema_meta = if all_passthrough {
                child_schema.metadata
            } else {
                Metadata::empty()
            };
            let new_rel = Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: new_items,
                }),
                schema: Deferred::Ready(RelationSchema {
                    attributes: out_attrs,
                    metadata: schema_meta,
                }),
                origin: rel.origin,
            };
            let new_id = graph.append_relation_detached(new_rel)?;
            rel_map[ridx] = Some(new_id);
            Ok(())
        }
        _ => Err(PlanError::ConstraintViolation { origin: rel.origin }),
    }
}

impl ResolveColumns {
    fn resolve_columns(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let case_sensitive = graph.context().semantic.case_sensitive;
        let placeholder_null_type = graph.add_data_type(DataType::Null)?;

        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];
        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
            if is_reach
                && let Err(e) = resolve_one_relation(
                    &mut graph,
                    RelationId(ridx as u32),
                    case_sensitive,
                    placeholder_null_type,
                    rel_map.as_mut_slice(),
                )
            {
                err = Some(e);
            }
            ridx += 1;
        }
        if let Some(e) = err {
            return Err(e);
        }

        if let sail_plan_core::graph::PlanRoot::Relation(root_rid) = graph.root() {
            let mapped = lookup_rel_id(rel_map.as_slice(), root_rid, Origin::none())?;
            graph.select_relation_root(mapped)?;
        }

        graph.compact()
    }
}

fn contains_attr(list: &[AttributeId], target: AttributeId) -> bool {
    let mut i: usize = 0;
    let mut found = false;
    while i < list.len() && !found {
        if list[i] == target {
            found = true;
        }
        i += 1;
    }
    found
}

fn derive_fallback_name(graph: &mut PlanGraph, position: usize) -> PlanResult<SymbolId> {
    let mut bytes = vec![b'_', b'c'];
    if position == 0 {
        bytes.push(b'0');
    } else {
        let mut digits: Vec<u8> = Vec::new();
        let mut value = position;
        while value > 0 {
            digits.push(b'0' + (value % 10) as u8);
            value /= 10;
        }
        while let Some(d) = digits.pop() {
            bytes.push(d);
        }
    }
    graph.intern_symbol(bytes)
}

fn lookup_column(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<AttributeId> {
    let mut found: Option<AttributeId> = None;
    let mut ambiguous = false;
    let mut i: usize = 0;
    while i < schema.attributes.len() && !ambiguous {
        let attr = &schema.attributes[i];
        if graph
            .symbols()
            .matches(attr.field.name, name, case_sensitive)
        {
            if found.is_some() {
                ambiguous = true;
            } else {
                found = Some(attr.id);
            }
        }
        i += 1;
    }
    if ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    match found {
        Some(id) => Ok(id),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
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
        let arg = &args_in[i];
        match lookup_mapped(arg.expr, mapped, origin) {
            Ok(e) => args.push(CallArgument {
                name: arg.name,
                expr: e,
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

fn resolve_expr_node(
    graph: &mut PlanGraph,
    expr: Expression,
    mapped: &[Option<ExpressionId>],
    input_schema: &RelationSchema,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    let new_kind = match expr.kind {
        ExpressionKind::Literal(tv) => ExpressionKind::Literal(tv),
        ExpressionKind::Column(col) => match col {
            ColumnReference::Unresolved(u) => {
                if !u.qualifier.is_empty() || u.is_metadata_column {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expr.origin,
                    });
                }
                let attr_id =
                    lookup_column(graph, input_schema, u.name, case_sensitive, expr.origin)?;
                ExpressionKind::Column(ColumnReference::Resolved(attr_id))
            }
            ColumnReference::Resolved(attr_id) => {
                if input_schema.attribute(attr_id).is_none() {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expr.origin,
                    });
                }
                ExpressionKind::Column(ColumnReference::Resolved(attr_id))
            }
            ColumnReference::Bound { attribute, .. } => {
                if input_schema.attribute(attribute).is_none() {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expr.origin,
                    });
                }
                ExpressionKind::Column(ColumnReference::Resolved(attribute))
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
    graph.append_expression(Expression::new(new_kind, expr.origin))
}

fn clone_expr_opt(graph: &PlanGraph, eid: ExpressionId) -> Option<Expression> {
    let e = graph.expression(eid)?;
    Some(e.clone())
}

fn resolve_expression_columns(
    graph: &mut PlanGraph,
    root: ExpressionId,
    input_schema: &RelationSchema,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    let orig_len = graph.expressions().len();
    let mut mapped: Vec<Option<ExpressionId>> = vec![None; orig_len];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((root, false));
    let mut err: Option<PlanError> = None;

    while err.is_none() {
        let Some((eid, ready)) = stack.pop() else {
            break;
        };
        let eidx = eid.0 as usize;
        let already = eidx < mapped.len() && mapped[eidx].is_some();
        if !already {
            match clone_expr_opt(graph, eid) {
                None => {
                    err = Some(PlanError::InvalidIndex {
                        origin: Origin::none(),
                    });
                }
                Some(expr) => {
                    if !ready {
                        stack.push((eid, true));
                        match &expr.kind {
                            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
                            ExpressionKind::Unary { expr: child, .. } => {
                                stack.push((*child, false))
                            }
                            ExpressionKind::Binary { left, right, .. } => {
                                stack.push((*right, false));
                                stack.push((*left, false));
                            }
                            ExpressionKind::Cast(cast) => stack.push((cast.expr, false)),
                            ExpressionKind::FunctionCall(call) => {
                                push_call_args_rev(call.arguments.as_slice(), &mut stack);
                            }
                            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                                err = Some(PlanError::ConstraintViolation {
                                    origin: expr.origin,
                                });
                            }
                        }
                    } else {
                        match resolve_expr_node(
                            graph,
                            expr,
                            mapped.as_slice(),
                            input_schema,
                            case_sensitive,
                        ) {
                            Ok(new_id) => {
                                if eidx < mapped.len() {
                                    mapped[eidx] = Some(new_id);
                                }
                            }
                            Err(e) => err = Some(e),
                        }
                    }
                }
            }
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
