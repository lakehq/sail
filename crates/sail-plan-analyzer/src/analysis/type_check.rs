// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{Attribute, DataType, Field, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CallArgument, CastExpression, CastNaming, ColumnReference, Expression,
    ExpressionKind, ExpressionProperties, FunctionCall, SelectItem, UnaryOperator,
};
use sail_plan_core::graph::id::{DataTypeId, ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::Metadata;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::graph::symbol::bytes_equal;
use sail_plan_macros::rule;

/// Type-checks expressions and relations, inserts explicit coercions, and establishes `WellTyped`.
#[rule(
    method = check_types,
    requires(Desugared, ColumnsResolved, FunctionsResolved),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(),
)]
pub struct CheckTypes;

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

fn ready_expr_field_and_props(
    graph: &PlanGraph,
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<(Field, ExpressionProperties)> {
    let Some(expr) = graph.expression(id) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    let Some(field) = expr.field.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(props) = expr.properties.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    Ok((field.clone(), *props))
}

fn type_check_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    existing_attr: &Attribute,
    child_schema: &RelationSchema,
    bool_type: DataTypeId,
    default_expr_name: SymbolId,
    origin: Origin,
) -> PlanResult<(SelectItem, Attribute)> {
    let SelectItem::Expression {
        expr,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let typed_expr =
        type_check_expression(graph, *expr, child_schema, bool_type, default_expr_name)?;
    let (expr_field, _) = ready_expr_field_and_props(graph, typed_expr, origin)?;
    let new_attr = Attribute {
        id: existing_attr.id,
        field: Field {
            name: existing_attr.field.name,
            data_type: expr_field.data_type,
            nullable: expr_field.nullable,
            metadata: existing_attr.field.metadata.clone(),
        },
    };
    let new_item = SelectItem::Expression {
        expr: typed_expr,
        alias: *alias,
        metadata: metadata.clone(),
    };
    Ok((new_item, new_attr))
}

fn type_check_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    existing_attrs: &[Attribute],
    child_schema: &RelationSchema,
    bool_type: DataTypeId,
    default_expr_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    if existing_attrs.len() != items.len() {
        return Err(PlanError::InvalidProjection { origin });
    }
    let mut new_items: Vec<SelectItem> = Vec::with_capacity(items.len());
    let mut new_attrs: Vec<Attribute> = Vec::with_capacity(items.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < items.len() && err.is_none() {
        match type_check_one_project_item(
            graph,
            &items[i],
            &existing_attrs[i],
            child_schema,
            bool_type,
            default_expr_name,
            origin,
        ) {
            Ok((ni, na)) => {
                new_items.push(ni);
                new_attrs.push(na);
            }
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok((new_items, new_attrs)),
    }
}

fn type_check_one_relation(
    graph: &mut PlanGraph,
    rid: RelationId,
    bool_type: DataTypeId,
    default_expr_name: SymbolId,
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
        RelationKind::Scan(_) | RelationKind::Empty(_) => {
            rel_map[ridx] = Some(rid);
            Ok(())
        }
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel_id(rel_map, filter.input, rel.origin)?;
            let child_schema = ready_relation_schema(graph, mapped_input, rel.origin)?;
            let mut typed_pred = type_check_expression(
                graph,
                filter.predicate,
                &child_schema,
                bool_type,
                default_expr_name,
            )?;
            let pred_dt = expr_data_type(graph, typed_pred)?;
            if pred_dt == DataType::Null {
                typed_pred =
                    wrap_cast(graph, typed_pred, bool_type, default_expr_name, rel.origin)?;
            } else if pred_dt != DataType::Boolean {
                return Err(PlanError::InvalidPredicate { origin: rel.origin });
            }
            let new_rel = Relation {
                kind: RelationKind::Filter(Filter {
                    input: mapped_input,
                    predicate: typed_pred,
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
            let Deferred::Ready(existing_schema) = rel.schema else {
                return Err(PlanError::InvalidStorage { origin: rel.origin });
            };
            let (new_items, new_attrs) = type_check_project_items(
                graph,
                project.items.as_slice(),
                existing_schema.attributes.as_slice(),
                &child_schema,
                bool_type,
                default_expr_name,
                rel.origin,
            )?;
            let new_rel = Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: new_items,
                }),
                schema: Deferred::Ready(RelationSchema {
                    attributes: new_attrs,
                    metadata: existing_schema.metadata,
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

impl CheckTypes {
    fn check_types(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let bool_type = graph.add_data_type(DataType::Boolean)?;
        let default_expr_name = graph.intern_symbol(vec![b'e', b'x', b'p', b'r'])?;

        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];
        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
            if is_reach
                && let Err(e) = type_check_one_relation(
                    &mut graph,
                    RelationId(ridx as u32),
                    bool_type,
                    default_expr_name,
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

fn expr_data_type(graph: &PlanGraph, id: ExpressionId) -> PlanResult<DataType> {
    let Some(expr) = graph.expression(id) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let Some(field) = expr.field.as_ready() else {
        return Err(PlanError::InvalidStorage {
            origin: expr.origin,
        });
    };
    let Some(dt) = graph.data_type(field.data_type) else {
        return Err(PlanError::InvalidIndex {
            origin: expr.origin,
        });
    };
    Ok(dt.clone())
}

fn wrap_cast(
    graph: &mut PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (child_field, child_props) = ready_expr_field_and_props(graph, child, origin)?;
    if child_field.data_type == target_type {
        return Ok(child);
    }
    let expr = Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expr: child,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field {
            name: default_name,
            data_type: target_type,
            nullable: child_field.nullable,
            metadata: Metadata::empty(),
        }),
        properties: Deferred::Ready(child_props),
        origin,
    };
    graph.append_expression(expr)
}

fn find_common_type(
    graph: &mut PlanGraph,
    a: DataTypeId,
    b: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    if a == b {
        return Ok(Some(a));
    }
    let Some(dt_a_ref) = graph.data_type(a) else {
        return Ok(None);
    };
    let dt_a = dt_a_ref.clone();
    let Some(dt_b_ref) = graph.data_type(b) else {
        return Ok(None);
    };
    let dt_b = dt_b_ref.clone();
    if dt_a == DataType::Null {
        return Ok(Some(b));
    }
    if dt_b == DataType::Null {
        return Ok(Some(a));
    }
    let common = match (dt_a, dt_b) {
        (DataType::Utf8, DataType::Utf8View) | (DataType::Utf8View, DataType::Utf8) => {
            Some(DataType::Utf8View)
        }
        (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => {
            Some(DataType::LargeUtf8)
        }
        (DataType::Utf8View, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8View) => {
            Some(DataType::Utf8View)
        }
        (x, y) => widen_numeric(&x, &y),
    };
    match common {
        Some(dt) => Ok(Some(graph.add_data_type(dt)?)),
        None => Ok(None),
    }
}

fn numeric_rank(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        DataType::Float32 => Some(5),
        DataType::Float64 => Some(6),
        _ => None,
    }
}

fn widen_numeric(a: &DataType, b: &DataType) -> Option<DataType> {
    let ra = numeric_rank(a)?;
    let rb = numeric_rank(b)?;
    let max_r = if ra >= rb { ra } else { rb };
    match max_r {
        1 => Some(DataType::Int8),
        2 => Some(DataType::Int16),
        3 => Some(DataType::Int32),
        4 => Some(DataType::Int64),
        5 => Some(DataType::Float32),
        6 => Some(DataType::Float64),
        _ => None,
    }
}

fn push_call_args_rev(args: &[CallArgument], stack: &mut Vec<(ExpressionId, bool)>) {
    let mut i = args.len();
    while i > 0 {
        i -= 1;
        stack.push((args[i].expr, false));
    }
}

type TypedCallArgs = (Vec<CallArgument>, Vec<Field>, bool, bool, bool);

fn collect_typed_call_args(
    graph: &PlanGraph,
    args_in: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<TypedCallArgs> {
    let mut typed_args: Vec<CallArgument> = Vec::with_capacity(args_in.len());
    let mut arg_fields: Vec<Field> = Vec::with_capacity(args_in.len());
    let mut volatile = false;
    let mut fallible = false;
    let mut constant = true;
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < args_in.len() && err.is_none() {
        let arg_expr = args_in[i].expr;
        match lookup_mapped(arg_expr, mapped, origin) {
            Err(e) => err = Some(e),
            Ok(mapped_arg) => match ready_expr_field_and_props(graph, mapped_arg, origin) {
                Err(e) => err = Some(e),
                Ok((af, ap)) => {
                    if ap.volatile {
                        volatile = true;
                    }
                    if ap.fallible {
                        fallible = true;
                    }
                    if !ap.constant {
                        constant = false;
                    }
                    arg_fields.push(af);
                    typed_args.push(CallArgument {
                        name: None,
                        expr: mapped_arg,
                    });
                }
            },
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok((typed_args, arg_fields, volatile, fallible, constant)),
    }
}

fn compute_coalesce_type(
    graph: &mut PlanGraph,
    arg_fields: &[Field],
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    if arg_fields.is_empty() {
        return Err(PlanError::InvalidArity { origin });
    }
    let mut common = arg_fields[0].data_type;
    let mut all_nullable = arg_fields[0].nullable;
    let mut j: usize = 1;
    let mut err: Option<PlanError> = None;
    while j < arg_fields.len() && err.is_none() {
        let af_dt = arg_fields[j].data_type;
        let af_null = arg_fields[j].nullable;
        match find_common_type(graph, common, af_dt) {
            Ok(Some(next_common)) => {
                common = next_common;
                all_nullable = all_nullable && af_null;
            }
            Ok(None) => err = Some(PlanError::TypeMismatch { origin }),
            Err(e) => err = Some(e),
        }
        j += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok((common, all_nullable)),
    }
}

fn coerce_call_args(
    graph: &mut PlanGraph,
    typed_args: &mut [CallArgument],
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<()> {
    let mut k: usize = 0;
    let mut err: Option<PlanError> = None;
    while k < typed_args.len() && err.is_none() {
        let orig_expr = typed_args[k].expr;
        match wrap_cast(graph, orig_expr, target_type, default_name, origin) {
            Ok(casted) => typed_args[k].expr = casted,
            Err(e) => err = Some(e),
        }
        k += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn type_check_function_call(
    graph: &mut PlanGraph,
    call: FunctionCall,
    mapped: &[Option<ExpressionId>],
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Deferred::Ready(fid) = call.function else {
        return Err(PlanError::UnresolvedFunction { origin });
    };
    let Some(fdef_ref) = graph.resources().function(fid) else {
        return Err(PlanError::UnresolvedFunction { origin });
    };
    let fdef = *fdef_ref;
    let Some(prim_bytes_ref) = graph.symbols().get_bytes(fdef.primitive.name) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    let prim_bytes: Vec<u8> = prim_bytes_ref.to_vec();
    let (mut typed_args, arg_fields, arg_vol, arg_fall, arg_const) =
        collect_typed_call_args(graph, call.arguments.as_slice(), mapped, origin)?;
    let volatile = !fdef.options.deterministic || arg_vol;
    let fallible = fdef.options.fallible || arg_fall;
    let constant = fdef.options.deterministic && arg_const;

    let (res_type, res_nullable) = if bytes_equal(prim_bytes.as_slice(), b"sail.abs")
        || bytes_equal(prim_bytes.as_slice(), b"sail.lower")
        || bytes_equal(prim_bytes.as_slice(), b"sail.upper")
    {
        if arg_fields.len() != 1 {
            return Err(PlanError::InvalidArity { origin });
        }
        (arg_fields[0].data_type, arg_fields[0].nullable)
    } else if bytes_equal(prim_bytes.as_slice(), b"sail.length") {
        if arg_fields.len() != 1 {
            return Err(PlanError::InvalidArity { origin });
        }
        let i32_type = graph.add_data_type(DataType::Int32)?;
        (i32_type, arg_fields[0].nullable)
    } else if bytes_equal(prim_bytes.as_slice(), b"sail.coalesce") {
        let (common, all_nullable) = compute_coalesce_type(graph, arg_fields.as_slice(), origin)?;
        coerce_call_args(
            graph,
            typed_args.as_mut_slice(),
            common,
            default_name,
            origin,
        )?;
        (common, all_nullable)
    } else {
        return Err(PlanError::UnresolvedFunction { origin });
    };

    graph.append_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site: call.site,
            function: Deferred::Ready(fid),
            arguments: typed_args,
        }),
        field: Deferred::Ready(Field::new(default_name, res_type, res_nullable)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile,
            fallible,
            constant,
        }),
        origin,
    })
}

fn type_check_expr_node(
    graph: &mut PlanGraph,
    expr: Expression,
    mapped: &[Option<ExpressionId>],
    input_schema: &RelationSchema,
    bool_type: DataTypeId,
    default_name: SymbolId,
) -> PlanResult<ExpressionId> {
    match expr.kind {
        ExpressionKind::Literal(tv) => {
            let nullable = tv.value.is_none();
            graph.append_expression(Expression {
                kind: ExpressionKind::Literal(tv),
                field: Deferred::Ready(Field::new(default_name, tv.data_type, nullable)),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin: expr.origin,
            })
        }
        ExpressionKind::Column(col) => match col {
            ColumnReference::Resolved(attr_id) => {
                let Some(attr) = input_schema.attribute(attr_id) else {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expr.origin,
                    });
                };
                graph.append_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                    field: Deferred::Ready(attr.field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin: expr.origin,
                })
            }
            _ => Err(PlanError::ConstraintViolation {
                origin: expr.origin,
            }),
        },
        ExpressionKind::Unary { op, expr: child } => {
            let c = lookup_mapped(child, mapped, expr.origin)?;
            let (c_field, c_props) = ready_expr_field_and_props(graph, c, expr.origin)?;
            let Some(c_dt_ref) = graph.data_type(c_field.data_type) else {
                return Err(PlanError::InvalidIndex {
                    origin: expr.origin,
                });
            };
            let c_dt = c_dt_ref.clone();
            let (final_c, res_type, res_nullable) = match op {
                UnaryOperator::Not => {
                    let c2 = if c_dt == DataType::Null {
                        wrap_cast(graph, c, bool_type, default_name, expr.origin)?
                    } else if c_dt == DataType::Boolean {
                        c
                    } else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    (c2, bool_type, c_field.nullable)
                }
                UnaryOperator::IsNull | UnaryOperator::IsNotNull => (c, bool_type, false),
                UnaryOperator::IsTrue
                | UnaryOperator::IsNotTrue
                | UnaryOperator::IsFalse
                | UnaryOperator::IsNotFalse => {
                    let c2 = if c_dt == DataType::Null {
                        wrap_cast(graph, c, bool_type, default_name, expr.origin)?
                    } else if c_dt == DataType::Boolean {
                        c
                    } else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    (c2, bool_type, false)
                }
                UnaryOperator::Negate => {
                    if numeric_rank(&c_dt).is_none() {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    }
                    (c, c_field.data_type, c_field.nullable)
                }
            };
            graph.append_expression(Expression {
                kind: ExpressionKind::Unary { op, expr: final_c },
                field: Deferred::Ready(Field::new(default_name, res_type, res_nullable)),
                properties: Deferred::Ready(c_props),
                origin: expr.origin,
            })
        }
        ExpressionKind::Binary { op, left, right } => {
            let l = lookup_mapped(left, mapped, expr.origin)?;
            let r = lookup_mapped(right, mapped, expr.origin)?;
            let (lf, lp) = ready_expr_field_and_props(graph, l, expr.origin)?;
            let (rf, rp) = ready_expr_field_and_props(graph, r, expr.origin)?;
            let (final_l, final_r, res_type, res_nullable, extra_fallible) = match op {
                BinaryOperator::And | BinaryOperator::Or => {
                    let ldt = expr_data_type(graph, l)?;
                    let rdt = expr_data_type(graph, r)?;
                    let l2 = if ldt == DataType::Null {
                        wrap_cast(graph, l, bool_type, default_name, expr.origin)?
                    } else if ldt == DataType::Boolean {
                        l
                    } else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    let r2 = if rdt == DataType::Null {
                        wrap_cast(graph, r, bool_type, default_name, expr.origin)?
                    } else if rdt == DataType::Boolean {
                        r
                    } else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    (l2, r2, bool_type, lf.nullable || rf.nullable, false)
                }
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq => {
                    let Some(common) = find_common_type(graph, lf.data_type, rf.data_type)? else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    let l2 = wrap_cast(graph, l, common, default_name, expr.origin)?;
                    let r2 = wrap_cast(graph, r, common, default_name, expr.origin)?;
                    (l2, r2, bool_type, lf.nullable || rf.nullable, false)
                }
                BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom => {
                    let Some(common) = find_common_type(graph, lf.data_type, rf.data_type)? else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    let l2 = wrap_cast(graph, l, common, default_name, expr.origin)?;
                    let r2 = wrap_cast(graph, r, common, default_name, expr.origin)?;
                    (l2, r2, bool_type, false, false)
                }
                BinaryOperator::Add
                | BinaryOperator::Sub
                | BinaryOperator::Mul
                | BinaryOperator::Div
                | BinaryOperator::Mod => {
                    let Some(common) = find_common_type(graph, lf.data_type, rf.data_type)? else {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    };
                    let Some(cdt) = graph.data_type(common) else {
                        return Err(PlanError::InvalidIndex {
                            origin: expr.origin,
                        });
                    };
                    if numeric_rank(cdt).is_none() {
                        return Err(PlanError::TypeMismatch {
                            origin: expr.origin,
                        });
                    }
                    let l2 = wrap_cast(graph, l, common, default_name, expr.origin)?;
                    let r2 = wrap_cast(graph, r, common, default_name, expr.origin)?;
                    let div_or_mod = matches!(op, BinaryOperator::Div | BinaryOperator::Mod);
                    (
                        l2,
                        r2,
                        common,
                        lf.nullable || rf.nullable || div_or_mod,
                        div_or_mod && graph.context().semantic.ansi_mode,
                    )
                }
            };
            let props = ExpressionProperties {
                volatile: lp.volatile || rp.volatile,
                fallible: lp.fallible || rp.fallible || extra_fallible,
                constant: lp.constant && rp.constant,
            };
            graph.append_expression(Expression {
                kind: ExpressionKind::Binary {
                    op,
                    left: final_l,
                    right: final_r,
                },
                field: Deferred::Ready(Field::new(default_name, res_type, res_nullable)),
                properties: Deferred::Ready(props),
                origin: expr.origin,
            })
        }
        ExpressionKind::Cast(cast) => {
            let c = lookup_mapped(cast.expr, mapped, expr.origin)?;
            let (cf, cp) = ready_expr_field_and_props(graph, c, expr.origin)?;
            let nullable = cf.nullable || cast.is_try;
            let props = ExpressionProperties {
                volatile: cp.volatile,
                fallible: cp.fallible || (!cast.is_try && graph.context().semantic.ansi_mode),
                constant: cp.constant,
            };
            graph.append_expression(Expression {
                kind: ExpressionKind::Cast(CastExpression {
                    expr: c,
                    target_type: cast.target_type,
                    naming: cast.naming,
                    is_try: cast.is_try,
                }),
                field: Deferred::Ready(Field::new(default_name, cast.target_type, nullable)),
                properties: Deferred::Ready(props),
                origin: expr.origin,
            })
        }
        ExpressionKind::FunctionCall(call) => {
            type_check_function_call(graph, call, mapped, default_name, expr.origin)
        }
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            Err(PlanError::ConstraintViolation {
                origin: expr.origin,
            })
        }
    }
}

fn clone_expr_opt(graph: &PlanGraph, eid: ExpressionId) -> Option<Expression> {
    let e = graph.expression(eid)?;
    Some(e.clone())
}

fn type_check_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    input_schema: &RelationSchema,
    bool_type: DataTypeId,
    default_name: SymbolId,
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
                        match type_check_expr_node(
                            graph,
                            expr,
                            mapped.as_slice(),
                            input_schema,
                            bool_type,
                            default_name,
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
