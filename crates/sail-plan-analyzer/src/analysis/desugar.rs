// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::Field;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CallArgument, CastExpression, ColumnReference, Expression, ExpressionKind,
    FunctionCall, SelectItem, UnaryOperator, UnresolvedColumn,
};
use sail_plan_core::graph::id::{ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::Metadata;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_macros::rule;

/// Lowers surface syntax (`Wildcard`, `Alias`, `Between`, and `SubqueryAlias`) before resolution.
#[rule(
    method = desugar,
    requires(InputSyntaxValid),
    ensures(Desugared),
    preserves(),
)]
pub struct DesugarPlan;

#[derive(Clone)]
struct ScopeInfo {
    qualifier: Option<SymbolId>,
    column_names: Vec<SymbolId>,
}

fn collect_field_names(fields: &[Field]) -> Vec<SymbolId> {
    let mut names = Vec::with_capacity(fields.len());
    let mut i: usize = 0;
    while i < fields.len() {
        names.push(fields[i].name);
        i += 1;
    }
    names
}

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

fn lookup_scope(
    scopes: &[Option<ScopeInfo>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<ScopeInfo> {
    let idx = id.0 as usize;
    if idx < scopes.len() {
        match &scopes[idx] {
            Some(s) => Ok(s.clone()),
            None => Err(PlanError::InvalidIndex { origin }),
        }
    } else {
        Err(PlanError::InvalidIndex { origin })
    }
}

fn qualifier_matches(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    scope_qualifier: Option<SymbolId>,
    case_sensitive: bool,
) -> bool {
    if qualifier.is_empty() {
        return true;
    }
    let last_sym = qualifier[qualifier.len() - 1];
    match scope_qualifier {
        Some(sq) => graph.symbols().matches(last_sym, sq, case_sensitive),
        None => false,
    }
}

fn expand_wildcard_columns(
    graph: &mut PlanGraph,
    col_names: &[SymbolId],
    origin: Origin,
    new_items: &mut Vec<SelectItem>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut cidx: usize = 0;
    let mut err: Option<PlanError> = None;
    while cidx < col_names.len() && err.is_none() {
        let col_name = col_names[cidx];
        let expr = Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: Vec::new(),
                name: col_name,
                plan_id: None,
                is_metadata_column: false,
            })),
            origin,
        );
        match graph.append_expression(expr) {
            Ok(col_expr) => {
                new_items.push(SelectItem::Expression {
                    expr: col_expr,
                    alias: None,
                    metadata: None,
                });
                out_names.push(col_name);
            }
            Err(e) => err = Some(e),
        }
        cidx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn desugar_select_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    input_scope: &ScopeInfo,
    position: usize,
    case_sensitive: bool,
    origin: Origin,
    new_items: &mut Vec<SelectItem>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    match item {
        SelectItem::Wildcard { qualifier } => {
            if !qualifier_matches(
                graph,
                qualifier.as_slice(),
                input_scope.qualifier,
                case_sensitive,
            ) {
                return Err(PlanError::UnresolvedColumn { origin });
            }
            expand_wildcard_columns(
                graph,
                input_scope.column_names.as_slice(),
                origin,
                new_items,
                out_names,
            )
        }
        SelectItem::Expression {
            expr,
            alias,
            metadata,
        } => {
            let (unwrapped, hoisted_alias, hoisted_meta) = unwrap_top_alias(graph, *expr)?;
            let final_alias = match alias {
                Some(a) => Some(*a),
                None => hoisted_alias,
            };
            let final_meta = match metadata {
                Some(m) => Some(m.clone()),
                None => hoisted_meta,
            };
            let new_expr =
                desugar_expression(graph, unwrapped, input_scope.qualifier, case_sensitive)?;
            let derived_name = match final_alias {
                Some(a) => a,
                None => derive_expression_name(graph, new_expr, position)?,
            };
            out_names.push(derived_name);
            new_items.push(SelectItem::Expression {
                expr: new_expr,
                alias: final_alias,
                metadata: final_meta,
            });
            Ok(())
        }
    }
}

fn desugar_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
    let mut new_items: Vec<SelectItem> = Vec::new();
    let mut out_names: Vec<SymbolId> = Vec::new();
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < items.len() && err.is_none() {
        if let Err(e) = desugar_select_item(
            graph,
            &items[i],
            input_scope,
            i,
            case_sensitive,
            origin,
            &mut new_items,
            &mut out_names,
        ) {
            err = Some(e);
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok((new_items, out_names)),
    }
}

fn desugar_one_relation(
    graph: &mut PlanGraph,
    rid: RelationId,
    case_sensitive: bool,
    rel_map: &mut [Option<RelationId>],
    scopes: &mut [Option<ScopeInfo>],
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
            let Some(src_def) = graph.resources().source(sid) else {
                return Err(PlanError::UnresolvedSource { origin: rel.origin });
            };
            let names = collect_field_names(src_def.schema.fields.as_slice());
            let qualifier = Some(src_def.key.identifier);
            rel_map[ridx] = Some(rid);
            scopes[ridx] = Some(ScopeInfo {
                qualifier,
                column_names: names,
            });
            Ok(())
        }
        RelationKind::Empty(_) => {
            rel_map[ridx] = Some(rid);
            scopes[ridx] = Some(ScopeInfo {
                qualifier: None,
                column_names: Vec::new(),
            });
            Ok(())
        }
        RelationKind::SubqueryAlias(alias) => {
            let mapped_input = lookup_rel_id(rel_map, alias.input, rel.origin)?;
            let input_scope = lookup_scope(scopes, alias.input, rel.origin)?;
            rel_map[ridx] = Some(mapped_input);
            scopes[ridx] = Some(ScopeInfo {
                qualifier: Some(alias.alias),
                column_names: input_scope.column_names,
            });
            Ok(())
        }
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel_id(rel_map, filter.input, rel.origin)?;
            let input_scope = lookup_scope(scopes, filter.input, rel.origin)?;
            let new_pred = desugar_expression(
                graph,
                filter.predicate,
                input_scope.qualifier,
                case_sensitive,
            )?;
            let new_rel = Relation {
                kind: RelationKind::Filter(Filter {
                    input: mapped_input,
                    predicate: new_pred,
                }),
                schema: Deferred::pending(),
                origin: rel.origin,
            };
            let new_id = graph.append_relation_detached(new_rel)?;
            rel_map[ridx] = Some(new_id);
            scopes[ridx] = Some(input_scope);
            Ok(())
        }
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel_id(rel_map, project.input, rel.origin)?;
            let input_scope = lookup_scope(scopes, project.input, rel.origin)?;
            let (new_items, out_names) = desugar_project_items(
                graph,
                project.items.as_slice(),
                &input_scope,
                case_sensitive,
                rel.origin,
            )?;
            let new_rel = Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: new_items,
                }),
                schema: Deferred::pending(),
                origin: rel.origin,
            };
            let new_id = graph.append_relation_detached(new_rel)?;
            rel_map[ridx] = Some(new_id);
            scopes[ridx] = Some(ScopeInfo {
                qualifier: None,
                column_names: out_names,
            });
            Ok(())
        }
        RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => {
            Err(PlanError::ConstraintViolation { origin: rel.origin })
        }
    }
}

impl DesugarPlan {
    fn desugar(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let case_sensitive = graph.context().semantic.case_sensitive;

        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];
        let mut scopes: Vec<Option<ScopeInfo>> = vec![None; orig_rel_count];

        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
            if is_reach
                && let Err(e) = desugar_one_relation(
                    &mut graph,
                    RelationId(ridx as u32),
                    case_sensitive,
                    rel_map.as_mut_slice(),
                    scopes.as_mut_slice(),
                )
            {
                err = Some(e);
            }
            ridx += 1;
        }
        if let Some(e) = err {
            return Err(e);
        }

        if let PlanRoot::Relation(root_rid) = graph.root() {
            let mapped = lookup_rel_id(rel_map.as_slice(), root_rid, Origin::none())?;
            graph.select_relation_root(mapped)?;
        }

        graph.compact()
    }
}

fn step_top_alias(
    graph: &PlanGraph,
    eid: ExpressionId,
) -> PlanResult<Option<(ExpressionId, SymbolId, Option<Metadata>)>> {
    let Some(expr) = graph.expression(eid) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    match &expr.kind {
        ExpressionKind::Alias(a) => Ok(Some((a.expr, a.name, a.metadata.clone()))),
        _ => Ok(None),
    }
}

fn unwrap_top_alias(
    graph: &PlanGraph,
    start: ExpressionId,
) -> PlanResult<(ExpressionId, Option<SymbolId>, Option<Metadata>)> {
    let mut eid = start;
    let mut alias: Option<SymbolId> = None;
    let mut metadata: Option<Metadata> = None;
    let mut steps: usize = 0;
    let max_steps = graph.expressions().len() + 1;
    let mut done = false;
    let mut err: Option<PlanError> = None;
    while steps < max_steps && !done && err.is_none() {
        match step_top_alias(graph, eid) {
            Err(e) => {
                err = Some(e);
            }
            Ok(Some((next_eid, name, meta))) => {
                if alias.is_none() {
                    alias = Some(name);
                }
                if metadata.is_none() {
                    metadata = meta;
                }
                eid = next_eid;
            }
            Ok(None) => {
                done = true;
            }
        }
        steps += 1;
    }
    if let Some(e) = err {
        return Err(e);
    }
    if !done {
        return Err(PlanError::CycleDetected {
            origin: Origin::none(),
        });
    }
    Ok((eid, alias, metadata))
}

fn derive_expression_name(
    graph: &mut PlanGraph,
    eid: ExpressionId,
    position: usize,
) -> PlanResult<SymbolId> {
    if let Some(expr) = graph.expression(eid)
        && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind
    {
        return Ok(u.name);
    }
    let mut bytes = vec![b'_', b'c'];
    push_usize_decimal(&mut bytes, position);
    graph.intern_symbol(bytes)
}

fn push_usize_decimal(out: &mut Vec<u8>, mut value: usize) {
    if value == 0 {
        out.push(b'0');
        return;
    }
    let mut digits: Vec<u8> = Vec::new();
    while value > 0 {
        digits.push(b'0' + (value % 10) as u8);
        value /= 10;
    }
    while let Some(d) = digits.pop() {
        out.push(d);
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

fn desugar_expr_node(
    graph: &mut PlanGraph,
    expr: Expression,
    mapped: &[Option<ExpressionId>],
    scope_qualifier: Option<SymbolId>,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    match expr.kind {
        ExpressionKind::Literal(tv) => {
            graph.append_expression(Expression::new(ExpressionKind::Literal(tv), expr.origin))
        }
        ExpressionKind::Column(col) => {
            let updated = match col {
                ColumnReference::Unresolved(mut u) => {
                    if !u.qualifier.is_empty() {
                        if !qualifier_matches(
                            graph,
                            u.qualifier.as_slice(),
                            scope_qualifier,
                            case_sensitive,
                        ) {
                            return Err(PlanError::UnresolvedColumn {
                                origin: expr.origin,
                            });
                        }
                        u.qualifier.clear();
                    }
                    ColumnReference::Unresolved(u)
                }
                other => other,
            };
            graph.append_expression(Expression::new(
                ExpressionKind::Column(updated),
                expr.origin,
            ))
        }
        ExpressionKind::Unary { op, expr: child } => {
            let c = lookup_mapped(child, mapped, expr.origin)?;
            graph.append_expression(Expression::new(
                ExpressionKind::Unary { op, expr: c },
                expr.origin,
            ))
        }
        ExpressionKind::Binary { op, left, right } => {
            let l = lookup_mapped(left, mapped, expr.origin)?;
            let r = lookup_mapped(right, mapped, expr.origin)?;
            graph.append_expression(Expression::new(
                ExpressionKind::Binary {
                    op,
                    left: l,
                    right: r,
                },
                expr.origin,
            ))
        }
        ExpressionKind::Cast(cast) => {
            let c = lookup_mapped(cast.expr, mapped, expr.origin)?;
            graph.append_expression(Expression::new(
                ExpressionKind::Cast(CastExpression {
                    expr: c,
                    target_type: cast.target_type,
                    naming: cast.naming,
                    is_try: cast.is_try,
                }),
                expr.origin,
            ))
        }
        ExpressionKind::FunctionCall(call) => {
            let args = map_call_args(call.arguments.as_slice(), mapped, expr.origin)?;
            graph.append_expression(Expression::new(
                ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: call.function,
                    arguments: args,
                }),
                expr.origin,
            ))
        }
        ExpressionKind::Alias(alias) => lookup_mapped(alias.expr, mapped, expr.origin),
        ExpressionKind::Between(between) => {
            let val = lookup_mapped(between.expr, mapped, expr.origin)?;
            let lo = lookup_mapped(between.low, mapped, expr.origin)?;
            let hi = lookup_mapped(between.high, mapped, expr.origin)?;
            let ge = graph.append_expression(Expression::new(
                ExpressionKind::Binary {
                    op: BinaryOperator::GtEq,
                    left: val,
                    right: lo,
                },
                expr.origin,
            ))?;
            let le = graph.append_expression(Expression::new(
                ExpressionKind::Binary {
                    op: BinaryOperator::LtEq,
                    left: val,
                    right: hi,
                },
                expr.origin,
            ))?;
            let and_expr = graph.append_expression(Expression::new(
                ExpressionKind::Binary {
                    op: BinaryOperator::And,
                    left: ge,
                    right: le,
                },
                expr.origin,
            ))?;
            if between.negated {
                graph.append_expression(Expression::new(
                    ExpressionKind::Unary {
                        op: UnaryOperator::Not,
                        expr: and_expr,
                    },
                    expr.origin,
                ))
            } else {
                Ok(and_expr)
            }
        }
    }
}

fn clone_expr_opt(graph: &PlanGraph, eid: ExpressionId) -> Option<Expression> {
    let e = graph.expression(eid)?;
    Some(e.clone())
}

fn desugar_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    scope_qualifier: Option<SymbolId>,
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
                            ExpressionKind::Alias(alias) => stack.push((alias.expr, false)),
                            ExpressionKind::Between(between) => {
                                stack.push((between.high, false));
                                stack.push((between.low, false));
                                stack.push((between.expr, false));
                            }
                        }
                    } else {
                        match desugar_expr_node(
                            graph,
                            expr,
                            mapped.as_slice(),
                            scope_qualifier,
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
