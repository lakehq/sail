// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::remap::{
    GraphIdMaps, clear_aggregate_slot_mapping, remap_relation_kind,
};
use sail_plan_core::graph::{
    CallArgument, Expression, ExpressionId, ExpressionKind, Origin, PlanGraph, Relation,
    RelationId, RelationKind, SubqueryRefKind, WindowExpression, WindowFrameBoundary, WindowSpec,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::analysis::bind_scopes::helpers::{
    clone_relation_with_fresh_sites, find_mapped_relation, resolve_placeholder_param,
};
use crate::analysis::bind_scopes::worklist::LexicalScope;
use crate::analysis::helpers::{
    rebuild_expression_with_mapped_children, remap_mapped_exprs, remap_mapped_sort_orders,
    remap_mapped_window_frame,
};

pub(crate) fn rebuild_relation_with_bound_scope(
    graph: &mut PlanGraph,
    id: RelationId,
    direct_map: &[(RelationId, RelationId)],
    sub_map: &[(RelationId, RelationId)],
    scope: &LexicalScope,
) -> PlanResult<RelationId> {
    let relation = graph.require_relation(id, Origin::none())?.clone();
    let origin = relation.origin;

    match &relation.kind {
        RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::FragmentInput(_) => return Ok(id),
        RelationKind::WithCtes(_)
        | RelationKind::WithRelations(_)
        | RelationKind::WithParameters(_)
        | RelationKind::NamedWindows(_)
        | RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::PartitionedTopK(_)
        | RelationKind::LocalLimit(_)
        | RelationKind::Buffer(_)
        | RelationKind::Cooperative(_)
        | RelationKind::OutputRequirement(_) => {
            return Err(PlanError::ConstraintViolation { origin });
        }
        _ => {}
    }

    let mut inputs = Vec::new();
    relation.kind.push_inputs(&mut inputs);
    let relation_map =
        build_direct_relation_map(graph.relations().len(), inputs.as_slice(), direct_map);

    let mut root_exprs = Vec::new();
    relation.kind.push_root_expressions(&mut root_exprs);
    let expression_map = bind_expression_map(graph, root_exprs.as_slice(), scope, sub_map)?;

    let maps =
        GraphIdMaps::expressions_and_relations(expression_map.as_slice(), relation_map.as_slice());
    let mut kind = remap_relation_kind(&relation.kind, maps, origin)?;
    clear_aggregate_slot_mapping(&mut kind);
    graph.add_relation_detached(Relation {
        kind,
        schema: relation.schema,
        origin,
    })
}

pub(crate) fn bind_window_spec(
    graph: &mut PlanGraph,
    spec: &WindowSpec,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
    origin: Origin,
) -> PlanResult<WindowSpec> {
    match spec {
        WindowSpec::Named(name) => scope
            .find_named_window(graph, *name)
            .ok_or(PlanError::UnsupportedSyntax { origin }),
        WindowSpec::Inline { .. } => {
            let mut root_exprs = Vec::new();
            push_window_spec_expressions(spec, &mut root_exprs);
            let expression_map = bind_expression_map(graph, root_exprs.as_slice(), scope, sub_map)?;
            GraphIdMaps::expressions_only(expression_map.as_slice()).window_spec(spec, origin)
        }
    }
}

fn build_direct_relation_map(
    relation_count: usize,
    inputs: &[RelationId],
    direct_map: &[(RelationId, RelationId)],
) -> Vec<Option<RelationId>> {
    let mut relation_map = vec![None; relation_count];
    let mut i = 0usize;
    while i < inputs.len() {
        let input = inputs[i];
        let idx = input.0 as usize;
        if idx < relation_map.len() {
            relation_map[idx] = Some(find_mapped_relation(direct_map, input));
        }
        i += 1;
    }
    relation_map
}

fn bind_expression_map(
    graph: &mut PlanGraph,
    root_exprs: &[ExpressionId],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<Option<ExpressionId>>> {
    let mut expression_map = vec![None; graph.expressions().len()];
    let mut i = 0usize;
    while i < root_exprs.len() {
        let expr_id = root_exprs[i];
        let idx = expr_id.0 as usize;
        if idx < expression_map.len() && expression_map[idx].is_none() {
            let bound = bind_expression(graph, expr_id, scope, sub_map)?;
            expression_map[idx] = Some(bound);
        }
        i += 1;
    }
    Ok(expression_map)
}

fn push_window_boundary_expression(boundary: WindowFrameBoundary, out: &mut Vec<ExpressionId>) {
    match boundary {
        WindowFrameBoundary::Preceding(expr)
        | WindowFrameBoundary::Following(expr)
        | WindowFrameBoundary::Value(expr) => out.push(expr),
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => {}
    }
}

fn push_window_spec_expressions(spec: &WindowSpec, out: &mut Vec<ExpressionId>) {
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        let mut i = 0usize;
        while i < cluster_by.len() {
            out.push(cluster_by[i]);
            i += 1;
        }
        let mut j = 0usize;
        while j < partition_by.len() {
            out.push(partition_by[j]);
            j += 1;
        }
        let mut k = 0usize;
        while k < order_by.len() {
            out.push(order_by[k].expression);
            k += 1;
        }
        if let Some(f) = frame {
            push_window_boundary_expression(f.lower, out);
            push_window_boundary_expression(f.upper, out);
        }
    }
}

fn bind_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindScopesExpressionRewriter {
        scope,
        sub_map,
        next_positional: 0,
    };
    rewrite_expression(graph, root, true, &mut rewriter)
}

struct BindScopesExpressionRewriter<'a> {
    scope: &'a LexicalScope,
    sub_map: &'a [(RelationId, RelationId)],
    next_positional: usize,
}

impl ExpressionRewriter for BindScopesExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Placeholder { name } => resolve_placeholder_param(
                graph,
                self.scope,
                &mut self.next_positional,
                name,
                origin,
            ),
            ExpressionKind::SubqueryRef {
                plan_id,
                kind,
                in_values,
                negated,
            } => {
                let Some(target) = self.scope.find_plan_relation(plan_id) else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let subquery = clone_relation_with_fresh_sites(graph, target, origin)?;
                match kind {
                    SubqueryRefKind::Exists => graph.add_expression(Expression::new(
                        ExpressionKind::Exists { subquery, negated },
                        origin,
                    )),
                    SubqueryRefKind::Scalar => graph.add_expression(Expression::new(
                        ExpressionKind::ScalarSubquery { subquery },
                        origin,
                    )),
                    SubqueryRefKind::In => {
                        let values = remap_mapped_exprs(in_values.as_slice(), mapped, origin)?;
                        if values.is_empty() {
                            return Err(PlanError::InvalidArity { origin });
                        }
                        let left_expression = if values.len() == 1 {
                            values[0]
                        } else {
                            let struct_sym = graph.intern_symbol("struct")?;
                            let args = wrap_unnamed_args(values.as_slice());
                            graph.add_system_call(
                                struct_sym,
                                args,
                                false,
                                None,
                                None,
                                Vec::new(),
                                origin,
                            )?
                        };
                        graph.add_expression(Expression::new(
                            ExpressionKind::InSubquery {
                                expression: left_expression,
                                subquery,
                                negated,
                            },
                            origin,
                        ))
                    }
                }
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let bound = find_mapped_relation(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery: bound },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let bound = find_mapped_relation(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists {
                        subquery: bound,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: left_expression,
                subquery,
                negated,
            } => {
                let left_expression = require_mapped_expression(mapped, left_expression, origin)?;
                let bound = find_mapped_relation(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: left_expression,
                        subquery: bound,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::TableArgument { relation } => {
                let bound = find_mapped_relation(self.sub_map, relation);
                graph.add_expression(Expression::new(
                    ExpressionKind::TableArgument { relation: bound },
                    origin,
                ))
            }
            ExpressionKind::Window(window) => {
                let function = require_mapped_expression(mapped, window.function, origin)?;
                let spec = match window.spec {
                    WindowSpec::Named(name) => {
                        let Some(resolved) = self.scope.find_named_window(graph, name) else {
                            return Err(PlanError::UnsupportedSyntax { origin });
                        };
                        resolved
                    }
                    WindowSpec::Inline {
                        cluster_by,
                        partition_by,
                        order_by,
                        frame,
                    } => WindowSpec::Inline {
                        cluster_by: remap_mapped_exprs(cluster_by.as_slice(), mapped, origin)?,
                        partition_by: remap_mapped_exprs(partition_by.as_slice(), mapped, origin)?,
                        order_by: remap_mapped_sort_orders(order_by.as_slice(), mapped, origin)?,
                        frame: remap_mapped_window_frame(frame, mapped, origin)?,
                    },
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Window(WindowExpression { function, spec }),
                    origin,
                ))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn wrap_unnamed_args(exprs: &[ExpressionId]) -> Vec<CallArgument> {
    let mut args = Vec::with_capacity(exprs.len());
    for &expression in exprs {
        args.push(CallArgument {
            name: None,
            expression,
        });
    }
    args
}
