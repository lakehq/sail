// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AliasSyntax, BetweenSyntax, CaseExpression, CastExpression, Deferred, Expression,
    ExpressionComparePolicy, ExpressionId, ExpressionKind, ExpressionProperties, Field,
    FunctionCall, FunctionSyntax, GetStructField, GroupingSetExpression, InListExpression,
    LambdaExpression, LikeExpression, MultiAliasSyntax, Origin, PlanGraph, RelationId,
    RelationKind, SortOrderExpression, UpdateFields, WindowExpression, WindowFrame,
    WindowFrameBoundary, WindowSpec, expressions_equal,
};
use sail_plan_core::rewrite::{remap_call_arguments, require_mapped_expression};

pub(crate) fn remap_mapped_exprs(
    exprs: &[ExpressionId],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(require_mapped_expression(mapped, id, origin)?);
    }
    Ok(out)
}

pub(crate) fn remap_mapped_opt_expr(
    expr: Option<ExpressionId>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(require_mapped_expression(mapped, id, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_mapped_sort_orders(
    orders: &[SortOrderExpression],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpression {
            expression: require_mapped_expression(mapped, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

pub(crate) fn remap_mapped_window_frame(
    frame: Option<WindowFrame>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<WindowFrame>> {
    match frame {
        Some(frame) => Ok(Some(WindowFrame {
            kind: frame.kind,
            lower: remap_mapped_window_boundary(frame.lower, mapped, origin)?,
            upper: remap_mapped_window_boundary(frame.upper, mapped, origin)?,
        })),
        None => Ok(None),
    }
}

/// Rebuilds an `ExpressionKind` with all child `ExpressionId` values remapped through `mapped`.
pub(crate) fn rebuild_expression_with_mapped_children(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let rebuilt = match kind {
        ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(typed_value),
        ExpressionKind::Column(column) => ExpressionKind::Column(column),
        ExpressionKind::OuterReference { attribute } => {
            ExpressionKind::OuterReference { attribute }
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => ExpressionKind::Unary {
            operator,
            expression: require_mapped_expression(mapped, child, origin)?,
        },
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => ExpressionKind::Binary {
            operator,
            left: require_mapped_expression(mapped, left, origin)?,
            right: require_mapped_expression(mapped, right, origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expression: require_mapped_expression(mapped, cast.expression, origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::Case(case) => ExpressionKind::Case(CaseExpression {
            operand: remap_mapped_opt_expr(case.operand, mapped, origin)?,
            when_then: remap_mapped_case_branches(case.when_then.as_slice(), mapped, origin)?,
            else_expression: remap_mapped_opt_expr(case.else_expression, mapped, origin)?,
        }),
        ExpressionKind::InList(in_list) => ExpressionKind::InList(InListExpression {
            expression: require_mapped_expression(mapped, in_list.expression, origin)?,
            list: remap_mapped_exprs(in_list.list.as_slice(), mapped, origin)?,
            negated: in_list.negated,
        }),
        ExpressionKind::Like(like) => ExpressionKind::Like(LikeExpression {
            expression: require_mapped_expression(mapped, like.expression, origin)?,
            pattern: require_mapped_expression(mapped, like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        }),
        ExpressionKind::GetStructField(get) => ExpressionKind::GetStructField(GetStructField {
            expression: require_mapped_expression(mapped, get.expression, origin)?,
            field_index: get.field_index,
            field_name: get.field_name,
        }),
        ExpressionKind::ExtractValue { child, extraction } => ExpressionKind::ExtractValue {
            child: require_mapped_expression(mapped, child, origin)?,
            extraction: require_mapped_expression(mapped, extraction, origin)?,
        },
        ExpressionKind::UpdateFields(update) => ExpressionKind::UpdateFields(UpdateFields {
            struct_expression: require_mapped_expression(mapped, update.struct_expression, origin)?,
            field_path: update.field_path,
            value_expression: remap_mapped_opt_expr(update.value_expression, mapped, origin)?,
        }),
        ExpressionKind::FunctionCall(call) => {
            let function = match call.function {
                Deferred::Ready(id) => Deferred::Ready(id),
                Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                    name: syntax.name,
                    inline_id: syntax.inline_id,
                    inline_is_aggregate: syntax.inline_is_aggregate,
                    is_distinct: syntax.is_distinct,
                    is_user_defined: syntax.is_user_defined,
                    is_internal: syntax.is_internal,
                    ignore_nulls: syntax.ignore_nulls,
                    filter: remap_mapped_opt_expr(syntax.filter, mapped, origin)?,
                    order_by: remap_mapped_sort_orders(syntax.order_by.as_slice(), mapped, origin)?,
                    capabilities: syntax.capabilities,
                }),
            };
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function,
                arguments: remap_call_arguments(call.arguments.as_slice(), mapped, origin)?,
                argument_constants: call.argument_constants,
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: remap_mapped_opt_expr(call.filter, mapped, origin)?,
                order_by: remap_mapped_sort_orders(call.order_by.as_slice(), mapped, origin)?,
            })
        }
        ExpressionKind::Window(window) => {
            let spec = match window.spec {
                WindowSpec::Named(sym) => WindowSpec::Named(sym),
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
            ExpressionKind::Window(WindowExpression {
                function: require_mapped_expression(mapped, window.function, origin)?,
                spec,
            })
        }
        ExpressionKind::Lambda(lambda) => ExpressionKind::Lambda(LambdaExpression {
            parameters: lambda.parameters,
            body: require_mapped_expression(mapped, lambda.body, origin)?,
        }),
        ExpressionKind::LambdaVariable { name, id } => ExpressionKind::LambdaVariable { name, id },
        ExpressionKind::GroupingSet(grouping) => {
            let grouping_set = match grouping {
                GroupingSetExpression::Rollup(items) => GroupingSetExpression::Rollup(
                    remap_mapped_exprs(items.as_slice(), mapped, origin)?,
                ),
                GroupingSetExpression::Cube(items) => GroupingSetExpression::Cube(
                    remap_mapped_exprs(items.as_slice(), mapped, origin)?,
                ),
                GroupingSetExpression::GroupingSets(sets) => GroupingSetExpression::GroupingSets(
                    remap_mapped_grouping_sets(sets.as_slice(), mapped, origin)?,
                ),
            };
            ExpressionKind::GroupingSet(grouping_set)
        }
        ExpressionKind::ScalarSubquery { subquery } => ExpressionKind::ScalarSubquery { subquery },
        ExpressionKind::Exists { subquery, negated } => {
            ExpressionKind::Exists { subquery, negated }
        }
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => ExpressionKind::InSubquery {
            expression: require_mapped_expression(mapped, child, origin)?,
            subquery,
            negated,
        },
        ExpressionKind::Wildcard { qualifier } => ExpressionKind::Wildcard { qualifier },
        ExpressionKind::TableArgument { relation } => ExpressionKind::TableArgument { relation },
        ExpressionKind::Alias(alias) => ExpressionKind::Alias(AliasSyntax {
            expression: require_mapped_expression(mapped, alias.expression, origin)?,
            name: alias.name,
            metadata: alias.metadata,
        }),
        ExpressionKind::MultiAlias(alias) => ExpressionKind::MultiAlias(MultiAliasSyntax {
            expression: require_mapped_expression(mapped, alias.expression, origin)?,
            names: alias.names,
            metadata: alias.metadata,
        }),
        ExpressionKind::Between(between) => ExpressionKind::Between(BetweenSyntax {
            expression: require_mapped_expression(mapped, between.expression, origin)?,
            low: require_mapped_expression(mapped, between.low, origin)?,
            high: require_mapped_expression(mapped, between.high, origin)?,
            negated: between.negated,
        }),
        ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values,
            negated,
        } => ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values: remap_mapped_exprs(in_values.as_slice(), mapped, origin)?,
            negated,
        },
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
            ExpressionKind::UnresolvedRegex { pattern, plan_id }
        }
        ExpressionKind::Placeholder { name } => ExpressionKind::Placeholder { name },
        ExpressionKind::ArgumentSlot(index) => ExpressionKind::ArgumentSlot(index),
        ExpressionKind::DefaultColumnValue => ExpressionKind::DefaultColumnValue,
        ExpressionKind::IdentifierClause { expression: child } => {
            ExpressionKind::IdentifierClause {
                expression: require_mapped_expression(mapped, child, origin)?,
            }
        }
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            ExpressionKind::UnresolvedTemporal { kind, value }
        }
        ExpressionKind::SortOrder(order) => ExpressionKind::SortOrder(SortOrderExpression {
            expression: require_mapped_expression(mapped, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        }),
    };
    graph.add_expression(Expression::new(rebuilt, origin))
}

/// Rebuilds an `Expression` with mapped children while preserving `field` and `properties` on
/// already-bound `FunctionCall` nodes across multi-round command reanalysis.
pub(crate) fn rebuild_expression_preserving_bound_fn(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    field: Deferred<Field>,
    properties: Deferred<ExpressionProperties>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let is_bound_fn = match &kind {
        ExpressionKind::FunctionCall(call) => call.function.is_ready(),
        _ => false,
    };
    let keep_meta = is_bound_fn && field.is_ready() && properties.is_ready();
    let rebuilt_id = rebuild_expression_with_mapped_children(graph, kind, mapped, origin)?;
    if keep_meta && let Some(slot) = graph.expression_mut(rebuilt_id) {
        slot.field = field;
        slot.properties = properties;
    }
    Ok(rebuilt_id)
}

/// Checks whether every direct child `RelationId` of `kind` mapped to itself in `mapped`.
pub(crate) fn relation_inputs_unchanged(
    kind: &RelationKind,
    mapped: &[Option<RelationId>],
) -> bool {
    let mut children = Vec::new();
    kind.push_inputs(&mut children);
    let mut i = 0usize;
    let mut unchanged = true;
    while i < children.len() {
        let child = children[i];
        let idx = child.0 as usize;
        let same = if idx < mapped.len() {
            mapped_matches_relation(mapped[idx], child)
        } else {
            false
        };
        if !same {
            unchanged = false;
        }
        i += 1;
    }
    unchanged
}

/// Flattens a list of grouping expressions, expanding `ROLLUP`, `CUBE`, and `GROUPING SETS` while
/// preserving first occurrence, ordering, and whether each expression originated from a grouping
/// set.
pub(crate) fn flatten_grouping_expressions(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    policy: ExpressionComparePolicy,
) -> Vec<(ExpressionId, bool)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < grouping.len() {
        let expression_id = grouping[i];
        match grouping_set_clone(graph, expression_id) {
            Some(grouping_set) => {
                append_grouping_set_exprs(graph, &grouping_set, policy, &mut out);
            }
            None => {
                out.push((expression_id, false));
            }
        }
        i += 1;
    }
    out
}

pub(crate) fn grouping_set_clone(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<GroupingSetExpression> {
    let expression = graph.expression(id)?;
    let ExpressionKind::GroupingSet(grouping_set) = &expression.kind else {
        return None;
    };
    Some(grouping_set.clone())
}

fn remap_mapped_window_boundary(
    boundary: WindowFrameBoundary,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
            require_mapped_expression(mapped, id, origin)?,
        )),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
            require_mapped_expression(mapped, id, origin)?,
        )),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(
            require_mapped_expression(mapped, id, origin)?,
        )),
        other => Ok(other),
    }
}

fn remap_mapped_case_branches(
    branches: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(branches.len());
    for &(when_expr, then_expr) in branches {
        out.push((
            require_mapped_expression(mapped, when_expr, origin)?,
            require_mapped_expression(mapped, then_expr, origin)?,
        ));
    }
    Ok(out)
}

fn remap_mapped_grouping_sets(
    sets: &[Vec<ExpressionId>],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    for set in sets {
        out.push(remap_mapped_exprs(set.as_slice(), mapped, origin)?);
    }
    Ok(out)
}

fn mapped_matches_relation(entry: Option<RelationId>, child: RelationId) -> bool {
    match entry {
        Some(mapped) => mapped.0 == child.0,
        None => false,
    }
}

fn append_grouping_set_exprs(
    graph: &PlanGraph,
    grouping_set: &GroupingSetExpression,
    policy: ExpressionComparePolicy,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    match grouping_set {
        GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
            let mut j = 0usize;
            while j < items.len() {
                out.push((items[j], true));
                j += 1;
            }
        }
        GroupingSetExpression::GroupingSets(sets) => {
            let mut s = 0usize;
            while s < sets.len() {
                append_unique_grouping_exprs(graph, sets[s].as_slice(), policy, out);
                s += 1;
            }
        }
    }
}

fn append_unique_grouping_exprs(
    graph: &PlanGraph,
    set: &[ExpressionId],
    policy: ExpressionComparePolicy,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    let mut j = 0usize;
    while j < set.len() {
        let candidate = set[j];
        if !grouping_list_contains(graph, out.as_slice(), candidate, policy) {
            out.push((candidate, true));
        }
        j += 1;
    }
}

fn grouping_list_contains(
    graph: &PlanGraph,
    existing: &[(ExpressionId, bool)],
    target: ExpressionId,
    policy: ExpressionComparePolicy,
) -> bool {
    let mut i = 0usize;
    while i < existing.len() {
        if expressions_equal(graph, existing[i].0, target, policy) {
            return true;
        }
        i += 1;
    }
    false
}
