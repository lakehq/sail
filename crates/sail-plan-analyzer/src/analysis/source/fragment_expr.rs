// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AliasSyntax, BetweenSyntax, CaseExpression, CastExpression, ColumnReference, DataTypeId,
    Deferred, Expression, ExpressionId, ExpressionKind, FunctionCall, FunctionId, FunctionSyntax,
    GetStructField, GroupingSetExpression, InListExpression, LambdaExpression, LambdaParameter,
    LikeExpression, MultiAliasSyntax, Origin, PlanGraph, RelationId, SortOrderExpression, SymbolId,
    TypedValue, UnresolvedColumn, UpdateFields, ValueId, WindowExpression,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::source::fragment::{
    FragmentImportContext, remap_call_args_full, remap_expr_list, remap_opt_expr,
    remap_sort_orders_full, remap_window_spec_full, require_mapped_expr,
};
use crate::analysis::source::helpers::{
    remap_field, remap_opt_metadata, remap_symbol_list, remap_typed_value,
    require_mapped_data_type, require_mapped_symbol,
};

pub(crate) fn import_expression(
    graph: &mut PlanGraph,
    expr: &Expression,
    ctx: FragmentImportContext<'_>,
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Expression> {
    let origin = if expr.origin.id.is_some() {
        expr.origin
    } else {
        ctx.origin
    };
    let symbol_map = ctx.symbol_map;
    let type_map = ctx.type_map;
    let value_map = ctx.value_map;
    match &expr.kind {
        ExpressionKind::Literal(tv) => Ok(Expression::new(
            ExpressionKind::Literal(remap_typed_value(*tv, type_map, value_map)?),
            origin,
        )),
        ExpressionKind::Column(col) => match col {
            ColumnReference::Unresolved(u) => Ok(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: remap_symbol_list(u.qualifier.as_slice(), symbol_map)?,
                    name: require_mapped_symbol(u.name, symbol_map)?,
                    plan_id: u.plan_id,
                    is_metadata_column: u.is_metadata_column,
                    resolved_index: u.resolved_index,
                })),
                origin,
            )),
            other => Ok(Expression::new(
                ExpressionKind::Column(other.clone()),
                origin,
            )),
        },
        ExpressionKind::OuterReference { attribute } => Ok(Expression::new(
            ExpressionKind::OuterReference {
                attribute: *attribute,
            },
            origin,
        )),
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => Ok(Expression::new(
            ExpressionKind::Unary {
                operator: *operator,
                expression: require_mapped_expr(expr_map, *child, origin)?,
            },
            origin,
        )),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => Ok(Expression::new(
            ExpressionKind::Binary {
                operator: *operator,
                left: require_mapped_expr(expr_map, *left, origin)?,
                right: require_mapped_expr(expr_map, *right, origin)?,
            },
            origin,
        )),
        ExpressionKind::Cast(cast) => Ok(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: require_mapped_expr(expr_map, cast.expression, origin)?,
                target_type: require_mapped_data_type(cast.target_type, type_map)?,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            origin,
        )),
        ExpressionKind::Case(case) => Ok(Expression::new(
            ExpressionKind::Case(CaseExpression {
                operand: remap_opt_expr(case.operand, expr_map, origin)?,
                when_then: remap_case_branches_full(case.when_then.as_slice(), expr_map, origin)?,
                else_expression: remap_opt_expr(case.else_expression, expr_map, origin)?,
            }),
            origin,
        )),
        ExpressionKind::InList(in_list) => Ok(Expression::new(
            ExpressionKind::InList(InListExpression {
                expression: require_mapped_expr(expr_map, in_list.expression, origin)?,
                list: remap_expr_list(in_list.list.as_slice(), expr_map, origin)?,
                negated: in_list.negated,
            }),
            origin,
        )),
        ExpressionKind::Like(like) => Ok(Expression::new(
            ExpressionKind::Like(LikeExpression {
                expression: require_mapped_expr(expr_map, like.expression, origin)?,
                pattern: require_mapped_expr(expr_map, like.pattern, origin)?,
                negated: like.negated,
                escape_char: like.escape_char,
                case_insensitive: like.case_insensitive,
                is_similar_to: like.is_similar_to,
            }),
            origin,
        )),
        ExpressionKind::GetStructField(get) => Ok(Expression::new(
            ExpressionKind::GetStructField(GetStructField {
                expression: require_mapped_expr(expr_map, get.expression, origin)?,
                field_index: get.field_index,
                field_name: require_mapped_symbol(get.field_name, symbol_map)?,
            }),
            origin,
        )),
        ExpressionKind::ExtractValue { child, extraction } => Ok(Expression::new(
            ExpressionKind::ExtractValue {
                child: require_mapped_expr(expr_map, *child, origin)?,
                extraction: require_mapped_expr(expr_map, *extraction, origin)?,
            },
            origin,
        )),
        ExpressionKind::UpdateFields(update) => Ok(Expression::new(
            ExpressionKind::UpdateFields(UpdateFields {
                struct_expression: require_mapped_expr(expr_map, update.struct_expression, origin)?,
                field_path: remap_symbol_list(update.field_path.as_slice(), symbol_map)?,
                value_expression: remap_opt_expr(update.value_expression, expr_map, origin)?,
            }),
            origin,
        )),
        ExpressionKind::FunctionCall(call) => Ok(Expression::new(
            ExpressionKind::FunctionCall(import_function_call(graph, call, ctx, expr_map, origin)?),
            origin,
        )),
        ExpressionKind::Window(window) => Ok(Expression::new(
            ExpressionKind::Window(WindowExpression {
                function: require_mapped_expr(expr_map, window.function, origin)?,
                spec: remap_window_spec_full(&window.spec, symbol_map, expr_map, origin)?,
            }),
            origin,
        )),
        ExpressionKind::Lambda(lambda) => Ok(Expression::new(
            ExpressionKind::Lambda(LambdaExpression {
                parameters: remap_lambda_params_full(
                    lambda.parameters.as_slice(),
                    symbol_map,
                    type_map,
                )?,
                body: require_mapped_expr(expr_map, lambda.body, origin)?,
            }),
            origin,
        )),
        ExpressionKind::LambdaVariable { name, id } => Ok(Expression::new(
            ExpressionKind::LambdaVariable {
                name: remap_symbol_list(name.as_slice(), symbol_map)?,
                id: *id,
            },
            origin,
        )),
        ExpressionKind::GroupingSet(grouping) => Ok(Expression::new(
            ExpressionKind::GroupingSet(remap_grouping_set_expr(grouping, expr_map, origin)?),
            origin,
        )),
        ExpressionKind::ScalarSubquery { subquery } => Ok(Expression::new(
            ExpressionKind::ScalarSubquery {
                subquery: require_mapped_relation(relation_map, *subquery, origin)?,
            },
            origin,
        )),
        ExpressionKind::Exists { subquery, negated } => Ok(Expression::new(
            ExpressionKind::Exists {
                subquery: require_mapped_relation(relation_map, *subquery, origin)?,
                negated: *negated,
            },
            origin,
        )),
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => Ok(Expression::new(
            ExpressionKind::InSubquery {
                expression: require_mapped_expr(expr_map, *child, origin)?,
                subquery: require_mapped_relation(relation_map, *subquery, origin)?,
                negated: *negated,
            },
            origin,
        )),
        ExpressionKind::Wildcard { qualifier } => Ok(Expression::new(
            ExpressionKind::Wildcard {
                qualifier: remap_symbol_list(qualifier.as_slice(), symbol_map)?,
            },
            origin,
        )),
        ExpressionKind::TableArgument { relation } => Ok(Expression::new(
            ExpressionKind::TableArgument {
                relation: require_mapped_relation(relation_map, *relation, origin)?,
            },
            origin,
        )),
        ExpressionKind::Alias(alias) => Ok(Expression::new(
            ExpressionKind::Alias(AliasSyntax {
                expression: require_mapped_expr(expr_map, alias.expression, origin)?,
                name: require_mapped_symbol(alias.name, symbol_map)?,
                metadata: remap_opt_metadata(&alias.metadata, symbol_map)?,
            }),
            origin,
        )),
        ExpressionKind::MultiAlias(alias) => Ok(Expression::new(
            ExpressionKind::MultiAlias(MultiAliasSyntax {
                expression: require_mapped_expr(expr_map, alias.expression, origin)?,
                names: remap_symbol_list(alias.names.as_slice(), symbol_map)?,
                metadata: remap_opt_metadata(&alias.metadata, symbol_map)?,
            }),
            origin,
        )),
        ExpressionKind::Between(between) => Ok(Expression::new(
            ExpressionKind::Between(BetweenSyntax {
                expression: require_mapped_expr(expr_map, between.expression, origin)?,
                low: require_mapped_expr(expr_map, between.low, origin)?,
                high: require_mapped_expr(expr_map, between.high, origin)?,
                negated: between.negated,
            }),
            origin,
        )),
        ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values,
            negated,
        } => Ok(Expression::new(
            ExpressionKind::SubqueryRef {
                plan_id: *plan_id,
                kind: *kind,
                in_values: remap_expr_list(in_values.as_slice(), expr_map, origin)?,
                negated: *negated,
            },
            origin,
        )),
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => Ok(Expression::new(
            ExpressionKind::UnresolvedRegex {
                pattern: require_mapped_symbol(*pattern, symbol_map)?,
                plan_id: *plan_id,
            },
            origin,
        )),
        ExpressionKind::Placeholder { name } => Ok(Expression::new(
            ExpressionKind::Placeholder {
                name: require_mapped_symbol(*name, symbol_map)?,
            },
            origin,
        )),
        ExpressionKind::ArgumentSlot(index) => Ok(Expression::new(
            ExpressionKind::ArgumentSlot(*index),
            origin,
        )),
        ExpressionKind::DefaultColumnValue => {
            Ok(Expression::new(ExpressionKind::DefaultColumnValue, origin))
        }
        ExpressionKind::IdentifierClause { expression: child } => Ok(Expression::new(
            ExpressionKind::IdentifierClause {
                expression: require_mapped_expr(expr_map, *child, origin)?,
            },
            origin,
        )),
        ExpressionKind::UnresolvedTemporal { kind, value } => Ok(Expression::new(
            ExpressionKind::UnresolvedTemporal {
                kind: *kind,
                value: require_mapped_symbol(*value, symbol_map)?,
            },
            origin,
        )),
        ExpressionKind::SortOrder(order) => Ok(Expression::new(
            ExpressionKind::SortOrder(SortOrderExpression {
                expression: require_mapped_expr(expr_map, order.expression, origin)?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            }),
            origin,
        )),
    }
}

fn import_function_call(
    graph: &mut PlanGraph,
    call: &FunctionCall,
    ctx: FragmentImportContext<'_>,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<FunctionCall> {
    let site = graph.allocate_site_id()?;
    let function = match &call.function {
        Deferred::Ready(id) => {
            Deferred::Ready(require_mapped_function(ctx.function_map, *id, origin)?)
        }
        Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
            name: remap_symbol_list(syntax.name.as_slice(), ctx.symbol_map)?,
            inline_id: syntax.inline_id,
            inline_is_aggregate: syntax.inline_is_aggregate,
            is_distinct: syntax.is_distinct,
            is_user_defined: syntax.is_user_defined,
            is_internal: syntax.is_internal,
            ignore_nulls: syntax.ignore_nulls,
            filter: remap_opt_expr(syntax.filter, expr_map, origin)?,
            order_by: remap_sort_orders_full(syntax.order_by.as_slice(), expr_map, origin)?,
            capabilities: syntax.capabilities,
        }),
    };
    let argument_constants = remap_opt_typed_values_full(
        call.argument_constants.as_slice(),
        ctx.type_map,
        ctx.value_map,
    )?;
    Ok(FunctionCall {
        site,
        function,
        arguments: remap_call_args_full(
            call.arguments.as_slice(),
            ctx.symbol_map,
            expr_map,
            origin,
        )?,
        argument_constants,
        is_distinct: call.is_distinct,
        ignore_nulls: call.ignore_nulls,
        filter: remap_opt_expr(call.filter, expr_map, origin)?,
        order_by: remap_sort_orders_full(call.order_by.as_slice(), expr_map, origin)?,
    })
}

fn require_mapped_function(
    function_map: &[FunctionId],
    id: FunctionId,
    origin: Origin,
) -> PlanResult<FunctionId> {
    let idx = id.0 as usize;
    if idx >= function_map.len() {
        return Err(PlanError::InvalidResponse { origin });
    }
    Ok(function_map[idx])
}

fn remap_case_branches_full(
    branches: &[(ExpressionId, ExpressionId)],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(branches.len());
    for &(w, t) in branches {
        out.push((
            require_mapped_expr(expr_map, w, origin)?,
            require_mapped_expr(expr_map, t, origin)?,
        ));
    }
    Ok(out)
}

fn remap_lambda_params_full(
    params: &[LambdaParameter],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<LambdaParameter>> {
    let mut out = Vec::with_capacity(params.len());
    for p in params {
        let field = match &p.field {
            Deferred::Ready(f) => Deferred::Ready(remap_field(f, symbol_map, type_map)?),
            Deferred::Pending(_) => Deferred::pending(),
        };
        out.push(LambdaParameter {
            name: remap_symbol_list(p.name.as_slice(), symbol_map)?,
            id: p.id,
            field,
        });
    }
    Ok(out)
}

fn remap_grouping_set_expr(
    grouping: &GroupingSetExpression,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<GroupingSetExpression> {
    match grouping {
        GroupingSetExpression::Rollup(items) => Ok(GroupingSetExpression::Rollup(remap_expr_list(
            items.as_slice(),
            expr_map,
            origin,
        )?)),
        GroupingSetExpression::Cube(items) => Ok(GroupingSetExpression::Cube(remap_expr_list(
            items.as_slice(),
            expr_map,
            origin,
        )?)),
        GroupingSetExpression::GroupingSets(sets) => Ok(GroupingSetExpression::GroupingSets(
            remap_grouping_sets_full(sets.as_slice(), expr_map, origin)?,
        )),
    }
}

fn remap_grouping_sets_full(
    sets: &[Vec<ExpressionId>],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    for set in sets {
        out.push(remap_expr_list(set.as_slice(), expr_map, origin)?);
    }
    Ok(out)
}

fn remap_opt_typed_values_full(
    values: &[Option<TypedValue>],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        out.push(remap_opt_typed_value_full(&values[i], type_map, value_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_opt_typed_value_full(
    opt: &Option<TypedValue>,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Option<TypedValue>> {
    match opt {
        Some(tv) => Ok(Some(remap_typed_value(*tv, type_map, value_map)?)),
        None => Ok(None),
    }
}
