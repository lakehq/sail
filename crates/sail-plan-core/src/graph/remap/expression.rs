// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CaseExpression, CastExpression, ColumnReference, ExpressionKind,
    FunctionCall, FunctionSyntax, GetStructField, InListExpression, LambdaExpression,
    LambdaParameter, LikeExpression, MultiAliasSyntax, SortOrderExpression, UnresolvedColumn,
    UpdateFields, WindowExpression,
};
use crate::graph::origin::Origin;
use crate::graph::remap::GraphIdMaps;
use crate::graph::remap::relation::remap_wildcard_options;

/// Returns `true` when `kind` is allowed inside an `ExpressionFragment`.
pub fn is_fragment_expression_kind(kind: &ExpressionKind) -> bool {
    !matches!(
        kind,
        ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. }
    )
}

/// Returns `true` when `kind` is an analyzed expression (containing no surface-only syntax).
pub fn is_analyzed_expression_kind(kind: &ExpressionKind) -> bool {
    !matches!(
        kind,
        ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::Alias(_)
            | ExpressionKind::MultiAlias(_)
            | ExpressionKind::Between(_)
            | ExpressionKind::SubqueryRef { .. }
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::Placeholder { .. }
            | ExpressionKind::IdentifierClause { .. }
            | ExpressionKind::UnresolvedTemporal { .. }
            | ExpressionKind::SortOrder(_)
    )
}

/// Remaps every symbol, data-type, value, function, expression, and relation ID inside `kind`.
pub fn remap_expression_kind(
    kind: &ExpressionKind,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<ExpressionKind> {
    match kind {
        ExpressionKind::Literal(tv) => Ok(ExpressionKind::Literal(maps.typed_value(*tv, origin)?)),
        ExpressionKind::Column(col) => Ok(ExpressionKind::Column(remap_column_reference(
            col, maps, origin,
        )?)),
        ExpressionKind::OuterReference { attribute } => Ok(ExpressionKind::OuterReference {
            attribute: *attribute,
        }),
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => Ok(ExpressionKind::Unary {
            operator: *operator,
            expression: maps.expression(*child, origin)?,
        }),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => Ok(ExpressionKind::Binary {
            operator: *operator,
            left: maps.expression(*left, origin)?,
            right: maps.expression(*right, origin)?,
        }),
        ExpressionKind::Cast(cast) => Ok(ExpressionKind::Cast(CastExpression {
            expression: maps.expression(cast.expression, origin)?,
            target_type: maps.data_type(cast.target_type, origin)?,
            naming: cast.naming,
            is_try: cast.is_try,
        })),
        ExpressionKind::Case(case) => Ok(ExpressionKind::Case(CaseExpression {
            operand: maps.opt_expression(case.operand, origin)?,
            when_then: maps.case_branches(case.when_then.as_slice(), origin)?,
            else_expression: maps.opt_expression(case.else_expression, origin)?,
        })),
        ExpressionKind::InList(in_list) => Ok(ExpressionKind::InList(InListExpression {
            expression: maps.expression(in_list.expression, origin)?,
            list: maps.expression_list(in_list.list.as_slice(), origin)?,
            negated: in_list.negated,
        })),
        ExpressionKind::Like(like) => Ok(ExpressionKind::Like(LikeExpression {
            expression: maps.expression(like.expression, origin)?,
            pattern: maps.expression(like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        })),
        ExpressionKind::GetStructField(get) => Ok(ExpressionKind::GetStructField(GetStructField {
            expression: maps.expression(get.expression, origin)?,
            field_index: get.field_index,
            field_name: maps.symbol(get.field_name, origin)?,
        })),
        ExpressionKind::ExtractValue { child, extraction } => Ok(ExpressionKind::ExtractValue {
            child: maps.expression(*child, origin)?,
            extraction: maps.expression(*extraction, origin)?,
        }),
        ExpressionKind::UpdateFields(update) => Ok(ExpressionKind::UpdateFields(UpdateFields {
            struct_expression: maps.expression(update.struct_expression, origin)?,
            field_path: maps.symbol_list(update.field_path.as_slice(), origin)?,
            value_expression: maps.opt_expression(update.value_expression, origin)?,
        })),
        ExpressionKind::FunctionCall(call) => Ok(ExpressionKind::FunctionCall(
            remap_function_call(call, maps, origin)?,
        )),
        ExpressionKind::Window(window) => Ok(ExpressionKind::Window(WindowExpression {
            function: maps.expression(window.function, origin)?,
            spec: maps.window_spec(&window.spec, origin)?,
        })),
        ExpressionKind::Lambda(lambda) => Ok(ExpressionKind::Lambda(LambdaExpression {
            parameters: remap_lambda_parameters(lambda.parameters.as_slice(), maps, origin)?,
            body: maps.expression(lambda.body, origin)?,
        })),
        ExpressionKind::LambdaVariable { name, id } => Ok(ExpressionKind::LambdaVariable {
            name: maps.symbol_list(name.as_slice(), origin)?,
            id: *id,
        }),
        ExpressionKind::GroupingSet(grouping) => Ok(ExpressionKind::GroupingSet(
            maps.grouping_set_expression(grouping, origin)?,
        )),
        ExpressionKind::ScalarSubquery { subquery } => Ok(ExpressionKind::ScalarSubquery {
            subquery: maps.relation(*subquery, origin)?,
        }),
        ExpressionKind::Exists { subquery, negated } => Ok(ExpressionKind::Exists {
            subquery: maps.relation(*subquery, origin)?,
            negated: *negated,
        }),
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => Ok(ExpressionKind::InSubquery {
            expression: maps.expression(*child, origin)?,
            subquery: maps.relation(*subquery, origin)?,
            negated: *negated,
        }),
        ExpressionKind::Wildcard { qualifier, options } => {
            let options = match options {
                Some(options) => Some(remap_wildcard_options(options, maps, origin)?),
                None => None,
            };
            Ok(ExpressionKind::Wildcard {
                qualifier: maps.symbol_list(qualifier.as_slice(), origin)?,
                options,
            })
        }
        ExpressionKind::TableArgument { relation } => Ok(ExpressionKind::TableArgument {
            relation: maps.relation(*relation, origin)?,
        }),
        ExpressionKind::ArgumentSlot(index) => Ok(ExpressionKind::ArgumentSlot(*index)),
        ExpressionKind::Alias(alias) => Ok(ExpressionKind::Alias(AliasSyntax {
            expression: maps.expression(alias.expression, origin)?,
            name: maps.symbol(alias.name, origin)?,
            metadata: maps.opt_metadata(&alias.metadata, origin)?,
        })),
        ExpressionKind::MultiAlias(alias) => Ok(ExpressionKind::MultiAlias(MultiAliasSyntax {
            expression: maps.expression(alias.expression, origin)?,
            names: maps.symbol_list(alias.names.as_slice(), origin)?,
            metadata: maps.opt_metadata(&alias.metadata, origin)?,
        })),
        ExpressionKind::Between(between) => Ok(ExpressionKind::Between(BetweenSyntax {
            expression: maps.expression(between.expression, origin)?,
            low: maps.expression(between.low, origin)?,
            high: maps.expression(between.high, origin)?,
            negated: between.negated,
        })),
        ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values,
            negated,
        } => Ok(ExpressionKind::SubqueryRef {
            plan_id: *plan_id,
            kind: *kind,
            in_values: maps.expression_list(in_values.as_slice(), origin)?,
            negated: *negated,
        }),
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
            Ok(ExpressionKind::UnresolvedRegex {
                pattern: maps.symbol(*pattern, origin)?,
                plan_id: *plan_id,
            })
        }
        ExpressionKind::Placeholder { name } => Ok(ExpressionKind::Placeholder {
            name: maps.symbol(*name, origin)?,
        }),
        ExpressionKind::DefaultColumnValue => Ok(ExpressionKind::DefaultColumnValue),
        ExpressionKind::IdentifierClause { expression: child } => {
            Ok(ExpressionKind::IdentifierClause {
                expression: maps.expression(*child, origin)?,
            })
        }
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            Ok(ExpressionKind::UnresolvedTemporal {
                kind: *kind,
                value: maps.symbol(*value, origin)?,
            })
        }
        ExpressionKind::SortOrder(order) => Ok(ExpressionKind::SortOrder(SortOrderExpression {
            expression: maps.expression(order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        })),
    }
}

fn remap_column_reference(
    column: &ColumnReference,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<ColumnReference> {
    match column {
        ColumnReference::Unresolved(unresolved) => {
            Ok(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: maps.symbol_list(unresolved.qualifier.as_slice(), origin)?,
                name: maps.symbol(unresolved.name, origin)?,
                plan_id: unresolved.plan_id,
                is_metadata_column: unresolved.is_metadata_column,
                resolved_index: unresolved.resolved_index,
            }))
        }
        ColumnReference::Resolved(attribute) => Ok(ColumnReference::Resolved(*attribute)),
        ColumnReference::Bound { attribute, slot } => Ok(ColumnReference::Bound {
            attribute: *attribute,
            slot: *slot,
        }),
    }
}

/// Remaps all IDs inside a `FunctionCall` using `maps`, preserving `call.site`.
pub fn remap_function_call(
    call: &FunctionCall,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<FunctionCall> {
    let function = match &call.function {
        Deferred::Ready(id) => Deferred::Ready(maps.function(*id, origin)?),
        Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
            name: maps.symbol_list(syntax.name.as_slice(), origin)?,
            inline_id: syntax.inline_id,
            inline_is_aggregate: syntax.inline_is_aggregate,
            is_distinct: syntax.is_distinct,
            is_user_defined: syntax.is_user_defined,
            is_internal: syntax.is_internal,
            ignore_nulls: syntax.ignore_nulls,
            filter: maps.opt_expression(syntax.filter, origin)?,
            order_by: maps.sort_orders(syntax.order_by.as_slice(), origin)?,
            capabilities: syntax.capabilities,
            output_field_names: maps.symbol_list(syntax.output_field_names.as_slice(), origin)?,
        }),
    };
    let arguments = maps.call_arguments(call.arguments.as_slice(), origin)?;
    let argument_constants = maps.opt_typed_values(call.argument_constants.as_slice(), origin)?;
    let argument_metadata = maps.opt_metadata_list(call.argument_metadata.as_slice(), origin)?;
    Ok(FunctionCall {
        site: call.site,
        function,
        arguments,
        argument_constants,
        argument_metadata,
        is_distinct: call.is_distinct,
        ignore_nulls: call.ignore_nulls,
        filter: maps.opt_expression(call.filter, origin)?,
        order_by: maps.sort_orders(call.order_by.as_slice(), origin)?,
    })
}

/// Remaps symbol and optional field IDs across a slice of lambda parameters.
pub fn remap_lambda_parameters(
    parameters: &[LambdaParameter],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<LambdaParameter>> {
    let mut out = Vec::with_capacity(parameters.len());
    let mut i = 0usize;
    while i < parameters.len() {
        let param = &parameters[i];
        out.push(LambdaParameter {
            name: maps.symbol_list(param.name.as_slice(), origin)?,
            id: param.id,
            field: maps.deferred_field(&param.field, origin)?,
        });
        i += 1;
    }
    Ok(out)
}
