// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, FunctionCall, FunctionSyntax, JoinKeyPair, Origin, PlanGraph,
    RelationId, SortOrderExpression, SymbolId, TypedValue, UnaryOperator, UnresolvedColumn, Value,
    WindowItem, WindowSpec,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::helpers::{extract_top_alias_name, make_indexed_unresolved_col};
use crate::analysis::desugar::recovery::{
    StructFieldMatch, desugar_extract_value_with_recovered, find_recovered_extract_column,
    match_struct_field,
};
use crate::analysis::desugar::scope::{
    ScopeInfo, count_matching_columns_in_scope, find_first_matching_column_in_scope,
    find_same_origin_matching_column_in_scope, find_unique_matching_column_in_prefix,
    scope_has_column_with_name, scope_has_dotted_column_name, scope_has_matching_qualifier,
};
use crate::analysis::desugar::temporal::{desugar_identifier_clause, desugar_temporal_literal};
use crate::analysis::desugar::wildcard::{
    expand_count_distinct_star_args, expand_function_call_wildcard_args, is_count_function_syntax,
    is_function_syntax_distinct, replace_count_star_args,
};
use crate::analysis::helpers::{
    rebuild_expression_preserving_bound_fn, rebuild_expression_with_mapped_children,
    remap_mapped_opt_expr, remap_mapped_sort_orders,
};

struct DesugarPlanExpressionRewriter<'a> {
    scope: &'a ScopeInfo,
    mapped_relations: &'a [Option<RelationId>],
    case_sensitive: bool,
    recovered_start: Option<usize>,
    outer_index_sentinel: SymbolId,
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        scope: &ScopeInfo,
    ) -> PlanResult<ExpressionId> {
        self.desugar_expression_with_recovered(graph, root, scope, None)
    }

    pub(crate) fn desugar_expression_with_recovered(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = DesugarPlanExpressionRewriter {
            scope,
            mapped_relations: self.mapped_relations.as_slice(),
            case_sensitive: self.case_sensitive,
            recovered_start,
            outer_index_sentinel: self.outer_index_sentinel,
        };
        rewrite_expression(graph, root, true, &mut rewriter)
    }

    pub(crate) fn desugar_expr_list(
        &self,
        graph: &mut PlanGraph,
        expressions: &[ExpressionId],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(expressions.len());
        for &expr in expressions {
            out.push(self.desugar_expression(graph, expr, scope)?);
        }
        Ok(out)
    }

    pub(crate) fn desugar_call_args(
        &self,
        graph: &mut PlanGraph,
        arguments: &[CallArgument],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<CallArgument>> {
        let mut out = Vec::with_capacity(arguments.len());
        for argument in arguments {
            out.push(CallArgument {
                name: argument.name,
                expression: self.desugar_expression(graph, argument.expression, scope)?,
            });
        }
        Ok(out)
    }

    pub(crate) fn desugar_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: &[Vec<ExpressionId>],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(self.desugar_expr_list(graph, row.as_slice(), scope)?);
        }
        Ok(out)
    }

    pub(crate) fn desugar_join_keys(
        &self,
        graph: &mut PlanGraph,
        keys: &[JoinKeyPair],
        left_scope: &ScopeInfo,
        right_scope: &ScopeInfo,
    ) -> PlanResult<Vec<JoinKeyPair>> {
        let mut out = Vec::with_capacity(keys.len());
        for pair in keys {
            out.push(JoinKeyPair {
                left: self.desugar_expression(graph, pair.left, left_scope)?,
                right: self.desugar_expression(graph, pair.right, right_scope)?,
                null_safe: pair.null_safe,
            });
        }
        Ok(out)
    }

    pub(crate) fn desugar_window_items(
        &self,
        graph: &mut PlanGraph,
        items: &[WindowItem],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<WindowItem>> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(WindowItem {
                expression: self.desugar_expression(graph, item.expression, scope)?,
                alias: item.alias,
            });
        }
        Ok(out)
    }

    pub(crate) fn desugar_sort_orders_with_recovered(
        &self,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpression],
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
    ) -> PlanResult<Vec<SortOrderExpression>> {
        let mut out = Vec::with_capacity(orders.len());
        for order in orders {
            out.push(SortOrderExpression {
                expression: self.desugar_expression_with_recovered(
                    graph,
                    order.expression,
                    scope,
                    recovered_start,
                )?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
        }
        Ok(out)
    }
}

impl ExpressionRewriter for DesugarPlanExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let saved_field = expression.field;
        let saved_props = expression.properties;
        match expression.kind {
            ExpressionKind::Column(column) => desugar_column_expression(
                graph,
                self.scope,
                column,
                self.case_sensitive,
                self.recovered_start,
                origin,
            ),
            ExpressionKind::UnresolvedTemporal { kind, value } => {
                desugar_temporal_literal(graph, kind, value, origin)
            }
            ExpressionKind::IdentifierClause { expression: child } => {
                let mapped_child = require_mapped_expression(mapped, child, origin)?;
                desugar_identifier_clause(
                    graph,
                    mapped_child,
                    self.scope,
                    self.case_sensitive,
                    origin,
                )
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let child = require_mapped_expression(mapped, child, origin)?;
                let operator = match operator {
                    UnaryOperator::IsUnknown => UnaryOperator::IsNull,
                    UnaryOperator::IsNotUnknown => UnaryOperator::IsNotNull,
                    other => other,
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Unary {
                        operator,
                        expression: child,
                    },
                    origin,
                ))
            }
            ExpressionKind::Alias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::MultiAlias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::SortOrder(order) => {
                require_mapped_expression(mapped, order.expression, origin)
            }
            ExpressionKind::Between(between) => {
                let value = require_mapped_expression(mapped, between.expression, origin)?;
                let low = require_mapped_expression(mapped, between.low, origin)?;
                let high = require_mapped_expression(mapped, between.high, origin)?;
                let low_bound = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::GreaterThanOrEqual,
                        left: value,
                        right: low,
                    },
                    origin,
                ))?;
                let high_bound = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::LessThanOrEqual,
                        left: value,
                        right: high,
                    },
                    origin,
                ))?;
                let conjunction = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::And,
                        left: low_bound,
                        right: high_bound,
                    },
                    origin,
                ))?;
                if between.negated {
                    graph.add_expression(Expression::new(
                        ExpressionKind::Unary {
                            operator: UnaryOperator::Not,
                            expression: conjunction,
                        },
                        origin,
                    ))
                } else {
                    Ok(conjunction)
                }
            }
            ExpressionKind::FunctionCall(call) => {
                let mut arguments =
                    remap_call_args_desugar(graph, call.arguments.as_slice(), mapped, origin)?;
                if is_count_function_syntax(graph, &call.function) {
                    let is_distinct =
                        call.is_distinct || is_function_syntax_distinct(&call.function);
                    if is_distinct {
                        arguments = expand_count_distinct_star_args(
                            graph,
                            arguments,
                            self.scope,
                            self.recovered_start,
                            self.case_sensitive,
                            origin,
                        )?;
                    } else {
                        replace_count_star_args(graph, arguments.as_mut_slice(), origin)?;
                    }
                } else {
                    arguments = expand_function_call_wildcard_args(
                        graph,
                        arguments,
                        self.scope,
                        self.recovered_start,
                        self.case_sensitive,
                        origin,
                    )?;
                }
                let (function, is_bound) = match call.function {
                    Deferred::Ready(id) => (Deferred::Ready(id), true),
                    Deferred::Pending(syntax) => (
                        Deferred::Pending(FunctionSyntax {
                            name: syntax.name,
                            inline_id: syntax.inline_id,
                            inline_is_aggregate: syntax.inline_is_aggregate,
                            is_distinct: syntax.is_distinct,
                            is_user_defined: syntax.is_user_defined,
                            is_internal: syntax.is_internal,
                            ignore_nulls: syntax.ignore_nulls,
                            filter: remap_mapped_opt_expr(syntax.filter, mapped, origin)?,
                            order_by: remap_mapped_sort_orders(
                                syntax.order_by.as_slice(),
                                mapped,
                                origin,
                            )?,
                            capabilities: syntax.capabilities,
                        }),
                        false,
                    ),
                };
                let (field, properties) = if is_bound {
                    match (saved_field, saved_props) {
                        (Deferred::Ready(f), Deferred::Ready(p)) => {
                            (Deferred::Ready(f), Deferred::Ready(p))
                        }
                        _ => (Deferred::Pending(()), Deferred::Pending(())),
                    }
                } else {
                    (Deferred::Pending(()), Deferred::Pending(()))
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::FunctionCall(FunctionCall {
                        site: call.site,
                        function,
                        arguments,
                        argument_constants: call.argument_constants,
                        is_distinct: call.is_distinct,
                        ignore_nulls: call.ignore_nulls,
                        filter: remap_mapped_opt_expr(call.filter, mapped, origin)?,
                        order_by: remap_mapped_sort_orders(
                            call.order_by.as_slice(),
                            mapped,
                            origin,
                        )?,
                    }),
                    field,
                    properties,
                    origin,
                })
            }
            ExpressionKind::Window(window) => {
                if matches!(window.spec, WindowSpec::Named(_)) {
                    return Err(PlanError::UnresolvedColumn { origin });
                }
                rebuild_expression_with_mapped_children(
                    graph,
                    ExpressionKind::Window(window),
                    mapped,
                    origin,
                )
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_desugar_subquery(self.mapped_relations, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.case_sensitive,
                );
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_desugar_subquery(self.mapped_relations, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.case_sensitive,
                );
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists { subquery, negated },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: target,
                subquery,
                negated,
            } => {
                let target = require_mapped_expression(mapped, target, origin)?;
                let subquery = remap_desugar_subquery(self.mapped_relations, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.case_sensitive,
                );
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: target,
                        subquery,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                let mapped_child = require_mapped_expression(mapped, child, origin)?;
                let mapped_extraction = require_mapped_expression(mapped, extraction, origin)?;
                desugar_extract_value_with_recovered(
                    graph,
                    mapped_child,
                    mapped_extraction,
                    self.scope,
                    self.case_sensitive,
                    self.recovered_start,
                    origin,
                )
            }
            other => rebuild_expression_preserving_bound_fn(
                graph,
                other,
                saved_field,
                saved_props,
                mapped,
                origin,
            ),
        }
    }
}

pub(crate) fn desugar_column_expression(
    graph: &mut PlanGraph,
    scope: &ScopeInfo,
    column: ColumnReference,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let ColumnReference::Unresolved(mut unresolved) = column else {
        return graph.add_expression(Expression::new(ExpressionKind::Column(column), origin));
    };
    if unresolved.resolved_index.is_none() {
        let match_count =
            count_matching_columns_in_scope(graph, scope, &unresolved, case_sensitive);
        if let Some(idx) = find_unique_column_index_for_desugar(
            graph,
            scope,
            &unresolved,
            case_sensitive,
            recovered_start,
            match_count,
        ) {
            unresolved.resolved_index = Some(idx);
            unresolved.qualifier.clear();
        } else if match_count == 0 && !unresolved.qualifier.is_empty() {
            if let Some(extracted) = try_desugar_scoped_struct_path(
                graph,
                scope,
                &unresolved,
                case_sensitive,
                recovered_start,
                origin,
            )? {
                return Ok(extracted);
            }
            if is_qualified_missing_column(graph, scope, &unresolved, case_sensitive) {
                return Err(PlanError::UnresolvedColumn { origin });
            }
        }
    }
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
        origin,
    ))
}

fn find_unique_column_index_for_desugar(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    match_count: usize,
) -> Option<usize> {
    if match_count == 1 {
        return find_first_matching_column_in_scope(graph, scope, unresolved, case_sensitive);
    }
    if match_count > 1 {
        if let Some(idx) =
            find_same_origin_matching_column_in_scope(graph, scope, unresolved, case_sensitive)
        {
            return Some(idx);
        }
        if let Some(recovered_offset) = recovered_start {
            return find_unique_matching_column_in_prefix(
                graph,
                scope,
                recovered_offset,
                unresolved,
                case_sensitive,
            );
        }
    }
    None
}

fn is_qualified_missing_column(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    scope_has_matching_qualifier(
        graph,
        scope,
        unresolved.qualifier.as_slice(),
        case_sensitive,
    ) && !scope_has_column_with_name(graph, scope, unresolved.qualifier[0], case_sensitive)
        && scope_has_column_with_name(graph, scope, unresolved.name, case_sensitive)
        && !scope_has_dotted_column_name(
            graph,
            scope,
            unresolved.qualifier.as_slice(),
            unresolved.name,
            case_sensitive,
        )
}

fn try_desugar_scoped_struct_path(
    graph: &mut PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some((root_idx, field_start)) =
        find_scoped_struct_root(graph, scope, unresolved, case_sensitive, recovered_start)
    else {
        return Ok(None);
    };
    let root_name = scope.columns[root_idx].name;
    let current = make_indexed_unresolved_col(graph, root_name, root_idx, origin)?;
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    let result = wrap_extract_value_suffix(
        graph,
        current,
        unresolved.qualifier.as_slice(),
        field_start,
        unresolved.name,
        utf8_type,
        origin,
    )?;
    Ok(Some(result))
}

fn find_scoped_struct_root(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
    recovered_start: Option<usize>,
) -> Option<(usize, usize)> {
    let next_field = if unresolved.qualifier.len() >= 2 {
        unresolved.qualifier[1]
    } else {
        unresolved.name
    };
    if let Some((root_idx, field_start)) =
        find_qualified_struct_root(graph, scope, unresolved, case_sensitive)
    {
        if let Some(recovered_offset) = recovered_start
            && root_idx < recovered_offset
            && field_start == 1
        {
            let status = match_struct_field(
                graph,
                scope.columns[root_idx].data_type,
                next_field,
                case_sensitive,
            );
            if matches!(
                status,
                StructFieldMatch::Missing | StructFieldMatch::Ambiguous
            ) && let Some(recovered_idx) = find_recovered_extract_column(
                graph,
                scope,
                recovered_offset,
                unresolved.qualifier[0],
                next_field,
                case_sensitive,
            ) {
                return Some((recovered_idx, 1));
            }
        }
        return Some((root_idx, field_start));
    }
    let recovered_offset = recovered_start?;
    if let Some(recovered_idx) = find_recovered_extract_column(
        graph,
        scope,
        recovered_offset,
        unresolved.qualifier[0],
        next_field,
        case_sensitive,
    ) {
        return Some((recovered_idx, 1));
    }
    let candidate = UnresolvedColumn {
        qualifier: Vec::new(),
        name: unresolved.qualifier[0],
        plan_id: unresolved.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    if count_matching_columns_in_scope(graph, scope, &candidate, case_sensitive) == 1
        && let Some(idx) =
            find_first_matching_column_in_scope(graph, scope, &candidate, case_sensitive)
        && idx >= recovered_offset
    {
        Some((idx, 1))
    } else {
        None
    }
}

fn find_qualified_struct_root(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<(usize, usize)> {
    if unresolved.qualifier.len() < 2 {
        return None;
    }
    let mut matched_root = None;
    let mut split = unresolved.qualifier.len() - 1;
    while split >= 1 && matched_root.is_none() {
        matched_root =
            try_match_qualified_struct_root_at(graph, scope, unresolved, split, case_sensitive);
        split -= 1;
    }
    matched_root
}

fn try_match_qualified_struct_root_at(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    split: usize,
    case_sensitive: bool,
) -> Option<(usize, usize)> {
    let table_qualifier = copy_symbol_prefix(unresolved.qualifier.as_slice(), split);
    let candidate = UnresolvedColumn {
        qualifier: table_qualifier,
        name: unresolved.qualifier[split],
        plan_id: unresolved.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    if count_matching_columns_in_scope(graph, scope, &candidate, case_sensitive) == 1
        && let Some(idx) =
            find_first_matching_column_in_scope(graph, scope, &candidate, case_sensitive)
    {
        Some((idx, split + 1))
    } else {
        None
    }
}

fn copy_symbol_prefix(qualifier: &[SymbolId], len: usize) -> Vec<SymbolId> {
    let mut out = Vec::with_capacity(len);
    let mut j = 0usize;
    while j < len {
        out.push(qualifier[j]);
        j += 1;
    }
    out
}

fn wrap_extract_value_suffix(
    graph: &mut PlanGraph,
    mut current: ExpressionId,
    qualifier: &[SymbolId],
    field_start: usize,
    leaf: SymbolId,
    utf8_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut field_idx = field_start;
    while field_idx < qualifier.len() {
        current =
            wrap_extract_value_symbol(graph, current, qualifier[field_idx], utf8_type, origin)?;
        field_idx += 1;
    }
    wrap_extract_value_symbol(graph, current, leaf, utf8_type, origin)
}

fn wrap_extract_value_symbol(
    graph: &mut PlanGraph,
    child: ExpressionId,
    field_symbol: SymbolId,
    utf8_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let value_id = graph.add_value(Value::Utf8(field_symbol))?;
    let key_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: utf8_type,
            value: Some(value_id),
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::ExtractValue {
            child,
            extraction: key_expr,
        },
        origin,
    ))
}

fn remap_call_args_desugar(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let name = match argument.name {
            Some(n) => Some(n),
            None => extract_top_alias_name(graph, argument.expression),
        };
        out.push(CallArgument {
            name,
            expression: require_mapped_expression(mapped, argument.expression, origin)?,
        });
    }
    Ok(out)
}

fn remap_desugar_subquery(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

fn tag_immediate_outer_columns_in_subquery(
    graph: &mut PlanGraph,
    subquery: RelationId,
    outer_scope: &ScopeInfo,
    recovered_start: Option<usize>,
    sentinel: SymbolId,
    case_sensitive: bool,
) {
    let visible_len = match recovered_start {
        Some(limit) => limit,
        None => outer_scope.columns.len(),
    };
    if visible_len == 0 {
        return;
    }
    let mut expr_stack = collect_immediate_subquery_exprs(graph, subquery);
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(expr_id) = expr_stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        tag_single_immediate_outer_column(
            graph,
            expr_id,
            &mut expr_stack,
            outer_scope,
            visible_len,
            sentinel,
            case_sensitive,
        );
    }
}

fn tag_single_immediate_outer_column(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    expr_stack: &mut Vec<ExpressionId>,
    outer_scope: &ScopeInfo,
    visible_len: usize,
    sentinel: SymbolId,
    case_sensitive: bool,
) {
    let Some(unresolved) = inspect_immediate_subquery_expr(graph, expr_id, expr_stack, sentinel)
    else {
        return;
    };
    let Some(outer_idx) = find_unique_matching_column_in_prefix(
        graph,
        outer_scope,
        visible_len,
        &unresolved,
        case_sensitive,
    ) else {
        return;
    };
    if let Some(slot) = graph.expression_mut(expr_id) {
        slot.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![sentinel],
            name: unresolved.name,
            plan_id: Some(outer_idx as i64),
            is_metadata_column: unresolved.is_metadata_column,
            resolved_index: None,
        }));
    }
}

fn collect_immediate_subquery_exprs(graph: &PlanGraph, subquery: RelationId) -> Vec<ExpressionId> {
    let mut relation_stack = vec![subquery];
    let mut expr_stack = Vec::new();
    let mut visited = vec![false; graph.relations().len()];
    while let Some(relation_id) = relation_stack.pop() {
        let idx = relation_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(relation) = graph.relation(relation_id) {
            relation.kind.push_inputs(&mut relation_stack);
            relation.kind.push_root_expressions(&mut expr_stack);
        }
    }
    expr_stack
}

fn inspect_immediate_subquery_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    expr_stack: &mut Vec<ExpressionId>,
    sentinel: SymbolId,
) -> Option<UnresolvedColumn> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            if unresolved.resolved_index.is_none()
                && (!unresolved.qualifier.is_empty() || unresolved.plan_id.is_some())
                && !is_outer_index_sentinel_qualifier(unresolved.qualifier.as_slice(), sentinel)
            {
                Some(unresolved.clone())
            } else {
                None
            }
        }
        ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => None,
        ExpressionKind::InSubquery { expression, .. } => {
            expr_stack.push(*expression);
            None
        }
        _ => {
            expr.push_children(expr_stack);
            None
        }
    }
}

fn is_outer_index_sentinel_qualifier(qualifier: &[SymbolId], sentinel: SymbolId) -> bool {
    qualifier.len() == 1 && qualifier[0] == sentinel
}
