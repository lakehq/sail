// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, FunctionCall, FunctionSyntax, JoinKeyPair, Metadata, Origin,
    PlanGraph, RelationId, RelationKind, SortOrderExpression, SymbolId, TypedValue, UnaryOperator,
    UnresolvedColumn, Value, WindowItem, WindowSpec,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::helpers::{
    extract_top_alias_name_and_metadata, has_any_metadata, make_indexed_unresolved_col,
};
use crate::analysis::desugar::recovery::{
    StructFieldMatch, desugar_extract_value_with_recovered, find_recovered_extract_column,
    match_struct_field,
};
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, column_matches_target, count_matching_columns_in_scope,
    find_first_matching_column_in_scope, find_same_origin_matching_column_in_scope,
    find_unique_matching_column_in_prefix, scope_has_column_with_name,
    scope_has_dotted_column_name, scope_has_matching_qualifier,
    strip_hidden_columns_from_subquery_root,
};
use crate::analysis::desugar::temporal::{desugar_identifier_clause, desugar_temporal_literal};
use crate::analysis::desugar::wildcard::{
    expand_function_call_wildcard_args, is_count_function_syntax, is_empty_wildcard_expr,
    is_function_syntax_distinct, replace_count_star_args,
};
use crate::analysis::helpers::{
    rebuild_expression_preserving_bound_fn, rebuild_expression_with_mapped_children,
    remap_mapped_opt_expr, remap_mapped_sort_orders,
};

struct DesugarPlanExpressionRewriter<'a> {
    scope: &'a ScopeInfo,
    scopes: &'a [Option<ScopeInfo>],
    mapped_relations: &'a [Option<RelationId>],
    plan_id_scopes: &'a [(i64, ScopeInfo)],
    case_sensitive: bool,
    recovered_start: Option<usize>,
    prefer_recovered: bool,
    outer_index_sentinel: SymbolId,
    unqualified_file_meta_sentinel: SymbolId,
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
        self.desugar_expression_with_recovered_pref(graph, root, scope, recovered_start, false)
    }

    pub(crate) fn desugar_expression_with_recovered_pref(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
        prefer_recovered: bool,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = DesugarPlanExpressionRewriter {
            scope,
            scopes: self.scopes.as_slice(),
            mapped_relations: self.mapped_relations.as_slice(),
            plan_id_scopes: self.plan_id_scopes.as_slice(),
            case_sensitive: self.case_sensitive,
            recovered_start,
            prefer_recovered,
            outer_index_sentinel: self.outer_index_sentinel,
            unqualified_file_meta_sentinel: self.unqualified_file_meta_sentinel,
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

    pub(crate) fn desugar_exprs_with_recovered(
        &self,
        graph: &mut PlanGraph,
        expressions: &[ExpressionId],
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(expressions.len());
        let mut i = 0usize;
        while i < expressions.len() {
            out.push(self.desugar_expression_with_recovered(
                graph,
                expressions[i],
                scope,
                recovered_start,
            )?);
            i += 1;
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
        let flags = vec![false; orders.len()];
        self.desugar_sort_orders_with_recovered_flags(
            graph,
            orders,
            scope,
            recovered_start,
            flags.as_slice(),
        )
    }

    pub(crate) fn desugar_sort_orders_with_recovered_flags(
        &self,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpression],
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
        prefer_recovered_flags: &[bool],
    ) -> PlanResult<Vec<SortOrderExpression>> {
        let mut out = Vec::with_capacity(orders.len());
        let mut i = 0usize;
        while i < orders.len() {
            let order = &orders[i];
            let prefer = i < prefer_recovered_flags.len() && prefer_recovered_flags[i];
            out.push(SortOrderExpression {
                expression: self.desugar_expression_with_recovered_pref(
                    graph,
                    order.expression,
                    scope,
                    recovered_start,
                    prefer,
                )?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
            i += 1;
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
                self.plan_id_scopes,
                column,
                self.case_sensitive,
                self.recovered_start,
                self.prefer_recovered,
                Some(self.unqualified_file_meta_sentinel),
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
                let (mut arguments, extracted_metadata) =
                    remap_call_args_desugar(graph, call.arguments.as_slice(), mapped, origin)?;
                let mut argument_metadata = call.argument_metadata;
                if has_any_metadata(extracted_metadata.as_slice()) {
                    argument_metadata = extracted_metadata;
                }
                let orig_arg_len = arguments.len();
                if is_count_function_syntax(graph, &call.function) {
                    let is_distinct =
                        call.is_distinct || is_function_syntax_distinct(&call.function);
                    if !is_distinct
                        && arguments.len() == 1
                        && is_empty_wildcard_expr(graph, arguments[0].expression)
                    {
                        replace_count_star_args(graph, arguments.as_mut_slice(), origin)?;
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
                if arguments.len() != orig_arg_len {
                    argument_metadata.clear();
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
                            output_field_names: syntax.output_field_names,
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
                        argument_metadata,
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
                let orig_sub = subquery;
                let subquery = remap_desugar_subquery(self.mapped_relations, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.unqualified_file_meta_sentinel,
                    self.case_sensitive,
                )?;
                let subquery = strip_hidden_columns_from_subquery_root(
                    graph,
                    orig_sub,
                    subquery,
                    self.scopes,
                    origin,
                )?;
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
                    self.unqualified_file_meta_sentinel,
                    self.case_sensitive,
                )?;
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
                let orig_sub = subquery;
                let target = require_mapped_expression(mapped, target, origin)?;
                let subquery = remap_desugar_subquery(self.mapped_relations, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.unqualified_file_meta_sentinel,
                    self.case_sensitive,
                )?;
                let subquery = strip_hidden_columns_from_subquery_root(
                    graph,
                    orig_sub,
                    subquery,
                    self.scopes,
                    origin,
                )?;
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

fn find_plan_id_scope(plan_id_scopes: &[(i64, ScopeInfo)], plan_id: i64) -> Option<&ScopeInfo> {
    let mut i = plan_id_scopes.len();
    while i > 0 {
        i -= 1;
        if plan_id_scopes[i].0 == plan_id {
            return Some(&plan_id_scopes[i].1);
        }
    }
    None
}

fn find_unique_matching_column_in_suffix(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    start: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found: Option<usize> = None;
    let mut i = start;
    while i < scope.columns.len() {
        let col = &scope.columns[i];
        if graph
            .symbols()
            .matches(col.name, unresolved.name, case_sensitive)
            && column_matches_target(
                graph,
                col,
                unresolved.qualifier.as_slice(),
                unresolved.plan_id,
                case_sensitive,
            )
        {
            if found.is_some() {
                return None;
            }
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn column_matches_unresolved_ref(
    graph: &PlanGraph,
    col: &ScopedColumn,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    if !graph
        .symbols()
        .matches(col.name, unresolved.name, case_sensitive)
    {
        return false;
    }
    column_matches_target(
        graph,
        col,
        unresolved.qualifier.as_slice(),
        unresolved.plan_id,
        case_sensitive,
    )
}

fn find_shallowest_matching_depth(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    start: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut i = start;
    while i < scope.columns.len() {
        let matched =
            column_matches_unresolved_ref(graph, &scope.columns[i], unresolved, case_sensitive);
        let depth = scope.columns[i].recovery_depth;
        if matched {
            best = match best {
                Some(b) if b <= depth => Some(b),
                _ => Some(depth),
            };
        }
        i += 1;
    }
    best
}

fn find_unique_matching_column_at_depth(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    start: usize,
    unresolved: &UnresolvedColumn,
    target_depth: usize,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found_idx = 0usize;
    let mut count = 0usize;
    let mut i = start;
    while i < scope.columns.len() {
        let matched = scope.columns[i].recovery_depth == target_depth
            && column_matches_unresolved_ref(graph, &scope.columns[i], unresolved, case_sensitive);
        if matched {
            found_idx = i;
            count += 1;
        }
        i += 1;
    }
    if count == 1 { Some(found_idx) } else { None }
}

fn find_unique_matching_column_at_shallowest_depth(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    start: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let target_depth =
        find_shallowest_matching_depth(graph, scope, start, unresolved, case_sensitive)?;
    find_unique_matching_column_at_depth(
        graph,
        scope,
        start,
        unresolved,
        target_depth,
        case_sensitive,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn desugar_column_expression(
    graph: &mut PlanGraph,
    scope: &ScopeInfo,
    plan_id_scopes: &[(i64, ScopeInfo)],
    column: ColumnReference,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    prefer_recovered: bool,
    unqualified_file_meta_sentinel: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let ColumnReference::Unresolved(mut unresolved) = column else {
        return graph.add_expression(Expression::new(ExpressionKind::Column(column), origin));
    };
    if unresolved.resolved_index.is_none() {
        let had_no_plan_id = unresolved.plan_id.is_none();
        if let Some(pid) = unresolved.plan_id
            && let Some(origin_scope) = find_plan_id_scope(plan_id_scopes, pid)
            && count_matching_columns_in_scope(graph, origin_scope, &unresolved, case_sensitive) > 1
        {
            return Err(PlanError::AmbiguousColumn { origin });
        }
        let match_count =
            count_matching_columns_in_scope(graph, scope, &unresolved, case_sensitive);
        if let Some(idx) = find_unique_column_index_for_desugar(
            graph,
            scope,
            &unresolved,
            case_sensitive,
            recovered_start,
            prefer_recovered,
            match_count,
        ) {
            let was_unqualified_file_meta = unresolved.qualifier.is_empty()
                && had_no_plan_id
                && !unresolved.is_metadata_column
                && idx < scope.columns.len()
                && scope.columns[idx].hidden_metadata
                && scope.columns[idx].through_projection;
            unresolved.resolved_index = Some(idx);
            unresolved.qualifier.clear();
            if was_unqualified_file_meta && let Some(sentinel) = unqualified_file_meta_sentinel {
                unresolved.qualifier.push(sentinel);
            }
        } else if match_count > 1 && !unresolved.qualifier.is_empty() {
            return Err(PlanError::AmbiguousColumn { origin });
        } else if match_count == 0 && !unresolved.qualifier.is_empty() {
            if let Some(extracted) = try_desugar_scoped_struct_path(
                graph,
                scope,
                &unresolved,
                case_sensitive,
                recovered_start,
                unqualified_file_meta_sentinel,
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
    prefer_recovered: bool,
    match_count: usize,
) -> Option<usize> {
    if prefer_recovered
        && let Some(rec_start) = recovered_start
        && let Some(idx) = find_unique_matching_column_in_suffix(
            graph,
            scope,
            rec_start,
            unresolved,
            case_sensitive,
        )
    {
        return Some(idx);
    }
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
            if let Some(idx) = find_unique_matching_column_in_prefix(
                graph,
                scope,
                recovered_offset,
                unresolved,
                case_sensitive,
            ) {
                return Some(idx);
            }
            return find_unique_matching_column_at_shallowest_depth(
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
    unqualified_file_meta_sentinel: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some((root_idx, field_start)) =
        find_scoped_struct_root(graph, scope, unresolved, case_sensitive, recovered_start)
    else {
        return Ok(None);
    };
    let root_col = &scope.columns[root_idx];
    let root_name = root_col.name;
    let is_unqualified_file_meta = field_start == 1
        && unresolved.plan_id.is_none()
        && !unresolved.is_metadata_column
        && root_col.hidden_metadata
        && root_col.through_projection;
    let current = if is_unqualified_file_meta && let Some(sentinel) = unqualified_file_meta_sentinel
    {
        graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![sentinel],
                name: root_name,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: Some(root_idx),
            })),
            origin,
        ))?
    } else {
        make_indexed_unresolved_col(graph, root_name, root_idx, origin)?
    };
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

fn is_struct_map_or_null_type(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    let Some(dt) = graph.data_type(dt_id) else {
        return false;
    };
    matches!(
        dt,
        DataType::Struct { .. } | DataType::Map { .. } | DataType::Null
    )
}

#[expect(clippy::collapsible_if)]
fn find_qualified_struct_root(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<(usize, usize)> {
    if unresolved.qualifier.is_empty() {
        return None;
    }
    let mut matched_root = None;
    let mut split = unresolved.qualifier.len() - 1;
    while split >= 1 && matched_root.is_none() {
        matched_root =
            try_match_qualified_struct_root_at(graph, scope, unresolved, split, case_sensitive);
        split -= 1;
    }
    if matched_root.is_none() {
        if let Some((idx, field_start)) =
            try_match_qualified_struct_root_at(graph, scope, unresolved, 0, case_sensitive)
        {
            if let Some(dt_id) = scope.columns[idx].data_type {
                if is_struct_map_or_null_type(graph, dt_id) {
                    matched_root = Some((idx, field_start));
                }
            }
        }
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
) -> PlanResult<(Vec<CallArgument>, Vec<Option<Metadata>>)> {
    let mut out = Vec::with_capacity(arguments.len());
    let mut metas = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let (alias_name, alias_meta) =
            extract_top_alias_name_and_metadata(graph, argument.expression);
        let name = match argument.name {
            Some(n) => Some(n),
            None => alias_name,
        };
        out.push(CallArgument {
            name,
            expression: require_mapped_expression(mapped, argument.expression, origin)?,
        });
        metas.push(alias_meta);
    }
    Ok((out, metas))
}

fn remap_desugar_subquery(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

fn is_non_one_row_empty_child(graph: &PlanGraph, id: RelationId) -> bool {
    let Some(child) = graph.relation(id) else {
        return false;
    };
    match &child.kind {
        RelationKind::Empty(e) => !e.produce_one_row,
        _ => true,
    }
}

fn subquery_has_local_input(graph: &PlanGraph, subquery: RelationId) -> bool {
    let mut stack = vec![subquery];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        match &rel.kind {
            RelationKind::Scan(_)
            | RelationKind::Range(_)
            | RelationKind::Values(_)
            | RelationKind::LocalRelation(_)
            | RelationKind::FragmentInput(_)
            | RelationKind::SharedCteRef(_) => return true,
            RelationKind::Filter(f) => {
                if is_non_one_row_empty_child(graph, f.input) {
                    return true;
                }
                stack.push(f.input);
            }
            RelationKind::Empty(e) if !e.produce_one_row => return true,
            _ => rel.kind.push_inputs(&mut stack),
        }
    }
    false
}

fn filter_outer_accessible_scope(
    outer_scope: &ScopeInfo,
    visible_len: usize,
    has_local_input: bool,
) -> ScopeInfo {
    let mut cols = Vec::with_capacity(visible_len);
    let mut i = 0usize;
    while i < visible_len && i < outer_scope.columns.len() {
        let mut col = outer_scope.columns[i].clone();
        if !has_local_input && !col.is_outer_accessible() {
            // Preserve slot alignment while preventing matching against unbound file metadata.
            col.hidden_using_key = true;
            col.qualifier.clear();
            col.plan_ids.clear();
        }
        cols.push(col);
        i += 1;
    }
    ScopeInfo {
        columns: cols,
        transparent_parent: None,
    }
}

fn origins_differ(a: Option<(RelationId, u32)>, b: Option<(RelationId, u32)>) -> bool {
    let Some((ra, pa)) = a else {
        return true;
    };
    let Some((rb, pb)) = b else {
        return true;
    };
    ra.0 != rb.0 || pa != pb
}

fn find_outer_shadowing_for_local_file_meta(
    graph: &PlanGraph,
    outer_scope: &ScopeInfo,
    visible_len: usize,
    name: SymbolId,
    case_sensitive: bool,
) -> (Option<usize>, bool) {
    // Check visible outer columns first, then bound_for_outer metadata columns.
    let mut vis_idx: Option<usize> = None;
    let mut vis_origin: Option<(RelationId, u32)> = None;
    let mut vis_ambiguous = false;
    let mut meta_idx: Option<usize> = None;
    let mut meta_ambiguous = false;
    let mut i = 0usize;
    while i < visible_len && i < outer_scope.columns.len() {
        let col = &outer_scope.columns[i];
        if graph.symbols().matches(col.name, name, case_sensitive) {
            if !col.hidden_metadata && !col.hidden_using_key {
                if vis_idx.is_none() {
                    vis_idx = Some(i);
                    vis_origin = col.origin;
                } else if origins_differ(vis_origin, col.origin) {
                    vis_ambiguous = true;
                }
            } else if col.hidden_metadata && col.through_projection && col.bound_for_outer {
                if meta_idx.is_none() {
                    meta_idx = Some(i);
                } else {
                    meta_ambiguous = true;
                }
            }
        }
        i += 1;
    }
    if vis_ambiguous {
        return (None, true);
    }
    if vis_idx.is_some() {
        return (vis_idx, false);
    }
    if meta_ambiguous {
        return (None, true);
    }
    (meta_idx, false)
}

fn tag_immediate_outer_columns_in_subquery(
    graph: &mut PlanGraph,
    subquery: RelationId,
    outer_scope: &ScopeInfo,
    recovered_start: Option<usize>,
    sentinel: SymbolId,
    unqualified_file_meta_sentinel: SymbolId,
    case_sensitive: bool,
) -> PlanResult<()> {
    let visible_len = match recovered_start {
        Some(limit) => limit,
        None => outer_scope.columns.len(),
    };
    if visible_len == 0 {
        return Ok(());
    }
    let has_local_input = subquery_has_local_input(graph, subquery);
    let accessible_outer_scope =
        filter_outer_accessible_scope(outer_scope, visible_len, has_local_input);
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
            &accessible_outer_scope,
            visible_len,
            has_local_input,
            sentinel,
            unqualified_file_meta_sentinel,
            case_sensitive,
        )?;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn tag_single_immediate_outer_column(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    expr_stack: &mut Vec<ExpressionId>,
    outer_scope: &ScopeInfo,
    accessible_outer_scope: &ScopeInfo,
    visible_len: usize,
    has_local_input: bool,
    sentinel: SymbolId,
    unqualified_file_meta_sentinel: SymbolId,
    case_sensitive: bool,
) -> PlanResult<()> {
    let Some((unresolved, is_local_file_meta)) = inspect_immediate_subquery_expr(
        graph,
        expr_id,
        expr_stack,
        sentinel,
        unqualified_file_meta_sentinel,
    ) else {
        return Ok(());
    };
    if is_local_file_meta {
        let (outer_idx_opt, ambiguous) = find_outer_shadowing_for_local_file_meta(
            graph,
            outer_scope,
            visible_len,
            unresolved.name,
            case_sensitive,
        );
        if ambiguous {
            if let Some(slot) = graph.expression_mut(expr_id) {
                slot.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: unresolved.name,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                }));
            }
        } else if let Some(outer_idx) = outer_idx_opt
            && let Some(slot) = graph.expression_mut(expr_id)
        {
            slot.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![sentinel],
                name: unresolved.name,
                plan_id: Some(outer_idx as i64),
                is_metadata_column: false,
                resolved_index: None,
            }));
        }
        return Ok(());
    }
    if let Some(outer_idx) = find_unique_matching_column_in_prefix(
        graph,
        accessible_outer_scope,
        visible_len,
        &unresolved,
        case_sensitive,
    ) {
        if let Some(slot) = graph.expression_mut(expr_id) {
            slot.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![sentinel],
                name: unresolved.name,
                plan_id: Some(outer_idx as i64),
                is_metadata_column: unresolved.is_metadata_column,
                resolved_index: None,
            }));
        }
        return Ok(());
    }
    if !unresolved.qualifier.is_empty()
        && let Some((root_idx, field_start)) = find_scoped_struct_root(
            graph,
            accessible_outer_scope,
            &unresolved,
            case_sensitive,
            None,
        )
        && root_idx < visible_len
        && (has_local_input || outer_scope.columns[root_idx].is_outer_accessible())
    {
        let mut tagged_qualifier =
            Vec::with_capacity(1 + unresolved.qualifier.len().saturating_sub(field_start));
        tagged_qualifier.push(sentinel);
        let mut fi = field_start;
        while fi < unresolved.qualifier.len() {
            tagged_qualifier.push(unresolved.qualifier[fi]);
            fi += 1;
        }
        if let Some(slot) = graph.expression_mut(expr_id) {
            slot.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: tagged_qualifier,
                name: unresolved.name,
                plan_id: Some(root_idx as i64),
                is_metadata_column: false,
                resolved_index: None,
            }));
        }
    }
    Ok(())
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
    unqualified_file_meta_sentinel: SymbolId,
) -> Option<(UnresolvedColumn, bool)> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            if unresolved.resolved_index.is_some()
                && is_outer_index_sentinel_qualifier(
                    unresolved.qualifier.as_slice(),
                    unqualified_file_meta_sentinel,
                )
            {
                Some((unresolved.clone(), true))
            } else if unresolved.resolved_index.is_none()
                && (!unresolved.qualifier.is_empty() || unresolved.plan_id.is_some())
                && !is_outer_index_sentinel_qualifier(unresolved.qualifier.as_slice(), sentinel)
            {
                Some((unresolved.clone(), false))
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
