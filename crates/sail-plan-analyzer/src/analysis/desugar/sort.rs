// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, ColumnReference, Expression, ExpressionId, ExpressionKind, Filter, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem, Sort, SortOrderExpression,
    SymbolId, UnresolvedColumn, WindowRelation,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_relation, rewrite_expression};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::aggregate::{
    PureAggregates, expression_contains_aggregate, intern_agg_column_name,
    replace_aggregates_with_columns,
};
use crate::analysis::desugar::grouping::{
    extract_desugar_positive_ordinal, find_matching_grouping_index, flatten_desugar_grouping,
};
use crate::analysis::desugar::helpers::{
    build_passthrough_items_by_index, derive_expression_name, desugar_exprs_equal,
    make_indexed_unresolved_col, make_unresolved_col, push_usize_decimal,
    rename_unresolved_column_symbol,
};
use crate::analysis::desugar::partition::extract_partition_ops_from_sort_orders;
use crate::analysis::desugar::recovery::{RecoveryRequest, sort_key_has_shadowed_extract};
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, require_scope, unresolved_col_resolves_in_scope,
};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

struct AggregateStack {
    project: Option<(Project, Origin)>,
    window: Option<(WindowRelation, Origin)>,
    filter: Option<(Filter, Origin)>,
    aggregate_id: RelationId,
}

struct SortOrderAggregateRewrite {
    orders: Vec<SortOrderExpression>,
    added_aggregates: Vec<ExpressionId>,
    added_aliases: Vec<SymbolId>,
}

struct SortOrderGroupingRewrite {
    orders: Vec<SortOrderExpression>,
    added_groups: Vec<(usize, SymbolId)>,
}

#[derive(Clone, Copy)]
struct SortProjectExtras<'a> {
    added_aliases: &'a [SymbolId],
    flat_grouping: &'a [ExpressionId],
    added_groups: &'a [(usize, SymbolId)],
    origin: Origin,
}

struct ReplaceSortGroupingExprRewriter<'a> {
    flat_grouping: &'a [ExpressionId],
    work_scope: &'a ScopeInfo,
    case_sensitive: bool,
    added_groups: Vec<(usize, SymbolId)>,
}

impl ReplaceSortGroupingExprRewriter<'_> {
    fn is_resolved_in_work_scope(&self, graph: &PlanGraph, kind: &ExpressionKind) -> bool {
        if let Some(unresolved) = kind.as_unresolved_column() {
            unresolved_col_resolves_in_scope(
                graph,
                self.work_scope,
                unresolved,
                self.case_sensitive,
            )
        } else {
            false
        }
    }
}

impl ExpressionRewriter for ReplaceSortGroupingExprRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        // If `id` is a column that already resolves in the visible `Project` scope, keep it.
        if self.is_resolved_in_work_scope(graph, &expression.kind) {
            return rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin);
        }
        if let Some(grouping_idx) =
            find_matching_grouping_index(graph, self.flat_grouping, id, self.case_sensitive)
        {
            let symbol = find_or_add_sort_grp(graph, &mut self.added_groups, grouping_idx)?;
            return make_unresolved_col(graph, symbol, origin);
        }
        if let ExpressionKind::Column(ColumnReference::Unresolved(ref u)) = expression.kind
            && !u.qualifier.is_empty()
            && let Some(grouping_idx) = find_matching_grouping_col_name_index(
                graph,
                self.flat_grouping,
                u.qualifier[0],
                self.case_sensitive,
            )
        {
            let symbol = find_or_add_sort_grp(graph, &mut self.added_groups, grouping_idx)?;
            let mut new_qual = Vec::with_capacity(u.qualifier.len());
            new_qual.push(symbol);
            let mut k = 1usize;
            while k < u.qualifier.len() {
                new_qual.push(u.qualifier[k]);
                k += 1;
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: new_qual,
                    name: u.name,
                    plan_id: None,
                    is_metadata_column: u.is_metadata_column,
                    resolved_index: None,
                })),
                origin,
            ));
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_sort(
        &self,
        graph: &mut PlanGraph,
        sort: Sort,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), sort.input, origin)?;
        let raw_expressions = collect_sort_order_exprs(sort.order.as_slice());
        let request = RecoveryRequest {
            input_pre: sort.input,
            mapped_input,
            input_scope: &input_scope,
            raw_expressions: raw_expressions.as_slice(),
            mapped,
            allow_shadowed_extract_recovery: true,
            resolve_independently: false,
            origin,
        };
        let (work_input, work_scope, recovered) = self.recover_missing_inputs(graph, request)?;
        let recovered_start = if recovered {
            Some(input_scope.columns.len())
        } else {
            None
        };
        let sort_orders = resolve_sort_ordinals(
            graph,
            sort.order,
            &input_scope,
            self.order_by_ordinal,
            origin,
        )?;
        let (work_input, work_scope, pre_orders, pre_agg_cols) =
            if orders_contain_aggregate(graph, sort_orders.as_slice()) {
                let agg_input_scope =
                    find_pre_aggregate_input_scope(graph, self.scopes.as_slice(), sort.input);
                self.resolve_sort_over_aggregate_aggs(
                    graph,
                    work_input,
                    work_scope,
                    agg_input_scope.as_ref(),
                    sort_orders,
                    origin,
                )?
            } else {
                (work_input, work_scope, sort_orders, 0)
            };
        let prefer_recovered_flags = compute_sort_prefer_recovered_flags(
            graph,
            &input_scope,
            pre_orders.as_slice(),
            recovered,
            self.case_sensitive,
        );
        let order = self.desugar_sort_orders_with_recovered_flags(
            graph,
            pre_orders.as_slice(),
            &work_scope,
            recovered_start,
            prefer_recovered_flags.as_slice(),
        )?;
        let (work_input, order, post_agg_cols) = resolve_sort_over_aggregate(
            graph,
            work_input,
            order,
            &work_scope,
            self.case_sensitive,
            origin,
        )?;
        let extra_agg_cols = pre_agg_cols + post_agg_cols;
        let (work_input, order, extra_partition_cols) =
            extract_partition_ops_from_sort_orders(graph, work_input, order, origin)?;
        let sorted = graph.add_relation_detached(Relation::new(
            RelationKind::Sort(Sort {
                input: work_input,
                order,
                is_global: sort.is_global,
                fetch: sort.fetch,
            }),
            origin,
        ))?;
        if recovered || extra_agg_cols > 0 || extra_partition_cols > 0 {
            let orig_len = input_scope.columns.len();
            let restore_items = build_passthrough_items_by_index(
                graph,
                input_scope.columns.as_slice(),
                orig_len,
                origin,
            )?;
            let restored = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: sorted,
                    items: restore_items,
                }),
                origin,
            ))?;
            Ok((restored, input_scope.with_transparent_parent(sort.input)))
        } else {
            Ok((sorted, input_scope.with_transparent_parent(sort.input)))
        }
    }

    fn desugar_expr_slice_in_scope(
        &self,
        graph: &mut PlanGraph,
        exprs: &[ExpressionId],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(exprs.len());
        let mut k = 0usize;
        while k < exprs.len() {
            out.push(self.desugar_expression(graph, exprs[k], scope)?);
            k += 1;
        }
        Ok(out)
    }

    fn resolve_sort_over_aggregate_aggs(
        &self,
        graph: &mut PlanGraph,
        work_input: RelationId,
        mut work_scope: ScopeInfo,
        agg_input_scope: Option<&ScopeInfo>,
        orders: Vec<SortOrderExpression>,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo, Vec<SortOrderExpression>, usize)> {
        let Some(stack) = unwrap_aggregate_stack(graph, work_input) else {
            return Ok((work_input, work_scope, orders, 0));
        };
        let Some(aggregate_relation) = graph.relation(stack.aggregate_id).cloned() else {
            return Ok((work_input, work_scope, orders, 0));
        };
        let RelationKind::Aggregate(aggregate) = aggregate_relation.kind else {
            return Ok((work_input, work_scope, orders, 0));
        };
        let orig_orders = orders.clone();
        let agg_rewrite = rewrite_sort_orders_aggs_if_present(graph, orders)?;
        if agg_rewrite.added_aggregates.is_empty() {
            return Ok((work_input, work_scope, agg_rewrite.orders, 0));
        }
        let desugared_aggs = match agg_input_scope {
            Some(in_scope) => self.desugar_expr_slice_in_scope(
                graph,
                agg_rewrite.added_aggregates.as_slice(),
                in_scope,
            )?,
            None => agg_rewrite.added_aggregates,
        };
        if stack.filter.is_some()
            && !all_exprs_present_in_agg_list(
                graph,
                desugared_aggs.as_slice(),
                aggregate.aggregates.as_slice(),
                self.case_sensitive,
            )
        {
            return Ok((work_input, work_scope, orig_orders, 0));
        }
        let added = desugared_aggs.len();
        let current_id = rebuild_sort_aggregate_base(
            graph,
            stack.aggregate_id,
            aggregate,
            aggregate_relation.origin,
            desugared_aggs,
            agg_rewrite.added_aliases.as_slice(),
        )?;
        let current_id = wrap_sort_optional_filter(graph, current_id, stack.filter)?;
        let current_id = wrap_sort_optional_window(graph, current_id, stack.window)?;
        let extras = SortProjectExtras {
            added_aliases: agg_rewrite.added_aliases.as_slice(),
            flat_grouping: &[],
            added_groups: &[],
            origin,
        };
        let current_id = wrap_sort_optional_project(graph, current_id, stack.project, extras)?;
        append_sort_alias_columns(&mut work_scope, agg_rewrite.added_aliases.as_slice());
        Ok((current_id, work_scope, agg_rewrite.orders, added))
    }
}

fn resolve_sort_over_aggregate(
    graph: &mut PlanGraph,
    work_input: RelationId,
    orders: Vec<SortOrderExpression>,
    work_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SortOrderExpression>, usize)> {
    let Some(stack) = unwrap_aggregate_stack(graph, work_input) else {
        return Ok((work_input, orders, 0));
    };
    let Some(aggregate_relation) = graph.relation(stack.aggregate_id).cloned() else {
        return Ok((work_input, orders, 0));
    };
    let RelationKind::Aggregate(aggregate) = aggregate_relation.kind else {
        return Ok((work_input, orders, 0));
    };
    let flat_grouping = flatten_agg_grouping_if_visible(graph, &aggregate, case_sensitive);

    // 1. Push any aggregate calls in `ORDER BY` into `aggregate.aggregates`.
    // When a `HAVING` filter sits above `Aggregate`, do not add new missing aggregates.
    let orig_orders = orders.clone();
    let mut agg_rewrite = rewrite_sort_orders_aggs_if_present(graph, orders)?;
    if stack.filter.is_some()
        && !agg_rewrite.added_aggregates.is_empty()
        && !all_exprs_present_in_agg_list(
            graph,
            agg_rewrite.added_aggregates.as_slice(),
            aggregate.aggregates.as_slice(),
            case_sensitive,
        )
    {
        agg_rewrite.added_aggregates.clear();
        agg_rewrite.added_aliases.clear();
        agg_rewrite.orders = orig_orders;
    }

    // 2. If there is a `Project` over `Aggregate`, recover any grouping expressions
    //    referenced in `ORDER BY` that are not visible in `work_scope`.
    let group_rewrite = rewrite_sort_orders_grouping_if_projected(
        graph,
        stack.project.is_some(),
        agg_rewrite.orders,
        flat_grouping.as_slice(),
        work_scope,
        case_sensitive,
    )?;

    let total_added = agg_rewrite.added_aggregates.len() + group_rewrite.added_groups.len();
    if total_added == 0 {
        return Ok((work_input, group_rewrite.orders, 0));
    }

    let current_id = rebuild_sort_aggregate_base(
        graph,
        stack.aggregate_id,
        aggregate,
        aggregate_relation.origin,
        agg_rewrite.added_aggregates,
        agg_rewrite.added_aliases.as_slice(),
    )?;
    let current_id = wrap_sort_optional_filter(graph, current_id, stack.filter)?;
    let current_id = wrap_sort_optional_window(graph, current_id, stack.window)?;
    let extras = SortProjectExtras {
        added_aliases: agg_rewrite.added_aliases.as_slice(),
        flat_grouping: flat_grouping.as_slice(),
        added_groups: group_rewrite.added_groups.as_slice(),
        origin,
    };
    let current_id = wrap_sort_optional_project(graph, current_id, stack.project, extras)?;
    Ok((current_id, group_rewrite.orders, total_added))
}

fn unwrap_aggregate_stack(graph: &PlanGraph, work_input: RelationId) -> Option<AggregateStack> {
    let mut current = work_input;
    let mut project = None;
    let mut window = None;
    let mut filter = None;

    if let Some(relation) = graph.relation(current)
        && let RelationKind::Project(proj) = &relation.kind
    {
        project = Some((proj.clone(), relation.origin));
        current = proj.input;
    }
    if let Some(relation) = graph.relation(current)
        && let RelationKind::Window(win) = &relation.kind
    {
        window = Some((win.clone(), relation.origin));
        current = win.input;
    }
    if let Some(relation) = graph.relation(current)
        && let RelationKind::Filter(flt) = &relation.kind
    {
        filter = Some((*flt, relation.origin));
        current = flt.input;
    }
    if let Some(relation) = graph.relation(current)
        && matches!(relation.kind, RelationKind::Aggregate(_))
    {
        Some(AggregateStack {
            project,
            window,
            filter,
            aggregate_id: current,
        })
    } else {
        None
    }
}

fn flatten_agg_grouping_if_visible(
    graph: &PlanGraph,
    aggregate: &Aggregate,
    case_sensitive: bool,
) -> Vec<ExpressionId> {
    if aggregate.with_grouping_expressions {
        flatten_desugar_grouping(graph, aggregate.grouping.as_slice(), case_sensitive)
    } else {
        Vec::new()
    }
}

fn orders_contain_aggregate(graph: &PlanGraph, orders: &[SortOrderExpression]) -> bool {
    let mut i = 0usize;
    while i < orders.len() {
        if expression_contains_aggregate(graph, orders[i].expression) {
            return true;
        }
        i += 1;
    }
    false
}

fn rewrite_sort_orders_aggs_if_present(
    graph: &mut PlanGraph,
    orders: Vec<SortOrderExpression>,
) -> PlanResult<SortOrderAggregateRewrite> {
    if orders_contain_aggregate(graph, orders.as_slice()) {
        rewrite_sort_order_aggs(graph, orders)
    } else {
        Ok(SortOrderAggregateRewrite {
            orders,
            added_aggregates: Vec::new(),
            added_aliases: Vec::new(),
        })
    }
}

fn rewrite_sort_order_aggs(
    graph: &mut PlanGraph,
    orders: Vec<SortOrderExpression>,
) -> PlanResult<SortOrderAggregateRewrite> {
    let mut added_aggregates = Vec::new();
    let mut added_aliases = Vec::new();
    let mut out_orders = Vec::with_capacity(orders.len());
    for order in orders {
        if expression_contains_aggregate(graph, order.expression) {
            let mut sub_aggregates = PureAggregates::new();
            let rewritten =
                replace_aggregates_with_columns(graph, order.expression, &mut sub_aggregates)?;
            let expr_with_sort_names = rename_sort_sub_aggs(
                graph,
                rewritten,
                sub_aggregates.expressions.as_slice(),
                &mut added_aggregates,
                &mut added_aliases,
            )?;
            out_orders.push(SortOrderExpression {
                expression: expr_with_sort_names,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
        } else {
            out_orders.push(order);
        }
    }
    Ok(SortOrderAggregateRewrite {
        orders: out_orders,
        added_aggregates,
        added_aliases,
    })
}

fn rename_sort_sub_aggs(
    graph: &mut PlanGraph,
    mut expr: ExpressionId,
    sub_aggregates: &[ExpressionId],
    added_aggregates: &mut Vec<ExpressionId>,
    added_aliases: &mut Vec<SymbolId>,
) -> PlanResult<ExpressionId> {
    let mut k = 0usize;
    while k < sub_aggregates.len() {
        let old_symbol = intern_agg_column_name(graph, k)?;
        let sort_symbol = intern_sort_agg_column_name(graph, added_aggregates.len())?;
        expr = rename_unresolved_column_symbol(graph, expr, old_symbol, sort_symbol)?;
        added_aggregates.push(sub_aggregates[k]);
        added_aliases.push(sort_symbol);
        k += 1;
    }
    Ok(expr)
}

fn rewrite_sort_orders_grouping_if_projected(
    graph: &mut PlanGraph,
    has_project: bool,
    orders: Vec<SortOrderExpression>,
    flat_grouping: &[ExpressionId],
    work_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<SortOrderGroupingRewrite> {
    if has_project && !flat_grouping.is_empty() {
        rewrite_sort_orders_with_grouping(graph, orders, flat_grouping, work_scope, case_sensitive)
    } else {
        Ok(SortOrderGroupingRewrite {
            orders,
            added_groups: Vec::new(),
        })
    }
}

fn rewrite_sort_orders_with_grouping(
    graph: &mut PlanGraph,
    orders: Vec<SortOrderExpression>,
    flat_grouping: &[ExpressionId],
    work_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<SortOrderGroupingRewrite> {
    let mut rewriter = ReplaceSortGroupingExprRewriter {
        flat_grouping,
        work_scope,
        case_sensitive,
        added_groups: Vec::new(),
    };
    let mut out_orders = Vec::with_capacity(orders.len());
    for order in orders {
        let rewritten = rewrite_expression(graph, order.expression, false, &mut rewriter)?;
        out_orders.push(SortOrderExpression {
            expression: rewritten,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(SortOrderGroupingRewrite {
        orders: out_orders,
        added_groups: rewriter.added_groups,
    })
}

fn find_or_add_sort_grp(
    graph: &mut PlanGraph,
    added_groups: &mut Vec<(usize, SymbolId)>,
    grouping_idx: usize,
) -> PlanResult<SymbolId> {
    let mut i = 0usize;
    while i < added_groups.len() {
        if added_groups[i].0 == grouping_idx {
            return Ok(added_groups[i].1);
        }
        i += 1;
    }
    let symbol = intern_sort_grp_column_name(graph, added_groups.len())?;
    added_groups.push((grouping_idx, symbol));
    Ok(symbol)
}

fn rebuild_sort_aggregate_base(
    graph: &mut PlanGraph,
    aggregate_id: RelationId,
    mut aggregate: Aggregate,
    aggregate_origin: Origin,
    added_aggregates: Vec<ExpressionId>,
    added_aliases: &[SymbolId],
) -> PlanResult<RelationId> {
    if added_aggregates.is_empty() {
        return Ok(aggregate_id);
    }
    append_sort_agg_to_aggregate(&mut aggregate, added_aggregates.as_slice(), added_aliases);
    graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(aggregate),
        aggregate_origin,
    ))
}

fn append_sort_agg_to_aggregate(
    aggregate: &mut Aggregate,
    added_aggregates: &[ExpressionId],
    added_aliases: &[SymbolId],
) {
    let mut i = 0usize;
    while i < added_aggregates.len() {
        aggregate.aggregates.push(added_aggregates[i]);
        let alias_opt = if i < added_aliases.len() {
            Some(added_aliases[i])
        } else {
            None
        };
        aggregate.aggregate_aliases.push(alias_opt);
        i += 1;
    }
}

fn wrap_sort_optional_filter(
    graph: &mut PlanGraph,
    current_id: RelationId,
    opt_filter: Option<(Filter, Origin)>,
) -> PlanResult<RelationId> {
    let Some((mut filter, filter_origin)) = opt_filter else {
        return Ok(current_id);
    };
    filter.input = current_id;
    graph.add_relation_detached(Relation::new(RelationKind::Filter(filter), filter_origin))
}

fn wrap_sort_optional_window(
    graph: &mut PlanGraph,
    current_id: RelationId,
    opt_window: Option<(WindowRelation, Origin)>,
) -> PlanResult<RelationId> {
    let Some((mut window, window_origin)) = opt_window else {
        return Ok(current_id);
    };
    window.input = current_id;
    graph.add_relation_detached(Relation::new(RelationKind::Window(window), window_origin))
}

fn wrap_sort_optional_project(
    graph: &mut PlanGraph,
    current_id: RelationId,
    opt_project: Option<(Project, Origin)>,
    extras: SortProjectExtras<'_>,
) -> PlanResult<RelationId> {
    let Some((mut project, project_origin)) = opt_project else {
        return Ok(current_id);
    };
    project.input = current_id;
    append_sort_agg_project_items(graph, &mut project, extras.added_aliases, extras.origin)?;
    append_sort_grp_project_items(
        graph,
        &mut project,
        extras.flat_grouping,
        extras.added_groups,
        extras.origin,
    )?;
    graph.add_relation_detached(Relation::new(
        RelationKind::Project(project),
        project_origin,
    ))
}

fn append_sort_agg_project_items(
    graph: &mut PlanGraph,
    project: &mut Project,
    added_aliases: &[SymbolId],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < added_aliases.len() {
        let symbol = added_aliases[i];
        let column_expr = make_unresolved_col(graph, symbol, origin)?;
        project.items.push(SelectItem::Expression {
            expression: column_expr,
            alias: Some(symbol),
            metadata: None,
        });
        i += 1;
    }
    Ok(())
}

fn append_sort_grp_project_items(
    graph: &mut PlanGraph,
    project: &mut Project,
    flat_grouping: &[ExpressionId],
    added_groups: &[(usize, SymbolId)],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < added_groups.len() {
        let (grouping_idx, symbol) = added_groups[i];
        let name = derive_expression_name(graph, flat_grouping[grouping_idx], grouping_idx)?;
        let column_expr = make_indexed_unresolved_col(graph, name, grouping_idx, origin)?;
        project.items.push(SelectItem::Expression {
            expression: column_expr,
            alias: Some(symbol),
            metadata: None,
        });
        i += 1;
    }
    Ok(())
}

fn intern_sort_agg_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_sort_agg_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn intern_sort_grp_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_sort_grp_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn collect_sort_order_exprs(order: &[SortOrderExpression]) -> Vec<ExpressionId> {
    let mut raw_exprs = Vec::with_capacity(order.len());
    let mut i = 0usize;
    while i < order.len() {
        raw_exprs.push(order[i].expression);
        i += 1;
    }
    raw_exprs
}

fn resolve_sort_ordinals(
    graph: &mut PlanGraph,
    order: Vec<SortOrderExpression>,
    input_scope: &ScopeInfo,
    order_by_ordinal: bool,
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpression>> {
    let visible_len = input_scope.columns.len();
    let mut sort_orders = Vec::with_capacity(order.len());
    let mut i = 0usize;
    while i < order.len() {
        let o = order[i];
        let ord_opt = if order_by_ordinal {
            extract_desugar_positive_ordinal(graph, o.expression)
        } else {
            None
        };
        if let Some(ord) = ord_opt {
            if ord > visible_len {
                return Err(PlanError::UnresolvedColumn { origin });
            }
            let col_expr = make_indexed_unresolved_col(
                graph,
                input_scope.columns[ord - 1].name,
                ord - 1,
                origin,
            )?;
            sort_orders.push(SortOrderExpression {
                expression: col_expr,
                ascending: o.ascending,
                nulls_first: o.nulls_first,
                explicit_direction: o.explicit_direction,
                explicit_nulls: o.explicit_nulls,
            });
        } else {
            sort_orders.push(o);
        }
        i += 1;
    }
    Ok(sort_orders)
}

fn compute_sort_prefer_recovered_flags(
    graph: &PlanGraph,
    input_scope: &ScopeInfo,
    pre_orders: &[SortOrderExpression],
    recovered: bool,
    case_sensitive: bool,
) -> Vec<bool> {
    let mut flags = Vec::with_capacity(pre_orders.len());
    let mut i = 0usize;
    while i < pre_orders.len() {
        let prefer = if recovered {
            sort_key_has_shadowed_extract(
                graph,
                input_scope,
                pre_orders[i].expression,
                case_sensitive,
            )
        } else {
            false
        };
        flags.push(prefer);
        i += 1;
    }
    flags
}

fn find_matching_grouping_col_name_index(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    qualifier_head: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut i = 0usize;
    while i < flat_grouping.len() {
        if let Some(expr) = graph.expression(flat_grouping[i])
            && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind
            && u.qualifier.is_empty()
            && graph
                .symbols()
                .matches(u.name, qualifier_head, case_sensitive)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn all_exprs_present_in_agg_list(
    graph: &PlanGraph,
    needles: &[ExpressionId],
    haystack: &[ExpressionId],
    case_sensitive: bool,
) -> bool {
    let mut k = 0usize;
    while k < needles.len() {
        if !expr_present_in_agg_list(graph, needles[k], haystack, case_sensitive) {
            return false;
        }
        k += 1;
    }
    true
}

fn expr_present_in_agg_list(
    graph: &PlanGraph,
    needle: ExpressionId,
    haystack: &[ExpressionId],
    case_sensitive: bool,
) -> bool {
    let mut j = 0usize;
    while j < haystack.len() {
        if desugar_exprs_equal(graph, needle, haystack[j], case_sensitive) {
            return true;
        }
        j += 1;
    }
    false
}

fn append_sort_alias_columns(work_scope: &mut ScopeInfo, aliases: &[SymbolId]) {
    let mut i = 0usize;
    while i < aliases.len() {
        work_scope.columns.push(ScopedColumn {
            name: aliases[i],
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: None,
            hidden_metadata: false,
            through_projection: false,
            bound_for_outer: false,
            hidden_using_key: false,
            origin: None,
            from_unrenewed_cte: false,
            recovery_depth: 0,
        });
        i += 1;
    }
}

#[expect(clippy::collapsible_if)]
fn project_items_contain_aggregate(graph: &PlanGraph, items: &[SelectItem]) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &items[i] {
            if expression_contains_aggregate(graph, *expression) {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn find_pre_aggregate_input_scope(
    graph: &PlanGraph,
    scopes: &[Option<ScopeInfo>],
    start: RelationId,
) -> Option<ScopeInfo> {
    let mut cur = start;
    let mut steps = 0usize;
    while steps < 8 {
        steps += 1;
        let rel = graph.relation(cur)?;
        match &rel.kind {
            RelationKind::Aggregate(agg) => {
                let idx = agg.input.0 as usize;
                return if idx < scopes.len() {
                    scopes[idx].clone()
                } else {
                    None
                };
            }
            RelationKind::Project(proj) => {
                // Global aggregate extracted from `Project`: its input is `proj.input`.
                if project_items_contain_aggregate(graph, proj.items.as_slice()) {
                    let idx = proj.input.0 as usize;
                    return if idx < scopes.len() {
                        scopes[idx].clone()
                    } else {
                        None
                    };
                }
                cur = proj.input;
            }
            RelationKind::Filter(flt) => {
                cur = flt.input;
            }
            RelationKind::Window(win) => {
                cur = win.input;
            }
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            RelationKind::PlanIdScope(p) => {
                cur = p.input;
            }
            _ => return None,
        }
    }
    None
}
