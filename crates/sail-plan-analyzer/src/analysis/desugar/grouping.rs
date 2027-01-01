// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CallArgument, ColumnReference, Expression, ExpressionComparePolicy, ExpressionId,
    ExpressionKind, GroupingSetExpression, Origin, PlanGraph, SelectItem, SortOrderExpression,
    SymbolId, SymbolTable, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, require_mapped_expression,
    rewrite_expression, walk_expression_unique,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::aggregate::{expression_contains_aggregate, is_aggregate_call};
use crate::analysis::desugar::helpers::{
    derive_expression_name, desugar_exprs_equal, make_indexed_unresolved_col, strip_top_alias_expr,
    symbol_list_contains,
};
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, extract_passthrough_scoped_column, scope_has_column_name,
    scope_has_unqualified_col,
};
use crate::analysis::helpers::{
    flatten_grouping_expressions, grouping_set_clone, rebuild_expression_with_mapped_children,
};

#[derive(Clone, Copy)]
struct GroupingExpandOptions {
    case_sensitive: bool,
    group_by_aliases: bool,
    group_by_ordinal: bool,
}

#[derive(Clone, Copy)]
struct GroupingExpandContext<'a> {
    aggregates: &'a [ExpressionId],
    explicit_aliases: &'a [Option<SymbolId>],
    input_scope: &'a ScopeInfo,
    options: GroupingExpandOptions,
}

#[derive(Clone, Copy)]
pub(crate) struct HavingAliasContext<'a> {
    pub(crate) aggregates: &'a [ExpressionId],
    pub(crate) explicit_aliases: &'a [Option<SymbolId>],
    pub(crate) flat_grouping: &'a [ExpressionId],
    pub(crate) input_scope: &'a ScopeInfo,
    pub(crate) case_sensitive: bool,
}

struct SubstituteHavingAliasesRewriter<'a> {
    context: HavingAliasContext<'a>,
    changed: bool,
}

fn remap_having_call_arguments(
    graph: &PlanGraph,
    arguments: &mut [CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < arguments.len() {
        let orig_arg = arguments[i].expression;
        let mapped_arg = require_mapped_expression(mapped, orig_arg, origin)?;
        if arguments[i].name.is_none()
            && mapped_arg != orig_arg
            && let Some(orig_expr) = graph.expression(orig_arg)
            && let ExpressionKind::Column(ColumnReference::Unresolved(ref u)) = orig_expr.kind
            && u.qualifier.is_empty()
            && u.plan_id.is_none()
        {
            arguments[i].name = Some(u.name);
        }
        arguments[i].expression = mapped_arg;
        i += 1;
    }
    Ok(())
}

fn remap_having_call_order_by(
    order_by: &mut [SortOrderExpression],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<()> {
    let mut j = 0usize;
    while j < order_by.len() {
        order_by[j].expression = require_mapped_expression(mapped, order_by[j].expression, origin)?;
        j += 1;
    }
    Ok(())
}

impl ExpressionRewriter for SubstituteHavingAliasesRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if is_aggregate_call(graph, id) {
            return Ok(id);
        }
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(ref unresolved))
                if unresolved.qualifier.is_empty() && unresolved.plan_id.is_none() =>
            {
                if let Some(target) =
                    resolve_having_alias_target(graph, unresolved.name, self.context)
                {
                    self.changed = true;
                    Ok(target)
                } else {
                    rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
                }
            }
            ExpressionKind::FunctionCall(mut call) => {
                remap_having_call_arguments(graph, call.arguments.as_mut_slice(), mapped, origin)?;
                if let Some(f) = call.filter {
                    call.filter = Some(require_mapped_expression(mapped, f, origin)?);
                }
                remap_having_call_order_by(call.order_by.as_mut_slice(), mapped, origin)?;
                graph.add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

struct ReplaceGroupingExprRewriter<'a> {
    flat_grouping: &'a [ExpressionId],
    case_sensitive: bool,
}

impl ExpressionRewriter for ReplaceGroupingExprRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let Some(grouping_idx) =
            find_matching_grouping_index(graph, self.flat_grouping, id, self.case_sensitive)
        {
            let name =
                derive_expression_name(graph, self.flat_grouping[grouping_idx], grouping_idx)?;
            return make_indexed_unresolved_col(graph, name, grouping_idx, expression.origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, expression.origin)
    }
}

struct AliasRefVisitor<'a> {
    aliases: &'a [SymbolId],
    input_scope: &'a ScopeInfo,
    case_sensitive: bool,
    found: bool,
}

impl ExpressionVisitor for AliasRefVisitor<'_> {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if unresolved_matches_alias_list(
            graph,
            expr,
            self.aliases,
            self.input_scope,
            self.case_sensitive,
        ) {
            self.found = true;
            Ok(WalkControl::Stop)
        } else {
            Ok(WalkControl::Continue)
        }
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_aggregate_grouping(
        &self,
        graph: &mut PlanGraph,
        grouping: Vec<ExpressionId>,
        aggregates: &[ExpressionId],
        explicit_aliases: &[Option<SymbolId>],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        if grouping.len() == 1
            && is_group_by_all_keyword(
                graph,
                grouping[0],
                input_scope,
                explicit_aliases,
                self.case_sensitive,
                self.group_by_aliases,
            )?
        {
            return Ok(collect_non_aggregate_grouping_exprs(
                graph,
                aggregates,
                explicit_aliases,
                input_scope,
                self.case_sensitive,
            ));
        }
        let context = GroupingExpandContext {
            aggregates,
            explicit_aliases,
            input_scope,
            options: GroupingExpandOptions {
                case_sensitive: self.case_sensitive,
                group_by_aliases: self.group_by_aliases,
                group_by_ordinal: self.group_by_ordinal,
            },
        };
        expand_grouping_ordinals_and_aliases(graph, grouping, context, origin)
    }
}

pub(crate) fn substitute_having_select_aliases(
    graph: &mut PlanGraph,
    having: ExpressionId,
    context: HavingAliasContext<'_>,
) -> PlanResult<ExpressionId> {
    let mut current = having;
    let raw_rounds = context.explicit_aliases.len().saturating_add(1);
    let max_rounds = if raw_rounds < 32 { raw_rounds } else { 32 };
    let mut round = 0usize;
    while round < max_rounds {
        let mut rewriter = SubstituteHavingAliasesRewriter {
            context,
            changed: false,
        };
        let next = rewrite_expression(graph, current, false, &mut rewriter)?;
        current = next;
        if !rewriter.changed {
            break;
        }
        round += 1;
    }
    Ok(current)
}

pub(crate) fn replace_grouping_exprs_with_indexed_cols(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    flat_grouping: &[ExpressionId],
    case_sensitive: bool,
    _origin: Origin,
) -> PlanResult<ExpressionId> {
    if flat_grouping.is_empty() {
        return Ok(expr);
    }
    let mut rewriter = ReplaceGroupingExprRewriter {
        flat_grouping,
        case_sensitive,
    };
    rewrite_expression(graph, expr, false, &mut rewriter)
}

pub(crate) fn flatten_desugar_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    case_sensitive: bool,
) -> Vec<ExpressionId> {
    let pairs = flatten_grouping_expressions(
        graph,
        grouping,
        ExpressionComparePolicy::UnresolvedSyntax { case_sensitive },
    );
    let mut out = Vec::with_capacity(pairs.len());
    let mut i = 0usize;
    while i < pairs.len() {
        out.push(pairs[i].0);
        i += 1;
    }
    out
}

pub(crate) fn find_matching_grouping_index(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    candidate: ExpressionId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut i = 0usize;
    while i < flat_grouping.len() {
        if desugar_exprs_equal(graph, flat_grouping[i], candidate, case_sensitive) {
            return Some(i);
        }
        i += 1;
    }
    None
}

pub(crate) fn unwrap_grouping_aliases(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<ExpressionId> {
    let mut out = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        out.push(strip_top_alias_expr(graph, grouping[i]));
        i += 1;
    }
    out
}

pub(crate) fn extract_grouping_explicit_aliases(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<Option<SymbolId>> {
    let mut aliases = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        let alias = extract_single_expr_alias(graph, grouping[i]);
        aliases.push(alias);
        i += 1;
    }
    aliases
}

pub(crate) fn has_any_grouping_alias(aliases: &[Option<SymbolId>]) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < aliases.len() && !found {
        if aliases[i].is_some() {
            found = true;
        }
        i += 1;
    }
    found
}

pub(crate) fn has_any_grouping_set_expr(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    for &id in grouping {
        if let Some(expr) = graph.expression(id)
            && matches!(expr.kind, ExpressionKind::GroupingSet(_))
        {
            return true;
        }
    }
    false
}

pub(crate) fn build_grouping_scoped_column(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    output_name: SymbolId,
    input_scope: &ScopeInfo,
    preserve_plan_ids: bool,
) -> ScopedColumn {
    if let Some(mut column) = extract_passthrough_scoped_column(graph, expr_id, input_scope) {
        column.hidden_metadata = false;
        column.hidden_using_key = false;
        if !preserve_plan_ids {
            column.plan_ids = Vec::new();
        }
        column
    } else {
        ScopedColumn::plain(output_name)
    }
}

pub(crate) fn build_grouping_passthrough_items(
    graph: &mut PlanGraph,
    grouping: &[ExpressionId],
    grouping_aliases: &[Option<SymbolId>],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
    let mut project_items = Vec::with_capacity(grouping.len());
    let mut output_names = Vec::with_capacity(grouping.len());
    let use_aliases = grouping_aliases.len() == grouping.len();
    let mut i = 0usize;
    while i < grouping.len() {
        let grouping_expr = grouping[i];
        let explicit_alias = if use_aliases {
            grouping_aliases[i]
        } else {
            None
        };
        let name = match explicit_alias {
            Some(a) => a,
            None => derive_expression_name(graph, grouping_expr, i)?,
        };
        let column_expr = make_indexed_unresolved_col(graph, name, i, origin)?;
        project_items.push(SelectItem::Expression {
            expression: column_expr,
            alias: Some(name),
            metadata: None,
        });
        output_names.push(name);
        i += 1;
    }
    Ok((project_items, output_names))
}

fn extract_single_expr_alias(graph: &PlanGraph, id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => Some(alias.name),
        _ => None,
    }
}

fn is_group_by_all_keyword(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    input_scope: &ScopeInfo,
    explicit_aliases: &[Option<SymbolId>],
    case_sensitive: bool,
    group_by_aliases: bool,
) -> PlanResult<bool> {
    let Some(name) = extract_bare_unresolved_name(graph, expr_id) else {
        return Ok(false);
    };
    let all_symbol = graph.intern_symbol("all")?;
    if !graph.symbols().matches(name, all_symbol, false) {
        return Ok(false);
    }
    Ok(!has_matching_scope_or_alias(
        graph.symbols(),
        input_scope,
        explicit_aliases,
        name,
        case_sensitive,
        group_by_aliases,
    ))
}

fn extract_bare_unresolved_name(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind else {
        return None;
    };
    if !unresolved.qualifier.is_empty()
        || unresolved.resolved_index.is_some()
        || unresolved.plan_id.is_some()
    {
        return None;
    }
    Some(unresolved.name)
}

fn has_matching_scope_or_alias(
    symbols: &SymbolTable,
    input_scope: &ScopeInfo,
    explicit_aliases: &[Option<SymbolId>],
    name: SymbolId,
    case_sensitive: bool,
    group_by_aliases: bool,
) -> bool {
    let mut found = false;
    for column in &input_scope.columns {
        if symbols.matches(column.name, name, case_sensitive) {
            found = true;
        }
    }
    if group_by_aliases {
        for alias_opt in explicit_aliases {
            if let Some(alias) = *alias_opt
                && symbols.matches(alias, name, case_sensitive)
            {
                found = true;
            }
        }
    }
    found
}

fn collect_non_aggregate_grouping_exprs(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Vec<ExpressionId> {
    let mut out = Vec::new();
    let mut agg_derived_aliases = Vec::new();
    let mut i = 0usize;
    while i < aggregates.len() {
        let expr = aggregates[i];
        let is_agg = expression_contains_aggregate(graph, expr)
            || expression_references_alias_list(
                graph,
                expr,
                agg_derived_aliases.as_slice(),
                input_scope,
                case_sensitive,
            );
        if is_agg {
            if i < explicit_aliases.len() {
                push_optional_alias(explicit_aliases[i], &mut agg_derived_aliases);
            }
        } else {
            out.push(expr);
        }
        i += 1;
    }
    out
}

fn push_optional_alias(alias: Option<SymbolId>, out: &mut Vec<SymbolId>) {
    if let Some(symbol) = alias {
        out.push(symbol);
    }
}

fn expression_references_alias_list(
    graph: &PlanGraph,
    root: ExpressionId,
    aliases: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    if aliases.is_empty() {
        return false;
    }
    let mut visitor = AliasRefVisitor {
        aliases,
        input_scope,
        case_sensitive,
        found: false,
    };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn unresolved_matches_alias_list(
    graph: &PlanGraph,
    expr: &Expression,
    aliases: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            if unresolved.is_metadata_column || unresolved.resolved_index.is_some() {
                false
            } else {
                let target_symbol =
                    first_qualifier_or_name(unresolved.qualifier.as_slice(), unresolved.name);
                !scope_has_column_name(graph.symbols(), input_scope, target_symbol, case_sensitive)
                    && symbol_list_contains(graph.symbols(), aliases, target_symbol, case_sensitive)
            }
        }
        _ => false,
    }
}

fn first_qualifier_or_name(qualifier: &[SymbolId], name: SymbolId) -> SymbolId {
    if qualifier.is_empty() {
        name
    } else {
        qualifier[0]
    }
}

fn expand_grouping_ordinals_and_aliases(
    graph: &mut PlanGraph,
    grouping: Vec<ExpressionId>,
    context: GroupingExpandContext<'_>,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        let expanded = expand_single_grouping_entry(graph, grouping[i], context, origin)?;
        out.push(expanded);
        i += 1;
    }
    Ok(out)
}

fn expand_single_grouping_entry(
    graph: &mut PlanGraph,
    entry: ExpressionId,
    context: GroupingExpandContext<'_>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match grouping_set_clone(graph, entry) {
        Some(GroupingSetExpression::Rollup(items)) => {
            let expanded_items = expand_grouping_atom_list(graph, items.as_slice(), context);
            graph.add_expression(Expression::new(
                ExpressionKind::GroupingSet(GroupingSetExpression::Rollup(expanded_items)),
                origin,
            ))
        }
        Some(GroupingSetExpression::Cube(items)) => {
            let expanded_items = expand_grouping_atom_list(graph, items.as_slice(), context);
            graph.add_expression(Expression::new(
                ExpressionKind::GroupingSet(GroupingSetExpression::Cube(expanded_items)),
                origin,
            ))
        }
        Some(GroupingSetExpression::GroupingSets(sets)) => {
            let expanded_sets = expand_grouping_sets_list(graph, sets.as_slice(), context);
            graph.add_expression(Expression::new(
                ExpressionKind::GroupingSet(GroupingSetExpression::GroupingSets(expanded_sets)),
                origin,
            ))
        }
        None => Ok(expand_grouping_atom(graph, entry, context)),
    }
}

fn expand_grouping_sets_list(
    graph: &PlanGraph,
    sets: &[Vec<ExpressionId>],
    context: GroupingExpandContext<'_>,
) -> Vec<Vec<ExpressionId>> {
    let mut expanded_sets = Vec::with_capacity(sets.len());
    let mut s = 0usize;
    while s < sets.len() {
        expanded_sets.push(expand_grouping_atom_list(
            graph,
            sets[s].as_slice(),
            context,
        ));
        s += 1;
    }
    expanded_sets
}

fn expand_grouping_atom_list(
    graph: &PlanGraph,
    items: &[ExpressionId],
    context: GroupingExpandContext<'_>,
) -> Vec<ExpressionId> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(expand_grouping_atom(graph, items[i], context));
        i += 1;
    }
    out
}

fn expand_grouping_atom(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    context: GroupingExpandContext<'_>,
) -> ExpressionId {
    if context.options.group_by_ordinal
        && let Some(ordinal) = extract_desugar_positive_ordinal(graph, expr_id)
    {
        let idx = ordinal - 1;
        if idx < context.aggregates.len()
            && !expression_contains_aggregate(graph, context.aggregates[idx])
        {
            return context.aggregates[idx];
        }
    }
    if !context.options.group_by_aliases {
        return expr_id;
    }
    let Some(column_symbol) = extract_desugar_unqualified_col(graph, expr_id) else {
        return expr_id;
    };
    if scope_has_unqualified_col(
        graph,
        context.input_scope,
        column_symbol,
        context.options.case_sensitive,
    ) {
        return expr_id;
    }
    let Some(idx) = find_explicit_alias_index(
        graph,
        context.explicit_aliases,
        column_symbol,
        context.options.case_sensitive,
    ) else {
        return expr_id;
    };
    if idx < context.aggregates.len()
        && !expression_contains_aggregate(graph, context.aggregates[idx])
    {
        context.aggregates[idx]
    } else {
        expr_id
    }
}

pub(crate) fn extract_desugar_positive_ordinal(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<usize> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = &expr.kind else {
        return None;
    };
    let value = graph.value(typed_value.value?)?;
    match *value {
        Value::Int8(n) if n > 0 => Some(n as usize),
        Value::Int16(n) if n > 0 => Some(n as usize),
        Value::Int32(n) if n > 0 => Some(n as usize),
        Value::Int64(n) if n > 0 => Some(n as usize),
        _ => None,
    }
}

fn extract_desugar_unqualified_col(graph: &PlanGraph, id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind else {
        return None;
    };
    if !unresolved.qualifier.is_empty()
        || unresolved.resolved_index.is_some()
        || unresolved.plan_id.is_some()
    {
        return None;
    }
    Some(unresolved.name)
}

fn explicit_alias_matches(
    graph: &PlanGraph,
    slot: Option<SymbolId>,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    match slot {
        Some(alias) => graph.symbols().matches(alias, name, case_sensitive),
        None => false,
    }
}

fn find_explicit_alias_index(
    graph: &PlanGraph,
    explicit_aliases: &[Option<SymbolId>],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found = None;
    let mut i = 0usize;
    while i < explicit_aliases.len() && found.is_none() {
        if explicit_alias_matches(graph, explicit_aliases[i], name, case_sensitive) {
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn flat_grouping_has_unqualified_col(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < flat_grouping.len() && !found {
        if let Some(expr) = graph.expression(flat_grouping[i])
            && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind
            && u.qualifier.is_empty()
            && u.plan_id.is_none()
            && graph.symbols().matches(u.name, name, case_sensitive)
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn resolve_having_alias_target(
    graph: &PlanGraph,
    column_symbol: SymbolId,
    context: HavingAliasContext<'_>,
) -> Option<ExpressionId> {
    if flat_grouping_has_unqualified_col(
        graph,
        context.flat_grouping,
        column_symbol,
        context.case_sensitive,
    ) {
        return None;
    }
    let idx = find_explicit_alias_index(
        graph,
        context.explicit_aliases,
        column_symbol,
        context.case_sensitive,
    )?;
    if idx >= context.aggregates.len() {
        return None;
    }
    let target = context.aggregates[idx];
    if !scope_has_unqualified_col(
        graph,
        context.input_scope,
        column_symbol,
        context.case_sensitive,
    ) || expression_contains_aggregate(graph, target)
    {
        Some(target)
    } else {
        None
    }
}
