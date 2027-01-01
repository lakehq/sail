// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId,
    ExpressionKind, Field, FunctionId, FunctionSyntax, Origin, PlanGraph, SelectItem, SymbolId,
    TypedValue, UnresolvedColumn, Value, WildcardOptions,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::expression::desugar_column_expression;
use crate::analysis::desugar::helpers::{
    collect_field_name_symbols, contains_symbol, make_indexed_unresolved_col,
};
use crate::analysis::desugar::scope::{ScopeInfo, ScopedColumn, column_matches_target};

#[derive(Clone, Copy)]
pub(crate) struct WildcardSpec<'a> {
    pub(crate) qualifier: &'a [SymbolId],
    pub(crate) plan_id: Option<i64>,
    pub(crate) options: &'a WildcardOptions,
    pub(crate) origin: Origin,
}

pub(crate) struct ExpandedSelectItems {
    pub(crate) items: Vec<SelectItem>,
    pub(crate) output_names: Vec<SymbolId>,
}

#[derive(Clone, Copy)]
struct RegexColumnContext<'a> {
    pattern_text: &'a str,
    plan_id: Option<i64>,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct WildcardCallContext<'a> {
    scope: &'a ScopeInfo,
    visible_len: usize,
    recovered_start: Option<usize>,
    case_sensitive: bool,
    origin: Origin,
}

enum RegexAtom {
    Any,
    Byte(u8),
    Digit(bool),
    Word(bool),
    Space(bool),
    Class {
        negated: bool,
        ranges: Vec<(u8, u8)>,
    },
    AnchorStart,
    AnchorEnd,
}

#[derive(Clone, Copy)]
enum RegexQuant {
    One,
    ZeroOrMore,
    OneOrMore,
    ZeroOrOne,
}

struct RegexToken {
    atom: RegexAtom,
    quant: RegexQuant,
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn expand_wildcard(
        &self,
        graph: &mut PlanGraph,
        spec: WildcardSpec<'_>,
        input_scope: &ScopeInfo,
    ) -> PlanResult<ExpandedSelectItems> {
        let mut items = Vec::new();
        let mut output_names = Vec::new();
        let mut matched_names = Vec::new();
        let mut matched_any = false;
        for (column_idx, column) in input_scope.columns.iter().enumerate() {
            if !column_matches_target(
                graph,
                column,
                spec.qualifier,
                spec.plan_id,
                self.case_sensitive,
            ) {
                continue;
            }
            matched_any = true;
            if column.hidden_metadata {
                continue;
            }
            matched_names.push(column.name);
            if is_column_excluded(graph, column.name, spec.options, self.case_sensitive) {
                continue;
            }
            if let Some(ilike) = spec.options.ilike_pattern
                && !matches_ilike_pattern(graph, column.name, ilike, spec.origin)?
            {
                continue;
            }
            let renamed = find_column_rename(graph, column.name, spec.options, self.case_sensitive);
            let replaced =
                find_column_replace(graph, column.name, spec.options, self.case_sensitive);
            let (expr, alias_opt, out_name) = match replaced {
                Some(replace_expr) => {
                    let desugared = self.desugar_expression(graph, replace_expr, input_scope)?;
                    let out = renamed.unwrap_or(column.name);
                    (desugared, Some(out), out)
                }
                None => {
                    let column_expr = graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                            qualifier: Vec::new(),
                            name: column.name,
                            plan_id: None,
                            is_metadata_column: false,
                            resolved_index: Some(column_idx),
                        })),
                        spec.origin,
                    ))?;
                    let out = renamed.unwrap_or(column.name);
                    (column_expr, renamed, out)
                }
            };
            items.push(SelectItem::Expression {
                expression: expr,
                alias: alias_opt,
                metadata: None,
            });
            output_names.push(out_name);
        }
        if matched_any {
            validate_wildcard_except(
                graph,
                matched_names.as_slice(),
                spec.options,
                self.case_sensitive,
                spec.origin,
            )?;
            return Ok(ExpandedSelectItems {
                items,
                output_names,
            });
        }
        if !spec.qualifier.is_empty()
            && let Some(expanded) = self.expand_struct_wildcard(graph, spec, input_scope)?
        {
            return Ok(expanded);
        }
        if !spec.qualifier.is_empty()
            && let Some(expanded) = self.expand_lateral_outer_wildcard(graph, spec, input_scope)?
        {
            return Ok(expanded);
        }
        if !spec.qualifier.is_empty() || spec.plan_id.is_some() {
            return Err(PlanError::UnresolvedColumn {
                origin: spec.origin,
            });
        }
        Ok(ExpandedSelectItems {
            items,
            output_names,
        })
    }

    fn expand_lateral_outer_wildcard(
        &self,
        graph: &mut PlanGraph,
        spec: WildcardSpec<'_>,
        input_scope: &ScopeInfo,
    ) -> PlanResult<Option<ExpandedSelectItems>> {
        let outer_scope = match self.current_relation {
            Some(cur_rel) => match self.lateral_outer_relation.get(cur_rel.0 as usize) {
                Some(Some(outer_rel)) => match self.scopes.get(outer_rel.0 as usize) {
                    Some(Some(scope)) => Some(scope),
                    _ => None,
                },
                _ => None,
            },
            None => None,
        };
        match outer_scope {
            None => Ok(None),
            Some(outer_scope) => {
                let mut items = Vec::new();
                let mut output_names = Vec::new();
                let mut matched_names = Vec::new();
                let mut matched_any = false;
                let mut col_idx = 0usize;
                while col_idx < outer_scope.columns.len() {
                    let column = &outer_scope.columns[col_idx];
                    if column_matches_target(
                        graph,
                        column,
                        spec.qualifier,
                        spec.plan_id,
                        self.case_sensitive,
                    ) {
                        matched_any = true;
                        if !column.hidden_metadata {
                            matched_names.push(column.name);
                            let excluded = is_column_excluded(
                                graph,
                                column.name,
                                spec.options,
                                self.case_sensitive,
                            );
                            let ilike_ok = match spec.options.ilike_pattern {
                                Some(ilike) => {
                                    matches_ilike_pattern(graph, column.name, ilike, spec.origin)?
                                }
                                None => true,
                            };
                            if !excluded && ilike_ok {
                                let renamed = find_column_rename(
                                    graph,
                                    column.name,
                                    spec.options,
                                    self.case_sensitive,
                                );
                                let replaced = find_column_replace(
                                    graph,
                                    column.name,
                                    spec.options,
                                    self.case_sensitive,
                                );
                                let (expr, alias_opt, out_name) = match replaced {
                                    Some(replace_expr) => {
                                        let desugared = self.desugar_expression(
                                            graph,
                                            replace_expr,
                                            input_scope,
                                        )?;
                                        let out = renamed.unwrap_or(column.name);
                                        (desugared, Some(out), out)
                                    }
                                    None => {
                                        let column_expr = graph.add_expression(Expression::new(
                                            ExpressionKind::Column(ColumnReference::Unresolved(
                                                UnresolvedColumn {
                                                    qualifier: vec![self.outer_index_sentinel],
                                                    name: column.name,
                                                    plan_id: Some(col_idx as i64),
                                                    is_metadata_column: false,
                                                    resolved_index: None,
                                                },
                                            )),
                                            spec.origin,
                                        ))?;
                                        let out = renamed.unwrap_or(column.name);
                                        (column_expr, renamed, out)
                                    }
                                };
                                items.push(SelectItem::Expression {
                                    expression: expr,
                                    alias: alias_opt,
                                    metadata: None,
                                });
                                output_names.push(out_name);
                            }
                        }
                    }
                    col_idx += 1;
                }
                if !matched_any {
                    Ok(None)
                } else {
                    validate_wildcard_except(
                        graph,
                        matched_names.as_slice(),
                        spec.options,
                        self.case_sensitive,
                        spec.origin,
                    )?;
                    Ok(Some(ExpandedSelectItems {
                        items,
                        output_names,
                    }))
                }
            }
        }
    }

    pub(crate) fn expand_regex_item(
        &self,
        graph: &mut PlanGraph,
        pattern: SymbolId,
        plan_id: Option<i64>,
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<ExpandedSelectItems> {
        let pattern_text = graph.require_symbol_owned(pattern, origin)?;
        expand_regex_columns(
            graph,
            pattern_text.as_str(),
            plan_id,
            input_scope.columns.as_slice(),
            origin,
        )
    }
}

pub(crate) fn find_symbol_rename(
    graph: &PlanGraph,
    name: SymbolId,
    renames: &[(SymbolId, SymbolId)],
    case_sensitive: bool,
) -> Option<SymbolId> {
    for &(old_name, renamed) in renames {
        if graph.symbols().matches(old_name, name, case_sensitive) {
            return Some(renamed);
        }
    }
    None
}

pub(crate) fn is_count_function_syntax(
    graph: &PlanGraph,
    function: &Deferred<FunctionId, FunctionSyntax>,
) -> bool {
    let Deferred::Pending(syntax) = function else {
        return false;
    };
    if syntax.name.len() != 1 {
        return false;
    }
    match graph.symbols().get(syntax.name[0]) {
        Some(name) => name.eq_ignore_ascii_case("count"),
        None => false,
    }
}

pub(crate) fn is_function_syntax_distinct(function: &Deferred<FunctionId, FunctionSyntax>) -> bool {
    match function {
        Deferred::Pending(syntax) => syntax.is_distinct,
        Deferred::Ready(_) => false,
    }
}

pub(crate) fn extract_wildcard_with_options(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<(Vec<SymbolId>, Option<WildcardOptions>)> {
    let expr = graph.expression(id)?;
    match &expr.kind {
        ExpressionKind::Wildcard { qualifier, options } => {
            Some((qualifier.clone(), options.clone()))
        }
        _ => None,
    }
}

pub(crate) fn replace_count_star_args(
    graph: &mut PlanGraph,
    arguments: &mut [CallArgument],
    origin: Origin,
) -> PlanResult<()> {
    if arguments.len() != 1 {
        return Ok(());
    }
    if is_empty_wildcard_expr(graph, arguments[0].expression) {
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let one_value = graph.add_value(Value::Int64(1))?;
        let one_expr = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int64_type,
                value: Some(one_value),
            }),
            origin,
        ))?;
        arguments[0].expression = one_expr;
    }
    Ok(())
}

pub(crate) fn expand_function_call_wildcard_args(
    graph: &mut PlanGraph,
    arguments: Vec<CallArgument>,
    scope: &ScopeInfo,
    recovered_start: Option<usize>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    if !call_args_have_wildcard_or_regex(graph, arguments.as_slice()) {
        return Ok(arguments);
    }
    let visible_len = match recovered_start {
        Some(limit) if limit < scope.columns.len() => limit,
        _ => scope.columns.len(),
    };
    let context = WildcardCallContext {
        scope,
        visible_len,
        recovered_start,
        case_sensitive,
        origin,
    };
    expand_function_call_wildcard_args_loop(graph, arguments.as_slice(), context)
}

fn expand_function_call_wildcard_args_loop(
    graph: &mut PlanGraph,
    arguments: &[CallArgument],
    context: WildcardCallContext<'_>,
) -> PlanResult<Vec<CallArgument>> {
    let mut expanded = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        expand_single_wildcard_call_arg(graph, &arguments[i], context, &mut expanded)?;
        i += 1;
    }
    Ok(expanded)
}

fn expand_single_wildcard_call_arg(
    graph: &mut PlanGraph,
    argument: &CallArgument,
    context: WildcardCallContext<'_>,
    expanded: &mut Vec<CallArgument>,
) -> PlanResult<()> {
    if let Some((qualifier, options)) = extract_wildcard_with_options(graph, argument.expression) {
        if argument.name.is_some() {
            return Err(PlanError::UnsupportedSyntax {
                origin: context.origin,
            });
        }
        let matched = append_visible_wildcard_call_args(
            graph,
            qualifier.as_slice(),
            options.as_ref(),
            context,
            expanded,
        )?;
        if !matched {
            expanded.push(argument.clone());
        }
    } else if let Some((pattern, plan_id)) = extract_unresolved_regex(graph, argument.expression) {
        if argument.name.is_some() {
            return Err(PlanError::UnsupportedSyntax {
                origin: context.origin,
            });
        }
        let matched = append_visible_regex_call_args(graph, pattern, plan_id, context, expanded)?;
        if !matched {
            expanded.push(argument.clone());
        }
    } else {
        expanded.push(argument.clone());
    }
    Ok(())
}

pub(crate) fn is_empty_wildcard_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Wildcard { qualifier, options } => {
            qualifier.is_empty() && options.is_none()
        }
        _ => false,
    }
}

fn call_args_have_wildcard_or_regex(graph: &PlanGraph, arguments: &[CallArgument]) -> bool {
    let mut i = 0usize;
    while i < arguments.len() {
        if let Some(expr) = graph.expression(arguments[i].expression)
            && matches!(
                expr.kind,
                ExpressionKind::Wildcard { .. } | ExpressionKind::UnresolvedRegex { .. }
            )
        {
            return true;
        }
        i += 1;
    }
    false
}

fn extract_unresolved_regex(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(SymbolId, Option<i64>)> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => Some((*pattern, *plan_id)),
        _ => None,
    }
}

fn append_visible_wildcard_call_args(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    options: Option<&WildcardOptions>,
    context: WildcardCallContext<'_>,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    let matched_scope =
        append_visible_scope_wildcard_call_args(graph, qualifier, options, context, out)?;
    if matched_scope {
        Ok(true)
    } else {
        append_visible_struct_wildcard_call_args(graph, qualifier, options, context, out)
    }
}

fn validate_excluded_list(
    graph: &PlanGraph,
    matched_names: &[SymbolId],
    excluded_list: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<()> {
    let mut err: Option<PlanError> = None;
    let mut i = 0usize;
    while err.is_none() && i < excluded_list.len() {
        let excluded = excluded_list[i];
        let mut duplicated = false;
        let mut prev = 0usize;
        while !duplicated && prev < i {
            if graph
                .symbols()
                .matches(excluded_list[prev], excluded, case_sensitive)
            {
                duplicated = true;
            }
            prev += 1;
        }
        if duplicated {
            err = Some(PlanError::InvalidProjection { origin });
        } else {
            let mut match_count = 0usize;
            let mut j = 0usize;
            while j < matched_names.len() {
                if graph
                    .symbols()
                    .matches(matched_names[j], excluded, case_sensitive)
                {
                    match_count += 1;
                }
                j += 1;
            }
            if match_count == 0 {
                err = Some(PlanError::UnresolvedColumn { origin });
            } else if match_count > 1 {
                err = Some(PlanError::AmbiguousColumn { origin });
            }
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn validate_wildcard_except(
    graph: &PlanGraph,
    matched_names: &[SymbolId],
    options: &WildcardOptions,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<()> {
    if let Some(columns) = &options.except_columns {
        validate_excluded_list(
            graph,
            matched_names,
            columns.as_slice(),
            case_sensitive,
            origin,
        )?;
    }
    if let Some(columns) = &options.exclude_columns {
        validate_excluded_list(
            graph,
            matched_names,
            columns.as_slice(),
            case_sensitive,
            origin,
        )?;
    }
    Ok(())
}

fn append_visible_scope_wildcard_call_args(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    options: Option<&WildcardOptions>,
    context: WildcardCallContext<'_>,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    let mut matched_any = false;
    let mut matched_names = Vec::new();
    let mut i = 0usize;
    while i < context.visible_len {
        let column = &context.scope.columns[i];
        if !column.hidden_metadata
            && column_matches_target(graph, column, qualifier, None, context.case_sensitive)
        {
            matched_any = true;
            matched_names.push(column.name);
            let excluded = match options {
                Some(opts) => is_column_excluded(graph, column.name, opts, context.case_sensitive),
                None => false,
            };
            let ilike_ok = match options.and_then(|opts| opts.ilike_pattern) {
                Some(ilike) => matches_ilike_pattern(graph, column.name, ilike, context.origin)?,
                None => true,
            };
            if !excluded && ilike_ok {
                let column_expr = graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: Vec::new(),
                        name: column.name,
                        plan_id: None,
                        is_metadata_column: false,
                        resolved_index: Some(i),
                    })),
                    context.origin,
                ))?;
                out.push(CallArgument {
                    name: None,
                    expression: column_expr,
                });
            }
        }
        i += 1;
    }
    if matched_any && let Some(opts) = options {
        validate_wildcard_except(
            graph,
            matched_names.as_slice(),
            opts,
            context.case_sensitive,
            context.origin,
        )?;
    }
    Ok(matched_any)
}

fn append_visible_struct_wildcard_call_args(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    options: Option<&WildcardOptions>,
    context: WildcardCallContext<'_>,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    if qualifier.is_empty() {
        Ok(false)
    } else {
        let visible_scope = ScopeInfo {
            columns: context.scope.columns[..context.visible_len].to_vec(),
            transparent_parent: None,
        };
        match find_struct_wildcard_fields(
            graph,
            qualifier,
            None,
            &visible_scope,
            context.case_sensitive,
        ) {
            None => Ok(false),
            Some(field_names) => {
                if let Some(opts) = options {
                    validate_wildcard_except(
                        graph,
                        field_names.as_slice(),
                        opts,
                        context.case_sensitive,
                        context.origin,
                    )?;
                }
                let mut j = 0usize;
                while j < field_names.len() {
                    let field_name = field_names[j];
                    let excluded = match options {
                        Some(opts) => {
                            is_column_excluded(graph, field_name, opts, context.case_sensitive)
                        }
                        None => false,
                    };
                    let ilike_ok = match options.and_then(|opts| opts.ilike_pattern) {
                        Some(ilike) => {
                            matches_ilike_pattern(graph, field_name, ilike, context.origin)?
                        }
                        None => true,
                    };
                    if !excluded && ilike_ok {
                        let expr = desugar_column_expression(
                            graph,
                            &visible_scope,
                            &[],
                            ColumnReference::Unresolved(UnresolvedColumn {
                                qualifier: qualifier.to_vec(),
                                name: field_name,
                                plan_id: None,
                                is_metadata_column: false,
                                resolved_index: None,
                            }),
                            context.case_sensitive,
                            context.recovered_start,
                            false,
                            None,
                            context.origin,
                        )?;
                        out.push(CallArgument {
                            name: None,
                            expression: expr,
                        });
                    }
                    j += 1;
                }
                Ok(true)
            }
        }
    }
}

fn append_visible_regex_call_args(
    graph: &mut PlanGraph,
    pattern: SymbolId,
    plan_id: Option<i64>,
    context: WildcardCallContext<'_>,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    let pattern_text = String::from(graph.require_symbol(pattern, context.origin)?);
    let regex_context = RegexColumnContext {
        pattern_text: pattern_text.as_str(),
        plan_id,
        origin: context.origin,
    };
    let mut matched = false;
    let mut i = 0usize;
    while i < context.visible_len {
        let added = try_append_visible_regex_call_arg(
            graph,
            regex_context,
            &context.scope.columns[i],
            i,
            out,
        )?;
        if added {
            matched = true;
        }
        i += 1;
    }
    Ok(matched)
}

fn try_append_visible_regex_call_arg(
    graph: &mut PlanGraph,
    context: RegexColumnContext<'_>,
    column: &ScopedColumn,
    column_idx: usize,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    if column.is_hidden() {
        return Ok(false);
    }
    let (inner_pattern, is_quoted) = strip_regex_backticks(context.pattern_text.as_bytes());
    let effective_plan_id = if is_quoted { None } else { context.plan_id };
    let plan_id_ok = match effective_plan_id {
        Some(pid) => column.has_plan_id(pid),
        None => true,
    };
    if !plan_id_ok {
        return Ok(false);
    }
    let column_text = graph.require_symbol(column.name, context.origin)?;
    if !simple_regex_matches(column_text.as_bytes(), inner_pattern) {
        return Ok(false);
    }
    let column_expr = make_indexed_unresolved_col(graph, column.name, column_idx, context.origin)?;
    out.push(CallArgument {
        name: None,
        expression: column_expr,
    });
    Ok(true)
}

impl DesugarPlanRelationRewriter {
    fn expand_struct_wildcard(
        &self,
        graph: &mut PlanGraph,
        spec: WildcardSpec<'_>,
        input_scope: &ScopeInfo,
    ) -> PlanResult<Option<ExpandedSelectItems>> {
        match find_struct_wildcard_fields(
            graph,
            spec.qualifier,
            spec.plan_id,
            input_scope,
            self.case_sensitive,
        ) {
            None => Ok(None),
            Some(field_names) => {
                validate_wildcard_except(
                    graph,
                    field_names.as_slice(),
                    spec.options,
                    self.case_sensitive,
                    spec.origin,
                )?;
                let mut items = Vec::with_capacity(field_names.len());
                let mut output_names = Vec::with_capacity(field_names.len());
                let mut idx = 0usize;
                while idx < field_names.len() {
                    let field_name = field_names[idx];
                    let excluded =
                        is_column_excluded(graph, field_name, spec.options, self.case_sensitive);
                    let ilike_ok = match spec.options.ilike_pattern {
                        Some(ilike) => {
                            matches_ilike_pattern(graph, field_name, ilike, spec.origin)?
                        }
                        None => true,
                    };
                    if !excluded && ilike_ok {
                        let renamed = find_column_rename(
                            graph,
                            field_name,
                            spec.options,
                            self.case_sensitive,
                        );
                        let replaced = find_column_replace(
                            graph,
                            field_name,
                            spec.options,
                            self.case_sensitive,
                        );
                        let (expr, alias_opt, out_name) = match replaced {
                            Some(replace_expr) => {
                                let desugared =
                                    self.desugar_expression(graph, replace_expr, input_scope)?;
                                let out = renamed.unwrap_or(field_name);
                                (desugared, Some(out), out)
                            }
                            None => {
                                let column_expr = graph.add_expression(Expression::new(
                                    ExpressionKind::Column(ColumnReference::Unresolved(
                                        UnresolvedColumn {
                                            qualifier: spec.qualifier.to_vec(),
                                            name: field_name,
                                            plan_id: spec.plan_id,
                                            is_metadata_column: false,
                                            resolved_index: None,
                                        },
                                    )),
                                    spec.origin,
                                ))?;
                                let out = renamed.unwrap_or(field_name);
                                (column_expr, renamed, out)
                            }
                        };
                        items.push(SelectItem::Expression {
                            expression: expr,
                            alias: alias_opt,
                            metadata: None,
                        });
                        output_names.push(out_name);
                    }
                    idx += 1;
                }
                Ok(Some(ExpandedSelectItems {
                    items,
                    output_names,
                }))
            }
        }
    }
}

fn find_struct_wildcard_fields(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    plan_id: Option<i64>,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<Vec<SymbolId>> {
    if qualifier.is_empty() {
        return None;
    }
    let column_name = qualifier[0];
    let mut found_data_type = None;
    let mut matched = false;
    let mut c = 0usize;
    while c < input_scope.columns.len() && !matched {
        let column = &input_scope.columns[c];
        let plan_id_ok = match plan_id {
            Some(pid) => column.has_plan_id(pid),
            None => true,
        };
        if plan_id_ok
            && graph
                .symbols()
                .matches(column.name, column_name, case_sensitive)
        {
            found_data_type = column.data_type;
            matched = true;
        }
        c += 1;
    }
    let mut current_opt = found_data_type;
    let mut i = 1usize;
    while i < qualifier.len() {
        if let Some(data_type) = current_opt {
            current_opt =
                find_struct_field_data_type(graph, data_type, qualifier[i], case_sensitive);
        }
        i += 1;
    }
    let current_data_type = current_opt?;
    let Some(DataType::Struct { fields }) = graph.data_type(current_data_type) else {
        return None;
    };
    Some(collect_field_name_symbols(fields.as_slice()))
}

fn find_struct_field_data_type(
    graph: &PlanGraph,
    struct_data_type: DataTypeId,
    field_name: SymbolId,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let Some(DataType::Struct { fields }) = graph.data_type(struct_data_type) else {
        return None;
    };
    find_field_data_type_in_slice(graph, fields.as_slice(), field_name, case_sensitive)
}

fn find_field_data_type_in_slice(
    graph: &PlanGraph,
    fields: &[Field],
    field_name: SymbolId,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let mut next_data_type = None;
    for field in fields {
        if next_data_type.is_none()
            && graph
                .symbols()
                .matches(field.name, field_name, case_sensitive)
        {
            next_data_type = Some(field.data_type);
        }
    }
    next_data_type
}

fn is_column_excluded(
    graph: &PlanGraph,
    name: SymbolId,
    options: &WildcardOptions,
    case_sensitive: bool,
) -> bool {
    if let Some(columns) = &options.exclude_columns
        && contains_symbol(graph, columns.as_slice(), name, case_sensitive)
    {
        return true;
    }
    if let Some(columns) = &options.except_columns
        && contains_symbol(graph, columns.as_slice(), name, case_sensitive)
    {
        return true;
    }
    false
}

fn find_column_rename(
    graph: &PlanGraph,
    name: SymbolId,
    options: &WildcardOptions,
    case_sensitive: bool,
) -> Option<SymbolId> {
    let renames = options.rename_columns.as_ref()?;
    find_symbol_rename(graph, name, renames.as_slice(), case_sensitive)
}

fn find_column_replace(
    graph: &PlanGraph,
    name: SymbolId,
    options: &WildcardOptions,
    case_sensitive: bool,
) -> Option<ExpressionId> {
    let replaces = options.replace_columns.as_ref()?;
    for replace in replaces {
        if graph
            .symbols()
            .matches(replace.column_name, name, case_sensitive)
        {
            return Some(replace.expression);
        }
    }
    None
}

fn matches_ilike_pattern(
    graph: &PlanGraph,
    column_name: SymbolId,
    pattern: SymbolId,
    origin: Origin,
) -> PlanResult<bool> {
    let text = graph.require_symbol(column_name, origin)?;
    let pattern_text = graph.require_symbol(pattern, origin)?;
    Ok(wildcard_like_match(
        text.as_bytes(),
        pattern_text.as_bytes(),
    ))
}

fn wildcard_like_match(text: &[u8], pattern: &[u8]) -> bool {
    wildcard_like_match_bounded(text, pattern, 0, 0, 64)
}

fn wildcard_like_match_bounded(
    text: &[u8],
    pattern: &[u8],
    ti: usize,
    pi: usize,
    fuel: u32,
) -> bool {
    if pi == pattern.len() {
        return ti == text.len();
    }
    if fuel == 0 {
        return false;
    }
    let p = pattern[pi];
    if p == b'%' {
        if wildcard_like_match_bounded(text, pattern, ti, pi + 1, fuel - 1) {
            return true;
        }
        if ti < text.len() {
            return wildcard_like_match_bounded(text, pattern, ti + 1, pi, fuel - 1);
        }
        return false;
    }
    if ti < text.len() && (p == b'_' || ascii_lower_byte(text[ti]) == ascii_lower_byte(p)) {
        wildcard_like_match_bounded(text, pattern, ti + 1, pi + 1, fuel - 1)
    } else {
        false
    }
}

#[expect(clippy::manual_range_contains)]
fn ascii_lower_byte(b: u8) -> u8 {
    if b >= b'A' && b <= b'Z' { b + 32 } else { b }
}

fn expand_regex_columns(
    graph: &mut PlanGraph,
    pattern_text: &str,
    plan_id: Option<i64>,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<ExpandedSelectItems> {
    let context = RegexColumnContext {
        pattern_text,
        plan_id,
        origin,
    };
    let mut items = Vec::new();
    let mut output_names = Vec::new();
    for (idx, column) in columns.iter().enumerate() {
        if let Some((item, out_name)) = expand_single_regex_column(graph, context, column, idx)? {
            items.push(item);
            output_names.push(out_name);
        }
    }
    Ok(ExpandedSelectItems {
        items,
        output_names,
    })
}

fn expand_single_regex_column(
    graph: &mut PlanGraph,
    context: RegexColumnContext<'_>,
    column: &ScopedColumn,
    column_idx: usize,
) -> PlanResult<Option<(SelectItem, SymbolId)>> {
    if column.is_hidden() {
        return Ok(None);
    }
    let (inner_pattern, is_quoted) = strip_regex_backticks(context.pattern_text.as_bytes());
    let effective_plan_id = if is_quoted { None } else { context.plan_id };
    if let Some(pid) = effective_plan_id
        && !column.has_plan_id(pid)
    {
        return Ok(None);
    }
    let column_text = graph.require_symbol(column.name, context.origin)?;
    if simple_regex_matches(column_text.as_bytes(), inner_pattern) {
        let column_expr =
            make_indexed_unresolved_col(graph, column.name, column_idx, context.origin)?;
        return Ok(Some((
            SelectItem::Expression {
                expression: column_expr,
                alias: None,
                metadata: None,
            },
            column.name,
        )));
    }
    Ok(None)
}

fn strip_regex_backticks(bytes: &[u8]) -> (&[u8], bool) {
    if bytes.len() >= 3 && bytes[0] == b'`' && bytes[bytes.len() - 1] == b'`' {
        return (&bytes[1..bytes.len() - 1], true);
    }
    let mut start = 0usize;
    while start < bytes.len() && bytes[start] == b'`' {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && bytes[end - 1] == b'`' {
        end -= 1;
    }
    (&bytes[start..end], false)
}

fn simple_regex_matches(text_bytes: &[u8], pattern_bytes: &[u8]) -> bool {
    let mut branch_start = 0usize;
    let mut in_class = false;
    let mut i = 0usize;
    while i < pattern_bytes.len() {
        let b = pattern_bytes[i];
        if b == b'\\' && i + 1 < pattern_bytes.len() {
            i += 2;
            continue;
        }
        if b == b'[' && !in_class {
            in_class = true;
        } else if b == b']' && in_class {
            in_class = false;
        } else if b == b'|' && !in_class {
            if match_regex_branch(text_bytes, &pattern_bytes[branch_start..i]) {
                return true;
            }
            branch_start = i + 1;
        }
        i += 1;
    }
    match_regex_branch(
        text_bytes,
        &pattern_bytes[branch_start..pattern_bytes.len()],
    )
}

fn match_regex_branch(text: &[u8], branch: &[u8]) -> bool {
    let tokens = parse_regex_branch(branch);
    let n = tokens.len();
    let mut states = vec![false; n + 1];
    states[0] = true;
    advance_regex_epsilon(tokens.as_slice(), states.as_mut_slice(), 0, text.len());
    let mut pos = 0usize;
    while pos < text.len() {
        let b = text[pos];
        let mut next = vec![false; n + 1];
        let mut s = 0usize;
        while s < n {
            if states[s] && regex_atom_matches(&tokens[s].atom, b) {
                match tokens[s].quant {
                    RegexQuant::One | RegexQuant::ZeroOrOne => {
                        next[s + 1] = true;
                    }
                    RegexQuant::ZeroOrMore => {
                        next[s] = true;
                    }
                    RegexQuant::OneOrMore => {
                        next[s] = true;
                        next[s + 1] = true;
                    }
                }
            }
            s += 1;
        }
        advance_regex_epsilon(tokens.as_slice(), next.as_mut_slice(), pos + 1, text.len());
        states = next;
        pos += 1;
    }
    states[n]
}

fn parse_regex_branch(bytes: &[u8]) -> Vec<RegexToken> {
    let mut tokens = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let (atom, next_i) = parse_regex_atom(bytes, i);
        let (quant, end_i) = parse_regex_quant(bytes, next_i);
        i = end_i;
        tokens.push(RegexToken { atom, quant });
    }
    tokens
}

fn parse_regex_atom(bytes: &[u8], i: usize) -> (RegexAtom, usize) {
    let b = bytes[i];
    if b == b'^' {
        (RegexAtom::AnchorStart, i + 1)
    } else if b == b'$' {
        (RegexAtom::AnchorEnd, i + 1)
    } else if b == b'.' {
        (RegexAtom::Any, i + 1)
    } else if b == b'[' {
        parse_regex_class(bytes, i)
    } else if b == b'\\' && i + 1 < bytes.len() {
        (parse_regex_escape_atom(bytes[i + 1]), i + 2)
    } else {
        (RegexAtom::Byte(b), i + 1)
    }
}

fn parse_regex_quant(bytes: &[u8], i: usize) -> (RegexQuant, usize) {
    if i >= bytes.len() {
        return (RegexQuant::One, i);
    }
    match bytes[i] {
        b'*' => (RegexQuant::ZeroOrMore, i + 1),
        b'+' => (RegexQuant::OneOrMore, i + 1),
        b'?' => (RegexQuant::ZeroOrOne, i + 1),
        _ => (RegexQuant::One, i),
    }
}

fn parse_regex_escape_atom(esc: u8) -> RegexAtom {
    match esc {
        b'd' => RegexAtom::Digit(false),
        b'D' => RegexAtom::Digit(true),
        b'w' => RegexAtom::Word(false),
        b'W' => RegexAtom::Word(true),
        b's' => RegexAtom::Space(false),
        b'S' => RegexAtom::Space(true),
        other => RegexAtom::Byte(decode_regex_escape_byte(other)),
    }
}

fn parse_regex_class(bytes: &[u8], start: usize) -> (RegexAtom, usize) {
    let mut i = start + 1;
    let mut negated = false;
    if i < bytes.len() && bytes[i] == b'^' {
        negated = true;
        i += 1;
    }
    let mut ranges = Vec::new();
    let mut first = true;
    while i < bytes.len() && (first || bytes[i] != b']') {
        first = false;
        let lo = if bytes[i] == b'\\' && i + 1 < bytes.len() {
            let b = decode_regex_escape_byte(bytes[i + 1]);
            i += 2;
            b
        } else {
            let b = bytes[i];
            i += 1;
            b
        };
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] != b']' {
            i += 1;
            let hi = if bytes[i] == b'\\' && i + 1 < bytes.len() {
                let b = decode_regex_escape_byte(bytes[i + 1]);
                i += 2;
                b
            } else {
                let b = bytes[i];
                i += 1;
                b
            };
            ranges.push((lo, hi));
        } else {
            ranges.push((lo, lo));
        }
    }
    if i < bytes.len() && bytes[i] == b']' {
        i += 1;
    }
    (RegexAtom::Class { negated, ranges }, i)
}

fn decode_regex_escape_byte(b: u8) -> u8 {
    match b {
        b'n' => b'\n',
        b'r' => b'\r',
        b't' => b'\t',
        other => other,
    }
}

fn regex_class_contains(ranges: &[(u8, u8)], b: u8) -> bool {
    let mut i = 0usize;
    while i < ranges.len() {
        let (lo, hi) = ranges[i];
        if b >= lo && b <= hi {
            return true;
        }
        i += 1;
    }
    false
}

fn regex_atom_matches(atom: &RegexAtom, b: u8) -> bool {
    match atom {
        RegexAtom::Any => b != b'\n',
        RegexAtom::Byte(expected) => b == *expected,
        RegexAtom::Digit(neg) => is_regex_digit(b) != *neg,
        RegexAtom::Word(neg) => is_regex_word(b) != *neg,
        RegexAtom::Space(neg) => is_regex_space(b) != *neg,
        RegexAtom::Class { negated, ranges } => {
            regex_class_contains(ranges.as_slice(), b) != *negated
        }
        RegexAtom::AnchorStart | RegexAtom::AnchorEnd => false,
    }
}

fn regex_token_can_skip(token: &RegexToken, pos: usize, text_len: usize) -> bool {
    match &token.atom {
        RegexAtom::AnchorStart => pos == 0,
        RegexAtom::AnchorEnd => pos == text_len,
        _ => match token.quant {
            RegexQuant::ZeroOrMore | RegexQuant::ZeroOrOne => true,
            RegexQuant::One | RegexQuant::OneOrMore => false,
        },
    }
}

fn advance_regex_epsilon(tokens: &[RegexToken], states: &mut [bool], pos: usize, text_len: usize) {
    let mut s = 0usize;
    while s < tokens.len() {
        if states[s] && regex_token_can_skip(&tokens[s], pos, text_len) {
            states[s + 1] = true;
        }
        s += 1;
    }
}

#[expect(clippy::manual_range_contains)]
fn is_regex_digit(b: u8) -> bool {
    b >= b'0' && b <= b'9'
}

#[expect(clippy::manual_range_contains)]
fn is_regex_word(b: u8) -> bool {
    (b >= b'a' && b <= b'z') || (b >= b'A' && b <= b'Z') || (b >= b'0' && b <= b'9') || b == b'_'
}

fn is_regex_space(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0B || b == 0x0C
}
