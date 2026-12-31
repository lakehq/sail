// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, CastNaming, ColumnReference, DataTypeId, Deferred, Expression, ExpressionId,
    ExpressionKind, Field, FunctionCall, FunctionId, FunctionSyntax, Metadata, Origin, PlanGraph,
    RelationId, SelectItem, SymbolId, SymbolTable, TypedValue, UnresolvedColumn, Value,
    expressions_equal_syntax,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_relation, rewrite_expression};

use crate::analysis::desugar::aggregate::is_aggregate_call;
use crate::analysis::desugar::scope::ScopedColumn;
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

struct RenameUnresolvedColumnRewriter {
    from: SymbolId,
    to: SymbolId,
}

impl ExpressionRewriter for RenameUnresolvedColumnRewriter {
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
        if let Some(column) = expression.kind.as_unresolved_column() {
            let mut renamed = column.clone();
            if renamed.qualifier.is_empty() && renamed.name == self.from {
                renamed.name = self.to;
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(renamed)),
                origin,
            ));
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

pub(crate) fn rename_unresolved_column_symbol(
    graph: &mut PlanGraph,
    root: ExpressionId,
    from: SymbolId,
    to: SymbolId,
) -> PlanResult<ExpressionId> {
    let mut rewriter = RenameUnresolvedColumnRewriter { from, to };
    rewrite_expression(graph, root, false, &mut rewriter)
}

pub(crate) fn make_unresolved_col(
    graph: &mut PlanGraph,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: Vec::new(),
            name,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        origin,
    ))
}

pub(crate) fn make_indexed_unresolved_col(
    graph: &mut PlanGraph,
    name: SymbolId,
    index: usize,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: Vec::new(),
            name,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: Some(index),
        })),
        origin,
    ))
}

pub(crate) fn build_indexed_column_expr_list(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(columns.len());
    for (i, column) in columns.iter().enumerate() {
        out.push(make_indexed_unresolved_col(graph, column.name, i, origin)?);
    }
    Ok(out)
}

pub(crate) fn build_column_expr_list(
    graph: &mut PlanGraph,
    names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(names.len());
    for &name in names {
        out.push(make_unresolved_col(graph, name, origin)?);
    }
    Ok(out)
}

pub(crate) fn build_passthrough_items_by_index(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    count: usize,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(count);
    let mut i = 0usize;
    while i < count && i < columns.len() {
        let expr = make_indexed_unresolved_col(graph, columns[i].name, i, origin)?;
        items.push(SelectItem::Expression {
            expression: expr,
            alias: None,
            metadata: None,
        });
        i += 1;
    }
    Ok(items)
}

pub(crate) fn remap_inputs(
    mapped: &[Option<RelationId>],
    inputs: &[RelationId],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(inputs.len());
    for &id in inputs {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

pub(crate) fn extract_function_syntax_output_fields(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<Vec<SymbolId>> {
    let expr = graph.expression(id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Pending(syntax) = &call.function else {
        return None;
    };
    if syntax.output_field_names.is_empty() {
        None
    } else {
        Some(syntax.output_field_names.clone())
    }
}

pub(crate) fn extract_top_alias_name_and_metadata(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> (Option<SymbolId>, Option<Metadata>) {
    let Some(expr) = graph.expression(expr_id) else {
        return (None, None);
    };
    match &expr.kind {
        ExpressionKind::Alias(alias) => (Some(alias.name), alias.metadata.clone()),
        _ => (None, None),
    }
}

pub(crate) fn has_any_metadata(items: &[Option<Metadata>]) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if items[i].is_some() {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn unwrap_top_alias(
    graph: &PlanGraph,
    start: ExpressionId,
) -> PlanResult<(ExpressionId, Option<SymbolId>, Option<Metadata>)> {
    let mut current = start;
    let mut alias = None;
    let mut metadata = None;
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = current.0 as usize;
        if idx >= visited.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if visited[idx] {
            return Err(PlanError::CycleDetected {
                origin: Origin::none(),
            });
        }
        visited[idx] = true;
        match step_top_alias(graph, current)? {
            Some((next, name, next_metadata)) => {
                if alias.is_none() {
                    alias = Some(name);
                }
                if metadata.is_none() {
                    metadata = next_metadata;
                }
                current = next;
            }
            None => return Ok((current, alias, metadata)),
        }
    }
}

fn step_top_alias(
    graph: &PlanGraph,
    id: ExpressionId,
) -> PlanResult<Option<(ExpressionId, SymbolId, Option<Metadata>)>> {
    let expression = graph.require_expression(id, Origin::none())?;
    match &expression.kind {
        ExpressionKind::Alias(alias) => {
            Ok(Some((alias.expression, alias.name, alias.metadata.clone())))
        }
        ExpressionKind::MultiAlias(alias) => {
            if alias.names.is_empty() {
                Ok(None)
            } else {
                Ok(Some((
                    alias.expression,
                    alias.names[0],
                    alias.metadata.clone(),
                )))
            }
        }
        _ => Ok(None),
    }
}

fn unwrap_alias_once(graph: &PlanGraph, expr_id: ExpressionId) -> Option<ExpressionId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => Some(alias.expression),
        _ => None,
    }
}

pub(crate) fn strip_top_alias_expr(graph: &PlanGraph, mut expr_id: ExpressionId) -> ExpressionId {
    let mut visited = 0usize;
    let max_hops = graph.expressions().len();
    let mut done = false;
    while visited < max_hops && !done {
        visited += 1;
        match unwrap_alias_once(graph, expr_id) {
            Some(inner) => expr_id = inner,
            None => done = true,
        }
    }
    expr_id
}

pub(crate) fn extract_item_explicit_alias(
    graph: &PlanGraph,
    item: &SelectItem,
) -> Option<SymbolId> {
    let SelectItem::Expression {
        expression, alias, ..
    } = item
    else {
        return None;
    };
    if let Some(name) = alias {
        return Some(*name);
    }
    let expr = graph.expression(*expression)?;
    match &expr.kind {
        ExpressionKind::Alias(alias_syntax) => Some(alias_syntax.name),
        _ => None,
    }
}

pub(crate) fn extract_item_multi_alias(
    graph: &PlanGraph,
    item: &SelectItem,
) -> Option<Vec<SymbolId>> {
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let expr = graph.expression(*expression)?;
    match &expr.kind {
        ExpressionKind::MultiAlias(multi_alias) if !multi_alias.names.is_empty() => {
            Some(multi_alias.names.clone())
        }
        _ => None,
    }
}

pub(crate) fn select_item_expr(item: &SelectItem) -> Option<(ExpressionId, Option<SymbolId>)> {
    match item {
        SelectItem::Expression {
            expression, alias, ..
        } => Some((*expression, *alias)),
        SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => None,
    }
}

pub(crate) fn extract_utf8_literal_symbol(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(typed_value) = &expr.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    let value = graph.value(value_id)?;
    match value {
        Value::Utf8(symbol) => Some(*symbol),
        _ => None,
    }
}

#[expect(clippy::manual_map)]
pub(crate) fn extract_call_name_symbol(
    graph: &PlanGraph,
    function: &Deferred<FunctionId, FunctionSyntax>,
) -> Option<SymbolId> {
    match function {
        Deferred::Pending(syntax) => {
            let count = syntax.name.len();
            if count == 0 {
                None
            } else {
                Some(syntax.name[count - 1])
            }
        }
        Deferred::Ready(function_id) => match graph.resources().function(*function_id) {
            Some(definition) => Some(definition.key.name),
            None => None,
        },
    }
}

pub(crate) fn collect_field_name_symbols(fields: &[Field]) -> Vec<SymbolId> {
    let mut names = Vec::with_capacity(fields.len());
    for field in fields {
        names.push(field.name);
    }
    names
}

pub(crate) fn collect_derived_names(
    graph: &mut PlanGraph,
    expressions: &[ExpressionId],
) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(expressions.len());
    for (i, &expr) in expressions.iter().enumerate() {
        names.push(derive_expression_name(graph, expr, i)?);
    }
    Ok(names)
}

fn unwrap_df_cast_chain_column_name(graph: &PlanGraph, mut cur: ExpressionId) -> Option<SymbolId> {
    let mut steps = 0usize;
    while steps < 32 {
        steps += 1;
        let node = graph.expression(cur)?;
        match &node.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                return Some(u.name);
            }
            ExpressionKind::Cast(inner_cast) => {
                cur = inner_cast.expression;
            }
            _ => return None,
        }
    }
    None
}

pub(crate) fn unwrap_desugar_cast_column_name(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<SymbolId> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Cast(cast) = &expr.kind else {
        return None;
    };
    match cast.naming {
        CastNaming::Cast | CastNaming::ByName => None,
        CastNaming::SqlProjectionItem => {
            if let Some(inner) = graph.expression(cast.expression)
                && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &inner.kind
            {
                Some(u.name)
            } else {
                None
            }
        }
        CastNaming::DataFrameProjectionItem => {
            unwrap_df_cast_chain_column_name(graph, cast.expression)
        }
    }
}

pub(crate) fn derive_expression_name(
    graph: &mut PlanGraph,
    id: ExpressionId,
    position: usize,
) -> PlanResult<SymbolId> {
    if let Some(expression) = graph.expression(id) {
        match &expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                return Ok(unresolved.name);
            }
            ExpressionKind::ExtractValue { extraction, .. } => {
                if let Some(key_symbol) = extract_utf8_literal_symbol(graph, *extraction) {
                    return Ok(key_symbol);
                }
            }
            ExpressionKind::Literal(typed_value) => {
                if let Some(literal_text) = format_desugar_literal_name(graph, *typed_value) {
                    return graph.intern_symbol_owned(literal_text);
                }
            }
            ExpressionKind::Cast(_) => {
                if let Some(col_name) = unwrap_desugar_cast_column_name(graph, id) {
                    return Ok(col_name);
                }
                if let Some(cast_str) = format_desugar_expr_name(graph, id) {
                    return graph.intern_symbol_owned(cast_str);
                }
            }
            ExpressionKind::FunctionCall(_) => {
                if let Some(call_text) = format_desugar_expr_name(graph, id) {
                    return graph.intern_symbol_owned(call_text);
                }
            }
            _ => {}
        }
    }
    graph.intern_generated_column_name(position)
}

#[expect(clippy::manual_map)]
fn format_desugar_literal_name(graph: &PlanGraph, typed_value: TypedValue) -> Option<String> {
    let value_id = typed_value.value?;
    let value = graph.value(value_id)?;
    match value {
        Value::Boolean(flag) => Some(String::from(if *flag { "true" } else { "false" })),
        Value::Int8(n) => Some(format_i64_str(*n as i64)),
        Value::Int16(n) => Some(format_i64_str(*n as i64)),
        Value::Int32(n) => Some(format_i64_str(*n as i64)),
        Value::Int64(n) => Some(format_i64_str(*n)),
        Value::UInt8(n) => Some(format_u64_str(*n as u64)),
        Value::UInt16(n) => Some(format_u64_str(*n as u64)),
        Value::UInt32(n) => Some(format_u64_str(*n as u64)),
        Value::UInt64(n) => Some(format_u64_str(*n)),
        Value::Utf8(symbol) => match graph.symbols().get(*symbol) {
            Some(text) => Some(String::from(text)),
            None => None,
        },
        _ => None,
    }
}

#[expect(clippy::single_char_add_str)]
fn format_i64_str(value: i64) -> String {
    let mut text = String::new();
    if value < 0 {
        text.push_str("-");
        push_u64_decimal_str(&mut text, value.unsigned_abs());
    } else {
        push_u64_decimal_str(&mut text, value as u64);
    }
    text
}

fn format_u64_str(value: u64) -> String {
    let mut text = String::new();
    push_u64_decimal_str(&mut text, value);
    text
}

#[expect(clippy::single_char_add_str)]
fn push_u64_decimal_str(target: &mut String, mut value: u64) {
    if value == 0 {
        target.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push((value % 10) as usize);
        value /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

#[expect(clippy::single_char_add_str)]
pub(crate) fn push_i64_decimal(out: &mut String, n: i64) {
    if n < 0 {
        out.push_str("-");
        let magnitude = n.wrapping_neg() as u64;
        push_u64_decimal(out, magnitude);
    } else {
        push_u64_decimal(out, n as u64);
    }
}

#[expect(clippy::single_char_add_str)]
pub(crate) fn push_u64_decimal(out: &mut String, mut n: u64) {
    if n == 0 {
        out.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while n > 0 {
        digits.push((n % 10) as usize);
        n /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        out.push_str(decimal_digit_str(digits[i]));
    }
}

#[expect(clippy::single_char_add_str)]
pub(crate) fn push_usize_decimal(target: &mut String, mut value: usize) {
    if value == 0 {
        target.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push(value % 10);
        value /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

fn decimal_digit_str(digit: usize) -> &'static str {
    match digit {
        0 => "0",
        1 => "1",
        2 => "2",
        3 => "3",
        4 => "4",
        5 => "5",
        6 => "6",
        7 => "7",
        8 => "8",
        _ => "9",
    }
}

pub(crate) fn intern_value_column_names(
    graph: &mut PlanGraph,
    column_count: usize,
) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(column_count);
    for i in 0..column_count {
        names.push(intern_col_index(graph, i + 1)?);
    }
    Ok(names)
}

fn intern_col_index(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("col");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn is_desugar_call_distinct(call: &FunctionCall) -> bool {
    if call.is_distinct {
        return true;
    }
    match &call.function {
        Deferred::Pending(syntax) => syntax.is_distinct,
        Deferred::Ready(_) => false,
    }
}

#[expect(clippy::single_char_add_str)]
fn build_desugar_call_prefix(function_name: &str, is_distinct: bool) -> String {
    if is_distinct {
        if function_name.eq_ignore_ascii_case("count") {
            return String::from("count(DISTINCT ");
        }
        let mut out = String::from(function_name);
        out.push_str("(DISTINCT ");
        return out;
    }
    if function_name.eq_ignore_ascii_case("count") {
        return String::from("count(");
    }
    if function_name.eq_ignore_ascii_case("grouping") {
        return String::from("grouping(");
    }
    let mut out = String::from(function_name);
    out.push_str("(");
    out
}

fn build_first_last_call_prefix(fn_name: &str, is_distinct: bool) -> String {
    if fn_name.eq_ignore_ascii_case("first") {
        return String::from("first(");
    }
    if fn_name.eq_ignore_ascii_case("last") {
        return String::from("last(");
    }
    build_desugar_call_prefix(fn_name, is_distinct)
}

#[expect(clippy::collapsible_if)]
fn extract_mode_arg_kind(graph: &PlanGraph, call: &FunctionCall) -> u8 {
    if call.arguments.len() < 2 {
        return 0;
    }
    let arg_id = call.arguments[1].expression;
    if let Some(s) = extract_utf8_literal_symbol(graph, arg_id) {
        if let Some(raw) = graph.symbols().get(s) {
            if raw.as_bytes() == b"true" || raw.as_bytes() == b"lowest" {
                return 1;
            }
            if raw.as_bytes() == b"highest" {
                return 2;
            }
        }
    }
    let Some(e) = graph.expression(arg_id) else {
        return 0;
    };
    let ExpressionKind::Literal(tv) = &e.kind else {
        return 0;
    };
    let Some(v) = tv.value else {
        return 0;
    };
    let Some(val) = graph.value(v) else {
        return 0;
    };
    match val {
        Value::Boolean(true) => 1,
        _ => 0,
    }
}

enum DesugarFmtWork {
    Static(&'static str),
    DataType(DataTypeId),
    Expr(ExpressionId, usize),
}

fn push_desugar_call_args_work(
    arguments: &[CallArgument],
    next_depth: usize,
    work: &mut Vec<DesugarFmtWork>,
) {
    let mut i = arguments.len();
    while i > 0 {
        i -= 1;
        work.push(DesugarFmtWork::Expr(arguments[i].expression, next_depth));
        if i > 0 {
            work.push(DesugarFmtWork::Static(", "));
        }
    }
}

fn push_desugar_mode_call_work(
    graph: &PlanGraph,
    call: &FunctionCall,
    depth: usize,
    out: &mut String,
    work: &mut Vec<DesugarFmtWork>,
) {
    let mode_kind = extract_mode_arg_kind(graph, call);
    if mode_kind == 1 {
        out.push_str("mode() WITHIN GROUP (ORDER BY ");
        work.push(DesugarFmtWork::Static(" DESC)"));
    } else if mode_kind == 2 {
        out.push_str("mode() WITHIN GROUP (ORDER BY ");
        work.push(DesugarFmtWork::Static(")"));
    } else {
        out.push_str("mode(");
        work.push(DesugarFmtWork::Static(")"));
    }
    work.push(DesugarFmtWork::Expr(
        call.arguments[0].expression,
        depth + 1,
    ));
}

fn push_desugar_call_work(
    graph: &PlanGraph,
    call: &FunctionCall,
    depth: usize,
    out: &mut String,
    work: &mut Vec<DesugarFmtWork>,
) -> bool {
    let is_distinct = is_desugar_call_distinct(call);
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    if syntax.name.len() != 1 {
        return false;
    }
    let Some(fn_name) = graph.symbols().get(syntax.name[0]) else {
        return false;
    };
    if fn_name.eq_ignore_ascii_case("spark_partition_id") && call.arguments.is_empty() {
        out.push_str("SPARK_PARTITION_ID()");
        return true;
    }
    if fn_name.eq_ignore_ascii_case("mode") && !call.arguments.is_empty() {
        push_desugar_mode_call_work(graph, call, depth, out, work);
        return true;
    }
    if (fn_name.eq_ignore_ascii_case("any_value")
        || fn_name.eq_ignore_ascii_case("first_value")
        || fn_name.eq_ignore_ascii_case("last_value")
        || fn_name.eq_ignore_ascii_case("first")
        || fn_name.eq_ignore_ascii_case("last"))
        && !call.arguments.is_empty()
    {
        let prefix = build_first_last_call_prefix(fn_name, is_distinct);
        out.push_str(prefix.as_str());
        work.push(DesugarFmtWork::Static(")"));
        work.push(DesugarFmtWork::Expr(
            call.arguments[0].expression,
            depth + 1,
        ));
        return true;
    }
    let prefix = build_desugar_call_prefix(fn_name, is_distinct);
    out.push_str(prefix.as_str());
    work.push(DesugarFmtWork::Static(")"));
    push_desugar_call_args_work(call.arguments.as_slice(), depth + 1, work);
    true
}

fn step_desugar_expr_fmt_work(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    depth: usize,
    out: &mut String,
    work: &mut Vec<DesugarFmtWork>,
) -> bool {
    if depth >= 16 {
        return false;
    }
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => match graph.symbols().get(u.name)
        {
            Some(col_name) => {
                out.push_str(col_name);
                true
            }
            None => false,
        },
        ExpressionKind::Literal(tv) => match format_desugar_literal_name(graph, *tv) {
            Some(lit_str) => {
                out.push_str(lit_str.as_str());
                true
            }
            None => false,
        },
        ExpressionKind::Cast(cast) => {
            out.push_str(if cast.is_try { "TRY_CAST(" } else { "CAST(" });
            work.push(DesugarFmtWork::Static(")"));
            work.push(DesugarFmtWork::DataType(cast.target_type));
            work.push(DesugarFmtWork::Static(" AS "));
            work.push(DesugarFmtWork::Expr(cast.expression, depth + 1));
            true
        }
        ExpressionKind::FunctionCall(call) => push_desugar_call_work(graph, call, depth, out, work),
        _ => false,
    }
}

fn format_desugar_expr_name(graph: &PlanGraph, root_id: ExpressionId) -> Option<String> {
    let mut out = String::new();
    let mut work = vec![DesugarFmtWork::Expr(root_id, 0)];
    while let Some(item) = work.pop() {
        match item {
            DesugarFmtWork::Static(s) => out.push_str(s),
            DesugarFmtWork::DataType(dt_id) => {
                crate::analysis::helpers::format_spark_sql_type(graph, dt_id, &mut out);
            }
            DesugarFmtWork::Expr(expr_id, depth) => {
                if !step_desugar_expr_fmt_work(graph, expr_id, depth, &mut out, &mut work) {
                    return None;
                }
            }
        }
    }
    Some(out)
}

pub(crate) fn contains_symbol(
    graph: &PlanGraph,
    list: &[SymbolId],
    target: SymbolId,
    case_sensitive: bool,
) -> bool {
    for &symbol in list {
        if graph.symbols().matches(symbol, target, case_sensitive) {
            return true;
        }
    }
    false
}

pub(crate) fn symbol_in_slice(
    graph: &PlanGraph,
    targets: &[SymbolId],
    symbol: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut i = 0usize;
    while i < targets.len() {
        if graph.symbols().matches(targets[i], symbol, case_sensitive) {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn symbol_list_contains(
    symbols: &SymbolTable,
    list: &[SymbolId],
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    for &item in list {
        if symbols.matches(item, name, case_sensitive) {
            found = true;
        }
    }
    found
}

pub(crate) fn dedup_symbol_list(
    graph: &PlanGraph,
    names: &[SymbolId],
    case_sensitive: bool,
) -> Vec<SymbolId> {
    let mut out = Vec::new();
    for &name in names {
        if !contains_symbol(graph, out.as_slice(), name, case_sensitive) {
            out.push(name);
        }
    }
    out
}

pub(crate) fn contains_usize(slice: &[usize], target: usize) -> bool {
    sail_plan_core::graph::remap::slice_contains(slice, &target)
}

pub(crate) fn contains_expression_id(ids: &[ExpressionId], target: ExpressionId) -> bool {
    sail_plan_core::graph::remap::slice_contains(ids, &target)
}

pub(crate) fn contains_relation_id(list: &[RelationId], target: RelationId) -> bool {
    sail_plan_core::graph::remap::slice_contains(list, &target)
}

pub(crate) fn desugar_exprs_equal(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    case_sensitive: bool,
) -> bool {
    expressions_equal_syntax(graph, left, right, case_sensitive)
}
