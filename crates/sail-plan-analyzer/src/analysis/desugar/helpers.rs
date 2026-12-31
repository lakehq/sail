// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind, Field,
    FunctionCall, FunctionId, FunctionSyntax, Metadata, Origin, PlanGraph, RelationId, SelectItem,
    SymbolId, SymbolTable, TypedValue, UnresolvedColumn, Value, expressions_equal_syntax,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_relation, rewrite_expression};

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
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(mut column)) => {
                if column.qualifier.is_empty() && column.name == self.from {
                    column.name = self.to;
                }
                graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(column)),
                    origin,
                ))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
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

pub(crate) fn extract_top_alias_name(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => Some(alias.name),
        _ => None,
    }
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
            ExpressionKind::FunctionCall(call) => {
                if let Some(call_text) = format_desugar_call_name(graph, call) {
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
    let mut out = String::from(function_name);
    out.push_str("(");
    out
}

#[expect(clippy::single_char_add_str)]
fn format_desugar_call_name(graph: &PlanGraph, call: &FunctionCall) -> Option<String> {
    let is_distinct = is_desugar_call_distinct(call);
    let Deferred::Pending(syntax) = &call.function else {
        return None;
    };
    let function_name = if syntax.name.len() == 1 {
        graph.symbols().get(syntax.name[0])?
    } else {
        return None;
    };
    let mut out = build_desugar_call_prefix(function_name, is_distinct);
    let ok = append_desugar_call_arguments(graph, call.arguments.as_slice(), &mut out);
    if !ok {
        return None;
    }
    out.push_str(")");
    Some(out)
}

fn append_desugar_call_arguments(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    out: &mut String,
) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while i < arguments.len() && ok {
        let separator = if i > 0 { ", " } else { "" };
        out.push_str(separator);
        ok = append_desugar_argument_name(graph, arguments[i].expression, out);
        i += 1;
    }
    ok
}

fn append_desugar_argument_name(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    out: &mut String,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            match graph.symbols().get(unresolved.name) {
                Some(column_name) => {
                    out.push_str(column_name);
                    true
                }
                None => false,
            }
        }
        ExpressionKind::Literal(typed_value) => {
            match format_desugar_literal_name(graph, *typed_value) {
                Some(literal_text) => {
                    out.push_str(literal_text.as_str());
                    true
                }
                None => false,
            }
        }
        _ => false,
    }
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
    for &value in slice {
        if value == target {
            return true;
        }
    }
    false
}

pub(crate) fn contains_expression_id(ids: &[ExpressionId], target: ExpressionId) -> bool {
    let mut i = 0usize;
    while i < ids.len() {
        if ids[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn contains_relation_id(list: &[RelationId], target: RelationId) -> bool {
    for &id in list {
        if id == target {
            return true;
        }
    }
    false
}

pub(crate) fn desugar_exprs_equal(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    case_sensitive: bool,
) -> bool {
    expressions_equal_syntax(graph, left, right, case_sensitive)
}
