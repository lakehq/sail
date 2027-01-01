// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, CastExpression, CastNaming, ColumnReference, DataType, Deferred,
    Expression, ExpressionId, ExpressionKind, FunctionCall, Origin, PlanGraph, SymbolId,
    TemporalLiteralKind, TimeUnit, TimestampZone, TypedValue, UnresolvedColumn, Value,
};

use crate::analysis::desugar::expression::desugar_column_expression;
use crate::analysis::desugar::scope::ScopeInfo;

pub(crate) fn desugar_temporal_literal(
    graph: &mut PlanGraph,
    kind: TemporalLiteralKind,
    value: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    let string_value = graph.add_value(Value::Utf8(value))?;
    let literal_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: utf8_type,
            value: Some(string_value),
        }),
        origin,
    ))?;
    let target_data_type = match kind {
        TemporalLiteralKind::Date => DataType::Date32,
        TemporalLiteralKind::Time => DataType::Time64 {
            unit: TimeUnit::Microsecond,
        },
        TemporalLiteralKind::TimestampNtz => DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: TimestampZone::None,
        },
        TemporalLiteralKind::TimestampLtz => {
            let timezone_text = graph.context().semantic.session_timezone.clone();
            let timezone = graph.intern_symbol(timezone_text.as_str())?;
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                zone: TimestampZone::Named(timezone),
            }
        }
        TemporalLiteralKind::TimestampDefault => {
            let has_timezone = symbol_has_explicit_tz(graph, value);
            if graph.context().semantic.default_timestamp_type_ntz && !has_timezone {
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: TimestampZone::None,
                }
            } else {
                let timezone_text = graph.context().semantic.session_timezone.clone();
                let timezone = graph.intern_symbol(timezone_text.as_str())?;
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: TimestampZone::Named(timezone),
                }
            }
        }
    };
    let target_type = graph.add_data_type(target_data_type)?;
    graph.add_expression(Expression::new(
        ExpressionKind::Cast(CastExpression {
            expression: literal_expr,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        origin,
    ))
}

pub(crate) fn desugar_identifier_clause(
    graph: &mut PlanGraph,
    child: ExpressionId,
    scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(text) = try_eval_utf8_const_string(graph, child, 64) else {
        return Err(PlanError::UnsupportedSyntax { origin });
    };
    let parts = split_identifier_parts(text.as_str());
    if parts.is_empty() {
        return Err(PlanError::InvalidProjection { origin });
    }
    let mut symbol_parts = intern_identifier_parts(graph, parts.as_slice())?;
    let Some(name) = symbol_parts.pop() else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let unresolved = UnresolvedColumn {
        qualifier: symbol_parts,
        name,
        plan_id: None,
        is_metadata_column: false,
        resolved_index: None,
    };
    desugar_column_expression(
        graph,
        scope,
        &[],
        ColumnReference::Unresolved(unresolved),
        case_sensitive,
        None,
        false,
        None,
        origin,
    )
}

pub(crate) fn split_scan_qualifier(
    graph: &mut PlanGraph,
    identifier: SymbolId,
    origin: Origin,
) -> PlanResult<Vec<SymbolId>> {
    let raw = String::from(graph.require_symbol(identifier, origin)?);
    if scan_identifier_has_path_chars(raw.as_str()) {
        return Ok(vec![identifier]);
    }
    let (parts, truncated) = split_scan_qualifier_parts(raw.as_str());
    if parts.len() <= 1 {
        if truncated && !parts.is_empty() {
            let sym = graph.intern_symbol(parts[0].as_str())?;
            return Ok(vec![sym]);
        }
        return Ok(vec![identifier]);
    }
    intern_identifier_parts(graph, parts.as_slice())
}

fn is_concat_call_desugar(graph: &PlanGraph, call: &FunctionCall) -> bool {
    match &call.function {
        Deferred::Pending(syntax) => {
            if syntax.name.len() != 1 {
                return false;
            }
            let Some(s) = graph.symbols().get(syntax.name[0]) else {
                return false;
            };
            s.eq_ignore_ascii_case("concat")
        }
        Deferred::Ready(func_id) => {
            let Some(f) = graph.resources().function(*func_id) else {
                return false;
            };
            let key_name = f.key.name;
            let Some(s) = graph.symbols().get(key_name) else {
                return false;
            };
            s.eq_ignore_ascii_case("concat")
        }
    }
}

fn push_concat_call_args_rev(
    args: &[CallArgument],
    next_fuel: usize,
    stack: &mut Vec<(ExpressionId, usize)>,
) -> bool {
    let mut i = args.len();
    while i > 0 {
        i -= 1;
        if args[i].name.is_some() {
            return false;
        }
        stack.push((args[i].expression, next_fuel));
    }
    true
}

fn step_eval_utf8_const_node(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    fuel: usize,
    out: &mut String,
    stack: &mut Vec<(ExpressionId, usize)>,
) -> bool {
    if fuel == 0 {
        return false;
    }
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Literal(tv) => {
            let Some(val_id) = tv.value else {
                return false;
            };
            let Some(val) = graph.value(val_id) else {
                return false;
            };
            match val {
                Value::Utf8(sym) => {
                    let Some(s) = graph.symbols().get(*sym) else {
                        return false;
                    };
                    out.push_str(s);
                    true
                }
                _ => false,
            }
        }
        ExpressionKind::Alias(alias) => {
            stack.push((alias.expression, fuel - 1));
            true
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::StringConcat,
            left,
            right,
        } => {
            stack.push((*right, fuel - 1));
            stack.push((*left, fuel - 1));
            true
        }
        ExpressionKind::FunctionCall(call) => {
            if !is_concat_call_desugar(graph, call) {
                return false;
            }
            push_concat_call_args_rev(call.arguments.as_slice(), fuel - 1, stack)
        }
        _ => false,
    }
}

fn try_eval_utf8_const_string(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    fuel: usize,
) -> Option<String> {
    let mut out = String::new();
    let mut stack = vec![(expr_id, fuel)];
    while let Some((cur_id, cur_fuel)) = stack.pop() {
        if !step_eval_utf8_const_node(graph, cur_id, cur_fuel, &mut out, &mut stack) {
            return None;
        }
    }
    Some(out)
}

fn symbol_has_explicit_tz(graph: &PlanGraph, value: SymbolId) -> bool {
    match graph.symbols().get(value) {
        Some(raw) => temporal_literal_has_explicit_tz(raw),
        None => false,
    }
}

fn temporal_literal_has_explicit_tz(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let mut start = 0usize;
    while start < bytes.len() && is_ascii_ws(bytes[start]) {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && is_ascii_ws(bytes[end - 1]) {
        end -= 1;
    }
    if end <= start {
        return false;
    }
    let last = bytes[end - 1];
    if last == b'Z' || last == b'z' {
        return true;
    }
    let mut found = false;
    let mut i = end;
    while i > start {
        i -= 1;
        let b = bytes[i];
        if b == b'+' || b == b'-' {
            found = i >= start + 11;
            break;
        }
        if !is_ascii_dig(b) && b != b':' {
            break;
        }
    }
    found
}

fn is_ascii_ws(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0c
}

#[expect(clippy::manual_range_contains)]
fn is_ascii_dig(b: u8) -> bool {
    b >= b'0' && b <= b'9'
}

fn scan_identifier_has_path_chars(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'/' || bytes[i] == b':' {
            return true;
        }
        i += 1;
    }
    false
}

fn intern_identifier_parts(graph: &mut PlanGraph, parts: &[String]) -> PlanResult<Vec<SymbolId>> {
    let mut symbol_parts = Vec::with_capacity(parts.len());
    for part in parts {
        symbol_parts.push(graph.intern_symbol(part.as_str())?);
    }
    Ok(symbol_parts)
}

#[expect(clippy::manual_range_contains)]
fn ascii_bytes_to_string(bytes: &[u8]) -> String {
    let mut out = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b >= 0x20 && b <= 0x7E {
            out.push_str(ascii_printable_str(b));
        }
        i += 1;
    }
    out
}

#[expect(
    clippy::single_char_add_str,
    clippy::manual_range_contains,
    clippy::needless_as_bytes,
    clippy::redundant_as_str
)]
fn split_identifier_parts_bytes(bytes: &[u8], full_text: Option<&str>) -> Vec<String> {
    let mut has_special = false;
    let mut k = 0usize;
    while k < bytes.len() {
        if bytes[k] == b'.' || bytes[k] == b'`' {
            has_special = true;
        }
        k += 1;
    }
    if !has_special {
        if bytes.is_empty() {
            return Vec::new();
        }
        return match full_text {
            Some(t) => vec![String::from(t)],
            None => vec![ascii_bytes_to_string(bytes)],
        };
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_backticks = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'`' {
            if in_backticks && i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                current.push_str("`");
                i += 2;
                continue;
            }
            in_backticks = !in_backticks;
            i += 1;
            continue;
        }
        if b == b'.' && !in_backticks {
            parts.push(current);
            current = String::new();
            i += 1;
            continue;
        }
        if b >= 0x20 && b <= 0x7E {
            current.push_str(ascii_printable_str(b));
        }
        i += 1;
    }
    if !current.as_str().as_bytes().is_empty() || !parts.is_empty() {
        parts.push(current);
    }
    parts
}

fn split_identifier_parts(text: &str) -> Vec<String> {
    split_identifier_parts_bytes(text.as_bytes(), Some(text))
}

fn find_pipe_prefix_len(bytes: &[u8]) -> usize {
    let mut pi = 0usize;
    while pi < bytes.len() {
        if bytes[pi] == b'|' {
            return pi;
        }
        pi += 1;
    }
    bytes.len()
}

fn split_scan_qualifier_parts(raw: &str) -> (Vec<String>, bool) {
    let raw_bytes = raw.as_bytes();
    let end = find_pipe_prefix_len(raw_bytes);
    if end == raw_bytes.len() {
        return (split_identifier_parts(raw), false);
    }
    let prefix_bytes = &raw_bytes[..end];
    let parts = split_identifier_parts_bytes(prefix_bytes, None);
    if parts.is_empty() {
        (vec![ascii_bytes_to_string(prefix_bytes)], true)
    } else {
        (parts, true)
    }
}

fn ascii_printable_str(b: u8) -> &'static str {
    match b {
        b' ' => " ",
        b'!' => "!",
        b'#' => "#",
        b'$' => "$",
        b'%' => "%",
        b'&' => "&",
        b'\'' => "'",
        b'(' => "(",
        b')' => ")",
        b'*' => "*",
        b'+' => "+",
        b',' => ",",
        b'-' => "-",
        b'.' => ".",
        b'/' => "/",
        b'0' => "0",
        b'1' => "1",
        b'2' => "2",
        b'3' => "3",
        b'4' => "4",
        b'5' => "5",
        b'6' => "6",
        b'7' => "7",
        b'8' => "8",
        b'9' => "9",
        b':' => ":",
        b';' => ";",
        b'<' => "<",
        b'=' => "=",
        b'>' => ">",
        b'?' => "?",
        b'@' => "@",
        b'A' => "A",
        b'B' => "B",
        b'C' => "C",
        b'D' => "D",
        b'E' => "E",
        b'F' => "F",
        b'G' => "G",
        b'H' => "H",
        b'I' => "I",
        b'J' => "J",
        b'K' => "K",
        b'L' => "L",
        b'M' => "M",
        b'N' => "N",
        b'O' => "O",
        b'P' => "P",
        b'Q' => "Q",
        b'R' => "R",
        b'S' => "S",
        b'T' => "T",
        b'U' => "U",
        b'V' => "V",
        b'W' => "W",
        b'X' => "X",
        b'Y' => "Y",
        b'Z' => "Z",
        b'[' => "[",
        b'\\' => "\\",
        b']' => "]",
        b'^' => "^",
        b'_' => "_",
        b'`' => "`",
        b'a' => "a",
        b'b' => "b",
        b'c' => "c",
        b'd' => "d",
        b'e' => "e",
        b'f' => "f",
        b'g' => "g",
        b'h' => "h",
        b'i' => "i",
        b'j' => "j",
        b'k' => "k",
        b'l' => "l",
        b'm' => "m",
        b'n' => "n",
        b'o' => "o",
        b'p' => "p",
        b'q' => "q",
        b'r' => "r",
        b's' => "s",
        b't' => "t",
        b'u' => "u",
        b'v' => "v",
        b'w' => "w",
        b'x' => "x",
        b'y' => "y",
        b'z' => "z",
        b'{' => "{",
        b'|' => "|",
        b'}' => "}",
        b'~' => "~",
        _ => "",
    }
}
