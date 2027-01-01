// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, CastNaming, ColumnReference, DataType, DataTypeId, Deferred, ExpressionId,
    ExpressionKind, FunctionCall, PlanGraph, RelationSchema, SymbolId, TimeUnit, TimestampZone,
    TypedValue, UnaryOperator, Value,
};

#[expect(clippy::needless_as_bytes, clippy::redundant_as_str)]
pub(crate) fn derive_spark_expression_name(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    child_schema: &RelationSchema,
    position: usize,
) -> PlanResult<SymbolId> {
    let formatted = format_spark_expression_name(graph, expression_id, child_schema);
    if formatted.as_str().as_bytes().is_empty() {
        graph.intern_generated_column_name(position)
    } else {
        graph.intern_symbol_owned(formatted)
    }
}

pub(crate) fn extract_qualified_unresolved_leaf(
    graph: &PlanGraph,
    expression_id: ExpressionId,
) -> Option<SymbolId> {
    let expression = graph.expression(expression_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expression.kind else {
        return None;
    };
    if unresolved.qualifier.is_empty() {
        None
    } else {
        Some(unresolved.name)
    }
}

pub(crate) fn is_extract_value_expression(graph: &PlanGraph, expression_id: ExpressionId) -> bool {
    matches!(
        graph.expression(expression_id),
        Some(expression) if matches!(expression.kind, ExpressionKind::ExtractValue { .. })
    )
}

#[expect(clippy::single_char_add_str)]
pub(crate) fn push_decimal(target: &mut String, mut value: usize) {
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

enum FormatWork {
    Expr(ExpressionId),
    ExitExpr(ExpressionId),
    Static(&'static str),
    Symbol(SymbolId),
    DataType(DataTypeId),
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

fn is_column_expression(graph: &PlanGraph, expression_id: ExpressionId) -> bool {
    matches!(
        graph.expression(expression_id),
        Some(expression) if matches!(expression.kind, ExpressionKind::Column(_))
    )
}

fn unwrap_cast_projection_root(graph: &PlanGraph, root: ExpressionId) -> ExpressionId {
    let Some(expression) = graph.expression(root) else {
        return root;
    };
    let ExpressionKind::Cast(cast) = &expression.kind else {
        return root;
    };
    match cast.naming {
        CastNaming::Cast | CastNaming::ByName => root,
        CastNaming::SqlProjectionItem => {
            if is_column_expression(graph, cast.expression) {
                cast.expression
            } else {
                root
            }
        }
        CastNaming::DataFrameProjectionItem => {
            let mut current = cast.expression;
            let mut result = root;
            let mut visited = vec![false; graph.expressions().len()];
            let mut done = false;
            while !done {
                let idx = current.0 as usize;
                if idx >= visited.len() || visited[idx] {
                    done = true;
                } else {
                    visited[idx] = true;
                    if is_column_expression(graph, current) {
                        result = current;
                        done = true;
                    } else if let Some(next) = unwrap_single_cast_or_uuid_cast(graph, current) {
                        current = next;
                    } else {
                        done = true;
                    }
                }
            }
            result
        }
    }
}

fn unwrap_single_cast_or_uuid_cast(
    graph: &PlanGraph,
    expression_id: ExpressionId,
) -> Option<ExpressionId> {
    let expression = graph.expression(expression_id)?;
    match &expression.kind {
        ExpressionKind::Cast(cast) => Some(cast.expression),
        ExpressionKind::FunctionCall(call) if call.arguments.len() == 1 => {
            let raw_name = function_call_display_name(graph, call);
            if raw_name == "spark_cast_to_uuid" || raw_name == "spark_try_cast_to_uuid" {
                Some(call.arguments[0].expression)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn format_spark_expression_name(
    graph: &PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> String {
    let effective_root = unwrap_cast_projection_root(graph, root);
    let mut out = String::new();
    let mut work = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    work.push(FormatWork::Expr(effective_root));
    while let Some(item) = work.pop() {
        match item {
            FormatWork::Static(text) => out.push_str(text),
            FormatWork::Symbol(symbol) => {
                if let Some(text) = graph.symbols().get(symbol) {
                    out.push_str(text);
                }
            }
            FormatWork::DataType(type_id) => {
                crate::analysis::helpers::format_spark_sql_type(graph, type_id, &mut out);
            }
            FormatWork::ExitExpr(id) => {
                let idx = id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            FormatWork::Expr(id) => {
                let idx = id.0 as usize;
                if idx < active.len() && !active[idx] {
                    active[idx] = true;
                    work.push(FormatWork::ExitExpr(id));
                    push_format_expr_work(graph, id, child_schema, &mut out, &mut work);
                }
            }
        }
    }
    out
}

fn push_format_expr_work(
    graph: &PlanGraph,
    id: ExpressionId,
    child_schema: &RelationSchema,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) {
    let Some(expression) = graph.expression(id) else {
        return;
    };
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => format_literal_name(graph, *typed_value, out),
        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
            if let Some(attribute) = child_schema.find_attribute(*attribute_id)
                && let Some(text) = graph.symbols().get(attribute.field.name)
            {
                out.push_str(text);
            }
        }
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            if let Some(text) = graph.symbols().get(unresolved.name) {
                out.push_str(text);
            }
        }
        ExpressionKind::GetStructField(get) => {
            if let Some(text) = graph.symbols().get(get.field_name) {
                out.push_str(text);
            }
        }
        ExpressionKind::ExtractValue { child, extraction } => {
            if let Some(field_symbol) = extract_utf8_literal_symbol(graph, *extraction) {
                work.push(FormatWork::Symbol(field_symbol));
                work.push(FormatWork::Static("."));
                work.push(FormatWork::Expr(*child));
            } else {
                work.push(FormatWork::Static("]"));
                work.push(FormatWork::Expr(*extraction));
                work.push(FormatWork::Static("["));
                work.push(FormatWork::Expr(*child));
            }
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => match operator {
            UnaryOperator::Not => {
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("NOT "));
            }
            UnaryOperator::Negate => {
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("-"));
            }
            UnaryOperator::BitwiseNot => {
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("~"));
            }
            UnaryOperator::IsNull => {
                work.push(FormatWork::Static(" IS NULL)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotNull => {
                work.push(FormatWork::Static(" IS NOT NULL)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsTrue => {
                work.push(FormatWork::Static(" IS TRUE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotTrue => {
                work.push(FormatWork::Static(" IS NOT TRUE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsFalse => {
                work.push(FormatWork::Static(" IS FALSE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotFalse => {
                work.push(FormatWork::Static(" IS NOT FALSE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsUnknown => {
                work.push(FormatWork::Static(" IS UNKNOWN)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotUnknown => {
                work.push(FormatWork::Static(" IS NOT UNKNOWN)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
        },
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            work.push(FormatWork::Static(")"));
            work.push(FormatWork::Expr(*right));
            work.push(FormatWork::Static(binary_op_display(*operator)));
            work.push(FormatWork::Expr(*left));
            work.push(FormatWork::Static("("));
        }
        ExpressionKind::FunctionCall(call) => {
            push_format_function_call_work(graph, call, out, work);
        }
        ExpressionKind::Cast(cast) => {
            work.push(FormatWork::Static(")"));
            work.push(FormatWork::DataType(cast.target_type));
            work.push(FormatWork::Static(" AS "));
            work.push(FormatWork::Expr(cast.expression));
            work.push(FormatWork::Static(if cast.is_try {
                "TRY_CAST("
            } else {
                "CAST("
            }));
        }
        _ => {}
    }
}

fn uuid_cast_display_prefix(graph: &PlanGraph, call: &FunctionCall) -> Option<&'static str> {
    if call.arguments.len() != 1 {
        return None;
    }
    let raw_name = function_call_display_name(graph, call);
    if raw_name == "spark_cast_to_uuid" {
        Some("CAST(")
    } else if raw_name == "spark_try_cast_to_uuid" {
        Some("TRY_CAST(")
    } else {
        None
    }
}

fn is_ascii_ws_byte(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0c
}

fn trim_ascii_bytes(bytes: &[u8]) -> &[u8] {
    let mut start = 0usize;
    while start < bytes.len() && is_ascii_ws_byte(bytes[start]) {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && is_ascii_ws_byte(bytes[end - 1]) {
        end -= 1;
    }
    &bytes[start..end]
}

fn is_map_schema_display_string(raw: &str) -> bool {
    let bytes = trim_ascii_bytes(raw.as_bytes());
    if bytes.len() == 3
        && (bytes[0] == b'm' || bytes[0] == b'M')
        && (bytes[1] == b'a' || bytes[1] == b'A')
        && (bytes[2] == b'p' || bytes[2] == b'P')
    {
        return true;
    }
    if bytes.len() >= 4
        && (bytes[0] == b'm' || bytes[0] == b'M')
        && (bytes[1] == b'a' || bytes[1] == b'A')
        && (bytes[2] == b'p' || bytes[2] == b'P')
        && bytes[3] == b'<'
    {
        return true;
    }
    if !bytes.is_empty() && bytes[0] == b'{' {
        return json_top_level_type_is_map(bytes);
    }
    false
}

fn bytes_match_at(bytes: &[u8], start: usize, pattern: &[u8]) -> bool {
    if start + pattern.len() > bytes.len() {
        return false;
    }
    let mut k = 0usize;
    while k < pattern.len() {
        if bytes[start + k] != pattern[k] {
            return false;
        }
        k += 1;
    }
    true
}

fn skip_ascii_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && is_ascii_ws_byte(bytes[pos]) {
        pos += 1;
    }
    pos
}

fn json_has_type_map_at(bytes: &[u8], i: usize) -> bool {
    if !bytes_match_at(bytes, i, b"\"type\"") {
        return false;
    }
    let k = skip_ascii_ws(bytes, i + 6);
    if k >= bytes.len() || bytes[k] != b':' {
        return false;
    }
    let k = skip_ascii_ws(bytes, k + 1);
    bytes_match_at(bytes, k, b"\"map\"")
}

fn step_json_map_scan_byte(
    b: u8,
    depth: usize,
    in_string: bool,
    escaped: bool,
) -> (usize, bool, bool) {
    if in_string {
        if escaped {
            (depth, true, false)
        } else if b == b'\\' {
            (depth, true, true)
        } else if b == b'"' {
            (depth, false, false)
        } else {
            (depth, true, false)
        }
    } else if b == b'{' {
        (depth + 1, false, false)
    } else if b == b'}' {
        (depth.saturating_sub(1), false, false)
    } else if b == b'"' {
        (depth, true, false)
    } else {
        (depth, false, false)
    }
}

fn json_top_level_type_is_map(bytes: &[u8]) -> bool {
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    while i < bytes.len() {
        let b = bytes[i];
        if !in_string && b == b'"' && depth == 1 && json_has_type_map_at(bytes, i) {
            return true;
        }
        let (next_depth, next_in_string, next_escaped) =
            step_json_map_scan_byte(b, depth, in_string, escaped);
        depth = next_depth;
        in_string = next_in_string;
        escaped = next_escaped;
        i += 1;
    }
    false
}

fn is_spark_interval_cast_fn(raw_name: &str) -> bool {
    let b = raw_name.as_bytes();
    b == b"spark_cast_to_year_month_interval"
        || b == b"spark_try_cast_to_year_month_interval"
        || b == b"spark_cast_to_day_time_interval"
        || b == b"spark_try_cast_to_day_time_interval"
}

fn try_format_interval_cast_call(
    graph: &PlanGraph,
    raw_name: &str,
    call: &FunctionCall,
    work: &mut Vec<FormatWork>,
) -> bool {
    if call.arguments.len() != 2 || !is_spark_interval_cast_fn(raw_name) {
        return false;
    }
    if is_interval_literal_expr(graph, call.arguments[0].expression) {
        work.push(FormatWork::Expr(call.arguments[0].expression));
        return true;
    }
    let is_try = raw_name.as_bytes().starts_with(b"spark_try_cast_");
    let is_day_time = raw_name.as_bytes().ends_with(b"day_time_interval");
    let suffix = if is_day_time {
        " AS INTERVAL DAY TO SECOND)"
    } else {
        " AS INTERVAL YEAR TO MONTH)"
    };
    let prefix = if is_try { "TRY_CAST(" } else { "CAST(" };
    work.push(FormatWork::Static(suffix));
    work.push(FormatWork::Expr(call.arguments[0].expression));
    work.push(FormatWork::Static(prefix));
    true
}

fn from_json_has_map_schema(graph: &PlanGraph, call: &FunctionCall) -> bool {
    if call.arguments.len() < 2 {
        return false;
    }
    let Some(sym) = extract_utf8_literal_symbol(graph, call.arguments[1].expression) else {
        return false;
    };
    let Some(schema_str) = graph.symbols().get(sym) else {
        return false;
    };
    is_map_schema_display_string(schema_str)
}

fn try_format_from_json_call(
    graph: &PlanGraph,
    raw_name: &str,
    call: &FunctionCall,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) -> bool {
    if !raw_name.eq_ignore_ascii_case("from_json") || call.arguments.is_empty() {
        return false;
    }
    if from_json_has_map_schema(graph, call) {
        out.push_str("entries");
        return true;
    }
    push_function_display_name(raw_name, out);
    out.push('(');
    work.push(FormatWork::Static(")"));
    work.push(FormatWork::Expr(call.arguments[0].expression));
    true
}

fn try_format_from_avro_call(
    raw_name: &str,
    call: &FunctionCall,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) -> bool {
    if !raw_name.eq_ignore_ascii_case("from_avro") || call.arguments.len() != 2 {
        return false;
    }
    push_function_display_name(raw_name, out);
    out.push('(');
    work.push(FormatWork::Static(", NULL)"));
    work.push(FormatWork::Expr(call.arguments[1].expression));
    work.push(FormatWork::Static(", "));
    work.push(FormatWork::Expr(call.arguments[0].expression));
    true
}

fn is_foldable_pending_call(call: &FunctionCall) -> bool {
    let Deferred::Pending(s) = &call.function else {
        return false;
    };
    match s.capabilities.as_ready() {
        Some(c) => c.foldable_at_plan_time,
        None => false,
    }
}

fn extract_mode_display_kind(graph: &PlanGraph, call: &FunctionCall) -> u8 {
    if call.arguments.len() < 2 {
        return 0;
    }
    let arg1 = call.arguments[1].expression;
    if is_true_boolean_literal(graph, arg1) {
        return 1;
    }
    let Some(sym) = extract_utf8_literal_symbol(graph, arg1) else {
        return 0;
    };
    let Some(s) = graph.symbols().get(sym) else {
        return 0;
    };
    let b = s.as_bytes();
    if b == b"true" || b == b"lowest" {
        return 1;
    }
    if b == b"highest" {
        return 2;
    }
    0
}

fn try_format_mode_call(
    graph: &PlanGraph,
    raw_name: &str,
    call: &FunctionCall,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) -> bool {
    if !raw_name.eq_ignore_ascii_case("mode") || call.arguments.is_empty() {
        return false;
    }
    let kind = extract_mode_display_kind(graph, call);
    if kind == 1 {
        out.push_str("mode() WITHIN GROUP (ORDER BY ");
        work.push(FormatWork::Static(" DESC)"));
    } else if kind == 2 {
        out.push_str("mode() WITHIN GROUP (ORDER BY ");
        work.push(FormatWork::Static(")"));
    } else {
        out.push_str("mode(");
        work.push(FormatWork::Static(")"));
    }
    work.push(FormatWork::Expr(call.arguments[0].expression));
    true
}

fn is_single_arg_display_fn(raw_name: &str) -> bool {
    raw_name.eq_ignore_ascii_case("shuffle")
        || raw_name.eq_ignore_ascii_case("from_csv")
        || raw_name.eq_ignore_ascii_case("schema_of_csv")
        || raw_name.eq_ignore_ascii_case("schema_of_json")
        || raw_name.eq_ignore_ascii_case("schema_of_xml")
        || raw_name.eq_ignore_ascii_case("to_csv")
        || raw_name.eq_ignore_ascii_case("to_json")
        || raw_name.eq_ignore_ascii_case("any_value")
        || raw_name.eq_ignore_ascii_case("first_value")
        || raw_name.eq_ignore_ascii_case("last_value")
        || raw_name.eq_ignore_ascii_case("first")
        || raw_name.eq_ignore_ascii_case("last")
}

fn try_format_single_arg_display_call(
    raw_name: &str,
    call: &FunctionCall,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) -> bool {
    if call.arguments.is_empty() || !is_single_arg_display_fn(raw_name) {
        return false;
    }
    if raw_name.eq_ignore_ascii_case("first") {
        out.push_str("first(");
    } else if raw_name.eq_ignore_ascii_case("last") {
        out.push_str("last(");
    } else if raw_name.eq_ignore_ascii_case("shuffle") {
        out.push_str("shuffle(");
    } else {
        push_function_display_name(raw_name, out);
        out.push('(');
    }
    work.push(FormatWork::Static(")"));
    work.push(FormatWork::Expr(call.arguments[0].expression));
    true
}

#[expect(clippy::collapsible_if)]
fn try_format_special_function_call(
    graph: &PlanGraph,
    raw_name: &str,
    call: &FunctionCall,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) -> bool {
    if try_format_interval_cast_call(graph, raw_name, call, work) {
        return true;
    }
    if call.arguments.len() == 2 {
        if let Some(infix) = infix_arithmetic_display(raw_name) {
            out.push('(');
            work.push(FormatWork::Static(")"));
            work.push(FormatWork::Expr(call.arguments[1].expression));
            work.push(FormatWork::Static(infix));
            work.push(FormatWork::Expr(call.arguments[0].expression));
            return true;
        }
    }
    if raw_name.eq_ignore_ascii_case("uuid") {
        out.push_str("uuid()");
        return true;
    }
    if raw_name.eq_ignore_ascii_case("current_database") && call.arguments.is_empty() {
        out.push_str("current_schema()");
        return true;
    }
    if raw_name.eq_ignore_ascii_case("current_time") && call.arguments.is_empty() {
        out.push_str("current_time(6)");
        return true;
    }
    if try_format_from_json_call(graph, raw_name, call, out, work) {
        return true;
    }
    if try_format_from_avro_call(raw_name, call, out, work) {
        return true;
    }
    if call.arguments.len() == 1
        && is_foldable_pending_call(call)
        && (raw_name.eq_ignore_ascii_case("date") || raw_name.eq_ignore_ascii_case("timestamp"))
    {
        work.push(FormatWork::Expr(call.arguments[0].expression));
        return true;
    }
    if try_format_mode_call(graph, raw_name, call, out, work) {
        return true;
    }
    try_format_single_arg_display_call(raw_name, call, out, work)
}

fn is_builtin_spark_fn(graph: &PlanGraph, call: &FunctionCall) -> bool {
    match &call.function {
        Deferred::Pending(syntax) => !syntax.is_user_defined,
        Deferred::Ready(fn_id) => {
            let Some(def) = graph.resources().function(*fn_id) else {
                return false;
            };
            let Some(name) = graph.symbols().get(def.primitive.name) else {
                return false;
            };
            name.as_bytes().starts_with(b"spark.")
        }
    }
}

fn is_builtin_foldable_spark_fn(graph: &PlanGraph, call: &FunctionCall) -> bool {
    match &call.function {
        Deferred::Pending(syntax) => match syntax.capabilities {
            Deferred::Ready(caps) => caps.foldable_at_plan_time,
            Deferred::Pending(_) => true,
        },
        Deferred::Ready(fn_id) => {
            let Some(def) = graph.resources().function(*fn_id) else {
                return false;
            };
            let Some(name) = graph.symbols().get(def.primitive.name) else {
                return false;
            };
            name.as_bytes().starts_with(b"spark.")
        }
    }
}

fn push_call_arguments_work(call: &FunctionCall, work: &mut Vec<FormatWork>) {
    let mut i = call.arguments.len();
    while i > 0 {
        i -= 1;
        work.push(FormatWork::Expr(call.arguments[i].expression));
        if i > 0 {
            work.push(FormatWork::Static(", "));
        }
    }
}

fn push_trailing_display_arg_work(
    graph: &PlanGraph,
    raw_name: &str,
    call: &FunctionCall,
    work: &mut Vec<FormatWork>,
) {
    if is_builtin_foldable_spark_fn(graph, call)
        && (raw_name.eq_ignore_ascii_case("vector_norm")
            || raw_name.eq_ignore_ascii_case("vector_normalize"))
        && call.arguments.len() == 1
    {
        work.push(FormatWork::Static(", 2.0"));
        return;
    }
    if let Some(default_arg) = default_trailing_display_arg(raw_name, call.arguments.len()) {
        work.push(FormatWork::Static(default_arg));
    }
}

fn push_format_function_call_work(
    graph: &PlanGraph,
    call: &FunctionCall,
    out: &mut String,
    work: &mut Vec<FormatWork>,
) {
    if let Some(prefix) = uuid_cast_display_prefix(graph, call) {
        work.push(FormatWork::Static(" AS UUID)"));
        work.push(FormatWork::Expr(call.arguments[0].expression));
        work.push(FormatWork::Static(prefix));
        return;
    }
    let raw_name = function_call_display_name(graph, call);
    if try_format_special_function_call(graph, raw_name, call, out, work) {
        return;
    }
    let display_name = canonical_function_display_name(raw_name, call.arguments.len());
    push_function_display_name(display_name, out);
    out.push('(');
    work.push(FormatWork::Static(")"));
    if is_builtin_spark_fn(graph, call)
        && (raw_name.eq_ignore_ascii_case("current_timestamp")
            || raw_name.eq_ignore_ascii_case("now")
            || raw_name.eq_ignore_ascii_case("localtimestamp"))
    {
        return;
    }
    push_trailing_display_arg_work(graph, raw_name, call, work);
    push_call_arguments_work(call, work);
}

fn canonical_display_entry(i: usize) -> Option<(&'static str, &'static str)> {
    match i {
        0 => Some(("spark_partition_id", "SPARK_PARTITION_ID")),
        1 => Some(("acos", "ACOS")),
        2 => Some(("acosh", "ACOSH")),
        3 => Some(("asin", "ASIN")),
        4 => Some(("asinh", "ASINH")),
        5 => Some(("atan", "ATAN")),
        6 => Some(("atan2", "ATAN2")),
        7 => Some(("atanh", "ATANH")),
        8 => Some(("cbrt", "CBRT")),
        9 => Some(("exp", "EXP")),
        10 => Some(("log", "LOG")),
        11 => Some(("log10", "LOG10")),
        12 => Some(("log1p", "LOG1P")),
        13 => Some(("log2", "LOG2")),
        14 => Some(("signum", "SIGNUM")),
        15 => Some(("sqrt", "SQRT")),
        16 => Some(("cos", "COS")),
        17 => Some(("cosh", "COSH")),
        18 => Some(("cot", "COT")),
        19 => Some(("degrees", "DEGREES")),
        20 => Some(("power", "POWER")),
        21 => Some(("radians", "RADIANS")),
        22 => Some(("sin", "SIN")),
        23 => Some(("sinh", "SINH")),
        24 => Some(("tan", "TAN")),
        25 => Some(("tanh", "TANH")),
        26 => Some(("pi", "PI")),
        27 => Some(("expm1", "EXPM1")),
        28 => Some(("hypot", "HYPOT")),
        29 => Some(("e", "E")),
        30 => Some(("sec", "SEC")),
        31 => Some(("csc", "CSC")),
        _ => None,
    }
}

fn lookup_canonical_display_name(raw_name: &str) -> Option<&'static str> {
    let mut i = 0usize;
    while let Some((key, val)) = canonical_display_entry(i) {
        if raw_name.eq_ignore_ascii_case(key) {
            return Some(val);
        }
        i += 1;
    }
    None
}

fn canonical_function_display_name(raw_name: &str, arg_len: usize) -> &str {
    if arg_len == 1 && raw_name.eq_ignore_ascii_case("ceil") {
        return "CEIL";
    }
    if arg_len == 1 && raw_name.eq_ignore_ascii_case("floor") {
        return "FLOOR";
    }
    if raw_name.eq_ignore_ascii_case("date_add") || raw_name.eq_ignore_ascii_case("dateadd") {
        if arg_len == 2 {
            return "date_add";
        }
        if arg_len == 3 {
            return "timestampadd";
        }
    }
    match lookup_canonical_display_name(raw_name) {
        Some(mapped) => mapped,
        None => raw_name,
    }
}

fn default_trailing_display_entry(i: usize) -> Option<(&'static str, usize, &'static str)> {
    match i {
        0 => Some(("hmac", 2, ", SHA-256")),
        1 => Some(("round", 1, ", 0")),
        2 => Some(("bround", 1, ", 0")),
        3 => Some(("substr", 2, ", 2147483647")),
        4 => Some(("substring", 2, ", 2147483647")),
        5 => Some(("hll_sketch_agg", 1, ", 12")),
        6 => Some(("theta_sketch_agg", 1, ", 12")),
        7 => Some(("theta_union_agg", 1, ", 12")),
        8 => Some(("theta_union", 2, ", 12")),
        9 => Some(("hll_union", 2, ", false")),
        10 => Some(("hll_union_agg", 1, ", false")),
        11 => Some(("position", 2, ", 1")),
        12 => Some(("locate", 2, ", 1")),
        13 => Some(("regexp_extract_all", 2, ", 1")),
        14 => Some(("regexp_instr", 2, ", 0")),
        15 => Some(("regexp_replace", 3, ", 1")),
        16 => Some(("to_unix_timestamp", 1, ", yyyy-MM-dd HH:mm:ss")),
        _ => None,
    }
}

fn default_trailing_display_arg(raw_name: &str, arg_len: usize) -> Option<&'static str> {
    let mut i = 0usize;
    while let Some((key, expected_len, val)) = default_trailing_display_entry(i) {
        if arg_len == expected_len && raw_name.eq_ignore_ascii_case(key) {
            return Some(val);
        }
        i += 1;
    }
    None
}

#[expect(clippy::manual_unwrap_or_default)]
fn function_call_display_name<'a>(graph: &'a PlanGraph, call: &FunctionCall) -> &'a str {
    match &call.function {
        Deferred::Pending(syntax) => {
            if syntax.name.is_empty() {
                ""
            } else {
                let last = syntax.name[syntax.name.len() - 1];
                match graph.symbols().get(last) {
                    Some(text) => text,
                    None => "",
                }
            }
        }
        Deferred::Ready(function_id) => match graph.resources().function(*function_id) {
            Some(definition) => match graph.symbols().get(definition.key.name) {
                Some(text) => text,
                None => "",
            },
            None => "",
        },
    }
}

fn push_function_display_name(name: &str, out: &mut String) {
    out.push_str(name);
}

fn extract_utf8_literal_symbol(graph: &PlanGraph, expression_id: ExpressionId) -> Option<SymbolId> {
    let expression = graph.expression(expression_id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value = graph.value(typed_value.value?)?;
    match *value {
        Value::Utf8(symbol) => Some(symbol),
        _ => None,
    }
}

fn decimal128_scale_of(graph: &PlanGraph, data_type: DataTypeId) -> i8 {
    let Some(dt) = graph.data_type(data_type) else {
        return 0;
    };
    match dt {
        DataType::Decimal128 { scale, .. } => *scale,
        _ => 0,
    }
}

fn time32_unit_of(graph: &PlanGraph, data_type: DataTypeId) -> TimeUnit {
    let Some(dt) = graph.data_type(data_type) else {
        return TimeUnit::Second;
    };
    match dt {
        DataType::Time32 { unit } => *unit,
        _ => TimeUnit::Second,
    }
}

fn time64_unit_of(graph: &PlanGraph, data_type: DataTypeId) -> TimeUnit {
    let Some(dt) = graph.data_type(data_type) else {
        return TimeUnit::Microsecond;
    };
    match dt {
        DataType::Time64 { unit } => *unit,
        _ => TimeUnit::Microsecond,
    }
}

fn timestamp_unit_and_ntz_of(graph: &PlanGraph, data_type: DataTypeId) -> (TimeUnit, bool) {
    let Some(dt) = graph.data_type(data_type) else {
        return (TimeUnit::Microsecond, true);
    };
    match dt {
        DataType::Timestamp { unit, zone } => (*unit, matches!(zone, TimestampZone::None)),
        _ => (TimeUnit::Microsecond, true),
    }
}

fn duration_micros_of(graph: &PlanGraph, data_type: DataTypeId, raw_val: i64) -> i128 {
    let Some(dt) = graph.data_type(data_type) else {
        return raw_val as i128;
    };
    match dt {
        DataType::Duration { unit } => match unit {
            TimeUnit::Second => (raw_val as i128) * 1_000_000,
            TimeUnit::Millisecond => (raw_val as i128) * 1_000,
            TimeUnit::Microsecond => raw_val as i128,
            TimeUnit::Nanosecond => (raw_val as i128) / 1_000,
        },
        _ => raw_val as i128,
    }
}

#[expect(clippy::single_char_add_str)]
fn format_literal_name(graph: &PlanGraph, typed_value: TypedValue, out: &mut String) {
    let Some(value_id) = typed_value.value else {
        out.push_str("NULL");
        return;
    };
    let Some(value) = graph.value(value_id) else {
        return;
    };
    match value {
        Value::Boolean(boolean_value) => {
            out.push_str(if *boolean_value { "true" } else { "false" })
        }
        Value::Int8(number) => push_i64_decimal(out, *number as i64),
        Value::Int16(number) => push_i64_decimal(out, *number as i64),
        Value::Int32(number) => push_i64_decimal(out, *number as i64),
        Value::Int64(number) => push_i64_decimal(out, *number),
        Value::UInt8(number) => push_decimal(out, *number as usize),
        Value::UInt16(number) => push_decimal(out, *number as usize),
        Value::UInt32(number) => push_decimal(out, *number as usize),
        Value::UInt64(number) => push_u64_decimal(out, *number),
        Value::Decimal128(v) => {
            let scale = decimal128_scale_of(graph, typed_value.data_type);
            push_decimal128_literal(out, *v, scale);
        }
        Value::Float32Bits(bits) => push_f32_literal(out, *bits),
        Value::Float64Bits(bits) => push_f64_literal(out, *bits),
        Value::Binary(bytes) => push_binary_literal(out, bytes.as_slice()),
        Value::Utf8(symbol) => {
            if let Some(text) = graph.symbols().get(*symbol) {
                out.push_str(text);
            }
        }
        Value::Date32(days) => {
            out.push_str("DATE '");
            push_date32_str(out, *days as i64);
            out.push_str("'");
        }
        Value::Date64(ms) => {
            let days = div_euclid_pos(*ms, 86_400_000);
            out.push_str("DATE '");
            push_date32_str(out, days);
            out.push_str("'");
        }
        Value::Time32(v) => {
            let unit = time32_unit_of(graph, typed_value.data_type);
            out.push_str("TIME '");
            push_time_str(out, *v as i64, unit);
            out.push_str("'");
        }
        Value::Time64(v) => {
            let unit = time64_unit_of(graph, typed_value.data_type);
            out.push_str("TIME '");
            push_time_str(out, *v, unit);
            out.push_str("'");
        }
        Value::Timestamp { value, display } => {
            if let Some(sym) = display
                && let Some(s) = graph.symbols().get(*sym)
            {
                out.push_str(s);
            } else {
                let (unit, is_ntz) = timestamp_unit_and_ntz_of(graph, typed_value.data_type);
                out.push_str(if is_ntz {
                    "TIMESTAMP_NTZ '"
                } else {
                    "TIMESTAMP '"
                });
                push_utc_timestamp_str(out, *value, unit);
                out.push_str("'");
            }
        }
        Value::IntervalYearMonth(months) => {
            push_interval_year_month_literal(out, *months);
        }
        Value::Duration(raw_val) => {
            push_duration_literal(graph, typed_value.data_type, *raw_val, out);
        }
        Value::IntervalDayTime { days, milliseconds } => {
            push_interval_day_time_literal(out, *days, *milliseconds);
        }
        _ => {}
    }
}

fn is_interval_literal_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(arg0) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::Literal(TypedValue {
        value: Some(val_id),
        ..
    }) = arg0.kind
    else {
        return false;
    };
    matches!(
        graph.value(val_id),
        Some(Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. } | Value::Duration(_))
    )
}

fn is_true_boolean_literal(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::Literal(tv) = expr.kind else {
        return false;
    };
    let Some(val_id) = tv.value else {
        return false;
    };
    matches!(graph.value(val_id), Some(Value::Boolean(true)))
}

fn push_interval_year_month_literal(out: &mut String, months: i32) {
    out.push_str("INTERVAL '");
    let total = months as i64;
    let abs = if total < 0 {
        out.push('-');
        total.unsigned_abs()
    } else {
        total as u64
    };
    let years = abs / 12;
    let rem_months = abs % 12;
    push_u64_decimal(out, years);
    out.push('-');
    push_u64_decimal(out, rem_months);
    out.push_str("' YEAR TO MONTH");
}

fn push_interval_fraction(out: &mut String, rem: u64, max_width: usize) {
    if rem == 0 {
        return;
    }
    out.push('.');
    let mut frac = rem;
    let mut width = max_width;
    #[expect(clippy::manual_is_multiple_of)]
    while width > 1 && frac % 10 == 0 {
        frac /= 10;
        width -= 1;
    }
    push_padded_u64(out, frac, width);
}

fn push_duration_literal(graph: &PlanGraph, data_type: DataTypeId, raw_val: i64, out: &mut String) {
    let micros = duration_micros_of(graph, data_type, raw_val);
    out.push_str("INTERVAL '");
    let abs = if micros < 0 {
        out.push('-');
        micros.unsigned_abs()
    } else {
        micros as u128
    };
    let total_secs = abs / 1_000_000;
    let rem_us = (abs % 1_000_000) as u64;
    let days = (total_secs / 86_400) as u64;
    let rem_day = total_secs % 86_400;
    let hours = (rem_day / 3_600) as u64;
    let mins = ((rem_day % 3_600) / 60) as u64;
    let secs = (rem_day % 60) as u64;
    push_u64_decimal(out, days);
    out.push(' ');
    push_padded_u64(out, hours, 2);
    out.push(':');
    push_padded_u64(out, mins, 2);
    out.push(':');
    push_padded_u64(out, secs, 2);
    push_interval_fraction(out, rem_us, 6);
    out.push_str("' DAY TO SECOND");
}

fn push_interval_day_time_literal(out: &mut String, days: i32, milliseconds: i32) {
    let total_ms = (days as i128) * 86_400_000 + (milliseconds as i128);
    out.push_str("INTERVAL '");
    let abs = if total_ms < 0 {
        out.push('-');
        total_ms.unsigned_abs()
    } else {
        total_ms as u128
    };
    let total_secs = abs / 1_000;
    let rem_ms = (abs % 1_000) as u64;
    let d = (total_secs / 86_400) as u64;
    let rem_day = total_secs % 86_400;
    let hours = (rem_day / 3_600) as u64;
    let mins = ((rem_day % 3_600) / 60) as u64;
    let secs = (rem_day % 60) as u64;
    push_u64_decimal(out, d);
    out.push(' ');
    push_padded_u64(out, hours, 2);
    out.push(':');
    push_padded_u64(out, mins, 2);
    out.push(':');
    push_padded_u64(out, secs, 2);
    push_interval_fraction(out, rem_ms, 3);
    out.push_str("' DAY TO SECOND");
}

fn push_padded_u64(target: &mut String, value: u64, width: usize) {
    let mut digits = Vec::new();
    let mut v = value;
    if v == 0 {
        digits.push(0usize);
    } else {
        while v > 0 {
            digits.push((v % 10) as usize);
            v /= 10;
        }
    }
    let mut pad = width.saturating_sub(digits.len());
    while pad > 0 {
        target.push('0');
        pad -= 1;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

fn push_date32_str(target: &mut String, days: i64) {
    // Howard Hinnant civil-from-days algorithm (proleptic Gregorian calendar).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    if year < 0 {
        target.push('-');
        push_padded_u64(target, year.unsigned_abs(), 4);
    } else {
        push_padded_u64(target, year as u64, 4);
    }
    target.push('-');
    push_padded_u64(target, m, 2);
    target.push('-');
    push_padded_u64(target, d, 2);
}

fn div_euclid_pos(a: i64, b: i64) -> i64 {
    let q = a / b;
    let r = a % b;
    if r < 0 { q - 1 } else { q }
}

fn rem_euclid_pos(a: i64, b: i64) -> i64 {
    let r = a % b;
    if r < 0 { r + b } else { r }
}

fn push_time_str(target: &mut String, value: i64, unit: TimeUnit) {
    let (scale, width): (i64, usize) = match unit {
        TimeUnit::Second => (1, 0),
        TimeUnit::Millisecond => (1_000, 3),
        TimeUnit::Microsecond => (1_000_000, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 9),
    };
    let secs = div_euclid_pos(value, scale);
    let frac = rem_euclid_pos(value, scale) as u64;
    let hh = (secs / 3600) as u64;
    let mm = ((secs % 3600) / 60) as u64;
    let ss = (secs % 60) as u64;
    push_padded_u64(target, hh, 2);
    target.push(':');
    push_padded_u64(target, mm, 2);
    target.push(':');
    push_padded_u64(target, ss, 2);
    if width > 0 && frac > 0 {
        push_interval_fraction(target, frac, width);
    }
}

fn push_utc_timestamp_str(target: &mut String, value: i64, unit: TimeUnit) {
    let (scale, width): (i64, usize) = match unit {
        TimeUnit::Second => (1, 0),
        TimeUnit::Millisecond => (1_000, 3),
        TimeUnit::Microsecond => (1_000_000, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 9),
    };
    let total_secs = div_euclid_pos(value, scale);
    let frac = rem_euclid_pos(value, scale) as u64;
    let days = div_euclid_pos(total_secs, 86_400);
    let sod = rem_euclid_pos(total_secs, 86_400);
    push_date32_str(target, days);
    target.push(' ');
    let hh = (sod / 3600) as u64;
    let mm = ((sod % 3600) / 60) as u64;
    let ss = (sod % 60) as u64;
    push_padded_u64(target, hh, 2);
    target.push(':');
    push_padded_u64(target, mm, 2);
    target.push(':');
    push_padded_u64(target, ss, 2);
    if width > 0 && frac > 0 {
        push_interval_fraction(target, frac, width);
    }
}

#[expect(clippy::single_char_add_str)]
fn push_decimal128_literal(target: &mut String, value: i128, scale: i8) {
    let neg = value < 0;
    let mut mag = value.unsigned_abs();
    let mut rev_digits = Vec::new();
    if mag == 0 {
        rev_digits.push(0usize);
    } else {
        while mag > 0 {
            rev_digits.push((mag % 10) as usize);
            mag /= 10;
        }
    }
    if neg {
        target.push_str("-");
    }
    let scale_usize = if scale > 0 { scale as usize } else { 0 };
    if scale_usize == 0 {
        let mut i = rev_digits.len();
        while i > 0 {
            i -= 1;
            target.push_str(decimal_digit_str(rev_digits[i]));
        }
    } else if scale_usize < rev_digits.len() {
        let int_len = rev_digits.len() - scale_usize;
        let mut i = rev_digits.len();
        let mut count = 0usize;
        while i > 0 {
            i -= 1;
            if count == int_len {
                target.push_str(".");
            }
            target.push_str(decimal_digit_str(rev_digits[i]));
            count += 1;
        }
    } else {
        target.push_str("0.");
        let mut zeros = scale_usize - rev_digits.len();
        while zeros > 0 {
            target.push_str("0");
            zeros -= 1;
        }
        let mut i = rev_digits.len();
        while i > 0 {
            i -= 1;
            target.push_str(decimal_digit_str(rev_digits[i]));
        }
    }
}

fn hex_nibble_str(n: u8) -> &'static str {
    match n & 0x0f {
        0 => "0",
        1 => "1",
        2 => "2",
        3 => "3",
        4 => "4",
        5 => "5",
        6 => "6",
        7 => "7",
        8 => "8",
        9 => "9",
        10 => "A",
        11 => "B",
        12 => "C",
        13 => "D",
        14 => "E",
        _ => "F",
    }
}

#[expect(clippy::single_char_add_str)]
fn push_binary_literal(target: &mut String, bytes: &[u8]) {
    target.push_str("X'");
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        target.push_str(hex_nibble_str(b >> 4));
        target.push_str(hex_nibble_str(b & 0x0f));
        i += 1;
    }
    target.push_str("'");
}

#[cfg(not(lean))]
fn format_spark_float_str(value: f64, is_f32: bool) -> String {
    if value.is_nan() {
        return String::from("NaN");
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            String::from("-Infinity")
        } else {
            String::from("Infinity")
        };
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            String::from("-0.0")
        } else {
            String::from("0.0")
        };
    }
    let abs = value.abs();
    if (1e-3..1e7).contains(&abs) {
        let s = if is_f32 {
            alloc::format!("{}", value as f32)
        } else {
            alloc::format!("{value}")
        };
        if s.contains('.') || s.contains('e') || s.contains('E') {
            s
        } else {
            alloc::format!("{s}.0")
        }
    } else {
        let s = if is_f32 {
            alloc::format!("{:E}", value as f32)
        } else {
            alloc::format!("{value:E}")
        };
        if let Some((mant, exp)) = s.split_once('E') {
            if mant.contains('.') {
                s
            } else {
                alloc::format!("{mant}.0E{exp}")
            }
        } else {
            s
        }
    }
}

#[cfg(not(lean))]
fn push_f32_literal(target: &mut String, bits: u32) {
    target.push_str(format_spark_float_str(f32::from_bits(bits) as f64, true).as_str());
}

#[cfg(lean)]
fn push_f32_literal(_target: &mut String, _bits: u32) {}

#[cfg(not(lean))]
fn push_f64_literal(target: &mut String, bits: u64) {
    target.push_str(format_spark_float_str(f64::from_bits(bits), false).as_str());
}

#[cfg(lean)]
fn push_f64_literal(_target: &mut String, _bits: u64) {}

#[expect(clippy::single_char_add_str)]
fn push_i64_decimal(target: &mut String, value: i64) {
    if value < 0 {
        target.push_str("-");
        let magnitude = value.unsigned_abs();
        push_u64_decimal(target, magnitude);
    } else {
        push_u64_decimal(target, value as u64);
    }
}

#[expect(clippy::single_char_add_str)]
fn push_u64_decimal(target: &mut String, mut value: u64) {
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

fn binary_op_display(operator: BinaryOperator) -> &'static str {
    match operator {
        BinaryOperator::Equal => " = ",
        BinaryOperator::NotEqual => " != ",
        BinaryOperator::LessThan => " < ",
        BinaryOperator::LessThanOrEqual => " <= ",
        BinaryOperator::GreaterThan => " > ",
        BinaryOperator::GreaterThanOrEqual => " >= ",
        BinaryOperator::Add => " + ",
        BinaryOperator::Subtract => " - ",
        BinaryOperator::Multiply => " * ",
        BinaryOperator::Divide => " / ",
        BinaryOperator::Modulo => " % ",
        BinaryOperator::And => " AND ",
        BinaryOperator::Or => " OR ",
        BinaryOperator::IsDistinctFrom => " IS DISTINCT FROM ",
        BinaryOperator::IsNotDistinctFrom => " IS NOT DISTINCT FROM ",
        BinaryOperator::BitwiseAnd => " & ",
        BinaryOperator::BitwiseOr => " | ",
        BinaryOperator::BitwiseXor => " ^ ",
        BinaryOperator::BitwiseShiftLeft => " << ",
        BinaryOperator::BitwiseShiftRight => " >> ",
        BinaryOperator::StringConcat => " || ",
        BinaryOperator::RegexMatch => " RLIKE ",
        BinaryOperator::RegexNotMatch => " NOT RLIKE ",
    }
}

fn infix_arithmetic_display(name: &str) -> Option<&'static str> {
    match name {
        "+" => Some(" + "),
        "-" => Some(" - "),
        "*" => Some(" * "),
        "/" => Some(" / "),
        "%" => Some(" % "),
        _ => None,
    }
}
