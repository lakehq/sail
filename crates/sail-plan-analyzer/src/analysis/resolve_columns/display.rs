// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, CastNaming, ColumnReference, DataType, DataTypeId, Deferred, ExpressionId,
    ExpressionKind, Field, FunctionCall, PlanGraph, RelationSchema, SymbolId, TimeUnit,
    TimestampZone, TypedValue, UnaryOperator, Value,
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

enum TypeFormatWork {
    Type(DataTypeId),
    ExitType(DataTypeId),
    FieldType(Field),
    Static(&'static str),
    Symbol(SymbolId),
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
        CastNaming::Cast => root,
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
                call.arguments.first().map(|arg| arg.expression)
            } else {
                None
            }
        }
        ExpressionKind::FunctionCall(call) if call.arguments.len() == 2 => {
            let raw_name = function_call_display_name(graph, call);
            if raw_name == "spark_cast_to_time" || raw_name == "spark_try_cast_to_time" {
                call.arguments.first().map(|arg| arg.expression)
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
                format_spark_sql_type(graph, type_id, &mut out);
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

fn time_literal_precision_arg(graph: &PlanGraph, call: &FunctionCall) -> Option<ExpressionId> {
    if call.arguments.len() != 3 {
        return None;
    }
    let raw_name = function_call_display_name(graph, call);
    if raw_name == "spark_cast_to_time"
        && let Some(first) = call.arguments.first()
    {
        Some(first.expression)
    } else {
        None
    }
}

fn time_cast_display_parts(
    graph: &PlanGraph,
    call: &FunctionCall,
) -> Option<(&'static str, ExpressionId, ExpressionId)> {
    if call.arguments.len() != 2 {
        return None;
    }
    let first = call.arguments.first()?;
    let second = call.arguments.get(1)?;
    let raw_name = function_call_display_name(graph, call);
    if raw_name == "spark_cast_to_time" {
        Some(("CAST(", first.expression, second.expression))
    } else if raw_name == "spark_try_cast_to_time" {
        Some(("TRY_CAST(", first.expression, second.expression))
    } else {
        None
    }
}

#[expect(clippy::single_char_add_str)]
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
    if let Some(expr_id) = time_literal_precision_arg(graph, call) {
        work.push(FormatWork::Expr(expr_id));
        return;
    }
    if let Some((prefix, expr_id, prec_id)) = time_cast_display_parts(graph, call) {
        work.push(FormatWork::Static("))"));
        work.push(FormatWork::Expr(prec_id));
        work.push(FormatWork::Static(" AS TIME("));
        work.push(FormatWork::Expr(expr_id));
        work.push(FormatWork::Static(prefix));
        return;
    }
    let raw_name = function_call_display_name(graph, call);
    if call.arguments.len() == 2
        && let Some(infix) = infix_arithmetic_display(raw_name)
    {
        out.push_str("(");
        work.push(FormatWork::Static(")"));
        work.push(FormatWork::Expr(call.arguments[1].expression));
        work.push(FormatWork::Static(infix));
        work.push(FormatWork::Expr(call.arguments[0].expression));
        return;
    }
    push_function_display_name(raw_name, out);
    out.push_str("(");
    work.push(FormatWork::Static(")"));
    if raw_name.eq_ignore_ascii_case("hmac") && call.arguments.len() == 2 {
        work.push(FormatWork::Static(", SHA-256"));
    }
    let mut i = call.arguments.len();
    while i > 0 {
        i -= 1;
        work.push(FormatWork::Expr(call.arguments[i].expression));
        if i > 0 {
            work.push(FormatWork::Static(", "));
        }
    }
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
        Value::Utf8(symbol) => {
            if let Some(text) = graph.symbols().get(*symbol) {
                out.push_str(text);
            }
        }
        Value::Time32(ticks) => {
            if let Some(DataType::Time32 { unit }) = graph.data_type(typed_value.data_type) {
                format_time_literal_name(*ticks as i64, *unit, out);
            }
        }
        Value::Time64(ticks) => {
            if let Some(DataType::Time64 { unit }) = graph.data_type(typed_value.data_type) {
                format_time_literal_name(*ticks, *unit, out);
            }
        }
        _ => {}
    }
}

fn push_two_digits(out: &mut String, value: u64) {
    out.push_str(decimal_digit_str(((value / 10) % 10) as usize));
    out.push_str(decimal_digit_str((value % 10) as usize));
}

#[expect(clippy::single_char_add_str)]
fn format_time_literal_name(ticks: i64, unit: TimeUnit, out: &mut String) {
    out.push_str("TIME '");
    if ticks < 0 {
        out.push_str("ERROR'");
        return;
    }
    let raw = ticks as u64;
    let (secs, frac, width): (u64, u64, usize) = match unit {
        TimeUnit::Second => (raw, 0, 0),
        TimeUnit::Millisecond => (raw / 1_000, raw % 1_000, 3),
        TimeUnit::Microsecond => (raw / 1_000_000, raw % 1_000_000, 6),
        TimeUnit::Nanosecond => (raw / 1_000_000_000, raw % 1_000_000_000, 9),
    };
    if secs >= 86_400 {
        out.push_str("ERROR'");
        return;
    }
    let hour = secs / 3_600;
    let minute = (secs % 3_600) / 60;
    let second = secs % 60;
    push_two_digits(out, hour);
    out.push_str(":");
    push_two_digits(out, minute);
    out.push_str(":");
    push_two_digits(out, second);
    if frac > 0 && width > 0 {
        let mut digits = vec![0usize; width];
        let mut rem = frac;
        let mut pos = width;
        while pos > 0 {
            pos -= 1;
            if let Some(slot) = digits.get_mut(pos) {
                *slot = (rem % 10) as usize;
            }
            rem /= 10;
        }
        let mut trimmed_len = width;
        while trimmed_len > 0 {
            if let Some(&d) = digits.get(trimmed_len - 1)
                && d == 0
            {
                trimmed_len -= 1;
            } else {
                break;
            }
        }
        if trimmed_len > 0 {
            out.push_str(".");
            let mut k = 0usize;
            while k < trimmed_len {
                if let Some(&d) = digits.get(k) {
                    out.push_str(decimal_digit_str(d));
                }
                k += 1;
            }
        }
    }
    out.push_str("'");
}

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

fn push_u8_decimal(out: &mut String, value: u8) {
    if value >= 100 {
        out.push_str(decimal_digit_str((value / 100) as usize));
        out.push_str(decimal_digit_str(((value / 10) % 10) as usize));
        out.push_str(decimal_digit_str((value % 10) as usize));
    } else if value >= 10 {
        out.push_str(decimal_digit_str((value / 10) as usize));
        out.push_str(decimal_digit_str((value % 10) as usize));
    } else {
        out.push_str(decimal_digit_str(value as usize));
    }
}

#[expect(clippy::single_char_add_str)]
fn push_i8_decimal(out: &mut String, value: i8) {
    if value < 0 {
        out.push_str("-");
        let magnitude = (-(value as i16)) as u8;
        push_u8_decimal(out, magnitude);
    } else {
        push_u8_decimal(out, value as u8);
    }
}

fn is_uuid_metadata_entry(graph: &PlanGraph, key: SymbolId, value: SymbolId) -> bool {
    let Some(key_text) = graph.symbols().get(key) else {
        return false;
    };
    if key_text != "ARROW:extension:name" {
        return false;
    }
    let Some(value_text) = graph.symbols().get(value) else {
        return false;
    };
    value_text == "arrow.uuid"
}

fn is_uuid_field_metadata(graph: &PlanGraph, field: &Field) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < field.metadata.entries.len() && !found {
        let key = field.metadata.entries[i].key;
        let value = field.metadata.entries[i].value;
        if is_uuid_metadata_entry(graph, key, value) {
            found = true;
        }
        i += 1;
    }
    found
}

#[expect(clippy::single_char_add_str)]
fn format_spark_sql_type(graph: &PlanGraph, type_id: DataTypeId, out: &mut String) {
    let mut work = Vec::new();
    let mut active = vec![false; graph.data_types().len()];
    work.push(TypeFormatWork::Type(type_id));
    while let Some(item) = work.pop() {
        match item {
            TypeFormatWork::ExitType(data_type_id) => {
                let idx = data_type_id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            TypeFormatWork::Static(text) => out.push_str(text),
            TypeFormatWork::Symbol(symbol) => {
                if let Some(text) = graph.symbols().get(symbol) {
                    out.push_str(text);
                }
            }
            TypeFormatWork::FieldType(field) => {
                if is_uuid_field_metadata(graph, &field) {
                    out.push_str("UUID");
                } else {
                    work.push(TypeFormatWork::Type(field.data_type));
                }
            }
            TypeFormatWork::Type(data_type_id) => {
                let idx = data_type_id.0 as usize;
                if idx >= active.len() || active[idx] {
                    continue;
                }
                let Some(data_type) = graph.data_type(data_type_id) else {
                    continue;
                };
                active[idx] = true;
                work.push(TypeFormatWork::ExitType(data_type_id));
                match data_type {
                    DataType::Null => out.push_str("VOID"),
                    DataType::Boolean => out.push_str("BOOLEAN"),
                    DataType::Int8 => out.push_str("TINYINT"),
                    DataType::Int16 => out.push_str("SMALLINT"),
                    DataType::Int32 => out.push_str("INT"),
                    DataType::Int64 => out.push_str("BIGINT"),
                    DataType::UInt8 => out.push_str("TINYINT"),
                    DataType::UInt16 => out.push_str("SMALLINT"),
                    DataType::UInt32 => out.push_str("INT"),
                    DataType::UInt64 => out.push_str("BIGINT"),
                    DataType::Float16 | DataType::Float32 => out.push_str("FLOAT"),
                    DataType::Float64 => out.push_str("DOUBLE"),
                    DataType::Decimal128 { precision, scale }
                    | DataType::Decimal256 { precision, scale } => {
                        out.push_str("DECIMAL(");
                        push_u8_decimal(out, *precision);
                        out.push_str(",");
                        push_i8_decimal(out, *scale);
                        out.push_str(")");
                    }
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                        out.push_str("STRING");
                    }
                    DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary { .. } => out.push_str("BINARY"),
                    DataType::Date32 | DataType::Date64 => out.push_str("DATE"),
                    DataType::Time32 { unit } | DataType::Time64 { unit } => match unit {
                        TimeUnit::Second => out.push_str("TIME(0)"),
                        TimeUnit::Millisecond => out.push_str("TIME(3)"),
                        TimeUnit::Microsecond => out.push_str("TIME(6)"),
                        TimeUnit::Nanosecond => out.push_str("TIME(9)"),
                    },
                    DataType::Timestamp { zone, .. } => match zone {
                        TimestampZone::Local | TimestampZone::Named(_) => {
                            out.push_str("TIMESTAMP");
                        }
                        TimestampZone::None => {
                            out.push_str("TIMESTAMP_NTZ");
                        }
                    },
                    DataType::List { item }
                    | DataType::LargeList { item }
                    | DataType::FixedSizeList { item, .. } => {
                        out.push_str("ARRAY<");
                        work.push(TypeFormatWork::Static(">"));
                        work.push(TypeFormatWork::FieldType(item.clone()));
                    }
                    DataType::Map { key, value, .. } => {
                        out.push_str("MAP<");
                        work.push(TypeFormatWork::Static(">"));
                        work.push(TypeFormatWork::FieldType(value.clone()));
                        work.push(TypeFormatWork::Static(","));
                        work.push(TypeFormatWork::FieldType(key.clone()));
                    }
                    DataType::Struct { fields } => {
                        out.push_str("STRUCT<");
                        work.push(TypeFormatWork::Static(">"));
                        let mut i = fields.len();
                        while i > 0 {
                            i -= 1;
                            let field = &fields[i];
                            work.push(TypeFormatWork::FieldType(field.clone()));
                            work.push(TypeFormatWork::Static(":"));
                            work.push(TypeFormatWork::Symbol(field.name));
                            if i > 0 {
                                work.push(TypeFormatWork::Static(","));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}
