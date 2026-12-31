// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, ColumnReference, CommandId, CompactTableBuilder, Deferred,
    ExpressionId, ExpressionKind, Field, FunctionCall, Metadata, MetadataEntry, Origin, PlanGraph,
    RelationId, RelationKind, Schema, SourceOption, SurfaceRelationOp, SymbolId, UnresolvedColumn,
    Value,
};

use crate::runtime::{DecodedSourceOption, SourceSchemaDescriptor};

pub(super) fn build_source_schema_descriptor(
    graph: &PlanGraph,
    schema: &Schema,
) -> PlanResult<SourceSchemaDescriptor> {
    let mut builder = CompactTableBuilder::new(graph.data_types().len(), graph.values().len());
    let fields = copy_schema_fields(&mut builder, graph, schema.fields.as_slice())?;
    let entries = copy_schema_metadata(&mut builder, graph, schema.metadata.entries.as_slice())?;
    let (symbols, data_types, _) = builder.into_parts();
    Ok(SourceSchemaDescriptor {
        symbols,
        data_types,
        schema: Schema {
            fields,
            metadata: Metadata { entries },
        },
    })
}

pub(super) fn collect_metadata_column_references(graph: &PlanGraph) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    let has_sql_distinct = graph_has_sql_distinct(graph);
    let expression_count = graph.expressions().len();
    let mut index = 0usize;
    while index < expression_count {
        collect_one_expression_metadata_refs(
            graph,
            ExpressionId(index as u32),
            has_sql_distinct,
            &mut out,
        );
        index += 1;
    }
    out
}

fn relation_is_sql_distinct(kind: &RelationKind) -> bool {
    match kind {
        RelationKind::Distinct(distinct) => distinct.on_expressions.is_none(),
        RelationKind::SurfaceOp(SurfaceRelationOp::Deduplicate {
            all_columns_as_keys,
            column_names,
            ..
        }) => *all_columns_as_keys && column_names.is_empty(),
        _ => false,
    }
}

fn graph_has_sql_distinct(graph: &PlanGraph) -> bool {
    let relations = graph.relations();
    let mut i = 0usize;
    while i < relations.len() {
        if relation_is_sql_distinct(&relations[i].kind) {
            return true;
        }
        i += 1;
    }
    false
}

fn collect_one_expression_metadata_refs(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    has_sql_distinct: bool,
    out: &mut Vec<Vec<String>>,
) {
    let Some(expression) = graph.expression(expression_id) else {
        return;
    };
    match &expression.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(column)) => {
            if let Some(parts) = extract_metadata_column_parts(graph, column) {
                if has_sql_distinct {
                    push_distinct_metadata_prefixes(parts.as_slice(), out);
                }
                out.push(parts);
            }
        }
        ExpressionKind::IdentifierClause { expression } => {
            let inner = *expression;
            if let Some(text) = try_eval_utf8_const_for_metadata(graph, inner, 32) {
                let parts = split_identifier_parts_for_metadata(text.as_str());
                if parts_contain_underscore(parts.as_slice()) {
                    if has_sql_distinct {
                        push_distinct_metadata_prefixes(parts.as_slice(), out);
                    }
                    out.push(parts);
                }
            }
        }
        _ => {}
    }
}

fn push_distinct_metadata_prefixes(parts: &[String], out: &mut Vec<Vec<String>>) {
    let mut index = 0usize;
    while index + 1 < parts.len() {
        if starts_with_underscore(parts[index].as_str()) {
            out.push(parts[..index + 1].to_vec());
        }
        index += 1;
    }
}

fn parts_contain_underscore(parts: &[String]) -> bool {
    let mut i = 0usize;
    while i < parts.len() {
        if starts_with_underscore(parts[i].as_str()) {
            return true;
        }
        i += 1;
    }
    false
}

fn is_concat_call_for_metadata(graph: &PlanGraph, call: &FunctionCall) -> bool {
    match &call.function {
        Deferred::Pending(syntax) => {
            if syntax.name.len() != 1 {
                return false;
            }
            let Some(name) = graph.symbols().get(syntax.name[0]) else {
                return false;
            };
            name.eq_ignore_ascii_case("concat")
        }
        Deferred::Ready(function_id) => {
            let Some(function) = graph.resources().function(*function_id) else {
                return false;
            };
            let Some(name) = graph.symbols().get(function.key.name) else {
                return false;
            };
            name.eq_ignore_ascii_case("concat")
        }
    }
}

fn find_named_param_expression(
    named: &[(SymbolId, ExpressionId)],
    name: SymbolId,
) -> Option<ExpressionId> {
    let mut index = 0usize;
    while index < named.len() {
        if named[index].0 == name {
            return Some(named[index].1);
        }
        index += 1;
    }
    None
}

#[expect(clippy::collapsible_if)]
fn find_named_param_in_graph(graph: &PlanGraph, name: SymbolId) -> Option<ExpressionId> {
    let relations = graph.relations();
    let mut index = 0usize;
    while index < relations.len() {
        if let RelationKind::WithParameters(parameters) = &relations[index].kind {
            if let Some(expression_id) =
                find_named_param_expression(parameters.named.as_slice(), name)
            {
                return Some(expression_id);
            }
        }
        index += 1;
    }
    None
}

fn push_metadata_concat_args_rev(
    arguments: &[CallArgument],
    next_fuel: usize,
    stack: &mut Vec<(ExpressionId, usize)>,
) -> bool {
    let mut i = arguments.len();
    while i > 0 {
        i -= 1;
        if arguments[i].name.is_some() {
            return false;
        }
        stack.push((arguments[i].expression, next_fuel));
    }
    true
}

fn step_eval_utf8_const_for_metadata(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    fuel: usize,
    out: &mut String,
    stack: &mut Vec<(ExpressionId, usize)>,
) -> bool {
    if fuel == 0 {
        return false;
    }
    let Some(expression) = graph.expression(expression_id) else {
        return false;
    };
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => {
            let Some(value_id) = typed_value.value else {
                return false;
            };
            let Some(value) = graph.value(value_id) else {
                return false;
            };
            match value {
                Value::Utf8(symbol) => {
                    let Some(text) = graph.symbols().get(*symbol) else {
                        return false;
                    };
                    out.push_str(text);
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
            if !is_concat_call_for_metadata(graph, call) {
                return false;
            }
            push_metadata_concat_args_rev(call.arguments.as_slice(), fuel - 1, stack)
        }
        ExpressionKind::Placeholder { name } => {
            let Some(parameter_expression) = find_named_param_in_graph(graph, *name) else {
                return false;
            };
            stack.push((parameter_expression, fuel - 1));
            true
        }
        _ => false,
    }
}

fn try_eval_utf8_const_for_metadata(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    fuel: usize,
) -> Option<String> {
    let mut out = String::new();
    let mut stack = vec![(expression_id, fuel)];
    while let Some((current_id, current_fuel)) = stack.pop() {
        if !step_eval_utf8_const_for_metadata(graph, current_id, current_fuel, &mut out, &mut stack)
        {
            return None;
        }
    }
    Some(out)
}

fn ascii_printable_str_for_metadata(byte: u8) -> &'static str {
    match byte {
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

#[expect(
    clippy::manual_range_contains,
    clippy::needless_as_bytes,
    clippy::redundant_as_str
)]
fn split_identifier_parts_for_metadata(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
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
        return vec![String::from(text)];
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_backticks = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte == b'`' {
            if in_backticks && i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                current.push('`');
                i += 2;
                continue;
            }
            in_backticks = !in_backticks;
            i += 1;
            continue;
        }
        if byte == b'.' && !in_backticks {
            if !current.as_str().as_bytes().is_empty() {
                parts.push(current);
                current = String::new();
            }
            i += 1;
            continue;
        }
        if byte == b'"' {
            current.push('"');
        } else if byte >= 0x20 && byte <= 0x7E {
            current.push_str(ascii_printable_str_for_metadata(byte));
        }
        i += 1;
    }
    if !current.as_str().as_bytes().is_empty() {
        parts.push(current);
    }
    parts
}

pub(super) fn build_symbol_list(
    graph: &PlanGraph,
    symbols: &[SymbolId],
) -> PlanResult<Vec<String>> {
    let mut list = Vec::with_capacity(symbols.len());
    for &symbol in symbols {
        list.push(graph.require_symbol_owned(symbol, Origin::none())?);
    }
    Ok(list)
}

pub(super) fn build_options(
    graph: &PlanGraph,
    options: &[SourceOption],
) -> PlanResult<Vec<DecodedSourceOption>> {
    let mut built = Vec::with_capacity(options.len());
    for option in options {
        let key = graph.require_symbol_owned(option.key, Origin::none())?;
        let value = graph.require_symbol_owned(option.value, Origin::none())?;
        built.push(DecodedSourceOption { key, value });
    }
    Ok(built)
}

pub(super) fn resolve_optional_symbol(
    graph: &PlanGraph,
    symbol: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<Option<String>> {
    match symbol {
        Some(symbol) => Ok(Some(graph.require_symbol_owned(symbol, origin)?)),
        None => Ok(None),
    }
}

pub(super) fn relation_origin(graph: &PlanGraph, relation_id: RelationId) -> Origin {
    match graph.relation(relation_id) {
        Some(relation) => relation.origin,
        None => Origin::none(),
    }
}

pub(super) fn command_origin(graph: &PlanGraph, command_id: CommandId) -> Origin {
    match graph.command(command_id) {
        Some(command) => command.origin,
        None => Origin::none(),
    }
}

fn copy_schema_fields(
    builder: &mut CompactTableBuilder,
    graph: &PlanGraph,
    fields: &[Field],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        out.push(builder.copy_field(graph.symbols(), graph.data_types(), field)?);
    }
    Ok(out)
}

fn copy_schema_metadata(
    builder: &mut CompactTableBuilder,
    graph: &PlanGraph,
    entries: &[MetadataEntry],
) -> PlanResult<Vec<MetadataEntry>> {
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        out.push(MetadataEntry {
            key: builder.copy_symbol(graph.symbols(), entry.key)?,
            value: builder.copy_symbol(graph.symbols(), entry.value)?,
        });
    }
    Ok(out)
}

fn extract_metadata_column_parts(
    graph: &PlanGraph,
    column: &UnresolvedColumn,
) -> Option<Vec<String>> {
    let (mut parts, qualifier_is_metadata) =
        collect_qualifier_metadata_parts(graph, column.qualifier.as_slice())?;
    let name_text = graph.symbols().get(column.name)?;
    let name_is_metadata = starts_with_underscore(name_text);
    let is_metadata = column.is_metadata_column || qualifier_is_metadata || name_is_metadata;
    if !is_metadata {
        return None;
    }
    parts.push(String::from(name_text));
    Some(parts)
}

fn collect_qualifier_metadata_parts(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
) -> Option<(Vec<String>, bool)> {
    let mut parts = Vec::with_capacity(qualifier.len() + 1);
    let mut has_underscore = false;
    for &qualifier_symbol in qualifier {
        let part = graph.symbols().get(qualifier_symbol)?;
        if starts_with_underscore(part) {
            has_underscore = true;
        }
        parts.push(String::from(part));
    }
    Some((parts, has_underscore))
}

fn starts_with_underscore(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        false
    } else {
        bytes[0] == b'_'
    }
}
