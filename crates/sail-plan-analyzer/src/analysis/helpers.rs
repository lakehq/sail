// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::remap::{GraphIdMaps, remap_expression_kind};
use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, Expression, ExpressionComparePolicy, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, GroupingSetExpression, Origin, PlanGraph,
    RelationId, RelationKind, SortOrderExpression, SymbolId, WindowFrame, expressions_equal,
};

pub(crate) fn remap_mapped_exprs(
    exprs: &[ExpressionId],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    GraphIdMaps::expressions_only(mapped).expression_list(exprs, origin)
}

pub(crate) fn remap_mapped_opt_expr(
    expr: Option<ExpressionId>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    GraphIdMaps::expressions_only(mapped).opt_expression(expr, origin)
}

pub(crate) fn remap_mapped_sort_orders(
    orders: &[SortOrderExpression],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpression>> {
    GraphIdMaps::expressions_only(mapped).sort_orders(orders, origin)
}

pub(crate) fn remap_mapped_window_frame(
    frame: Option<WindowFrame>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<WindowFrame>> {
    GraphIdMaps::expressions_only(mapped).window_frame(frame, origin)
}

/// Rebuilds an `ExpressionKind` with all child `ExpressionId` values remapped through `mapped`.
pub(crate) fn rebuild_expression_with_mapped_children(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let rebuilt = remap_expression_kind(&kind, GraphIdMaps::expressions_only(mapped), origin)?;
    graph.add_expression(Expression::new(rebuilt, origin))
}

/// Rebuilds an `Expression` with mapped children while preserving `field` and `properties` on
/// already-bound `FunctionCall` nodes across multi-round command reanalysis.
pub(crate) fn rebuild_expression_preserving_bound_fn(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    field: Deferred<Field>,
    properties: Deferred<ExpressionProperties>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let is_bound_fn = match &kind {
        ExpressionKind::FunctionCall(call) => call.function.is_ready(),
        _ => false,
    };
    let keep_meta = is_bound_fn && field.is_ready() && properties.is_ready();
    let rebuilt_id = rebuild_expression_with_mapped_children(graph, kind, mapped, origin)?;
    if keep_meta && let Some(slot) = graph.expression_mut(rebuilt_id) {
        slot.field = field;
        slot.properties = properties;
    }
    Ok(rebuilt_id)
}

/// Checks whether every direct child `RelationId` of `kind` mapped to itself in `mapped`.
pub(crate) fn relation_inputs_unchanged(
    kind: &RelationKind,
    mapped: &[Option<RelationId>],
) -> bool {
    let mut children = Vec::new();
    kind.push_inputs(&mut children);
    let mut i = 0usize;
    let mut unchanged = true;
    while i < children.len() {
        let child = children[i];
        let idx = child.0 as usize;
        let same = if idx < mapped.len() {
            mapped_matches_relation(mapped[idx], child)
        } else {
            false
        };
        if !same {
            unchanged = false;
        }
        i += 1;
    }
    unchanged
}

/// Flattens a list of grouping expressions, expanding `ROLLUP`, `CUBE`, and `GROUPING SETS` while
/// preserving first occurrence, ordering, and whether each expression originated from a grouping
/// set.
pub(crate) fn flatten_grouping_expressions(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    policy: ExpressionComparePolicy,
) -> Vec<(ExpressionId, bool)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < grouping.len() {
        let expression_id = grouping[i];
        match grouping_set_clone(graph, expression_id) {
            Some(grouping_set) => {
                append_grouping_set_exprs(graph, &grouping_set, policy, &mut out);
            }
            None => {
                out.push((expression_id, false));
            }
        }
        i += 1;
    }
    out
}

pub(crate) fn grouping_set_clone(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<GroupingSetExpression> {
    let expression = graph.expression(id)?;
    let ExpressionKind::GroupingSet(grouping_set) = &expression.kind else {
        return None;
    };
    Some(grouping_set.clone())
}

fn mapped_matches_relation(entry: Option<RelationId>, child: RelationId) -> bool {
    match entry {
        Some(mapped) => mapped.0 == child.0,
        None => false,
    }
}

fn append_grouping_set_exprs(
    graph: &PlanGraph,
    grouping_set: &GroupingSetExpression,
    policy: ExpressionComparePolicy,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    match grouping_set {
        GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
            let mut j = 0usize;
            while j < items.len() {
                out.push((items[j], true));
                j += 1;
            }
        }
        GroupingSetExpression::GroupingSets(sets) => {
            let mut s = 0usize;
            while s < sets.len() {
                append_unique_grouping_exprs(graph, sets[s].as_slice(), policy, out);
                s += 1;
            }
        }
    }
}

fn append_unique_grouping_exprs(
    graph: &PlanGraph,
    set: &[ExpressionId],
    policy: ExpressionComparePolicy,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    let mut j = 0usize;
    while j < set.len() {
        let candidate = set[j];
        if !grouping_list_contains(graph, out.as_slice(), candidate, policy) {
            out.push((candidate, true));
        }
        j += 1;
    }
}

fn grouping_list_contains(
    graph: &PlanGraph,
    existing: &[(ExpressionId, bool)],
    target: ExpressionId,
    policy: ExpressionComparePolicy,
) -> bool {
    let mut i = 0usize;
    while i < existing.len() {
        if expressions_equal(graph, existing[i].0, target, policy) {
            return true;
        }
        i += 1;
    }
    false
}

fn helper_symbol_equals_bytes(graph: &PlanGraph, sym: SymbolId, target: &[u8]) -> bool {
    let Some(s) = graph.symbols().get(sym) else {
        return false;
    };
    s.as_bytes() == target
}

fn push_u8_decimal(out: &mut String, n: u8) {
    if n >= 100 {
        out.push_str(digit_str((n / 100) as usize));
        out.push_str(digit_str(((n / 10) % 10) as usize));
        out.push_str(digit_str((n % 10) as usize));
    } else if n >= 10 {
        out.push_str(digit_str((n / 10) as usize));
        out.push_str(digit_str((n % 10) as usize));
    } else {
        out.push_str(digit_str(n as usize));
    }
}

#[expect(clippy::single_char_add_str)]
fn push_i8_decimal(out: &mut String, n: i8) {
    if n < 0 {
        out.push_str("-");
        let abs = (-(n as i16)) as u8;
        push_u8_decimal(out, abs);
    } else {
        push_u8_decimal(out, n as u8);
    }
}

fn digit_str(d: usize) -> &'static str {
    match d {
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

enum TypeFormatWork {
    Type(DataTypeId),
    ExitType(DataTypeId),
    FieldType(Field),
    Static(&'static str),
    Symbol(SymbolId),
}

fn is_uuid_metadata_entry(graph: &PlanGraph, key: SymbolId, value: SymbolId) -> bool {
    helper_symbol_equals_bytes(graph, key, b"ARROW:extension:name")
        && helper_symbol_equals_bytes(graph, value, b"arrow.uuid")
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
pub(crate) fn format_spark_sql_type(graph: &PlanGraph, type_id: DataTypeId, out: &mut String) {
    let mut work: Vec<TypeFormatWork> = Vec::new();
    let mut active = vec![false; graph.data_types().len()];
    work.push(TypeFormatWork::Type(type_id));
    while let Some(item) = work.pop() {
        match item {
            TypeFormatWork::ExitType(dt_id) => {
                let idx = dt_id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            TypeFormatWork::Static(s) => out.push_str(s),
            TypeFormatWork::Symbol(sym) => {
                if let Some(s) = graph.symbols().get(sym) {
                    out.push_str(s);
                }
            }
            TypeFormatWork::FieldType(field) => {
                if is_uuid_field_metadata(graph, &field) {
                    out.push_str("UUID");
                } else {
                    work.push(TypeFormatWork::Type(field.data_type));
                }
            }
            TypeFormatWork::Type(dt_id) => {
                let idx = dt_id.0 as usize;
                if idx >= active.len() || active[idx] {
                    continue;
                }
                let Some(dt) = graph.data_type(dt_id) else {
                    continue;
                };
                active[idx] = true;
                work.push(TypeFormatWork::ExitType(dt_id));
                match dt {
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
                    DataType::Timestamp { zone, .. } => match zone {
                        sail_plan_core::graph::TimestampZone::Local
                        | sail_plan_core::graph::TimestampZone::Named(_) => {
                            out.push_str("TIMESTAMP");
                        }
                        sail_plan_core::graph::TimestampZone::None => {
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
                            let f = &fields[i];
                            work.push(TypeFormatWork::FieldType(f.clone()));
                            work.push(TypeFormatWork::Static(":"));
                            work.push(TypeFormatWork::Symbol(f.name));
                            if i > 0 {
                                work.push(TypeFormatWork::Static(","));
                            }
                        }
                    }
                    DataType::Interval { unit } => match unit {
                        sail_plan_core::graph::IntervalUnit::YearMonth => {
                            out.push_str("INTERVAL YEAR TO MONTH");
                        }
                        sail_plan_core::graph::IntervalUnit::DayTime => {
                            out.push_str("INTERVAL DAY TO SECOND");
                        }
                        sail_plan_core::graph::IntervalUnit::MonthDayNanosecond => {
                            out.push_str("INTERVAL");
                        }
                    },
                    _ => {}
                }
            }
        }
    }
}
