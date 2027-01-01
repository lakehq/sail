// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CastExpression, CastNaming, DataType, DataTypeId, Deferred, Expression, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, Metadata, Origin, PlanGraph, SymbolId, TimeUnit,
    TimestampZone,
};

pub(crate) fn expression_data_type(graph: &PlanGraph, id: ExpressionId) -> PlanResult<DataType> {
    let expression = graph.require_expression(id, Origin::none())?;
    let Some(field) = expression.field.as_ready() else {
        return Err(PlanError::InvalidStorage {
            origin: expression.origin,
        });
    };
    let Some(data_type) = graph.data_type(field.data_type) else {
        return Err(PlanError::InvalidIndex {
            origin: expression.origin,
        });
    };
    Ok(data_type.clone())
}

pub(crate) fn wrap_cast(
    graph: &mut PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (child_field, child_properties) =
        graph.require_expression_field_and_properties(child, origin)?;
    let child_data_type = child_field.data_type;
    let child_nullable = child_field.nullable;
    if child_data_type == target_type {
        return Ok(child);
    }
    let nullable = child_nullable || cast_may_produce_null(graph, child_data_type, target_type);
    let properties = ExpressionProperties {
        volatile: child_properties.volatile,
        fallible: child_properties.fallible || graph.context().semantic.ansi_mode,
        constant: child_properties.constant,
    };
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: child,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field {
            name: default_name,
            data_type: target_type,
            nullable,
            metadata: Metadata::empty(),
        }),
        properties: Deferred::Ready(properties),
        origin,
    })
}

fn signed_int_widening_rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        _ => None,
    }
}

fn is_scalar_utf8_widening_source(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
    )
}

pub(crate) fn is_infallible_widening_cast(
    graph: &PlanGraph,
    from: DataTypeId,
    to: DataTypeId,
) -> bool {
    if from == to {
        return true;
    }
    let Some(source) = graph.data_type(from) else {
        return false;
    };
    let Some(target) = graph.data_type(to) else {
        return false;
    };
    if matches!(source, DataType::Null) {
        return true;
    }
    if let (Some(src_rank), Some(dst_rank)) = (
        signed_int_widening_rank(source),
        signed_int_widening_rank(target),
    ) && dst_rank > src_rank
    {
        return true;
    }
    let float32_to_64 = matches!(source, DataType::Float32) && matches!(target, DataType::Float64);
    if float32_to_64 {
        return true;
    }
    is_utf8_data_type(target) && is_scalar_utf8_widening_source(source)
}

pub(crate) fn is_integer_type(graph: &PlanGraph, id: DataTypeId) -> bool {
    matches!(
        graph.data_type(id),
        Some(
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    )
}

pub(crate) fn is_temporal_or_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32
            | DataType::Date64
            | DataType::Time32 { .. }
            | DataType::Time64 { .. }
            | DataType::Timestamp { .. }
            | DataType::Duration { .. }
            | DataType::Interval { .. }
    )
}

pub(crate) fn find_common_type(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    find_common_type_with_mode(graph, left, right, false)
}

pub(crate) fn find_comparison_type(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    find_common_type_with_mode(graph, left, right, true)
}

fn cast_may_produce_null(graph: &PlanGraph, from: DataTypeId, to: DataTypeId) -> bool {
    let Some(from_data_type) = graph.data_type(from) else {
        return false;
    };
    let Some(to_data_type) = graph.data_type(to) else {
        return false;
    };
    matches!(
        from_data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && !matches!(
        to_data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

struct FieldTemplate {
    name: SymbolId,
    nullable: bool,
    metadata: Metadata,
}

enum WidenTask {
    TypePair {
        left: DataTypeId,
        right: DataTypeId,
    },
    FinishList {
        item: FieldTemplate,
    },
    FinishLargeList {
        item: FieldTemplate,
    },
    FinishMap {
        entry_name: SymbolId,
        key: FieldTemplate,
        value: FieldTemplate,
        keys_sorted: bool,
    },
    FinishStruct {
        fields: Vec<FieldTemplate>,
    },
}

fn find_common_type_with_mode(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
    comparison: bool,
) -> PlanResult<Option<DataTypeId>> {
    let mut work = vec![WidenTask::TypePair { left, right }];
    let mut results = Vec::new();

    while let Some(task) = work.pop() {
        match task {
            WidenTask::TypePair { left, right } => {
                if let Some(scalar) =
                    find_common_scalar_type_with_mode(graph, left, right, comparison)?
                {
                    results.push(scalar);
                    continue;
                }
                let Some(left_data_type) = graph.data_type(left).cloned() else {
                    return Ok(None);
                };
                let Some(right_data_type) = graph.data_type(right).cloned() else {
                    return Ok(None);
                };
                if !push_container_widen_tasks(&left_data_type, &right_data_type, &mut work) {
                    return Ok(None);
                }
            }
            WidenTask::FinishList { item } => {
                let Some(item_data_type) = results.pop() else {
                    return Ok(None);
                };
                let id = graph.add_data_type(DataType::List {
                    item: Field {
                        name: item.name,
                        data_type: item_data_type,
                        nullable: item.nullable,
                        metadata: item.metadata,
                    },
                })?;
                results.push(id);
            }
            WidenTask::FinishLargeList { item } => {
                let Some(item_data_type) = results.pop() else {
                    return Ok(None);
                };
                let id = graph.add_data_type(DataType::LargeList {
                    item: Field {
                        name: item.name,
                        data_type: item_data_type,
                        nullable: item.nullable,
                        metadata: item.metadata,
                    },
                })?;
                results.push(id);
            }
            WidenTask::FinishMap {
                entry_name,
                key,
                value,
                keys_sorted,
            } => {
                let Some(value_data_type) = results.pop() else {
                    return Ok(None);
                };
                let Some(key_data_type) = results.pop() else {
                    return Ok(None);
                };
                let id = graph.add_data_type(DataType::Map {
                    entry_name,
                    key: Field {
                        name: key.name,
                        data_type: key_data_type,
                        nullable: key.nullable,
                        metadata: key.metadata,
                    },
                    value: Field {
                        name: value.name,
                        data_type: value_data_type,
                        nullable: value.nullable,
                        metadata: value.metadata,
                    },
                    keys_sorted,
                })?;
                results.push(id);
            }
            WidenTask::FinishStruct { fields } => {
                let count = fields.len();
                if results.len() < count {
                    return Ok(None);
                }
                let start = results.len() - count;
                let mut merged = Vec::with_capacity(count);
                let mut i = 0usize;
                #[expect(clippy::explicit_counter_loop)]
                for template in fields {
                    merged.push(Field {
                        name: template.name,
                        data_type: results[start + i],
                        nullable: template.nullable,
                        metadata: template.metadata,
                    });
                    i += 1;
                }
                results.truncate(start);
                let id = graph.add_data_type(DataType::Struct { fields: merged })?;
                results.push(id);
            }
        }
    }

    Ok(results.pop())
}

fn find_common_scalar_type_with_mode(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
    comparison: bool,
) -> PlanResult<Option<DataTypeId>> {
    if left == right {
        return Ok(Some(left));
    }
    let Some(left_data_type) = graph.data_type(left).cloned() else {
        return Ok(None);
    };
    let Some(right_data_type) = graph.data_type(right).cloned() else {
        return Ok(None);
    };
    if left_data_type == DataType::Null {
        return Ok(Some(right));
    }
    if right_data_type == DataType::Null {
        return Ok(Some(left));
    }
    let ansi_mode = graph.context().semantic.ansi_mode;
    let common = if let Some(data_type) = widen_string(&left_data_type, &right_data_type) {
        Some(data_type)
    } else if let Some(data_type) = widen_numeric(&left_data_type, &right_data_type, ansi_mode) {
        Some(data_type)
    } else if comparison {
        widen_comparison_spark_compatible(&left_data_type, &right_data_type, ansi_mode)
    } else {
        widen_spark_compatible(&left_data_type, &right_data_type, ansi_mode)
    };
    match common {
        Some(data_type) => Ok(Some(graph.add_data_type(data_type)?)),
        None => Ok(None),
    }
}

fn push_container_widen_tasks(
    left: &DataType,
    right: &DataType,
    work: &mut Vec<WidenTask>,
) -> bool {
    if let Some(left_item) = left.as_list_item() {
        let Some(right_item) = right.as_list_item() else {
            return false;
        };
        work.push(WidenTask::FinishList {
            item: FieldTemplate {
                name: left_item.name,
                nullable: left_item.nullable || right_item.nullable,
                metadata: left_item.metadata.clone(),
            },
        });
        work.push(WidenTask::TypePair {
            left: left_item.data_type,
            right: right_item.data_type,
        });
        return true;
    }
    if let Some(left_item) = left.as_large_list_item() {
        let Some(right_item) = right.as_large_list_item() else {
            return false;
        };
        work.push(WidenTask::FinishLargeList {
            item: FieldTemplate {
                name: left_item.name,
                nullable: left_item.nullable || right_item.nullable,
                metadata: left_item.metadata.clone(),
            },
        });
        work.push(WidenTask::TypePair {
            left: left_item.data_type,
            right: right_item.data_type,
        });
        return true;
    }
    if let Some(left_fields) = left.as_struct_fields() {
        let Some(right_fields) = right.as_struct_fields() else {
            return false;
        };
        if left_fields.len() != right_fields.len() {
            return false;
        }
        let len = left_fields.len();
        let mut templates = Vec::with_capacity(len);
        let mut i = 0usize;
        while i < len {
            templates.push(FieldTemplate {
                name: left_fields[i].name,
                nullable: left_fields[i].nullable || right_fields[i].nullable,
                metadata: left_fields[i].metadata.clone(),
            });
            i += 1;
        }
        work.push(WidenTask::FinishStruct { fields: templates });
        let mut j = len;
        while j > 0 {
            j -= 1;
            work.push(WidenTask::TypePair {
                left: left_fields[j].data_type,
                right: right_fields[j].data_type,
            });
        }
        return true;
    }
    if let Some((left_entry, left_key, left_value, left_sorted)) = left.as_map() {
        let Some((_, right_key, right_value, right_sorted)) = right.as_map() else {
            return false;
        };
        work.push(WidenTask::FinishMap {
            entry_name: left_entry,
            key: FieldTemplate {
                name: left_key.name,
                nullable: left_key.nullable || right_key.nullable,
                metadata: left_key.metadata.clone(),
            },
            value: FieldTemplate {
                name: left_value.name,
                nullable: left_value.nullable || right_value.nullable,
                metadata: left_value.metadata.clone(),
            },
            keys_sorted: left_sorted && right_sorted,
        });
        work.push(WidenTask::TypePair {
            left: left_value.data_type,
            right: right_value.data_type,
        });
        work.push(WidenTask::TypePair {
            left: left_key.data_type,
            right: right_key.data_type,
        });
        return true;
    }
    false
}

#[derive(Clone, Copy)]
enum StringBinaryKind {
    Utf8,
    LargeUtf8,
    Utf8View,
    Binary,
    LargeBinary,
    BinaryView,
    Other,
}

fn classify_string_binary(data_type: &DataType) -> StringBinaryKind {
    match data_type {
        DataType::Utf8 => StringBinaryKind::Utf8,
        DataType::LargeUtf8 => StringBinaryKind::LargeUtf8,
        DataType::Utf8View => StringBinaryKind::Utf8View,
        DataType::Binary => StringBinaryKind::Binary,
        DataType::LargeBinary => StringBinaryKind::LargeBinary,
        DataType::BinaryView => StringBinaryKind::BinaryView,
        _ => StringBinaryKind::Other,
    }
}

fn widen_string(left: &DataType, right: &DataType) -> Option<DataType> {
    match (classify_string_binary(left), classify_string_binary(right)) {
        (StringBinaryKind::Utf8, StringBinaryKind::Utf8View)
        | (StringBinaryKind::Utf8View, StringBinaryKind::Utf8)
        | (StringBinaryKind::Utf8View, StringBinaryKind::LargeUtf8)
        | (StringBinaryKind::LargeUtf8, StringBinaryKind::Utf8View) => Some(DataType::Utf8View),
        (StringBinaryKind::Utf8, StringBinaryKind::LargeUtf8)
        | (StringBinaryKind::LargeUtf8, StringBinaryKind::Utf8) => Some(DataType::LargeUtf8),
        (StringBinaryKind::Binary, StringBinaryKind::LargeBinary)
        | (StringBinaryKind::LargeBinary, StringBinaryKind::Binary) => Some(DataType::LargeBinary),
        (StringBinaryKind::Binary, StringBinaryKind::BinaryView)
        | (StringBinaryKind::BinaryView, StringBinaryKind::Binary) => Some(DataType::BinaryView),
        _ => None,
    }
}

fn numeric_rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        DataType::UInt8 => Some(2),
        DataType::UInt16 => Some(3),
        DataType::UInt32 => Some(4),
        DataType::UInt64 => Some(5),
        DataType::Float16 | DataType::Float32 => Some(6),
        DataType::Float64 => Some(7),
        _ => None,
    }
}

fn decimal_precision_scale(data_type: &DataType) -> Option<(u8, i8, bool)> {
    match data_type {
        DataType::Decimal128 { precision, scale } => Some((*precision, *scale, false)),
        DataType::Decimal256 { precision, scale } => Some((*precision, *scale, true)),
        _ => None,
    }
}

fn integer_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

#[expect(clippy::manual_clamp)]
fn widen_decimal_pair(
    left_precision: u8,
    left_scale: i8,
    right_precision: u8,
    right_scale: i8,
    is_256: bool,
) -> DataType {
    let scale = if left_scale >= right_scale {
        left_scale
    } else {
        right_scale
    };
    let left_integer_digits = (left_precision as i16) - (left_scale as i16);
    let right_integer_digits = (right_precision as i16) - (right_scale as i16);
    let max_integer_digits = if left_integer_digits >= right_integer_digits {
        left_integer_digits
    } else {
        right_integer_digits
    };
    let raw_precision = max_integer_digits + (scale as i16);
    if is_256 {
        let precision = if raw_precision < 1 {
            1
        } else if raw_precision > 76 {
            76
        } else {
            raw_precision
        } as u8;
        DataType::Decimal256 { precision, scale }
    } else {
        let precision = if raw_precision < 1 {
            1
        } else if raw_precision > 38 {
            38
        } else {
            raw_precision
        } as u8;
        DataType::Decimal128 { precision, scale }
    }
}

fn is_float_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

fn widen_decimal_with_numeric(
    left: &DataType,
    right: &DataType,
    left_decimal: Option<(u8, i8, bool)>,
    right_decimal: Option<(u8, i8, bool)>,
) -> DataType {
    let any_float = is_float_type(left) || is_float_type(right);
    if any_float {
        return DataType::Float64;
    }
    if let (Some((left_p, left_s, left_wide)), Some(right_p)) =
        (left_decimal, integer_decimal_precision(right))
    {
        return widen_decimal_pair(left_p, left_s, right_p, 0, left_wide);
    }
    if let (Some(left_p), Some((right_p, right_s, right_wide))) =
        (integer_decimal_precision(left), right_decimal)
    {
        return widen_decimal_pair(left_p, 0, right_p, right_s, right_wide);
    }
    DataType::Decimal128 {
        precision: 38,
        scale: 10,
    }
}

fn try_widen_decimal_pair(
    left_decimal: Option<(u8, i8, bool)>,
    right_decimal: Option<(u8, i8, bool)>,
) -> Option<DataType> {
    let (left_p, left_s, left_wide) = left_decimal?;
    let (right_p, right_s, right_wide) = right_decimal?;
    Some(widen_decimal_pair(
        left_p,
        left_s,
        right_p,
        right_s,
        left_wide || right_wide,
    ))
}

fn widen_numeric(left: &DataType, right: &DataType, ansi_mode: bool) -> Option<DataType> {
    let left_decimal = decimal_precision_scale(left);
    let right_decimal = decimal_precision_scale(right);
    if let Some(widened) = try_widen_decimal_pair(left_decimal, right_decimal) {
        return Some(widened);
    }
    let left_rank = numeric_rank(left);
    let right_rank = numeric_rank(right);
    let decimal_with_numeric = (left_decimal.is_some() && right_rank.is_some())
        || (right_decimal.is_some() && left_rank.is_some());
    if decimal_with_numeric {
        return Some(widen_decimal_with_numeric(
            left,
            right,
            left_decimal,
            right_decimal,
        ));
    }
    let int_with_float32 = ansi_mode
        && ((is_integer_data_type(left) && *right == DataType::Float32)
            || (is_integer_data_type(right) && *left == DataType::Float32));
    if int_with_float32 {
        return Some(DataType::Float64);
    }
    let left_rank = left_rank?;
    let right_rank = right_rank?;
    let max_rank = if left_rank >= right_rank {
        left_rank
    } else {
        right_rank
    };
    match max_rank {
        1 => Some(DataType::Int8),
        2 => Some(DataType::Int16),
        3 => Some(DataType::Int32),
        4 | 5 => Some(DataType::Int64),
        6 => Some(DataType::Float32),
        7 => Some(DataType::Float64),
        _ => None,
    }
}

fn time_unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 2,
        TimeUnit::Microsecond => 3,
        TimeUnit::Nanosecond => 4,
    }
}

fn max_time_unit(left: TimeUnit, right: TimeUnit) -> TimeUnit {
    if time_unit_rank(left) >= time_unit_rank(right) {
        left
    } else {
        right
    }
}

fn is_integer_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_numeric_data_type(data_type: &DataType) -> bool {
    is_integer_data_type(data_type)
        || matches!(
            data_type,
            DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128 { .. }
                | DataType::Decimal256 { .. }
        )
}

fn widen_comparison_spark_compatible(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    if (is_utf8_data_type(left) && is_date_data_type(right))
        || (is_date_data_type(left) && is_utf8_data_type(right))
    {
        return Some(DataType::Date32);
    }
    widen_spark_compatible(left, right, ansi_mode)
}

fn is_utf8_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_date_data_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

fn extract_time_unit(data_type: &DataType) -> Option<TimeUnit> {
    match data_type {
        DataType::Time32 { unit } | DataType::Time64 { unit } => Some(*unit),
        _ => None,
    }
}

fn time_type_for_unit(unit: TimeUnit) -> DataType {
    match unit {
        TimeUnit::Second | TimeUnit::Millisecond => DataType::Time32 { unit },
        TimeUnit::Microsecond | TimeUnit::Nanosecond => DataType::Time64 { unit },
    }
}

fn try_widen_time_pair(left: Option<TimeUnit>, right: Option<TimeUnit>) -> Option<DataType> {
    let left_unit = left?;
    let right_unit = right?;
    Some(time_type_for_unit(max_time_unit(left_unit, right_unit)))
}

fn extract_timestamp_parts(data_type: &DataType) -> Option<(TimeUnit, TimestampZone)> {
    match data_type {
        DataType::Timestamp { unit, zone } => Some((*unit, *zone)),
        _ => None,
    }
}

fn normalize_timestamp_zone(zone: TimestampZone) -> TimestampZone {
    if zone == TimestampZone::None {
        TimestampZone::None
    } else {
        TimestampZone::Local
    }
}

fn widen_utf8_with_other(other: &DataType, ansi_mode: bool) -> DataType {
    if !ansi_mode {
        return DataType::Utf8;
    }
    if is_integer_data_type(other) {
        return DataType::Int64;
    }
    if is_numeric_data_type(other) {
        return DataType::Float64;
    }
    if matches!(other, DataType::Boolean) {
        return DataType::Boolean;
    }
    if is_date_data_type(other) {
        return DataType::Date32;
    }
    if let Some((_, zone)) = extract_timestamp_parts(other) {
        return DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: normalize_timestamp_zone(zone),
        };
    }
    if let Some(unit) = extract_time_unit(other) {
        return time_type_for_unit(unit);
    }
    DataType::Utf8
}

fn try_widen_timestamp_pair(
    left_timestamp: Option<(TimeUnit, TimestampZone)>,
    right_timestamp: Option<(TimeUnit, TimestampZone)>,
) -> Option<DataType> {
    let (left_unit, left_zone) = left_timestamp?;
    let (right_unit, right_zone) = right_timestamp?;
    let unit = max_time_unit(left_unit, right_unit);
    let zone = if left_zone == right_zone {
        left_zone
    } else {
        TimestampZone::Local
    };
    Some(DataType::Timestamp { unit, zone })
}

fn try_widen_date_and_timestamp(
    is_date: bool,
    timestamp: Option<(TimeUnit, TimestampZone)>,
) -> Option<DataType> {
    if !is_date {
        return None;
    }
    let (unit, zone) = timestamp?;
    Some(DataType::Timestamp {
        unit,
        zone: normalize_timestamp_zone(zone),
    })
}

fn widen_spark_compatible(left: &DataType, right: &DataType, ansi_mode: bool) -> Option<DataType> {
    let left_time = extract_time_unit(left);
    let right_time = extract_time_unit(right);
    if let Some(widened) = try_widen_time_pair(left_time, right_time) {
        return Some(widened);
    }
    let left_timestamp = extract_timestamp_parts(left);
    let right_timestamp = extract_timestamp_parts(right);
    if let Some(widened) = try_widen_timestamp_pair(left_timestamp, right_timestamp) {
        return Some(widened);
    }
    let left_date = is_date_data_type(left);
    let right_date = is_date_data_type(right);
    if let Some(widened) = try_widen_date_and_timestamp(left_date, right_timestamp) {
        return Some(widened);
    }
    if let Some(widened) = try_widen_date_and_timestamp(right_date, left_timestamp) {
        return Some(widened);
    }
    let distinct_dates = left_date && right_date && left != right;
    if distinct_dates {
        return Some(DataType::Date32);
    }
    if is_utf8_data_type(left) {
        return Some(widen_utf8_with_other(right, ansi_mode));
    }
    if is_utf8_data_type(right) {
        return Some(widen_utf8_with_other(left, ansi_mode));
    }
    None
}
