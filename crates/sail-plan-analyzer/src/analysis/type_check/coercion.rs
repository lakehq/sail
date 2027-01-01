// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CastExpression, CastNaming, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Field, Metadata, Origin, PlanGraph,
    SymbolId, TimeUnit, TimestampZone,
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
    wrap_cast_with_naming(
        graph,
        child,
        target_type,
        default_name,
        CastNaming::Cast,
        origin,
    )
}

pub(crate) fn wrap_cast_with_naming(
    graph: &mut PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
    default_name: SymbolId,
    naming: CastNaming,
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
            naming,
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

fn signed_int_decimal_digits(dt: &DataType) -> Option<i32> {
    match dt {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    }
}

fn decimal_prec_scale_is256(dt: &DataType) -> Option<(u8, i8, bool)> {
    match dt {
        DataType::Decimal128 { precision, scale } => Some((*precision, *scale, false)),
        DataType::Decimal256 { precision, scale } => Some((*precision, *scale, true)),
        _ => None,
    }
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
    if is_utf8_data_type(target) && is_scalar_utf8_widening_source(source) {
        return true;
    }
    if matches!(source, DataType::Date32) && matches!(target, DataType::Timestamp { .. }) {
        return true;
    }
    if matches!(target, DataType::Float64)
        && (signed_int_widening_rank(source).is_some()
            || matches!(
                source,
                DataType::Float32 | DataType::Decimal128 { .. } | DataType::Decimal256 { .. }
            ))
    {
        return true;
    }
    if matches!(target, DataType::Float32) && signed_int_widening_rank(source).is_some() {
        return true;
    }
    if let (Some(src_rank), Some(dst_rank)) = (
        signed_int_widening_rank(source),
        signed_int_widening_rank(target),
    ) {
        return dst_rank > src_rank;
    }
    if let Some((p2, s2, d256)) = decimal_prec_scale_is256(target) {
        if let Some((p1, s1, s256)) = decimal_prec_scale_is256(source) {
            if s256 && !d256 {
                return false;
            }
            let extra = if s2 < s1 { 1 } else { 0 };
            return (p2 as i32 - s2 as i32) >= (p1 as i32 - s1 as i32) + extra;
        }
        if let Some(req_digits) = signed_int_decimal_digits(source) {
            return s2 >= 0 && (p2 as i32 - s2 as i32) >= req_digits;
        }
    }
    false
}

pub(crate) fn is_non_ansi_non_null_cast(
    graph: &PlanGraph,
    from: DataTypeId,
    to: DataTypeId,
) -> bool {
    let Some(src) = graph.data_type(from) else {
        return false;
    };
    let Some(dst) = graph.data_type(to) else {
        return false;
    };
    is_integer_data_type(src) && is_integer_data_type(dst)
}

pub(crate) fn is_force_nullable_cast(graph: &PlanGraph, from: DataTypeId, to: DataTypeId) -> bool {
    let Some(src) = graph.data_type(from) else {
        return false;
    };
    let Some(dst) = graph.data_type(to) else {
        return false;
    };
    if is_utf8_data_type(src)
        && matches!(
            dst,
            DataType::Timestamp { .. } | DataType::Date32 | DataType::Date64
        )
    {
        return true;
    }
    matches!(
        src,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    ) && matches!(
        dst,
        DataType::Decimal128 { .. } | DataType::Decimal256 { .. }
    )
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
    let require_struct_names = !same_comparison_type(graph, left, right);
    if require_struct_names
        && !struct_comparison_names_compatible(
            graph,
            left,
            right,
            graph.context().semantic.case_sensitive,
        )
    {
        return Ok(None);
    }
    find_common_type_with_mode(graph, left, right, true)
}

pub(crate) fn find_binary_comparison_type(
    graph: &mut PlanGraph,
    operator: BinaryOperator,
    left: DataTypeId,
    right: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    if left == right {
        return Ok(Some(left));
    }
    let Some(left_dt) = graph.data_type(left).cloned() else {
        return Ok(None);
    };
    let Some(right_dt) = graph.data_type(right).cloned() else {
        return Ok(None);
    };
    let ansi_mode = graph.context().semantic.ansi_mode;
    let legacy_dt_to_str = graph
        .context()
        .semantic
        .legacy_type_coercion_datetime_to_string;
    let is_ordering = matches!(
        operator,
        BinaryOperator::LessThan
            | BinaryOperator::LessThanOrEqual
            | BinaryOperator::GreaterThan
            | BinaryOperator::GreaterThanOrEqual
    );
    if !ansi_mode && legacy_dt_to_str && is_ordering {
        let left_is_date_or_ltz = is_date_data_type(&left_dt)
            || matches!(
                extract_timestamp_parts(&left_dt),
                Some((_, zone)) if zone != TimestampZone::None
            );
        let right_is_date_or_ltz = is_date_data_type(&right_dt)
            || matches!(
                extract_timestamp_parts(&right_dt),
                Some((_, zone)) if zone != TimestampZone::None
            );
        if (left_is_date_or_ltz && is_utf8_data_type(&right_dt))
            || (is_utf8_data_type(&left_dt) && right_is_date_or_ltz)
        {
            let utf8 = graph.add_data_type(DataType::Utf8)?;
            return Ok(Some(utf8));
        }
    }
    if let Some((_, zone)) = extract_timestamp_parts(&left_dt)
        && is_utf8_data_type(&right_dt)
    {
        let ts = graph.add_data_type(DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: normalize_timestamp_zone(zone),
        })?;
        return Ok(Some(ts));
    }
    if let Some((_, zone)) = extract_timestamp_parts(&right_dt)
        && is_utf8_data_type(&left_dt)
    {
        let ts = graph.add_data_type(DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: normalize_timestamp_zone(zone),
        })?;
        return Ok(Some(ts));
    }
    find_comparison_type(graph, left, right)
}

fn is_binary_data_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary { .. }
    )
}

fn list_like_item(dt: &DataType) -> Option<&Field> {
    match dt {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item),
        _ => None,
    }
}

fn push_struct_comparison_pairs(
    lf: &[Field],
    rf: &[Field],
    stack: &mut Vec<(DataTypeId, DataTypeId)>,
) -> bool {
    if lf.len() != rf.len() {
        return false;
    }
    let mut i = 0usize;
    while i < lf.len() {
        stack.push((lf[i].data_type, rf[i].data_type));
        i += 1;
    }
    true
}

fn same_comparison_leaf_type(l_dt: &DataType, r_dt: &DataType) -> bool {
    if l_dt == r_dt {
        return true;
    }
    if is_utf8_data_type(l_dt) && is_utf8_data_type(r_dt) {
        return true;
    }
    is_binary_data_type(l_dt) && is_binary_data_type(r_dt)
}

fn step_same_comparison_type(
    graph: &PlanGraph,
    l_id: DataTypeId,
    r_id: DataTypeId,
    stack: &mut Vec<(DataTypeId, DataTypeId)>,
) -> bool {
    if l_id == r_id {
        return true;
    }
    let Some(l_dt) = graph.data_type(l_id) else {
        return false;
    };
    let Some(r_dt) = graph.data_type(r_id) else {
        return false;
    };
    if matches!(l_dt, DataType::Null) || matches!(r_dt, DataType::Null) {
        return true;
    }
    if let Some(l_item) = list_like_item(l_dt)
        && let Some(r_item) = list_like_item(r_dt)
    {
        stack.push((l_item.data_type, r_item.data_type));
        return true;
    }
    if let DataType::Struct { fields: lf } = l_dt
        && let DataType::Struct { fields: rf } = r_dt
    {
        return push_struct_comparison_pairs(lf.as_slice(), rf.as_slice(), stack);
    }
    same_comparison_leaf_type(l_dt, r_dt)
}

fn same_comparison_type(graph: &PlanGraph, left: DataTypeId, right: DataTypeId) -> bool {
    let mut stack = vec![(left, right)];
    let mut steps = 0usize;
    let max_steps = graph
        .data_types()
        .len()
        .saturating_mul(2)
        .saturating_add(16);
    let mut ok = true;
    while ok && !stack.is_empty() {
        let Some((l_id, r_id)) = stack.pop() else {
            break;
        };
        if steps >= max_steps {
            ok = false;
        } else {
            steps += 1;
            if !step_same_comparison_type(graph, l_id, r_id, &mut stack) {
                ok = false;
            }
        }
    }
    ok
}

fn bytes_are_ascii(bytes: &[u8]) -> bool {
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] >= 0x80 {
            return false;
        }
        i += 1;
    }
    true
}

fn struct_field_names_equal_sym(
    graph: &PlanGraph,
    left: SymbolId,
    right: SymbolId,
    case_sensitive: bool,
) -> bool {
    if left == right {
        return true;
    }
    let (Some(l_str), Some(r_str)) = (graph.symbols().get(left), graph.symbols().get(right)) else {
        return false;
    };
    if case_sensitive {
        l_str == r_str
    } else if bytes_are_ascii(l_str.as_bytes()) && bytes_are_ascii(r_str.as_bytes()) {
        l_str.eq_ignore_ascii_case(r_str)
    } else {
        #[cfg(not(lean))]
        {
            l_str.to_lowercase() == r_str.to_lowercase()
        }
        #[cfg(lean)]
        {
            l_str.eq_ignore_ascii_case(r_str)
        }
    }
}

fn check_and_push_struct_comparison_fields(
    graph: &PlanGraph,
    lf: &[Field],
    rf: &[Field],
    case_sensitive: bool,
    stack: &mut Vec<(DataTypeId, DataTypeId)>,
) -> bool {
    if lf.len() != rf.len() {
        return false;
    }
    let mut i = 0usize;
    while i < lf.len() {
        if !struct_field_names_equal_sym(graph, lf[i].name, rf[i].name, case_sensitive) {
            return false;
        }
        stack.push((lf[i].data_type, rf[i].data_type));
        i += 1;
    }
    true
}

#[expect(clippy::collapsible_if)]
fn step_struct_comparison_pair(
    graph: &PlanGraph,
    l_id: DataTypeId,
    r_id: DataTypeId,
    case_sensitive: bool,
    stack: &mut Vec<(DataTypeId, DataTypeId)>,
) -> bool {
    let Some(l_dt) = graph.data_type(l_id) else {
        return true;
    };
    let Some(r_dt) = graph.data_type(r_id) else {
        return true;
    };
    if let Some(l_item) = list_like_item(l_dt) {
        if let Some(r_item) = list_like_item(r_dt) {
            stack.push((l_item.data_type, r_item.data_type));
            return true;
        }
    }
    let DataType::Struct { fields: lf } = l_dt else {
        return true;
    };
    let DataType::Struct { fields: rf } = r_dt else {
        return true;
    };
    check_and_push_struct_comparison_fields(
        graph,
        lf.as_slice(),
        rf.as_slice(),
        case_sensitive,
        stack,
    )
}

fn struct_comparison_names_compatible(
    graph: &PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
    case_sensitive: bool,
) -> bool {
    let mut stack = vec![(left, right)];
    let mut steps = 0usize;
    let max_steps = graph
        .data_types()
        .len()
        .saturating_mul(2)
        .saturating_add(16);
    while let Some((l_id, r_id)) = stack.pop() {
        if steps >= max_steps {
            return false;
        }
        steps += 1;
        if !step_struct_comparison_pair(graph, l_id, r_id, case_sensitive, &mut stack) {
            return false;
        }
    }
    true
}

pub(crate) fn data_type_contains_map(graph: &PlanGraph, root: DataTypeId) -> bool {
    let mut stack = vec![root];
    let mut steps = 0usize;
    let max_steps = graph.data_types().len().saturating_add(16);
    while let Some(dt_id) = stack.pop() {
        if steps >= max_steps {
            return false;
        }
        steps += 1;
        let Some(dt) = graph.data_type(dt_id) else {
            continue;
        };
        match dt {
            DataType::Map { .. } => return true,
            DataType::List { item }
            | DataType::LargeList { item }
            | DataType::FixedSizeList { item, .. } => {
                stack.push(item.data_type);
            }
            DataType::Struct { fields } => {
                let mut i = 0usize;
                while i < fields.len() {
                    stack.push(fields[i].data_type);
                    i += 1;
                }
            }
            _ => {}
        }
    }
    false
}

pub(crate) fn symbol_equals_bytes(graph: &PlanGraph, sym: SymbolId, target: &[u8]) -> bool {
    let Some(s) = graph.symbols().get(sym) else {
        return false;
    };
    s.as_bytes() == target
}

fn is_binary_data_type_id(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    let Some(dt) = graph.data_type(dt_id) else {
        return false;
    };
    matches!(
        dt,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

fn field_has_variant_extension(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let entry = field.metadata.entries[i];
        if symbol_equals_bytes(graph, entry.key, b"ARROW:extension:name")
            && symbol_equals_bytes(graph, entry.value, b"parquet.variant")
        {
            return true;
        }
        i += 1;
    }
    false
}

fn field_is_variant_metadata_child(graph: &PlanGraph, field: &Field) -> bool {
    if !symbol_equals_bytes(graph, field.name, b"metadata") {
        return false;
    }
    if !is_binary_data_type_id(graph, field.data_type) {
        return false;
    }
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let entry = field.metadata.entries[i];
        if symbol_equals_bytes(graph, entry.key, b"variant")
            && symbol_equals_bytes(graph, entry.value, b"true")
        {
            return true;
        }
        i += 1;
    }
    false
}

fn field_is_variant_value_or_typed(graph: &PlanGraph, f: &Field) -> bool {
    if symbol_equals_bytes(graph, f.name, b"typed_value") {
        return true;
    }
    symbol_equals_bytes(graph, f.name, b"value") && is_binary_data_type_id(graph, f.data_type)
}

fn struct_is_marked_variant(graph: &PlanGraph, fields: &[Field]) -> bool {
    let mut has_meta = false;
    let mut has_value_or_typed = false;
    let mut i = 0usize;
    while i < fields.len() {
        let f = &fields[i];
        if field_is_variant_metadata_child(graph, f) {
            has_meta = true;
        }
        if field_is_variant_value_or_typed(graph, f) {
            has_value_or_typed = true;
        }
        i += 1;
    }
    has_meta && has_value_or_typed
}

fn inspect_struct_fields_for_variant(
    graph: &PlanGraph,
    fields: &[Field],
    stack: &mut Vec<DataTypeId>,
) -> bool {
    if struct_is_marked_variant(graph, fields) {
        return true;
    }
    let mut i = 0usize;
    while i < fields.len() {
        if field_has_variant_extension(graph, &fields[i]) {
            return true;
        }
        stack.push(fields[i].data_type);
        i += 1;
    }
    false
}

fn step_variant_data_type(
    graph: &PlanGraph,
    dt_id: DataTypeId,
    stack: &mut Vec<DataTypeId>,
) -> bool {
    let Some(dt) = graph.data_type(dt_id) else {
        return false;
    };
    match dt {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => {
            if field_has_variant_extension(graph, item) {
                return true;
            }
            stack.push(item.data_type);
            false
        }
        DataType::Map { key, value, .. } => {
            if field_has_variant_extension(graph, key) || field_has_variant_extension(graph, value)
            {
                return true;
            }
            stack.push(key.data_type);
            stack.push(value.data_type);
            false
        }
        DataType::Struct { fields } => {
            inspect_struct_fields_for_variant(graph, fields.as_slice(), stack)
        }
        _ => false,
    }
}

pub(crate) fn field_or_type_contains_variant(graph: &PlanGraph, root_field: &Field) -> bool {
    if field_has_variant_extension(graph, root_field) {
        return true;
    }
    let mut stack = vec![root_field.data_type];
    let mut steps = 0usize;
    let max_steps = graph.data_types().len().saturating_add(16);
    while let Some(dt_id) = stack.pop() {
        if steps >= max_steps {
            return false;
        }
        steps += 1;
        if step_variant_data_type(graph, dt_id, &mut stack) {
            return true;
        }
    }
    false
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
    find_common_type_with_options(graph, left, right, comparison, false)
}

pub(crate) fn find_common_type_with_options(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
    comparison: bool,
    allow_missing_struct_fields: bool,
) -> PlanResult<Option<DataTypeId>> {
    let case_sensitive = graph.context().semantic.case_sensitive;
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
                if !push_container_widen_tasks(
                    graph,
                    &left_data_type,
                    &right_data_type,
                    allow_missing_struct_fields,
                    case_sensitive,
                    &mut work,
                ) {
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
    graph: &PlanGraph,
    left: &DataType,
    right: &DataType,
    allow_missing_struct_fields: bool,
    case_sensitive: bool,
    work: &mut Vec<WidenTask>,
) -> bool {
    if let (Some(left_item), Some(right_item)) = (list_like_item(left), list_like_item(right)) {
        let is_large = matches!(left, DataType::LargeList { .. })
            || matches!(right, DataType::LargeList { .. });
        let template = FieldTemplate {
            name: left_item.name,
            nullable: left_item.nullable || right_item.nullable,
            metadata: left_item.metadata.clone(),
        };
        if is_large {
            work.push(WidenTask::FinishLargeList { item: template });
        } else {
            work.push(WidenTask::FinishList { item: template });
        }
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
        if allow_missing_struct_fields {
            let mut templates = Vec::with_capacity(left_fields.len() + right_fields.len());
            let mut pairs: Vec<(DataTypeId, DataTypeId)> =
                Vec::with_capacity(left_fields.len() + right_fields.len());
            let mut r_matched = vec![false; right_fields.len()];
            let mut i = 0usize;
            while i < left_fields.len() {
                let lf = &left_fields[i];
                let mut found: Option<usize> = None;
                let mut j = 0usize;
                while j < right_fields.len() {
                    if !r_matched[j]
                        && graph
                            .symbols()
                            .matches(lf.name, right_fields[j].name, case_sensitive)
                    {
                        found = Some(j);
                        break;
                    }
                    j += 1;
                }
                match found {
                    Some(r_idx) => {
                        r_matched[r_idx] = true;
                        let rf = &right_fields[r_idx];
                        templates.push(FieldTemplate {
                            name: lf.name,
                            nullable: lf.nullable || rf.nullable,
                            metadata: lf.metadata.clone(),
                        });
                        pairs.push((lf.data_type, rf.data_type));
                    }
                    None => {
                        templates.push(FieldTemplate {
                            name: lf.name,
                            nullable: true,
                            metadata: lf.metadata.clone(),
                        });
                        pairs.push((lf.data_type, lf.data_type));
                    }
                }
                i += 1;
            }
            let mut j = 0usize;
            while j < right_fields.len() {
                if !r_matched[j] {
                    let rf = &right_fields[j];
                    templates.push(FieldTemplate {
                        name: rf.name,
                        nullable: true,
                        metadata: rf.metadata.clone(),
                    });
                    pairs.push((rf.data_type, rf.data_type));
                }
                j += 1;
            }
            work.push(WidenTask::FinishStruct { fields: templates });
            let mut k = pairs.len();
            while k > 0 {
                k -= 1;
                work.push(WidenTask::TypePair {
                    left: pairs[k].0,
                    right: pairs[k].1,
                });
            }
            return true;
        }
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
    FixedSizeBinary,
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
        DataType::FixedSizeBinary { .. } => StringBinaryKind::FixedSizeBinary,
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
        | (StringBinaryKind::LargeBinary, StringBinaryKind::Binary)
        | (StringBinaryKind::FixedSizeBinary, StringBinaryKind::LargeBinary)
        | (StringBinaryKind::LargeBinary, StringBinaryKind::FixedSizeBinary) => {
            Some(DataType::LargeBinary)
        }
        (StringBinaryKind::Binary, StringBinaryKind::BinaryView)
        | (StringBinaryKind::BinaryView, StringBinaryKind::Binary)
        | (StringBinaryKind::FixedSizeBinary, StringBinaryKind::BinaryView)
        | (StringBinaryKind::BinaryView, StringBinaryKind::FixedSizeBinary)
        | (StringBinaryKind::LargeBinary, StringBinaryKind::BinaryView)
        | (StringBinaryKind::BinaryView, StringBinaryKind::LargeBinary) => {
            Some(DataType::BinaryView)
        }
        (StringBinaryKind::FixedSizeBinary, StringBinaryKind::Binary)
        | (StringBinaryKind::Binary, StringBinaryKind::FixedSizeBinary)
        | (StringBinaryKind::FixedSizeBinary, StringBinaryKind::FixedSizeBinary) => {
            Some(DataType::Binary)
        }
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

pub(crate) fn is_numeric_data_type(data_type: &DataType) -> bool {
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

pub(crate) fn is_utf8_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

pub(crate) fn is_date_data_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

pub(crate) fn extract_timestamp_parts(data_type: &DataType) -> Option<(TimeUnit, TimestampZone)> {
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
