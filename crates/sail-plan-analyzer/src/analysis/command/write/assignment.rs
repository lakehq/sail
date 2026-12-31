// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::graph::{
    Assignment, ColumnReference, DataType, DataTypeId, ExpressionId, ExpressionKind, Field, Origin,
    PlanGraph, RelationSchema, SymbolId, SymbolTable,
};

/// Store assignment policy controlling implicit type conversion during write assignments.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum StoreAssignmentMode {
    Ansi,
    Strict,
    Legacy,
}

/// One resolved assignment destination column path against a target schema.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ResolvedAssignmentDestination {
    pub assignment_index: usize,
    pub target_index: usize,
    pub target_type: DataTypeId,
    pub is_nested: bool,
}

/// Portable validation error for write assignment destination columns.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AssignmentDestinationError {
    EmptyPath {
        assignment_index: usize,
    },
    UnknownColumn {
        assignment_index: usize,
        name: SymbolId,
    },
    DuplicateTarget {
        assignment_index: usize,
        name: SymbolId,
    },
    NonStructNestedParent {
        assignment_index: usize,
        name: SymbolId,
    },
}

/// Returns `Some(origin)` when `expr_id` is an unshadowed unqualified `DEFAULT` column keyword
/// reference against `active_schema`.
pub(crate) fn is_unshadowed_default_keyword(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    active_schema: &RelationSchema,
    case_sensitive: bool,
) -> Option<Origin> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind else {
        return None;
    };
    if !unresolved.qualifier.is_empty()
        || unresolved.plan_id.is_some()
        || unresolved.is_metadata_column
        || unresolved.resolved_index.is_some()
    {
        return None;
    }
    let name_str = graph.symbols().get(unresolved.name)?;
    if !name_str.eq_ignore_ascii_case("DEFAULT") {
        return None;
    }
    let mut shadowed = false;
    let mut i = 0usize;
    while i < active_schema.attributes.len() {
        let attr_name = active_schema.attributes[i].field.name;
        if graph
            .symbols()
            .matches(attr_name, unresolved.name, case_sensitive)
        {
            shadowed = true;
        }
        i += 1;
    }
    if shadowed { None } else { Some(expr.origin) }
}

/// Validates and resolves destination column paths (including nested struct fields) for a list of
/// write assignments against `target_fields`, rejecting unknown or duplicate destinations.
pub fn resolve_assignment_destinations(
    symbols: &SymbolTable,
    data_types: &[DataType],
    assignments: &[Assignment],
    target_fields: &[Field],
    case_sensitive: bool,
) -> Result<Vec<ResolvedAssignmentDestination>, AssignmentDestinationError> {
    let mut resolved = Vec::with_capacity(assignments.len());
    let mut error = None;
    let mut assignment_index = 0usize;
    while assignment_index < assignments.len() && error.is_none() {
        let parts = assignments[assignment_index].column.parts();
        if parts.is_empty() {
            error = Some(AssignmentDestinationError::EmptyPath { assignment_index });
        } else if has_prior_assignment_path(
            symbols,
            assignments,
            assignment_index,
            parts,
            case_sensitive,
        ) {
            error = Some(AssignmentDestinationError::DuplicateTarget {
                assignment_index,
                name: parts[0],
            });
        } else if let Some(target_index) =
            find_field_in_slice(symbols, target_fields, parts[0], case_sensitive)
        {
            match resolve_nested_destination_type(
                symbols,
                data_types,
                assignment_index,
                parts,
                target_fields[target_index].data_type,
                case_sensitive,
            ) {
                Ok(target_type) => {
                    resolved.push(ResolvedAssignmentDestination {
                        assignment_index,
                        target_index,
                        target_type,
                        is_nested: parts.len() > 1,
                    });
                }
                Err(err) => error = Some(err),
            }
        } else {
            error = Some(AssignmentDestinationError::UnknownColumn {
                assignment_index,
                name: parts[0],
            });
        }
        assignment_index += 1;
    }
    match error {
        Some(err) => Err(err),
        None => Ok(resolved),
    }
}

/// Checks whether a value of portable `source_id` can be stored into a target column of
/// `target_id` under `mode`.
pub fn is_store_assignment_compatible(
    data_types: &[DataType],
    source_id: DataTypeId,
    target_id: DataTypeId,
    mode: StoreAssignmentMode,
) -> bool {
    let mut stack = vec![(source_id, target_id)];
    let mut remaining = 256usize;
    while let Some((src_id, dst_id)) = stack.pop() {
        if src_id == dst_id {
            continue;
        }
        if remaining == 0 {
            return false;
        }
        remaining -= 1;
        let Some(source) = data_types.get(src_id.0 as usize) else {
            return false;
        };
        let Some(target) = data_types.get(dst_id.0 as usize) else {
            return false;
        };
        if source == target || matches!(source, DataType::Null) {
            continue;
        }
        if let Some(ok) = push_compound_store_pairs(source, target, &mut stack) {
            if !ok {
                return false;
            }
            continue;
        }
        if !is_scalar_store_compatible(source, target, mode) {
            return false;
        }
    }
    true
}

fn find_field_in_slice(
    symbols: &SymbolTable,
    fields: &[Field],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found = None;
    let mut i = 0usize;
    while i < fields.len() && found.is_none() {
        if symbols.matches(fields[i].name, name, case_sensitive) {
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn is_same_column_path(
    symbols: &SymbolTable,
    left: &[SymbolId],
    right: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut same = true;
    let mut i = 0usize;
    while i < left.len() && same {
        if !symbols.matches(left[i], right[i], case_sensitive) {
            same = false;
        }
        i += 1;
    }
    same
}

fn has_prior_assignment_path(
    symbols: &SymbolTable,
    assignments: &[Assignment],
    limit: usize,
    parts: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    let mut prev = 0usize;
    while prev < limit {
        if is_same_column_path(
            symbols,
            assignments[prev].column.parts(),
            parts,
            case_sensitive,
        ) {
            return true;
        }
        prev += 1;
    }
    false
}

fn resolve_nested_destination_type(
    symbols: &SymbolTable,
    data_types: &[DataType],
    assignment_index: usize,
    parts: &[SymbolId],
    mut current_type: DataTypeId,
    case_sensitive: bool,
) -> Result<DataTypeId, AssignmentDestinationError> {
    let mut part_index = 1usize;
    while part_index < parts.len() {
        current_type = step_nested_destination_type(
            symbols,
            data_types,
            assignment_index,
            parts[part_index - 1],
            parts[part_index],
            current_type,
            case_sensitive,
        )?;
        part_index += 1;
    }
    Ok(current_type)
}

fn step_nested_destination_type(
    symbols: &SymbolTable,
    data_types: &[DataType],
    assignment_index: usize,
    parent_name: SymbolId,
    child_name: SymbolId,
    current_type: DataTypeId,
    case_sensitive: bool,
) -> Result<DataTypeId, AssignmentDestinationError> {
    match data_types.get(current_type.0 as usize) {
        Some(DataType::Struct { fields: subfields }) => {
            match find_field_in_slice(symbols, subfields.as_slice(), child_name, case_sensitive) {
                Some(sub_idx) => Ok(subfields[sub_idx].data_type),
                None => Err(AssignmentDestinationError::UnknownColumn {
                    assignment_index,
                    name: child_name,
                }),
            }
        }
        _ => Err(AssignmentDestinationError::NonStructNestedParent {
            assignment_index,
            name: parent_name,
        }),
    }
}

fn is_numeric_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128 { .. }
            | DataType::Decimal256 { .. }
    )
}

fn is_utf8_type(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8 | DataType::LargeUtf8)
}

fn is_binary_type(ty: &DataType) -> bool {
    matches!(ty, DataType::Binary | DataType::LargeBinary)
}

fn is_timestamp_type(ty: &DataType) -> bool {
    matches!(ty, DataType::Timestamp { .. })
}

fn is_compound_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Struct { .. } | DataType::List { .. } | DataType::Map { .. }
    )
}

fn is_decimal_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Decimal128 { .. } | DataType::Decimal256 { .. }
    )
}

fn is_strict_numeric_widening(source: &DataType, target: &DataType) -> bool {
    match source {
        DataType::Int8 => {
            matches!(
                target,
                DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64
            ) || is_decimal_type(target)
        }
        DataType::Int16 => {
            matches!(
                target,
                DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64
            ) || is_decimal_type(target)
        }
        DataType::Int32 => {
            matches!(target, DataType::Int64 | DataType::Float64) || is_decimal_type(target)
        }
        DataType::Int64 => is_decimal_type(target),
        DataType::Float32 => matches!(target, DataType::Float64),
        DataType::Decimal128 {
            precision: sp,
            scale: ss,
        } => match target {
            DataType::Decimal128 {
                precision: tp,
                scale: ts,
            } => *tp >= *sp && *ts >= *ss && (*tp as i16 - *ts as i16) >= (*sp as i16 - *ss as i16),
            _ => false,
        },
        _ => false,
    }
}

fn is_date32_type(ty: &DataType) -> bool {
    matches!(ty, DataType::Date32)
}

fn is_strict_store_mode(mode: StoreAssignmentMode) -> bool {
    matches!(mode, StoreAssignmentMode::Strict)
}

fn is_legacy_store_mode(mode: StoreAssignmentMode) -> bool {
    matches!(mode, StoreAssignmentMode::Legacy)
}

fn is_direct_scalar_store_compatible(source: &DataType, target: &DataType) -> bool {
    let both_utf8 = is_utf8_type(source) && is_utf8_type(target);
    let both_binary = is_binary_type(source) && is_binary_type(target);
    let date_to_ts = is_date32_type(source) && is_timestamp_type(target);
    let both_ts = is_timestamp_type(source) && is_timestamp_type(target);
    both_utf8 || both_binary || date_to_ts || both_ts
}

fn is_scalar_store_compatible(
    source: &DataType,
    target: &DataType,
    mode: StoreAssignmentMode,
) -> bool {
    if is_direct_scalar_store_compatible(source, target) {
        return true;
    }
    let ts_to_date = is_timestamp_type(source) && is_date32_type(target);
    if ts_to_date {
        return !is_strict_store_mode(mode);
    }
    let both_numeric = is_numeric_type(source) && is_numeric_type(target);
    if both_numeric {
        return !is_strict_store_mode(mode) || is_strict_numeric_widening(source, target);
    }
    let legacy_to_utf8 = is_legacy_store_mode(mode) && is_utf8_type(target);
    if legacy_to_utf8 {
        return !is_compound_type(source);
    }
    false
}

fn push_compound_store_pairs(
    source: &DataType,
    target: &DataType,
    stack: &mut Vec<(DataTypeId, DataTypeId)>,
) -> Option<bool> {
    match source {
        DataType::List { item: se } => match target {
            DataType::List { item: te } => {
                stack.push((se.data_type, te.data_type));
                Some(true)
            }
            _ => Some(false),
        },
        DataType::Map {
            key: sk, value: sv, ..
        } => match target {
            DataType::Map {
                key: tk, value: tv, ..
            } => {
                stack.push((sk.data_type, tk.data_type));
                stack.push((sv.data_type, tv.data_type));
                Some(true)
            }
            _ => Some(false),
        },
        DataType::Struct { fields: sfields } => match target {
            DataType::Struct { fields: tfields } => {
                if sfields.len() != tfields.len() {
                    return Some(false);
                }
                let mut i = 0usize;
                while i < sfields.len() {
                    stack.push((sfields[i].data_type, tfields[i].data_type));
                    i += 1;
                }
                Some(true)
            }
            _ => Some(false),
        },
        _ => None,
    }
}
