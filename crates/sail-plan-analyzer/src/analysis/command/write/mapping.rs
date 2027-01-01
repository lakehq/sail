// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::graph::{ColumnMapping, Field, SymbolId, SymbolTable};

/// One aligned destination column produced by portable write column mapping.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct MappedWriteColumn {
    pub target_index: usize,
    pub input_index: Option<usize>,
}

/// Portable result of resolving `ColumnMapping` against target and input schemas.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ResolvedColumnMapping {
    pub columns: Vec<MappedWriteColumn>,
}

/// Portable error produced when an input schema cannot map cleanly onto target columns.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnMappingError {
    ColumnCountMismatch { expected: usize, actual: usize },
    UnknownTargetColumn(SymbolId),
    DuplicateTargetColumn(SymbolId),
    MissingRequiredTargetColumn(SymbolId),
    DuplicateInputColumn(SymbolId),
}

/// Resolves positional, name-based, or explicit column-list mapping between `input_fields` and
/// `target_fields`, accounting for static partition columns excluded from positional inputs.
pub fn resolve_column_mapping(
    symbols: &SymbolTable,
    mapping: &ColumnMapping,
    target_fields: &[Field],
    input_fields: &[Field],
    static_partition_names: &[SymbolId],
    case_sensitive: bool,
    allow_nullable_omission: bool,
) -> Result<ResolvedColumnMapping, ColumnMappingError> {
    let mut writable_targets = Vec::new();
    let mut ti = 0usize;
    while ti < target_fields.len() {
        if !is_symbol_in_list(
            symbols,
            target_fields[ti].name,
            static_partition_names,
            case_sensitive,
        ) {
            writable_targets.push(ti);
        }
        ti += 1;
    }

    match mapping {
        ColumnMapping::ByPosition => {
            if input_fields.len() != writable_targets.len() {
                return Err(ColumnMappingError::ColumnCountMismatch {
                    expected: writable_targets.len(),
                    actual: input_fields.len(),
                });
            }
            let mut columns = Vec::with_capacity(writable_targets.len());
            let mut i = 0usize;
            while i < writable_targets.len() {
                columns.push(MappedWriteColumn {
                    target_index: writable_targets[i],
                    input_index: Some(i),
                });
                i += 1;
            }
            Ok(ResolvedColumnMapping { columns })
        }
        ColumnMapping::ByName => resolve_mapping_by_name(
            symbols,
            target_fields,
            input_fields,
            writable_targets.as_slice(),
            case_sensitive,
            allow_nullable_omission,
        ),
        ColumnMapping::ByColumns(requested) => resolve_mapping_by_columns(
            symbols,
            requested.as_slice(),
            target_fields,
            input_fields,
            writable_targets.as_slice(),
            case_sensitive,
            allow_nullable_omission,
        ),
    }
}

fn resolve_mapping_by_name(
    symbols: &SymbolTable,
    target_fields: &[Field],
    input_fields: &[Field],
    writable_targets: &[usize],
    case_sensitive: bool,
    allow_nullable_omission: bool,
) -> Result<ResolvedColumnMapping, ColumnMappingError> {
    if let Some(dup) = find_first_duplicate_field(symbols, input_fields, case_sensitive) {
        return Err(ColumnMappingError::DuplicateInputColumn(dup));
    }
    let mut error = None;
    let mut ii = 0usize;
    while ii < input_fields.len() && error.is_none() {
        if find_field_index(
            symbols,
            target_fields,
            input_fields[ii].name,
            case_sensitive,
        )
        .is_none()
        {
            error = Some(ColumnMappingError::UnknownTargetColumn(
                input_fields[ii].name,
            ));
        }
        ii += 1;
    }
    if let Some(err) = error {
        return Err(err);
    }
    let mut columns = Vec::with_capacity(writable_targets.len());
    let mut wi = 0usize;
    while wi < writable_targets.len() && error.is_none() {
        let target_index = writable_targets[wi];
        let field = &target_fields[target_index];
        let input_index = find_field_index(symbols, input_fields, field.name, case_sensitive);
        if input_index.is_none() && !(allow_nullable_omission && field.nullable) {
            error = Some(ColumnMappingError::MissingRequiredTargetColumn(field.name));
        } else {
            columns.push(MappedWriteColumn {
                target_index,
                input_index,
            });
        }
        wi += 1;
    }
    match error {
        Some(err) => Err(err),
        None => Ok(ResolvedColumnMapping { columns }),
    }
}

fn resolve_mapping_by_columns(
    symbols: &SymbolTable,
    requested: &[SymbolId],
    target_fields: &[Field],
    input_fields: &[Field],
    writable_targets: &[usize],
    case_sensitive: bool,
    allow_nullable_omission: bool,
) -> Result<ResolvedColumnMapping, ColumnMappingError> {
    if input_fields.len() != requested.len() {
        return Err(ColumnMappingError::ColumnCountMismatch {
            expected: requested.len(),
            actual: input_fields.len(),
        });
    }
    let mut seen_targets = Vec::with_capacity(requested.len());
    let mut error = None;
    let mut ri = 0usize;
    while ri < requested.len() && error.is_none() {
        match find_field_index(symbols, target_fields, requested[ri], case_sensitive) {
            Some(target_index) => {
                if find_usize_index(seen_targets.as_slice(), target_index).is_some() {
                    error = Some(ColumnMappingError::DuplicateTargetColumn(requested[ri]));
                } else {
                    seen_targets.push(target_index);
                }
            }
            None => {
                error = Some(ColumnMappingError::UnknownTargetColumn(requested[ri]));
            }
        }
        ri += 1;
    }
    if let Some(err) = error {
        return Err(err);
    }
    let mut columns = Vec::with_capacity(writable_targets.len());
    let mut wi = 0usize;
    while wi < writable_targets.len() && error.is_none() {
        let target_index = writable_targets[wi];
        let found_input = find_usize_index(seen_targets.as_slice(), target_index);
        if found_input.is_none()
            && !(allow_nullable_omission && target_fields[target_index].nullable)
        {
            error = Some(ColumnMappingError::MissingRequiredTargetColumn(
                target_fields[target_index].name,
            ));
        } else {
            columns.push(MappedWriteColumn {
                target_index,
                input_index: found_input,
            });
        }
        wi += 1;
    }
    match error {
        Some(err) => Err(err),
        None => Ok(ResolvedColumnMapping { columns }),
    }
}

fn is_symbol_in_list(
    symbols: &SymbolTable,
    target: SymbolId,
    list: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < list.len() && !found {
        if symbols.matches(target, list[i], case_sensitive) {
            found = true;
        }
        i += 1;
    }
    found
}

fn find_field_index(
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

fn find_duplicate_after(
    symbols: &SymbolTable,
    fields: &[Field],
    start: usize,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<SymbolId> {
    let mut found = None;
    let mut j = start;
    while j < fields.len() && found.is_none() {
        if symbols.matches(name, fields[j].name, case_sensitive) {
            found = Some(fields[j].name);
        }
        j += 1;
    }
    found
}

fn find_first_duplicate_field(
    symbols: &SymbolTable,
    fields: &[Field],
    case_sensitive: bool,
) -> Option<SymbolId> {
    let mut found = None;
    let mut i = 0usize;
    while i < fields.len() && found.is_none() {
        found = find_duplicate_after(symbols, fields, i + 1, fields[i].name, case_sensitive);
        i += 1;
    }
    found
}

fn find_usize_index(list: &[usize], needle: usize) -> Option<usize> {
    let mut found = None;
    let mut i = 0usize;
    while i < list.len() && found.is_none() {
        if list[i] == needle {
            found = Some(i);
        }
        i += 1;
    }
    found
}
