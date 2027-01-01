// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::{DataType, Field, TimestampZone, UnionField};
use crate::graph::id::{DataTypeId, ValueId};
use crate::graph::metadata::{Metadata, MetadataEntry};
use crate::graph::origin::Origin;
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{Value, ValueStore};

pub(crate) fn mark_reachable_types_from_id(
    src_types: &[DataType],
    root: DataTypeId,
    needed: &mut [bool],
) -> PlanResult<()> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let index = id.0 as usize;
        if index >= src_types.len() || index >= needed.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if !needed[index] {
            needed[index] = true;
            push_data_type_children(&src_types[index], &mut stack);
        }
    }
    Ok(())
}

pub(crate) fn mark_reachable_values_from_id(
    src_values: &ValueStore,
    root: ValueId,
    needed: &mut [bool],
) -> PlanResult<()> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let index = id.0 as usize;
        if index >= src_values.len() || index >= needed.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if !needed[index] {
            needed[index] = true;
            let Some(value) = src_values.get(id) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            push_value_children(value, &mut stack);
        }
    }
    Ok(())
}

pub(crate) fn copy_optional_metadata(
    metadata: &Option<Metadata>,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
) -> PlanResult<Option<Metadata>> {
    match metadata {
        Some(metadata) => Ok(Some(copy_metadata(metadata, src_symbols, dest_symbols)?)),
        None => Ok(None),
    }
}

pub(crate) fn copy_metadata(
    metadata: &Metadata,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    let mut i = 0usize;
    while i < metadata.entries.len() {
        let entry = &metadata.entries[i];
        let Some(key_text) = src_symbols.get(entry.key) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let Some(value_text) = src_symbols.get(entry.value) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        entries.push(MetadataEntry {
            key: dest_symbols.intern(key_text)?,
            value: dest_symbols.intern(value_text)?,
        });
        i += 1;
    }
    Ok(Metadata { entries })
}

pub(crate) fn remap_data_type_with_optional_map(
    data_type: &DataType,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<DataType> {
    match data_type {
        DataType::Timestamp { unit, zone } => {
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(symbol) => {
                    let Some(text) = src_symbols.get(*symbol) else {
                        return Err(PlanError::InvalidIndex {
                            origin: Origin::none(),
                        });
                    };
                    TimestampZone::Named(dest_symbols.intern(text)?)
                }
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::List { item } => Ok(DataType::List {
            item: remap_field_with_optional_type_map(item, src_symbols, dest_symbols, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field_with_optional_type_map(item, src_symbols, dest_symbols, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field_with_optional_type_map(item, src_symbols, dest_symbols, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_struct_fields_with_optional_map(
                fields.as_slice(),
                src_symbols,
                dest_symbols,
                type_map,
            )?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => {
            let Some(text) = src_symbols.get(*entry_name) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            Ok(DataType::Map {
                entry_name: dest_symbols.intern(text)?,
                key: remap_field_with_optional_type_map(key, src_symbols, dest_symbols, type_map)?,
                value: remap_field_with_optional_type_map(
                    value,
                    src_symbols,
                    dest_symbols,
                    type_map,
                )?,
                keys_sorted: *keys_sorted,
            })
        }
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields_with_optional_map(
                fields.as_slice(),
                src_symbols,
                dest_symbols,
                type_map,
            )?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => {
            let Some(&Some(mapped_key)) = type_map.get(key.0 as usize) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            let Some(&Some(mapped_value)) = type_map.get(value.0 as usize) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            Ok(DataType::Dictionary {
                key: mapped_key,
                value: mapped_value,
            })
        }
        DataType::RunEndEncoded { run_ends, values } => Ok(DataType::RunEndEncoded {
            run_ends: remap_field_with_optional_type_map(
                run_ends,
                src_symbols,
                dest_symbols,
                type_map,
            )?,
            values: remap_field_with_optional_type_map(
                values,
                src_symbols,
                dest_symbols,
                type_map,
            )?,
        }),
        other => Ok(other.clone()),
    }
}

pub(crate) fn remap_value_with_optional_map(
    value: &Value,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    value_map: &[Option<ValueId>],
) -> PlanResult<Value> {
    match value {
        Value::Utf8(symbol) => {
            let Some(text) = src_symbols.get(*symbol) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            Ok(Value::Utf8(dest_symbols.intern(text)?))
        }
        Value::Timestamp { value, display } => {
            let mapped_display = match display {
                Some(symbol) => {
                    let Some(text) = src_symbols.get(*symbol) else {
                        return Err(PlanError::InvalidIndex {
                            origin: Origin::none(),
                        });
                    };
                    Some(dest_symbols.intern(text)?)
                }
                None => None,
            };
            Ok(Value::Timestamp {
                value: *value,
                display: mapped_display,
            })
        }
        Value::List(items) => Ok(Value::List(remap_optional_values_with_optional_map(
            items.as_slice(),
            value_map,
        )?)),
        Value::Struct(items) => Ok(Value::Struct(remap_optional_values_with_optional_map(
            items.as_slice(),
            value_map,
        )?)),
        Value::Map { keys, values } => Ok(Value::Map {
            keys: remap_optional_values_with_optional_map(keys.as_slice(), value_map)?,
            values: remap_optional_values_with_optional_map(values.as_slice(), value_map)?,
        }),
        other => Ok(other.clone()),
    }
}

fn push_struct_field_types(fields: &[Field], stack: &mut Vec<DataTypeId>) {
    let mut i = 0usize;
    while i < fields.len() {
        stack.push(fields[i].data_type);
        i += 1;
    }
}

fn push_union_field_types(fields: &[UnionField], stack: &mut Vec<DataTypeId>) {
    let mut i = 0usize;
    while i < fields.len() {
        stack.push(fields[i].field.data_type);
        i += 1;
    }
}

fn push_data_type_children(data_type: &DataType, stack: &mut Vec<DataTypeId>) {
    match data_type {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => stack.push(item.data_type),
        DataType::Struct { fields } => push_struct_field_types(fields.as_slice(), stack),
        DataType::Map { key, value, .. } => {
            stack.push(key.data_type);
            stack.push(value.data_type);
        }
        DataType::Union { fields, .. } => push_union_field_types(fields.as_slice(), stack),
        DataType::Dictionary { key, value } => {
            stack.push(*key);
            stack.push(*value);
        }
        DataType::RunEndEncoded { run_ends, values } => {
            stack.push(run_ends.data_type);
            stack.push(values.data_type);
        }
        _ => {}
    }
}

fn push_optional_value_id(item: Option<ValueId>, stack: &mut Vec<ValueId>) {
    if let Some(id) = item {
        stack.push(id);
    }
}

fn push_optional_value_ids(items: &[Option<ValueId>], stack: &mut Vec<ValueId>) {
    let mut i = 0usize;
    while i < items.len() {
        push_optional_value_id(items[i], stack);
        i += 1;
    }
}

fn push_value_children(value: &Value, stack: &mut Vec<ValueId>) {
    match value {
        Value::List(items) | Value::Struct(items) => {
            push_optional_value_ids(items.as_slice(), stack);
        }
        Value::Map { keys, values } => {
            push_optional_value_ids(keys.as_slice(), stack);
            push_optional_value_ids(values.as_slice(), stack);
        }
        _ => {}
    }
}

fn remap_field_with_optional_type_map(
    field: &Field,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<Field> {
    let Some(name_text) = src_symbols.get(field.name) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let name = dest_symbols.intern(name_text)?;
    let Some(&Some(data_type)) = type_map.get(field.data_type.0 as usize) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let metadata = copy_metadata(&field.metadata, src_symbols, dest_symbols)?;
    Ok(Field {
        name,
        data_type,
        nullable: field.nullable,
        metadata,
    })
}

fn remap_struct_fields_with_optional_map(
    fields: &[Field],
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(remap_field_with_optional_type_map(
            &fields[i],
            src_symbols,
            dest_symbols,
            type_map,
        )?);
        i += 1;
    }
    Ok(out)
}

fn remap_union_fields_with_optional_map(
    fields: &[UnionField],
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<Vec<UnionField>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(UnionField {
            tag: fields[i].tag,
            field: remap_field_with_optional_type_map(
                &fields[i].field,
                src_symbols,
                dest_symbols,
                type_map,
            )?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_optional_value_with_optional_map(
    item: Option<ValueId>,
    value_map: &[Option<ValueId>],
) -> PlanResult<Option<ValueId>> {
    match item {
        Some(id) => match value_map.get(id.0 as usize) {
            Some(&Some(mapped)) => Ok(Some(mapped)),
            _ => Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            }),
        },
        None => Ok(None),
    }
}

fn remap_optional_values_with_optional_map(
    items: &[Option<ValueId>],
    value_map: &[Option<ValueId>],
) -> PlanResult<Vec<Option<ValueId>>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(remap_optional_value_with_optional_map(items[i], value_map)?);
        i += 1;
    }
    Ok(out)
}
