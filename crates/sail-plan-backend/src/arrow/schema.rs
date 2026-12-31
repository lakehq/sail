// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sail_plan_core::graph::{
    DataType, Field, Metadata, MetadataEntry, RelationSchema, Schema, SymbolId, SymbolTable,
};

use crate::arrow::data_type::{data_type_from_arrow, data_type_to_arrow};
use crate::error::{PlanBackendError, PlanBackendResult};

pub fn relation_schema_to_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    schema: &RelationSchema,
) -> PlanBackendResult<arrow_schema::Schema> {
    schema_to_arrow(symbols, data_types, &schema.to_schema())
}

/// Converts a `RelationSchema` to an Arrow `Schema` whose top-level field names use unique
/// internal `#<attribute_id>` identifiers while preserving user-facing nested `Struct` field
/// names, data types, nullability, and metadata.
pub fn relation_schema_to_internal_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    schema: &RelationSchema,
) -> PlanBackendResult<arrow_schema::Schema> {
    let mut seen: HashSet<u32> = HashSet::with_capacity(schema.attributes.len());
    let fields = schema
        .attributes
        .iter()
        .enumerate()
        .map(|(slot_idx, attribute)| {
            let internal_name = if seen.insert(attribute.id.0) {
                format!("#{}", attribute.id.0)
            } else {
                format!("#{}__slot_{slot_idx}", attribute.id.0)
            };
            let arrow_field =
                field_to_arrow(symbols, data_types, &attribute.field)?.with_name(internal_name);
            Ok(Arc::new(arrow_field))
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let metadata = metadata_to_arrow(symbols, &schema.metadata)?;
    Ok(arrow_schema::Schema::new_with_metadata(fields, metadata))
}

pub fn schema_to_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    schema: &Schema,
) -> PlanBackendResult<arrow_schema::Schema> {
    let fields = schema
        .fields
        .iter()
        .map(|field| Ok(Arc::new(field_to_arrow(symbols, data_types, field)?)))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let metadata = metadata_to_arrow(symbols, &schema.metadata)?;
    Ok(arrow_schema::Schema::new_with_metadata(fields, metadata))
}

pub fn schema_from_arrow(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Schema> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| field_from_arrow(symbols, data_types, field))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let metadata = metadata_from_arrow(symbols, schema.metadata())?;
    Ok(Schema { fields, metadata })
}

pub fn field_to_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    field: &Field,
) -> PlanBackendResult<arrow_schema::Field> {
    let name = require_symbol(symbols, field.name)?;
    let data_type = data_type_to_arrow(symbols, data_types, field.data_type)?;
    let mut metadata = metadata_to_arrow(symbols, &field.metadata)?;
    metadata.remove("__sail_hidden_metadata");
    let mut arrow_field = arrow_schema::Field::new(name, data_type, field.nullable);
    if !metadata.is_empty() {
        arrow_field = arrow_field.with_metadata(metadata);
    }
    Ok(arrow_field)
}

pub fn field_from_arrow(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    field: &arrow_schema::Field,
) -> PlanBackendResult<Field> {
    let name = symbols.intern(field.name())?;
    let data_type = data_type_from_arrow(symbols, data_types, field.data_type())?;
    let metadata = metadata_from_arrow(symbols, field.metadata())?;
    Ok(Field {
        name,
        data_type,
        nullable: field.is_nullable(),
        metadata,
    })
}

pub fn metadata_to_arrow(
    symbols: &SymbolTable,
    metadata: &Metadata,
) -> PlanBackendResult<HashMap<String, String>> {
    metadata
        .entries
        .iter()
        .map(|entry| {
            let key = require_symbol(symbols, entry.key)?;
            let value = require_symbol(symbols, entry.value)?;
            Ok((key, value))
        })
        .collect()
}

pub fn metadata_from_arrow(
    symbols: &mut SymbolTable,
    metadata: &arrow_schema::Metadata,
) -> PlanBackendResult<Metadata> {
    let mut pairs: Vec<(&str, &str)> = metadata
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    pairs.sort_by(|left, right| left.0.cmp(right.0));
    let entries = pairs
        .into_iter()
        .map(|(key, value)| {
            let key = symbols.intern(key)?;
            let value = symbols.intern(value)?;
            Ok(MetadataEntry { key, value })
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;
    Ok(Metadata { entries })
}

pub fn require_symbol(symbols: &SymbolTable, id: SymbolId) -> PlanBackendResult<String> {
    symbols
        .get(id)
        .map(str::to_owned)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid symbol id {}", id.0)))
}
