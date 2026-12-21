// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::spec::{
    ArrayType, ColumnMetadataKey, DataType, DeltaError as DeltaTableError, DeltaResult, MapType,
    MetadataValue, PrimitiveType, Protocol, StructField, StructType, TableFeature,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeChange {
    pub from_type: DataType,
    pub to_type: DataType,
    pub field_path: Vec<String>,
    pub table_version: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct RawTypeChange {
    from_type: String,
    to_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    field_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    table_version: Option<i64>,
}

impl TypeChange {
    fn from_raw(raw: RawTypeChange) -> DeltaResult<Self> {
        Ok(Self {
            from_type: parse_atomic_delta_type(&raw.from_type)?,
            to_type: parse_atomic_delta_type(&raw.to_type)?,
            field_path: parse_field_path(raw.field_path.as_deref())?,
            table_version: raw.table_version,
        })
    }

    fn to_raw(&self) -> RawTypeChange {
        RawTypeChange {
            from_type: self.from_type.to_string(),
            to_type: self.to_type.to_string(),
            field_path: (!self.field_path.is_empty()).then(|| self.field_path.join(".")),
            table_version: self.table_version,
        }
    }
}

pub fn protocol_supports_type_widening(protocol: &Protocol) -> bool {
    protocol.min_reader_version() >= 3
        && (protocol.has_reader_feature(&TableFeature::TypeWidening)
            || protocol.has_reader_feature(&TableFeature::TypeWideningPreview))
}

pub fn protocol_can_write_type_widening(protocol: &Protocol) -> bool {
    protocol.min_reader_version() >= 3
        && protocol.min_writer_version() >= 7
        && ((protocol.has_reader_feature(&TableFeature::TypeWidening)
            && protocol.has_writer_feature(&TableFeature::TypeWidening))
            || (protocol.has_reader_feature(&TableFeature::TypeWideningPreview)
                && protocol.has_writer_feature(&TableFeature::TypeWideningPreview)))
}

pub fn schema_contains_type_widening_metadata(schema: &StructType) -> bool {
    schema.fields().any(field_contains_type_widening_metadata)
}

pub fn validate_type_widening_metadata(schema: &StructType) -> DeltaResult<()> {
    validate_struct_type(schema, &mut Vec::new())
}

pub fn type_changes_from_field(field: &StructField) -> DeltaResult<Vec<TypeChange>> {
    let Some(value) = field
        .metadata()
        .get(ColumnMetadataKey::TypeChanges.as_ref())
    else {
        return Ok(Vec::new());
    };

    let value = metadata_value_to_json(value)?;
    let Value::Array(items) = value else {
        return Err(DeltaTableError::schema(format!(
            "{} metadata for field '{}' must be a JSON array",
            ColumnMetadataKey::TypeChanges.as_ref(),
            field.name()
        )));
    };

    items
        .into_iter()
        .map(|item| {
            let raw: RawTypeChange =
                serde_json::from_value(item).map_err(DeltaTableError::generic_err)?;
            TypeChange::from_raw(raw)
        })
        .collect()
}

pub fn add_type_widening_metadata(
    existing: &StructType,
    candidate: &StructType,
) -> DeltaResult<StructType> {
    StructType::try_from_results(candidate.fields().map(|new_field| {
        if let Some(old_field) = existing.field(new_field.name()) {
            rewrite_field(old_field, new_field)
        } else {
            Ok(new_field.clone())
        }
    }))
}

pub fn collect_type_changes(
    existing: &StructType,
    candidate: &StructType,
) -> DeltaResult<Vec<(Vec<String>, TypeChange)>> {
    let mut out = Vec::new();
    collect_struct_type_changes(existing, candidate, &mut Vec::new(), &mut out)?;
    Ok(out)
}

fn names_match(left: &str, right: &str, case_sensitive: bool) -> bool {
    left == right || (!case_sensitive && left.eq_ignore_ascii_case(right))
}

pub(crate) fn alter_column_type(
    schema: &StructType,
    path: &[String],
    full_path: &[String],
    data_type: DataType,
    case_sensitive: bool,
) -> DeltaResult<StructType> {
    let Some((name, nested_path)) = path.split_first() else {
        return Err(DeltaTableError::schema(
            "ALTER COLUMN TYPE requires a column name",
        ));
    };

    let target_index = schema
        .fields()
        .position(|field| field.name() == name)
        .or_else(|| {
            (!case_sensitive)
                .then(|| {
                    schema
                        .fields()
                        .position(|field| field.name().eq_ignore_ascii_case(name))
                })
                .flatten()
        })
        .ok_or_else(|| DeltaTableError::missing_column(full_path.join(".")))?;
    let schema =
        StructType::try_from_results(schema.fields().enumerate().map(|(index, field)| {
            if index == target_index {
                alter_field_type(
                    field,
                    nested_path,
                    full_path,
                    data_type.clone(),
                    case_sensitive,
                )
            } else {
                Ok(field.clone())
            }
        }))?;
    Ok(schema)
}

pub fn is_supported_type_change(from_type: &DataType, to_type: &DataType) -> bool {
    if from_type == to_type {
        return true;
    }

    let (DataType::Primitive(from), DataType::Primitive(to)) = (from_type, to_type) else {
        return false;
    };

    match (from, to) {
        (from, to)
            if integral_rank(from)
                .zip(integral_rank(to))
                .is_some_and(|(a, b)| a < b) =>
        {
            true
        }
        (PrimitiveType::Float, PrimitiveType::Double) => true,
        (
            PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer,
            PrimitiveType::Double,
        ) => true,
        (PrimitiveType::Date, PrimitiveType::TimestampNtz) => true,
        (PrimitiveType::Decimal(from), PrimitiveType::Decimal(to)) => {
            let precision_diff = i16::from(to.precision()) - i16::from(from.precision());
            let scale_diff = i16::from(to.scale()) - i16::from(from.scale());
            precision_diff >= scale_diff && scale_diff >= 0
        }
        (
            PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer,
            PrimitiveType::Decimal(to),
        ) => decimal_wider_than_integral(to.precision(), to.scale(), 10),
        (PrimitiveType::Long, PrimitiveType::Decimal(to)) => {
            decimal_wider_than_integral(to.precision(), to.scale(), 20)
        }
        _ => false,
    }
}

pub fn is_supported_type_change_for_write(
    protocol: &Protocol,
    from_type: &DataType,
    to_type: &DataType,
) -> bool {
    if from_type == to_type {
        return true;
    }
    if !is_supported_type_change(from_type, to_type) {
        return false;
    }
    if !protocol_has_iceberg_compat(protocol) {
        return true;
    }
    is_iceberg_v2_supported_type_change(from_type, to_type)
}

pub fn is_supported_type_change_for_schema_evolution(
    protocol: &Protocol,
    from_type: &DataType,
    to_type: &DataType,
) -> bool {
    if from_type == to_type {
        return true;
    }
    if !is_supported_type_change(from_type, to_type) {
        return false;
    }
    if !protocol_has_iceberg_compat(protocol) {
        return true;
    }
    is_iceberg_v2_supported_type_change(from_type, to_type)
}

fn protocol_has_iceberg_compat(protocol: &Protocol) -> bool {
    protocol.has_writer_feature(&TableFeature::IcebergCompatV1)
        || protocol.has_writer_feature(&TableFeature::IcebergCompatV2)
        || protocol.has_reader_feature(&TableFeature::IcebergCompatV1)
        || protocol.has_reader_feature(&TableFeature::IcebergCompatV2)
}

fn is_iceberg_v2_supported_type_change(from_type: &DataType, to_type: &DataType) -> bool {
    let (DataType::Primitive(from), DataType::Primitive(to)) = (from_type, to_type) else {
        return false;
    };

    match (from, to) {
        (
            PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer,
            PrimitiveType::Double,
        ) => false,
        (PrimitiveType::Date, PrimitiveType::TimestampNtz) => false,
        (
            PrimitiveType::Byte
            | PrimitiveType::Short
            | PrimitiveType::Integer
            | PrimitiveType::Long,
            PrimitiveType::Decimal(_),
        ) => false,
        (PrimitiveType::Decimal(from), PrimitiveType::Decimal(to)) => to.scale() == from.scale(),
        _ => true,
    }
}

fn alter_field_type(
    field: &StructField,
    path: &[String],
    full_path: &[String],
    data_type: DataType,
    case_sensitive: bool,
) -> DeltaResult<StructField> {
    let data_type = if path.is_empty() {
        ensure_leaf_type_alteration(field.data_type(), &data_type, full_path)?;
        if data_types_structurally_equal(field.data_type(), &data_type) {
            field.data_type().clone()
        } else {
            data_type
        }
    } else {
        alter_nested_data_type(
            field.data_type(),
            path,
            full_path,
            data_type,
            case_sensitive,
        )?
    };
    Ok(StructField {
        name: field.name().clone(),
        data_type,
        nullable: field.is_nullable(),
        metadata: field.metadata().clone(),
    })
}

fn data_types_structurally_equal(current: &DataType, target: &DataType) -> bool {
    match (current, target) {
        (DataType::Primitive(a), DataType::Primitive(b)) => a == b,
        (DataType::Array(a), DataType::Array(b)) => {
            a.contains_null() == b.contains_null()
                && data_types_structurally_equal(a.element_type(), b.element_type())
        }
        (DataType::Map(a), DataType::Map(b)) => {
            a.value_contains_null() == b.value_contains_null()
                && data_types_structurally_equal(a.key_type(), b.key_type())
                && data_types_structurally_equal(a.value_type(), b.value_type())
        }
        (DataType::Struct(a), DataType::Struct(b)) => struct_types_structurally_equal(a, b),
        (DataType::Variant(a), DataType::Variant(b)) => struct_types_structurally_equal(a, b),
        _ => false,
    }
}

fn struct_types_structurally_equal(current: &StructType, target: &StructType) -> bool {
    current.fields().len() == target.fields().len()
        && current.fields().zip(target.fields()).all(|(a, b)| {
            a.name() == b.name()
                && a.is_nullable() == b.is_nullable()
                && data_types_structurally_equal(a.data_type(), b.data_type())
        })
}

fn ensure_leaf_type_alteration(
    current: &DataType,
    target: &DataType,
    full_path: &[String],
) -> DeltaResult<()> {
    if data_types_structurally_equal(current, target) {
        return Ok(());
    }
    if !matches!(current, DataType::Primitive(_)) {
        return Err(DeltaTableError::schema(format!(
            "Cannot update non-primitive field '{}' from {} to {}; alter nested leaf fields instead",
            full_path.join("."),
            current,
            target
        )));
    }
    if !matches!(target, DataType::Primitive(_)) {
        return Err(DeltaTableError::schema(format!(
            "Cannot update field '{}' from {} to non-primitive type {}",
            full_path.join("."),
            current,
            target
        )));
    }
    Ok(())
}

fn alter_nested_data_type(
    current: &DataType,
    path: &[String],
    full_path: &[String],
    data_type: DataType,
    case_sensitive: bool,
) -> DeltaResult<DataType> {
    let Some((name, nested_path)) = path.split_first() else {
        ensure_leaf_type_alteration(current, &data_type, full_path)?;
        return Ok(if data_types_structurally_equal(current, &data_type) {
            current.clone()
        } else {
            data_type
        });
    };
    match current {
        DataType::Struct(struct_type) => Ok(DataType::Struct(Box::new(alter_column_type(
            struct_type,
            path,
            full_path,
            data_type,
            case_sensitive,
        )?))),
        DataType::Array(array) if names_match(name, "element", case_sensitive) => {
            Ok(DataType::Array(Box::new(ArrayType::new(
                alter_nested_data_type(
                    array.element_type(),
                    nested_path,
                    full_path,
                    data_type,
                    case_sensitive,
                )?,
                array.contains_null(),
            ))))
        }
        DataType::Map(map) if names_match(name, "key", case_sensitive) => {
            Ok(DataType::Map(Box::new(MapType::new(
                alter_nested_data_type(
                    map.key_type(),
                    nested_path,
                    full_path,
                    data_type,
                    case_sensitive,
                )?,
                map.value_type().clone(),
                map.value_contains_null(),
            ))))
        }
        DataType::Map(map) if names_match(name, "value", case_sensitive) => {
            Ok(DataType::Map(Box::new(MapType::new(
                map.key_type().clone(),
                alter_nested_data_type(
                    map.value_type(),
                    nested_path,
                    full_path,
                    data_type,
                    case_sensitive,
                )?,
                map.value_contains_null(),
            ))))
        }
        DataType::Array(_) => Err(DeltaTableError::schema(format!(
            "expected 'element' for array column path, found '{name}'"
        ))),
        DataType::Map(_) => Err(DeltaTableError::schema(format!(
            "expected 'key' or 'value' for map column path, found '{name}'"
        ))),
        other => Err(DeltaTableError::schema(format!(
            "cannot resolve ALTER COLUMN TYPE path segment '{name}' through {other}"
        ))),
    }
}

fn field_contains_type_widening_metadata(field: &StructField) -> bool {
    field
        .metadata()
        .contains_key(ColumnMetadataKey::TypeChanges.as_ref())
        || match field.data_type() {
            DataType::Struct(st) => schema_contains_type_widening_metadata(st),
            DataType::Array(array) => type_contains_type_widening_metadata(array.element_type()),
            DataType::Map(map) => {
                type_contains_type_widening_metadata(map.key_type())
                    || type_contains_type_widening_metadata(map.value_type())
            }
            _ => false,
        }
}

fn type_contains_type_widening_metadata(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(st) => schema_contains_type_widening_metadata(st),
        DataType::Array(array) => type_contains_type_widening_metadata(array.element_type()),
        DataType::Map(map) => {
            type_contains_type_widening_metadata(map.key_type())
                || type_contains_type_widening_metadata(map.value_type())
        }
        _ => false,
    }
}

fn validate_struct_type(schema: &StructType, path: &mut Vec<String>) -> DeltaResult<()> {
    for field in schema.fields() {
        path.push(field.name().clone());
        validate_field(field, path)?;
        path.pop();
    }
    Ok(())
}

fn validate_field(field: &StructField, path: &mut Vec<String>) -> DeltaResult<()> {
    let mut latest_by_path: HashMap<Vec<String>, DataType> = HashMap::new();
    for change in type_changes_from_field(field)? {
        let full_path = format_type_change_path(path, &change.field_path);
        if !is_supported_type_change(&change.from_type, &change.to_type) {
            return Err(DeltaTableError::Unsupported(format!(
                "unsupported Delta type widening change at {full_path}: {} -> {}",
                change.from_type, change.to_type
            )));
        }

        let leaf_type = resolve_field_path(field.data_type(), &change.field_path).map_err(|e| {
            DeltaTableError::schema(format!(
                "invalid {} metadata at {full_path}: {e}",
                ColumnMetadataKey::TypeChanges.as_ref()
            ))
        })?;
        if !matches!(leaf_type, DataType::Primitive(_)) {
            return Err(DeltaTableError::schema(format!(
                "invalid {} metadata at {full_path}: fieldPath does not resolve to an atomic type",
                ColumnMetadataKey::TypeChanges.as_ref()
            )));
        }
        latest_by_path.insert(change.field_path.clone(), change.to_type);
    }

    for (field_path, latest_to_type) in latest_by_path {
        let leaf_type = resolve_field_path(field.data_type(), &field_path)?;
        if leaf_type != &latest_to_type {
            let full_path = format_type_change_path(path, &field_path);
            return Err(DeltaTableError::schema(format!(
                "invalid {} metadata at {full_path}: latest toType {} does not match schema type {}",
                ColumnMetadataKey::TypeChanges.as_ref(),
                latest_to_type,
                leaf_type
            )));
        }
    }

    match field.data_type() {
        DataType::Struct(st) => validate_struct_type(st, path)?,
        DataType::Array(array) => validate_type_for_nested_structs(array.element_type(), path)?,
        DataType::Map(map) => {
            validate_type_for_nested_structs(map.key_type(), path)?;
            validate_type_for_nested_structs(map.value_type(), path)?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_type_for_nested_structs(
    data_type: &DataType,
    path: &mut Vec<String>,
) -> DeltaResult<()> {
    match data_type {
        DataType::Struct(st) => validate_struct_type(st, path),
        DataType::Array(array) => validate_type_for_nested_structs(array.element_type(), path),
        DataType::Map(map) => {
            validate_type_for_nested_structs(map.key_type(), path)?;
            validate_type_for_nested_structs(map.value_type(), path)
        }
        _ => Ok(()),
    }
}

fn rewrite_field(existing: &StructField, candidate: &StructField) -> DeltaResult<StructField> {
    let (data_type, changes) =
        rewrite_data_type(existing.data_type(), candidate.data_type(), Vec::new())?;

    let mut rewritten = StructField {
        name: candidate.name().clone(),
        data_type,
        nullable: candidate.is_nullable(),
        metadata: candidate.metadata().clone(),
    };

    for (key, existing_value) in existing.metadata() {
        rewritten
            .metadata
            .entry(key.clone())
            .or_insert_with(|| existing_value.clone());
    }

    append_type_changes_to_field(rewritten, changes)
}

fn rewrite_data_type(
    existing: &DataType,
    candidate: &DataType,
    field_path: Vec<String>,
) -> DeltaResult<(DataType, Vec<TypeChange>)> {
    match (existing, candidate) {
        (DataType::Struct(old), DataType::Struct(new)) => Ok((
            DataType::Struct(Box::new(add_type_widening_metadata(old, new)?)),
            Vec::new(),
        )),
        (DataType::Array(old), DataType::Array(new)) => {
            let mut child_path = field_path;
            child_path.push("element".to_string());
            let (element_type, changes) =
                rewrite_data_type(old.element_type(), new.element_type(), child_path)?;
            Ok((
                DataType::Array(Box::new(ArrayType::new(element_type, new.contains_null()))),
                changes,
            ))
        }
        (DataType::Map(old), DataType::Map(new)) => {
            let mut key_path = field_path.clone();
            key_path.push("key".to_string());
            let (key_type, mut changes) =
                rewrite_data_type(old.key_type(), new.key_type(), key_path)?;

            let mut value_path = field_path;
            value_path.push("value".to_string());
            let (value_type, value_changes) =
                rewrite_data_type(old.value_type(), new.value_type(), value_path)?;
            changes.extend(value_changes);

            Ok((
                DataType::Map(Box::new(MapType::new(
                    key_type,
                    value_type,
                    new.value_contains_null(),
                ))),
                changes,
            ))
        }
        (old, new) if old == new => Ok((new.clone(), Vec::new())),
        (old @ DataType::Primitive(_), new @ DataType::Primitive(_)) => {
            if !is_supported_type_change(old, new) {
                return Err(DeltaTableError::schema(format!(
                    "unsupported Delta type widening change: {old} -> {new}"
                )));
            }
            Ok((
                new.clone(),
                vec![TypeChange {
                    from_type: old.clone(),
                    to_type: new.clone(),
                    field_path,
                    table_version: None,
                }],
            ))
        }
        (old, new) => Err(DeltaTableError::schema(format!(
            "unsupported Delta schema type change: {old} -> {new}"
        ))),
    }
}

fn collect_struct_type_changes(
    existing: &StructType,
    candidate: &StructType,
    path: &mut Vec<String>,
    out: &mut Vec<(Vec<String>, TypeChange)>,
) -> DeltaResult<()> {
    for new_field in candidate.fields() {
        let Some(old_field) = existing.field(new_field.name()) else {
            continue;
        };
        path.push(new_field.name().clone());
        collect_data_type_changes(
            old_field.data_type(),
            new_field.data_type(),
            Vec::new(),
            path,
            out,
        )?;
        path.pop();
    }
    Ok(())
}

fn collect_data_type_changes(
    existing: &DataType,
    candidate: &DataType,
    field_path: Vec<String>,
    struct_path: &mut Vec<String>,
    out: &mut Vec<(Vec<String>, TypeChange)>,
) -> DeltaResult<()> {
    match (existing, candidate) {
        (DataType::Struct(old), DataType::Struct(new)) => {
            collect_struct_type_changes(old, new, struct_path, out)
        }
        (DataType::Array(old), DataType::Array(new)) => {
            let mut child_path = field_path;
            child_path.push("element".to_string());
            collect_data_type_changes(
                old.element_type(),
                new.element_type(),
                child_path,
                struct_path,
                out,
            )
        }
        (DataType::Map(old), DataType::Map(new)) => {
            let mut key_path = field_path.clone();
            key_path.push("key".to_string());
            collect_data_type_changes(old.key_type(), new.key_type(), key_path, struct_path, out)?;
            let mut value_path = field_path;
            value_path.push("value".to_string());
            collect_data_type_changes(
                old.value_type(),
                new.value_type(),
                value_path,
                struct_path,
                out,
            )
        }
        (old, new) if old == new => Ok(()),
        (old @ DataType::Primitive(_), new @ DataType::Primitive(_)) => {
            if !is_supported_type_change(old, new) {
                return Err(DeltaTableError::schema(format!(
                    "unsupported Delta type widening change at {}: {old} -> {new}",
                    format_type_change_path(struct_path, &field_path)
                )));
            }
            out.push((
                struct_path.clone(),
                TypeChange {
                    from_type: old.clone(),
                    to_type: new.clone(),
                    field_path,
                    table_version: None,
                },
            ));
            Ok(())
        }
        (old, new) => Err(DeltaTableError::schema(format!(
            "unsupported Delta schema type change at {}: {old} -> {new}",
            struct_path.join(".")
        ))),
    }
}

fn append_type_changes_to_field(
    mut field: StructField,
    changes: Vec<TypeChange>,
) -> DeltaResult<StructField> {
    if changes.is_empty() {
        return Ok(field);
    }

    let mut all_changes = type_changes_from_field(&field)?;
    all_changes.extend(changes);
    let json_changes = all_changes
        .iter()
        .map(|change| serde_json::to_value(change.to_raw()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(DeltaTableError::generic_err)?;
    field.metadata.insert(
        ColumnMetadataKey::TypeChanges.as_ref().to_string(),
        MetadataValue::Other(Value::Array(json_changes)),
    );
    Ok(field)
}

fn metadata_value_to_json(value: &MetadataValue) -> DeltaResult<Value> {
    match value {
        MetadataValue::Other(value) => Ok(value.clone()),
        MetadataValue::String(value) => {
            serde_json::from_str(value).map_err(DeltaTableError::generic_err)
        }
        other => Err(DeltaTableError::schema(format!(
            "{} metadata must be a JSON array, found {other}",
            ColumnMetadataKey::TypeChanges.as_ref()
        ))),
    }
}

fn parse_field_path(field_path: Option<&str>) -> DeltaResult<Vec<String>> {
    let Some(field_path) = field_path else {
        return Ok(Vec::new());
    };
    let field_path = field_path.trim();
    if field_path.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    for part in field_path.split('.') {
        let part = part.trim();
        if part.is_empty() {
            return Err(DeltaTableError::schema(format!(
                "invalid empty segment in {} fieldPath '{field_path}'",
                ColumnMetadataKey::TypeChanges.as_ref()
            )));
        }
        out.push(part.to_string());
    }
    Ok(out)
}

fn parse_atomic_delta_type(value: &str) -> DeltaResult<DataType> {
    let normalized = value
        .trim()
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();

    match normalized.as_str() {
        "string" => Ok(DataType::STRING),
        "long" => Ok(DataType::LONG),
        "integer" | "int" => Ok(DataType::INTEGER),
        "short" => Ok(DataType::SHORT),
        "byte" => Ok(DataType::BYTE),
        "float" => Ok(DataType::FLOAT),
        "double" => Ok(DataType::DOUBLE),
        "boolean" => Ok(DataType::BOOLEAN),
        "binary" => Ok(DataType::BINARY),
        "date" => Ok(DataType::DATE),
        "timestamp" => Ok(DataType::TIMESTAMP),
        "timestamp_ntz" | "timestampntz" => Ok(DataType::TIMESTAMP_NTZ),
        value if let Some(inner) = value.strip_circumfix("decimal(", ')') => {
            let (precision, scale) = inner.split_once(',').ok_or_else(|| {
                DeltaTableError::schema(format!(
                    "invalid decimal type in delta.typeChanges: {value}"
                ))
            })?;
            let precision = precision.parse::<u8>().map_err(|e| {
                DeltaTableError::schema(format!(
                    "invalid decimal precision in delta.typeChanges '{value}': {e}"
                ))
            })?;
            let scale = scale.parse::<u8>().map_err(|e| {
                DeltaTableError::schema(format!(
                    "invalid decimal scale in delta.typeChanges '{value}': {e}"
                ))
            })?;
            DataType::decimal(precision, scale)
        }
        other => Err(DeltaTableError::schema(format!(
            "unsupported type in delta.typeChanges: {other}"
        ))),
    }
}

fn resolve_field_path<'a>(
    mut data_type: &'a DataType,
    field_path: &[String],
) -> DeltaResult<&'a DataType> {
    for segment in field_path {
        match (data_type, segment.as_str()) {
            (DataType::Array(array), "element") => data_type = array.element_type(),
            (DataType::Map(map), "key") => data_type = map.key_type(),
            (DataType::Map(map), "value") => data_type = map.value_type(),
            (DataType::Array(_), other) => {
                return Err(DeltaTableError::schema(format!(
                    "expected 'element' for array type change path, found '{other}'"
                )));
            }
            (DataType::Map(_), other) => {
                return Err(DeltaTableError::schema(format!(
                    "expected 'key' or 'value' for map type change path, found '{other}'"
                )));
            }
            (other_type, other) => {
                return Err(DeltaTableError::schema(format!(
                    "cannot resolve type change path segment '{other}' through {other_type}"
                )));
            }
        }
    }
    Ok(data_type)
}

pub fn format_type_change_path(struct_path: &[String], field_path: &[String]) -> String {
    let mut path = struct_path.to_vec();
    path.extend(field_path.iter().cloned());
    path.join(".")
}

fn integral_rank(data_type: &PrimitiveType) -> Option<u8> {
    match data_type {
        PrimitiveType::Byte => Some(1),
        PrimitiveType::Short => Some(2),
        PrimitiveType::Integer => Some(3),
        PrimitiveType::Long => Some(4),
        _ => None,
    }
}

fn decimal_wider_than_integral(precision: u8, scale: u8, base_precision: u8) -> bool {
    precision >= base_precision && precision - base_precision >= scale
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::schema::{ColumnMappingBase, assign_column_mapping, evolve_schema};
    use crate::spec::{ColumnMappingMode, Metadata};

    #[test]
    fn nested_widening_preserves_column_mapping_and_records_type_changes() -> DeltaResult<()> {
        let base = StructType::try_new(vec![
            StructField::new(
                "Payload",
                DataType::Struct(Box::new(StructType::try_new(vec![
                    StructField::new("Val", DataType::INTEGER, true),
                    StructField::new("Price", DataType::decimal(5, 2)?, true),
                ])?)),
                true,
            ),
            StructField::new(
                "arr",
                DataType::Array(Box::new(ArrayType::new(
                    DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                        "x",
                        DataType::SHORT,
                        true,
                    )])?)),
                    true,
                ))),
                true,
            ),
            StructField::new(
                "m",
                DataType::Map(Box::new(MapType::new(
                    DataType::BYTE,
                    DataType::FLOAT,
                    true,
                ))),
                true,
            ),
        ])?;

        let mut config = HashMap::new();
        let mapped = assign_column_mapping(
            &base,
            ColumnMappingMode::Name,
            ColumnMappingBase::After(0),
            &mut config,
        )?;
        let max_id_before = config.get("delta.columnMapping.maxColumnId").cloned();
        let metadata = Metadata::try_new(None, None, mapped.clone(), vec![], 0, config)?;

        let p1 = vec!["payload".into(), "val".into()];
        let c1 = alter_column_type(&mapped, &p1, &p1, DataType::LONG, false)?;
        let p2 = vec!["Payload".into(), "Price".into()];
        let c2 = alter_column_type(&c1, &p2, &p2, DataType::decimal(10, 4)?, true)?;
        let p3 = vec!["arr".into(), "element".into(), "x".into()];
        let c3 = alter_column_type(&c2, &p3, &p3, DataType::LONG, false)?;
        let p4 = vec!["m".into(), "key".into()];
        let c4 = alter_column_type(&c3, &p4, &p4, DataType::INTEGER, false)?;
        let p5 = vec!["m".into(), "value".into()];
        let c5 = alter_column_type(&c4, &p5, &p5, DataType::DOUBLE, false)?;

        let with_tc = add_type_widening_metadata(&mapped, &c5)?;
        validate_type_widening_metadata(&with_tc)?;
        let (final_schema, final_meta) =
            evolve_schema(&mapped, &with_tc, &metadata, ColumnMappingMode::Name)?;

        // maxColumnId and every column mapping id/physicalName must be preserved.
        assert_eq!(
            final_meta
                .configuration()
                .get("delta.columnMapping.maxColumnId"),
            max_id_before.as_ref()
        );
        for (before_f, after_f) in mapped.fields().zip(final_schema.fields()) {
            assert_eq!(before_f.name(), after_f.name());
            assert_eq!(
                before_f.get_config_value(&ColumnMetadataKey::ColumnMappingId),
                after_f.get_config_value(&ColumnMetadataKey::ColumnMappingId)
            );
            assert_eq!(
                before_f.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName),
                after_f.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
            );
        }

        // Check nested struct field mapping preservation and delta.typeChanges placement.
        let DataType::Struct(before_payload) =
            mapped.field("Payload").expect("Payload").data_type()
        else {
            unreachable!();
        };
        let DataType::Struct(after_payload) =
            final_schema.field("Payload").expect("Payload").data_type()
        else {
            unreachable!();
        };
        for field_name in ["Val", "Price"] {
            let b = before_payload.field(field_name).expect("before field");
            let a = after_payload.field(field_name).expect("after field");
            assert_eq!(
                b.get_config_value(&ColumnMetadataKey::ColumnMappingId),
                a.get_config_value(&ColumnMetadataKey::ColumnMappingId)
            );
            assert_eq!(
                b.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName),
                a.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
            );
            assert_eq!(type_changes_from_field(a)?.len(), 1);
        }

        // Map key/value type changes live on `m` with fieldPath "key" and "value".
        let map_changes = type_changes_from_field(final_schema.field("m").expect("m"))?;
        assert_eq!(map_changes.len(), 2);
        assert_eq!(map_changes[0].field_path, vec!["key".to_string()]);
        assert_eq!(map_changes[1].field_path, vec!["value".to_string()]);

        // Case-sensitive mismatch is rejected.
        assert!(alter_column_type(&mapped, &p1, &p1, DataType::LONG, true).is_err());

        // Non-leaf struct/array/map direct replacement is rejected.
        assert!(
            alter_column_type(
                &mapped,
                &["Payload".into()],
                &["Payload".into()],
                DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                    "Val",
                    DataType::LONG,
                    true,
                )])?)),
                false,
            )
            .is_err()
        );
        assert!(
            alter_column_type(
                &mapped,
                &["m".into()],
                &["m".into()],
                DataType::Map(Box::new(MapType::new(
                    DataType::INTEGER,
                    DataType::DOUBLE,
                    true,
                ))),
                false,
            )
            .is_err()
        );

        // Narrowing & invalid decimal changes are rejected by collect_type_changes.
        let narrowed = alter_column_type(&final_schema, &p1, &p1, DataType::INTEGER, false)?;
        assert!(collect_type_changes(&final_schema, &narrowed).is_err());
        let bad_decimal =
            alter_column_type(&final_schema, &p2, &p2, DataType::decimal(11, 6)?, false)?;
        assert!(collect_type_changes(&final_schema, &bad_decimal).is_err());
        Ok(())
    }

    #[test]
    fn noop_non_leaf_alter_ignores_nested_field_metadata() -> DeltaResult<()> {
        let base = StructType::try_new(vec![
            StructField::new(
                "s",
                DataType::Struct(Box::new(StructType::try_new(vec![
                    StructField::new("a", DataType::INTEGER, true)
                        .with_metadata([("comment", MetadataValue::String("nested doc".into()))]),
                ])?)),
                true,
            ),
            StructField::new(
                "arr",
                DataType::Array(Box::new(ArrayType::new(
                    DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                        "x",
                        DataType::INTEGER,
                        true,
                    )])?)),
                    true,
                ))),
                true,
            ),
        ])?;

        let mut config = HashMap::new();
        let mapped = assign_column_mapping(
            &base,
            ColumnMappingMode::Name,
            ColumnMappingBase::After(0),
            &mut config,
        )?;
        // Also widen s.a -> LONG so delta.typeChanges metadata exists on the nested StructField.
        let widened = alter_column_type(
            &mapped,
            &["s".into(), "a".into()],
            &["s".into(), "a".into()],
            DataType::LONG,
            false,
        )?;
        let with_tc = add_type_widening_metadata(&mapped, &widened)?;

        // Structurally identical target with empty metadata must succeed as a no-op and preserve
        // column mapping / comment / delta.typeChanges metadata.
        let target_s = DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
            "a",
            DataType::LONG,
            true,
        )])?));
        let noop_s = alter_column_type(&with_tc, &["s".into()], &["s".into()], target_s, false)?;
        assert_eq!(noop_s, with_tc);
        assert!(collect_type_changes(&with_tc, &noop_s)?.is_empty());

        let target_arr = DataType::Array(Box::new(ArrayType::new(
            DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                "x",
                DataType::INTEGER,
                true,
            )])?)),
            true,
        )));
        let noop_arr = alter_column_type(
            &with_tc,
            &["arr".into()],
            &["arr".into()],
            target_arr,
            false,
        )?;
        assert_eq!(noop_arr, with_tc);
        assert!(collect_type_changes(&with_tc, &noop_arr)?.is_empty());

        // Any actual structural difference (nested type, nullability, or field name) must fail.
        for bad_target in [
            DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                "a",
                DataType::decimal(20, 0)?,
                true,
            )])?)),
            DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                "a",
                DataType::LONG,
                false,
            )])?)),
            DataType::Struct(Box::new(StructType::try_new(vec![StructField::new(
                "renamed",
                DataType::LONG,
                true,
            )])?)),
        ] {
            assert!(
                alter_column_type(&with_tc, &["s".into()], &["s".into()], bad_target, false)
                    .is_err()
            );
        }
        Ok(())
    }
}
