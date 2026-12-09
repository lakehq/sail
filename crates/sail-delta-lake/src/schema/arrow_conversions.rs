// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
};
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
    SchemaRef as ArrowSchemaRef, TimeUnit,
};
use datafusion::arrow::error::ArrowError;
use itertools::Itertools;
use parquet_variant_compute::VariantType;
use sail_common::spec::{
    SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY, SPARK_METADATA_JSON_KEY,
};
use sail_common_datafusion::variant::{
    is_marked_variant_storage_type, is_variant_storage_field, variant_metadata_field,
};

use crate::schema::mapping::is_column_mapping_metadata_key;
use crate::spec::schema::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, PrimitiveType, StructField,
    StructType,
};

pub(crate) fn unshredded_variant_arrow_type() -> ArrowDataType {
    ArrowDataType::Struct(
        vec![
            // Keep Variant identity when scalar folding drops parent metadata.
            variant_metadata_field(ArrowDataType::Binary, false),
            ArrowField::new("value", ArrowDataType::Binary, false),
        ]
        .into(),
    )
}

fn contains_void_delta_type(dt: &DataType) -> bool {
    match dt {
        DataType::Primitive(PrimitiveType::Void) => true,
        DataType::Primitive(_) | DataType::Variant(_) => false,
        DataType::Struct(st) => st
            .fields()
            .any(|field| contains_void_delta_type(field.data_type())),
        DataType::Array(arr) => contains_void_delta_type(arr.element_type()),
        DataType::Map(map) => {
            contains_void_delta_type(map.key_type()) || contains_void_delta_type(map.value_type())
        }
    }
}

// ── Delta → Arrow ────────────────────────────────────────────────────────────

impl TryFrom<&StructType> for ArrowSchema {
    type Error = ArrowError;
    fn try_from(s: &StructType) -> Result<Self, ArrowError> {
        let fields: Vec<ArrowField> = s.fields().map(ArrowField::try_from).try_collect()?;
        Ok(Self::new(fields))
    }
}

impl TryFrom<&StructField> for ArrowField {
    type Error = ArrowError;
    fn try_from(f: &StructField) -> Result<Self, ArrowError> {
        let mut metadata = HashMap::new();
        let mut spark_metadata = serde_json::Map::new();
        for (key, val) in f.metadata() {
            let string_val = match val {
                MetadataValue::String(s) => s.clone(),
                _ => serde_json::to_string(val)
                    .map_err(|err| ArrowError::JsonError(err.to_string()))?,
            };
            metadata.insert(key.clone(), string_val);
            if !is_delta_internal_field_metadata_key(key) {
                spark_metadata.insert(key.clone(), metadata_value_to_json(val));
            }
        }
        if !spark_metadata.is_empty() && !metadata.contains_key(SPARK_METADATA_JSON_KEY) {
            metadata.insert(
                SPARK_METADATA_JSON_KEY.to_string(),
                serde_json::Value::Object(spark_metadata).to_string(),
            );
        }
        if matches!(f.data_type(), DataType::Variant(_)) {
            metadata.insert(
                EXTENSION_TYPE_NAME_KEY.to_string(),
                VariantType::NAME.to_string(),
            );
        }

        let arrow_dt = ArrowDataType::try_from(f.data_type())?;
        let nullable = f.is_nullable() || matches!(arrow_dt, ArrowDataType::Null);
        Ok(ArrowField::new(f.name(), arrow_dt, nullable).with_metadata(metadata))
    }
}

fn is_delta_internal_field_metadata_key(key: &str) -> bool {
    key == SPARK_METADATA_JSON_KEY
        || key == SAIL_SPARK_UDT_METADATA_KEY
        || key == SAIL_SPARK_INTERVAL_METADATA_KEY
        || key.starts_with("SAIL::spark::")
        || is_column_mapping_metadata_key(key)
        || key == ColumnMetadataKey::GenerationExpression.as_ref()
        || key == ColumnMetadataKey::CurrentDefault.as_ref()
        || key == ColumnMetadataKey::IdentityStart.as_ref()
        || key == ColumnMetadataKey::IdentityStep.as_ref()
        || key == ColumnMetadataKey::IdentityHighWaterMark.as_ref()
        || key == ColumnMetadataKey::IdentityAllowExplicitInsert.as_ref()
        || key == ColumnMetadataKey::TypeChanges.as_ref()
        || key == "delta.isInternalColumn"
        || key == "delta.metadataSpec"
}

fn metadata_value_to_json(value: &MetadataValue) -> serde_json::Value {
    match value {
        MetadataValue::Number(n) => serde_json::Value::Number((*n).into()),
        MetadataValue::String(s) => serde_json::Value::String(s.clone()),
        MetadataValue::Boolean(b) => serde_json::Value::Bool(*b),
        MetadataValue::Other(v) => v.clone(),
    }
}

impl TryFrom<&ArrayType> for ArrowField {
    type Error = ArrowError;
    fn try_from(a: &ArrayType) -> Result<Self, ArrowError> {
        if contains_void_delta_type(a.element_type()) {
            return Err(ArrowError::SchemaError(
                "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] NullType (VOID) is not supported inside Array".to_string(),
            ));
        }
        ArrowField::try_from(&StructField::new(
            "element",
            a.element_type().clone(),
            a.contains_null(),
        ))
    }
}

impl TryFrom<&MapType> for ArrowField {
    type Error = ArrowError;
    fn try_from(m: &MapType) -> Result<Self, ArrowError> {
        if contains_void_delta_type(m.key_type()) || contains_void_delta_type(m.value_type()) {
            return Err(ArrowError::SchemaError(
                "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] NullType (VOID) is not supported inside Map".to_string(),
            ));
        }
        let key_field = ArrowField::try_from(&StructField::not_null("key", m.key_type().clone()))?;
        let value_field = ArrowField::try_from(&StructField::new(
            "value",
            m.value_type().clone(),
            m.value_contains_null(),
        ))?;
        Ok(ArrowField::new(
            "key_value",
            ArrowDataType::Struct(vec![key_field, value_field].into()),
            false,
        ))
    }
}

impl TryFrom<&DataType> for ArrowDataType {
    type Error = ArrowError;
    fn try_from(t: &DataType) -> Result<Self, ArrowError> {
        match t {
            DataType::Primitive(p) => match p {
                PrimitiveType::String => Ok(Self::Utf8),
                PrimitiveType::Long => Ok(Self::Int64),
                PrimitiveType::Integer => Ok(Self::Int32),
                PrimitiveType::Short => Ok(Self::Int16),
                PrimitiveType::Byte => Ok(Self::Int8),
                PrimitiveType::Float => Ok(Self::Float32),
                PrimitiveType::Double => Ok(Self::Float64),
                PrimitiveType::Boolean => Ok(Self::Boolean),
                PrimitiveType::Binary => Ok(Self::Binary),
                PrimitiveType::Decimal(dtype) => {
                    Ok(Self::Decimal128(dtype.precision(), dtype.scale() as i8))
                }
                PrimitiveType::Date => Ok(Self::Date32),
                PrimitiveType::Timestamp => {
                    Ok(Self::Timestamp(TimeUnit::Microsecond, Some("UTC".into())))
                }
                PrimitiveType::TimestampNtz => Ok(Self::Timestamp(TimeUnit::Microsecond, None)),
                PrimitiveType::Void => Ok(Self::Null),
            },
            DataType::Struct(s) => Ok(Self::Struct(
                s.fields()
                    .map(ArrowField::try_from)
                    .collect::<Result<Vec<ArrowField>, ArrowError>>()?
                    .into(),
            )),
            DataType::Array(a) => Ok(Self::List(Arc::new(ArrowField::try_from(a.as_ref())?))),
            DataType::Map(m) => Ok(Self::Map(
                Arc::new(ArrowField::try_from(m.as_ref())?),
                false,
            )),
            DataType::Variant(_) => {
                if *t == DataType::unshredded_variant() {
                    Ok(unshredded_variant_arrow_type())
                } else {
                    Err(ArrowError::SchemaError(
                        "Incorrect Variant Schema: only unshredded variant is supported"
                            .to_string(),
                    ))
                }
            }
        }
    }
}

// ── Arrow → Delta ────────────────────────────────────────────────────────────

impl TryFrom<&ArrowSchema> for StructType {
    type Error = ArrowError;
    fn try_from(arrow_schema: &ArrowSchema) -> Result<Self, ArrowError> {
        StructType::try_from_results(
            arrow_schema
                .fields()
                .iter()
                .map(|field| StructField::try_from(field.as_ref())),
        )
        .map_err(|e| ArrowError::from_external_error(Box::new(e)))
    }
}

impl TryFrom<ArrowSchemaRef> for StructType {
    type Error = ArrowError;
    fn try_from(arrow_schema: ArrowSchemaRef) -> Result<Self, ArrowError> {
        StructType::try_from(arrow_schema.as_ref())
    }
}

fn unwrap_encoded_arrow_field(field: &ArrowField) -> std::borrow::Cow<'_, ArrowField> {
    match field.data_type() {
        ArrowDataType::Dictionary(_, value_type) => std::borrow::Cow::Owned(
            unwrap_encoded_arrow_field(&field.clone().with_data_type((**value_type).clone()))
                .into_owned(),
        ),
        ArrowDataType::RunEndEncoded(_, values_field) => {
            let mut next = field
                .clone()
                .with_data_type(values_field.data_type().clone());
            if !next.metadata().contains_key(EXTENSION_TYPE_NAME_KEY)
                && let Some(ext) = values_field.metadata().get(EXTENSION_TYPE_NAME_KEY)
            {
                let mut meta = next.metadata().clone();
                meta.insert(EXTENSION_TYPE_NAME_KEY.to_string(), ext.clone());
                if let Some(ext_meta) = values_field.metadata().get(EXTENSION_TYPE_METADATA_KEY) {
                    meta.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), ext_meta.clone());
                }
                next = next.with_metadata(meta);
            }
            std::borrow::Cow::Owned(unwrap_encoded_arrow_field(&next).into_owned())
        }
        _ => std::borrow::Cow::Borrowed(field),
    }
}

impl TryFrom<&ArrowField> for StructField {
    type Error = ArrowError;
    fn try_from(arrow_field: &ArrowField) -> Result<Self, ArrowError> {
        let unwrapped_field = unwrap_encoded_arrow_field(arrow_field);
        let is_variant = is_variant_storage_field(unwrapped_field.as_ref());
        let data_type = if is_variant {
            if !is_unshredded_variant_arrow_type(unwrapped_field.data_type()) {
                return Err(ArrowError::SchemaError(format!(
                    "Invalid Variant data type for Delta Lake: {}",
                    arrow_field.data_type()
                )));
            }
            DataType::unshredded_variant()
        } else {
            DataType::try_from(unwrapped_field.data_type())?
        };
        let mut metadata = HashMap::new();
        if let Some(spark_json) = arrow_field.metadata().get(SPARK_METADATA_JSON_KEY) {
            let parsed = serde_json::from_str::<serde_json::Value>(spark_json).map_err(|e| {
                ArrowError::JsonError(format!(
                    "{SPARK_METADATA_JSON_KEY} contains invalid JSON: {e}"
                ))
            })?;
            let serde_json::Value::Object(entries) = parsed else {
                return Err(ArrowError::SchemaError(format!(
                    "{SPARK_METADATA_JSON_KEY} must contain a JSON object, got {parsed:?}"
                )));
            };
            for (k, v) in entries {
                if k == SPARK_METADATA_JSON_KEY
                    || (is_variant
                        && (k == EXTENSION_TYPE_NAME_KEY || k == EXTENSION_TYPE_METADATA_KEY))
                {
                    continue;
                }
                let value = if k == ColumnMetadataKey::ColumnMappingPhysicalName.as_ref() {
                    match v {
                        serde_json::Value::String(s) => MetadataValue::String(s),
                        other => MetadataValue::String(other.to_string()),
                    }
                } else {
                    json_to_metadata_value(v)
                };
                metadata.insert(k, value);
            }
        }
        for (k, v) in arrow_field.metadata() {
            if k == SPARK_METADATA_JSON_KEY
                || (is_variant
                    && (k == EXTENSION_TYPE_NAME_KEY || k == EXTENSION_TYPE_METADATA_KEY))
            {
                continue;
            }
            let value = parse_keyed_metadata_value(k, v);
            if k == "comment" || is_delta_internal_field_metadata_key(k) {
                metadata.insert(k.clone(), value);
            } else {
                metadata.entry(k.clone()).or_insert(value);
            }
        }
        Ok(StructField::new(
            arrow_field.name().clone(),
            data_type,
            arrow_field.is_nullable(),
        )
        .with_metadata(metadata))
    }
}

fn json_to_metadata_value(value: serde_json::Value) -> MetadataValue {
    match value {
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(MetadataValue::Number)
            .unwrap_or_else(|| MetadataValue::Other(serde_json::Value::Number(n))),
        serde_json::Value::Bool(b) => MetadataValue::Boolean(b),
        serde_json::Value::String(s) => MetadataValue::String(s),
        other => MetadataValue::Other(other),
    }
}

fn parse_keyed_metadata_value(key: &str, v: &str) -> MetadataValue {
    match key {
        "delta.columnMapping.id"
        | "parquet.field.id"
        | "delta.identity.start"
        | "delta.identity.step"
        | "delta.identity.highWaterMark" => v
            .parse::<i64>()
            .map(MetadataValue::Number)
            .unwrap_or_else(|_| MetadataValue::String(v.to_string())),
        "delta.identity.allowExplicitInsert" | "delta.isInternalColumn" => v
            .parse::<bool>()
            .map(MetadataValue::Boolean)
            .unwrap_or_else(|_| MetadataValue::String(v.to_string())),
        "delta.columnMapping.nested.ids"
        | "parquet.field.nested.ids"
        | "delta.typeChanges"
        | "delta.metadataSpec" => match serde_json::from_str::<serde_json::Value>(v) {
            Ok(val @ (serde_json::Value::Array(_) | serde_json::Value::Object(_))) => {
                MetadataValue::Other(val)
            }
            _ => MetadataValue::String(v.to_string()),
        },
        _ => MetadataValue::String(v.to_string()),
    }
}

fn is_unshredded_variant_arrow_type(data_type: &ArrowDataType) -> bool {
    let ArrowDataType::Struct(fields) = data_type else {
        return false;
    };
    fields.len() == 2
        && ["metadata", "value"].iter().all(|name| {
            fields.iter().any(|field| {
                field.name() == name
                    && matches!(
                        field.data_type(),
                        ArrowDataType::Binary
                            | ArrowDataType::LargeBinary
                            | ArrowDataType::BinaryView
                    )
            })
        })
}

impl TryFrom<&ArrowDataType> for DataType {
    type Error = ArrowError;
    fn try_from(arrow_datatype: &ArrowDataType) -> Result<Self, ArrowError> {
        match arrow_datatype {
            ArrowDataType::Null => Ok(DataType::VOID),
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
                Ok(DataType::STRING)
            }
            ArrowDataType::UInt64 => {
                DataType::decimal(20, 0).map_err(|e| ArrowError::from_external_error(Box::new(e)))
            }
            ArrowDataType::Int64 | ArrowDataType::UInt32 => Ok(DataType::LONG),
            ArrowDataType::Int32 | ArrowDataType::UInt16 => Ok(DataType::INTEGER),
            ArrowDataType::Int16 | ArrowDataType::UInt8 => Ok(DataType::SHORT),
            ArrowDataType::Int8 => Ok(DataType::BYTE),
            ArrowDataType::Float32 => Ok(DataType::FLOAT),
            ArrowDataType::Float64 => Ok(DataType::DOUBLE),
            ArrowDataType::Boolean => Ok(DataType::BOOLEAN),
            ArrowDataType::Binary
            | ArrowDataType::FixedSizeBinary(_)
            | ArrowDataType::LargeBinary
            | ArrowDataType::BinaryView => Ok(DataType::BINARY),
            ArrowDataType::Decimal32(p, s)
            | ArrowDataType::Decimal64(p, s)
            | ArrowDataType::Decimal128(p, s)
            | ArrowDataType::Decimal256(p, s) => {
                let scale = u8::try_from(*s).map_err(|_| {
                    ArrowError::SchemaError(
                        "Negative scales are not supported in Delta".to_string(),
                    )
                })?;
                DataType::decimal(*p, scale)
                    .map_err(|e| ArrowError::from_external_error(Box::new(e)))
            }
            ArrowDataType::Date32 | ArrowDataType::Date64 => Ok(DataType::DATE),
            ArrowDataType::Timestamp(_, None) => Ok(DataType::TIMESTAMP_NTZ),
            // Any timezone-aware timestamp maps to Delta TIMESTAMP regardless of the timezone
            // label — the session/display timezone does not affect the logical type.
            ArrowDataType::Timestamp(_, Some(_)) => Ok(DataType::TIMESTAMP),
            ArrowDataType::Struct(fields) => {
                if is_marked_variant_storage_type(arrow_datatype) {
                    Ok(DataType::unshredded_variant())
                } else {
                    DataType::try_struct_type_from_results(
                        fields
                            .iter()
                            .map(|field| StructField::try_from(field.as_ref())),
                    )
                    .map_err(|e| ArrowError::from_external_error(Box::new(e)))
                }
            }
            ArrowDataType::List(field)
            | ArrowDataType::ListView(field)
            | ArrowDataType::LargeList(field)
            | ArrowDataType::LargeListView(field)
            | ArrowDataType::FixedSizeList(field, _) => {
                let elem_type = StructField::try_from(field.as_ref())?.data_type;
                if contains_void_delta_type(&elem_type) {
                    return Err(ArrowError::SchemaError(
                        "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] NullType (VOID) is not supported inside Array".to_string(),
                    ));
                }
                Ok(ArrayType::new(elem_type, field.is_nullable()).into())
            }
            ArrowDataType::Map(field, _) => {
                let ArrowDataType::Struct(struct_fields) = field.data_type() else {
                    return Err(ArrowError::SchemaError(
                        "DataType::Map should contain a struct field child".to_string(),
                    ));
                };
                let [key_field, value_field] = struct_fields.as_ref() else {
                    return Err(ArrowError::SchemaError(format!(
                        "DataType::Map struct field child should contain exactly 2 fields, got {}",
                        struct_fields.len()
                    )));
                };
                let key_type = StructField::try_from(key_field.as_ref())?.data_type;
                let value_type = StructField::try_from(value_field.as_ref())?.data_type;
                if contains_void_delta_type(&key_type) || contains_void_delta_type(&value_type) {
                    return Err(ArrowError::SchemaError(
                        "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] NullType (VOID) is not supported inside Map".to_string(),
                    ));
                }
                Ok(MapType::new(key_type, value_type, value_field.is_nullable()).into())
            }
            ArrowDataType::Dictionary(_, value_type) => {
                Ok(DataType::try_from(value_type.as_ref())?)
            }
            ArrowDataType::RunEndEncoded(_, values_field) => {
                Ok(StructField::try_from(values_field.as_ref())?.data_type)
            }
            unsupported => Err(ArrowError::SchemaError(format!(
                "Invalid data type for Delta Lake: {unsupported}"
            ))),
        }
    }
}

impl TryFrom<ArrowSchemaRef> for DataType {
    type Error = crate::spec::DeltaError;

    fn try_from(schema: ArrowSchemaRef) -> Result<Self, Self::Error> {
        let struct_type = StructType::try_from(schema)?;
        Ok(DataType::Struct(Box::new(struct_type)))
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_expr::expressions::Literal;
    use sail_common_datafusion::variant::is_marked_variant_storage_type;

    use super::*;

    fn assert_variant_null_identity(field: &ArrowField) -> datafusion_common::Result<()> {
        assert_eq!(field.extension_type_name(), Some(VariantType::NAME));
        assert!(is_marked_variant_storage_type(field.data_type()));
        let scalar = ScalarValue::try_new_null(field.data_type())?;
        assert!(scalar.is_null());
        let literal_field = Literal::new(scalar).return_field(&ArrowSchema::empty())?;
        assert!(literal_field.metadata().is_empty());
        assert_eq!(literal_field.data_type(), field.data_type());
        assert!(is_variant_storage_field(&literal_field));
        assert_eq!(
            StructField::try_from(literal_field.as_ref())?.data_type,
            DataType::unshredded_variant()
        );
        VariantType.supports_data_type(literal_field.data_type())?;
        Ok(())
    }

    #[test]
    fn external_variant_schema_preserves_null_identity_and_roundtrips()
    -> Result<(), Box<dyn std::error::Error>> {
        for nullable in [false, true] {
            let json = serde_json::json!({
                "type": "struct",
                "fields": [{
                    "name": "v", "type": "variant", "nullable": nullable,
                    "metadata": {"comment": "external variant"}
                }]
            });
            let source: StructType = serde_json::from_value(json.clone())?;
            let arrow = ArrowSchema::try_from(&source)?;
            let field = arrow.field(0);
            assert_eq!(field.is_nullable(), nullable);
            assert_variant_null_identity(field)?;
            let ArrowDataType::Struct(children) = field.data_type() else {
                return Err("expected Variant struct storage".into());
            };
            assert_eq!(children.len(), 2);
            assert_eq!(children[0].name(), "metadata");
            assert_eq!(children[1].name(), "value");
            for child in children {
                assert_eq!(child.data_type(), &ArrowDataType::Binary);
                assert!(!child.is_nullable());
            }
            assert_eq!(
                children[0].metadata(),
                &HashMap::from([("variant".to_string(), "true".to_string())])
            );
            assert!(children[1].metadata().is_empty());
            assert_eq!(serde_json::to_value(StructType::try_from(&arrow)?)?, json);
        }
        Ok(())
    }

    #[test]
    fn nested_variant_schema_preserves_identity_and_roundtrips()
    -> Result<(), Box<dyn std::error::Error>> {
        for nullable in [false, true] {
            let variant = DataType::unshredded_variant();
            let source = StructType::new_unchecked([
                StructField::new(
                    "nested",
                    DataType::struct_type_unchecked([StructField::new(
                        "v",
                        variant.clone(),
                        nullable,
                    )]),
                    nullable,
                ),
                StructField::new("items", ArrayType::new(variant.clone(), nullable), nullable),
                StructField::new(
                    "mapping",
                    MapType::new(DataType::STRING, variant, nullable),
                    nullable,
                ),
            ]);
            let arrow = ArrowSchema::try_from(&source)?;
            let ArrowDataType::Struct(nested) = arrow.field(0).data_type() else {
                return Err("expected nested struct".into());
            };
            let ArrowDataType::List(element) = arrow.field(1).data_type() else {
                return Err("expected list".into());
            };
            let ArrowDataType::Map(entries, _) = arrow.field(2).data_type() else {
                return Err("expected map".into());
            };
            let ArrowDataType::Struct(entries) = entries.data_type() else {
                return Err("expected map entries".into());
            };
            for field in [&nested[0], element, &entries[1]] {
                assert_eq!(field.is_nullable(), nullable);
                assert_variant_null_identity(field)?;
            }
            assert_eq!(StructType::try_from(&arrow)?, source);
            assert_eq!(
                serde_json::to_value(StructType::try_from(&arrow)?)?,
                serde_json::to_value(&source)?
            );
        }
        Ok(())
    }

    #[test]
    fn ordinary_binary_struct_is_not_marked_as_variant() -> datafusion_common::Result<()> {
        let source = StructField::new(
            "ordinary",
            DataType::struct_type_unchecked([
                StructField::not_null("metadata", DataType::BINARY),
                StructField::not_null("value", DataType::BINARY),
            ]),
            true,
        );
        let field = ArrowField::try_from(&source)?;
        assert_eq!(field.extension_type_name(), None);
        assert!(!is_marked_variant_storage_type(field.data_type()));
        let scalar = ScalarValue::try_new_null(field.data_type())?;
        let literal_field = Literal::new(scalar).return_field(&ArrowSchema::empty())?;
        assert!(!is_variant_storage_field(&literal_field));
        assert_eq!(StructField::try_from(&field)?, source);
        let nested = StructType::new_unchecked([
            StructField::new(
                "items",
                ArrayType::new(source.data_type.clone(), true),
                true,
            ),
            StructField::new(
                "mapping",
                MapType::new(DataType::STRING, source.data_type, true),
                true,
            ),
        ]);
        assert_eq!(
            StructType::try_from(&ArrowSchema::try_from(&nested)?)?,
            nested
        );
        Ok(())
    }

    #[test]
    fn array_variant_element_preserves_extension_metadata() -> Result<(), ArrowError> {
        let field = ArrowField::try_from(&ArrayType::new(DataType::unshredded_variant(), true))?;

        let ArrowDataType::Struct(fields) = field.data_type() else {
            return Err(ArrowError::SchemaError(
                "variant element should use struct storage".to_string(),
            ));
        };
        assert_eq!(field.extension_type_name(), Some(VariantType::NAME));
        assert!(fields.iter().any(|field| field.name() == "metadata"));
        assert!(fields.iter().any(|field| field.name() == "value"));
        Ok(())
    }

    #[test]
    fn map_variant_value_preserves_extension_metadata() -> Result<(), ArrowError> {
        let field = ArrowField::try_from(&MapType::new(
            DataType::STRING,
            DataType::unshredded_variant(),
            true,
        ))?;

        let ArrowDataType::Struct(entries) = field.data_type() else {
            return Err(ArrowError::SchemaError(
                "map entries should use struct storage".to_string(),
            ));
        };
        let Some(value) = entries.iter().find(|entry| entry.name() == "value") else {
            return Err(ArrowError::SchemaError(
                "map value field should exist".to_string(),
            ));
        };
        assert_eq!(value.extension_type_name(), Some(VariantType::NAME));
        Ok(())
    }

    #[test]
    fn test_invalid_arrow_decimals_unreachable_in_pyarrow() {
        // PyArrow refuses to construct precision-0 decimals and Decimal128 with precision > 38.
        for arrow_type in [
            ArrowDataType::Decimal32(0, 0),
            ArrowDataType::Decimal128(0, 0),
            ArrowDataType::Decimal128(39, 2),
        ] {
            assert!(
                DataType::try_from(&arrow_type).is_err(),
                "expected error for {arrow_type}"
            );
        }
    }

    #[test]
    fn test_arrow_field_flattens_spark_metadata_json() -> Result<(), ArrowError> {
        let empty_meta_field = ArrowField::new("extra", ArrowDataType::Utf8, true).with_metadata(
            HashMap::from([(SPARK_METADATA_JSON_KEY.to_string(), "{}".to_string())]),
        );
        let delta_field = StructField::try_from(&empty_meta_field)?;
        assert!(delta_field.metadata().is_empty());

        let rich_meta_field =
            ArrowField::new("v", ArrowDataType::Utf8, true).with_metadata(HashMap::from([
                (
                    SPARK_METADATA_JSON_KEY.to_string(),
                    r#"{"comment":"note","num":7,"flag":true}"#.to_string(),
                ),
                (SAIL_SPARK_UDT_METADATA_KEY.to_string(), "udt".to_string()),
                (
                    SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    "interval".to_string(),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName
                        .as_ref()
                        .to_string(),
                    "col-1".to_string(),
                ),
            ]));
        let delta_field = StructField::try_from(&rich_meta_field)?;
        assert!(!delta_field.metadata().contains_key(SPARK_METADATA_JSON_KEY));
        assert_eq!(
            delta_field.metadata().get(SAIL_SPARK_UDT_METADATA_KEY),
            Some(&MetadataValue::String("udt".to_string()))
        );
        assert_eq!(
            delta_field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY),
            Some(&MetadataValue::String("interval".to_string()))
        );
        assert_eq!(
            delta_field.metadata().get("comment"),
            Some(&MetadataValue::String("note".to_string()))
        );
        assert_eq!(
            delta_field.metadata().get("num"),
            Some(&MetadataValue::Number(7))
        );
        assert_eq!(
            delta_field.metadata().get("flag"),
            Some(&MetadataValue::Boolean(true))
        );
        assert_eq!(
            delta_field
                .metadata()
                .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()),
            Some(&MetadataValue::String("col-1".to_string()))
        );

        // Round-trip back to Arrow reconstructs SPARK::metadata::json for user metadata
        // while excluding internal Delta column-mapping keys.
        let roundtrip_arrow = ArrowField::try_from(&delta_field)?;
        let spark_json = roundtrip_arrow
            .metadata()
            .get(SPARK_METADATA_JSON_KEY)
            .ok_or_else(|| ArrowError::SchemaError("missing SPARK::metadata::json".to_string()))?;
        let parsed: serde_json::Value =
            serde_json::from_str(spark_json).map_err(|e| ArrowError::JsonError(e.to_string()))?;
        assert_eq!(
            parsed,
            serde_json::json!({"comment": "note", "num": 7, "flag": true})
        );
        Ok(())
    }
}
