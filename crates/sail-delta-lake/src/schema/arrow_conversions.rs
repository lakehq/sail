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
use sail_common_datafusion::variant::{is_marked_variant_storage_type, variant_metadata_field};

use crate::spec::schema::{
    ArrayType, DataType, MapType, MetadataValue, PrimitiveType, StructField, StructType,
};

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
        let mut metadata = f
            .metadata()
            .iter()
            .map(|(key, val)| match val {
                MetadataValue::String(val) => Ok((key.clone(), val.clone())),
                _ => Ok((key.clone(), serde_json::to_string(val)?)),
            })
            .collect::<Result<HashMap<_, _>, serde_json::Error>>()
            .map_err(|err| ArrowError::JsonError(err.to_string()))?;
        if matches!(f.data_type(), DataType::Variant(_)) {
            metadata.insert(
                EXTENSION_TYPE_NAME_KEY.to_string(),
                VariantType::NAME.to_string(),
            );
        }

        Ok(ArrowField::new(
            f.name(),
            ArrowDataType::try_from(f.data_type())?,
            f.is_nullable(),
        )
        .with_metadata(metadata))
    }
}

impl TryFrom<&ArrayType> for ArrowField {
    type Error = ArrowError;
    fn try_from(a: &ArrayType) -> Result<Self, ArrowError> {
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
                    Ok(Self::Struct(
                        vec![
                            // Keep Variant identity when scalar folding drops parent metadata.
                            variant_metadata_field(ArrowDataType::Binary, false),
                            ArrowField::new("value", ArrowDataType::Binary, false),
                        ]
                        .into(),
                    ))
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

impl TryFrom<&ArrowField> for StructField {
    type Error = ArrowError;
    fn try_from(arrow_field: &ArrowField) -> Result<Self, ArrowError> {
        let is_variant = is_variant_arrow_field(arrow_field);
        let data_type = if is_variant {
            if !is_unshredded_variant_arrow_type(arrow_field.data_type()) {
                return Err(ArrowError::SchemaError(format!(
                    "Invalid Variant data type for Delta Lake: {}",
                    arrow_field.data_type()
                )));
            }
            DataType::unshredded_variant()
        } else {
            DataType::try_from(arrow_field.data_type())?
        };
        Ok(StructField::new(
            arrow_field.name().clone(),
            data_type,
            arrow_field.is_nullable(),
        )
        .with_metadata(
            arrow_field
                .metadata()
                .iter()
                .filter(|(k, _)| {
                    !(is_variant
                        && (*k == EXTENSION_TYPE_NAME_KEY || *k == EXTENSION_TYPE_METADATA_KEY))
                })
                .map(|(k, v)| (k.clone(), parse_metadata_value(v))),
        ))
    }
}

fn parse_metadata_value(v: &str) -> MetadataValue {
    match serde_json::from_str::<serde_json::Value>(v) {
        Ok(serde_json::Value::Number(n)) => n
            .as_i64()
            .map(MetadataValue::Number)
            .unwrap_or_else(|| MetadataValue::String(v.to_string())),
        Ok(serde_json::Value::Bool(b)) => MetadataValue::Boolean(b),
        Ok(serde_json::Value::String(s)) => MetadataValue::String(s),
        Ok(other) => MetadataValue::Other(other),
        Err(_) => MetadataValue::String(v.to_string()),
    }
}

fn is_variant_arrow_field(field: &ArrowField) -> bool {
    field.extension_type_name() == Some(VariantType::NAME)
        || is_marked_variant_storage_type(field.data_type())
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
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
                Ok(DataType::STRING)
            }
            ArrowDataType::Int64 | ArrowDataType::UInt64 => Ok(DataType::LONG),
            ArrowDataType::Int32 | ArrowDataType::UInt32 => Ok(DataType::INTEGER),
            ArrowDataType::Int16 | ArrowDataType::UInt16 => Ok(DataType::SHORT),
            ArrowDataType::Int8 | ArrowDataType::UInt8 => Ok(DataType::BYTE),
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
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => Ok(DataType::TIMESTAMP_NTZ),
            // Any timezone-aware timestamp maps to Delta TIMESTAMP regardless of the timezone
            // label — the session/display timezone does not affect the logical type.
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Ok(DataType::TIMESTAMP),
            ArrowDataType::Struct(fields) => DataType::try_struct_type_from_results(
                fields
                    .iter()
                    .map(|field| StructField::try_from(field.as_ref())),
            )
            .map_err(|e| ArrowError::from_external_error(Box::new(e))),
            ArrowDataType::List(field)
            | ArrowDataType::ListView(field)
            | ArrowDataType::LargeList(field)
            | ArrowDataType::LargeListView(field)
            | ArrowDataType::FixedSizeList(field, _) => Ok(ArrayType::new(
                StructField::try_from(field.as_ref())?.data_type,
                field.is_nullable(),
            )
            .into()),
            ArrowDataType::Map(field, _) => {
                if let ArrowDataType::Struct(struct_fields) = field.data_type() {
                    let key_type = StructField::try_from(struct_fields[0].as_ref())?.data_type;
                    let value_type = StructField::try_from(struct_fields[1].as_ref())?.data_type;
                    Ok(MapType::new(key_type, value_type, struct_fields[1].is_nullable()).into())
                } else {
                    Err(ArrowError::SchemaError(
                        "DataType::Map should contain a struct field child".to_string(),
                    ))
                }
            }
            ArrowDataType::Dictionary(_, value_type) => {
                Ok(DataType::try_from(value_type.as_ref())?)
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
    use sail_common_datafusion::variant::is_variant_storage_field;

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

    /// The Delta type of each Arrow type, which is the type of the column in the Delta log
    /// and in the catalog, or nothing when the Arrow type cannot be written to Delta Lake.
    #[test]
    fn arrow_types_are_converted_to_delta_types() -> Result<(), ArrowError> {
        use datafusion::arrow::datatypes::{IntervalUnit, UnionFields, UnionMode};
        use serde_json::json;

        let element = |data_type| Arc::new(ArrowField::new("element", data_type, true));
        let entries = |value: ArrowDataType| {
            Arc::new(ArrowField::new(
                "entries",
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new("key", ArrowDataType::Utf8, false),
                        ArrowField::new("value", value, true),
                    ]
                    .into(),
                ),
                false,
            ))
        };
        let variant =
            ArrowField::try_from(&StructField::new("v", DataType::unshredded_variant(), true))?;
        let field = |name: &str, data_type: serde_json::Value| json!({"name": name, "type": data_type, "nullable": true, "metadata": {}});
        let array = |element_type: serde_json::Value| json!({"type": "array", "elementType": element_type, "containsNull": true});
        let cases = vec![
            (ArrowDataType::Boolean, Some(json!("boolean"))),
            (ArrowDataType::Int8, Some(json!("byte"))),
            (ArrowDataType::Int16, Some(json!("short"))),
            (ArrowDataType::Int32, Some(json!("integer"))),
            (ArrowDataType::Int64, Some(json!("long"))),
            // Unsigned integers have the Delta type of the signed integer of the same width.
            (ArrowDataType::UInt8, Some(json!("byte"))),
            (ArrowDataType::UInt16, Some(json!("short"))),
            (ArrowDataType::UInt32, Some(json!("integer"))),
            (ArrowDataType::UInt64, Some(json!("long"))),
            (ArrowDataType::Float16, None),
            (ArrowDataType::Float32, Some(json!("float"))),
            (ArrowDataType::Float64, Some(json!("double"))),
            (ArrowDataType::Utf8, Some(json!("string"))),
            (ArrowDataType::LargeUtf8, Some(json!("string"))),
            (ArrowDataType::Utf8View, Some(json!("string"))),
            (ArrowDataType::Binary, Some(json!("binary"))),
            (ArrowDataType::LargeBinary, Some(json!("binary"))),
            (ArrowDataType::BinaryView, Some(json!("binary"))),
            (ArrowDataType::FixedSizeBinary(16), Some(json!("binary"))),
            (ArrowDataType::Date32, Some(json!("date"))),
            (ArrowDataType::Date64, Some(json!("date"))),
            (
                ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                Some(json!("timestamp_ntz")),
            ),
            (
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                Some(json!("timestamp")),
            ),
            (
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("+05:30".into())),
                Some(json!("timestamp")),
            ),
            (ArrowDataType::Timestamp(TimeUnit::Second, None), None),
            (
                ArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                None,
            ),
            (ArrowDataType::Timestamp(TimeUnit::Nanosecond, None), None),
            (ArrowDataType::Time32(TimeUnit::Second), None),
            (ArrowDataType::Time64(TimeUnit::Microsecond), None),
            (ArrowDataType::Duration(TimeUnit::Microsecond), None),
            (ArrowDataType::Interval(IntervalUnit::YearMonth), None),
            (ArrowDataType::Interval(IntervalUnit::DayTime), None),
            (ArrowDataType::Interval(IntervalUnit::MonthDayNano), None),
            (
                ArrowDataType::Decimal128(10, 2),
                Some(json!("decimal(10,2)")),
            ),
            (
                ArrowDataType::Decimal128(38, 0),
                Some(json!("decimal(38,0)")),
            ),
            (ArrowDataType::Decimal128(10, -2), None),
            (ArrowDataType::Decimal32(9, 2), Some(json!("decimal(9,2)"))),
            (
                ArrowDataType::Decimal64(18, 2),
                Some(json!("decimal(18,2)")),
            ),
            (
                ArrowDataType::Decimal256(10, 2),
                Some(json!("decimal(10,2)")),
            ),
            (ArrowDataType::Null, None),
            (
                ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::Int32),
                    Box::new(ArrowDataType::Utf8),
                ),
                Some(json!("string")),
            ),
            (
                ArrowDataType::RunEndEncoded(
                    Arc::new(ArrowField::new("run_ends", ArrowDataType::Int32, false)),
                    Arc::new(ArrowField::new("values", ArrowDataType::Utf8, true)),
                ),
                None,
            ),
            (
                ArrowDataType::Union(UnionFields::empty(), UnionMode::Sparse),
                None,
            ),
            (
                ArrowDataType::List(element(ArrowDataType::Int32)),
                Some(array(json!("integer"))),
            ),
            (
                ArrowDataType::LargeList(element(ArrowDataType::Utf8)),
                Some(array(json!("string"))),
            ),
            (
                ArrowDataType::ListView(element(ArrowDataType::Int64)),
                Some(array(json!("long"))),
            ),
            (
                ArrowDataType::LargeListView(element(ArrowDataType::Int64)),
                Some(array(json!("long"))),
            ),
            (
                ArrowDataType::FixedSizeList(element(ArrowDataType::Float64), 3),
                Some(array(json!("double"))),
            ),
            (
                ArrowDataType::Map(entries(ArrowDataType::Int32), false),
                Some(json!({
                    "type": "map",
                    "keyType": "string",
                    "valueType": "integer",
                    "valueContainsNull": true
                })),
            ),
            (
                ArrowDataType::Map(
                    entries(ArrowDataType::List(element(ArrowDataType::Struct(
                        vec![ArrowField::new("x", ArrowDataType::Date32, true)].into(),
                    )))),
                    false,
                ),
                Some(json!({
                    "type": "map",
                    "keyType": "string",
                    "valueType": array(json!({
                        "type": "struct",
                        "fields": [field("x", json!("date"))]
                    })),
                    "valueContainsNull": true
                })),
            ),
            (
                ArrowDataType::List(element(ArrowDataType::Map(
                    entries(ArrowDataType::Decimal128(5, 1)),
                    false,
                ))),
                Some(array(json!({
                    "type": "map",
                    "keyType": "string",
                    "valueType": "decimal(5,1)",
                    "valueContainsNull": true
                }))),
            ),
            (
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new(
                            "ts",
                            ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                            true,
                        ),
                        variant,
                    ]
                    .into(),
                ),
                Some(json!({
                    "type": "struct",
                    "fields": [field("ts", json!("timestamp_ntz")), field("v", json!("variant"))]
                })),
            ),
            (
                ArrowDataType::Struct(
                    vec![ArrowField::new("bad", ArrowDataType::Float16, true)].into(),
                ),
                None,
            ),
        ];
        for (arrow_type, expected) in cases {
            let actual = DataType::try_from(&arrow_type)
                .ok()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|e| ArrowError::JsonError(e.to_string()))?;
            assert_eq!(actual, expected, "{arrow_type}");
        }
        Ok(())
    }

    #[test]
    fn test_arrow_decimal_variants_to_delta() -> Result<(), ArrowError> {
        let valid_cases = [
            (ArrowDataType::Decimal32(9, 2), (9, 2)),
            (ArrowDataType::Decimal64(18, 4), (18, 4)),
            (ArrowDataType::Decimal128(38, 10), (38, 10)),
            (ArrowDataType::Decimal256(38, 10), (38, 10)),
            (ArrowDataType::Decimal32(1, 0), (1, 0)),
            (ArrowDataType::Decimal256(1, 1), (1, 1)),
        ];
        for (arrow_type, (precision, scale)) in valid_cases {
            let expected = DataType::decimal(precision, scale)
                .map_err(|e| ArrowError::from_external_error(Box::new(e)))?;
            assert_eq!(DataType::try_from(&arrow_type)?, expected, "{arrow_type}");
        }

        let invalid_cases = [
            ArrowDataType::Decimal32(0, 0),
            ArrowDataType::Decimal32(5, -1),
            ArrowDataType::Decimal64(5, -1),
            ArrowDataType::Decimal64(5, 6),
            ArrowDataType::Decimal128(5, -1),
            ArrowDataType::Decimal128(39, 2),
            ArrowDataType::Decimal256(5, -1),
            ArrowDataType::Decimal256(39, 2),
            ArrowDataType::Decimal256(76, 10),
        ];
        for arrow_type in invalid_cases {
            assert!(
                DataType::try_from(&arrow_type).is_err(),
                "expected error for {arrow_type}"
            );
        }
        Ok(())
    }
}
