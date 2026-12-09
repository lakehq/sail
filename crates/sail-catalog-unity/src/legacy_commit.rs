// SPDX-License-Identifier: Apache-2.0

//! Typed Delta log schema AST and conversions for Unity Catalog's Delta REST API (`v1`),
//! legacy Delta commit API (`preview/commits`), and Preview `POST /tables` registration.

use std::collections::HashSet;

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_common_datafusion::catalog::delta::DeltaMetadataInfo;
use sail_common_datafusion::variant::{
    VARIANT_METADATA_FIELD_NAME, VARIANT_METADATA_MARKER_KEY, VARIANT_METADATA_MARKER_VALUE,
    VARIANT_VALUE_FIELD_NAME,
};
use serde::Deserialize;

use crate::data_type::flatten_spark_field_metadata;
use crate::r#gen;

/// Validated top-level or nested struct schema parsed from a Delta log `schemaString`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeltaStructSchema {
    pub fields: Vec<DeltaStructField>,
}

/// Validated field of a [`DeltaStructSchema`], with `SPARK::metadata::json` already flattened.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeltaStructField {
    pub name: String,
    pub data_type: DeltaType,
    pub nullable: bool,
    pub metadata: serde_json::Map<String, serde_json::Value>,
}

/// Validated Delta log data type.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum DeltaType {
    Void,
    String,
    Long,
    Integer,
    Short,
    Byte,
    Float,
    Double,
    Boolean,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Variant,
    Array {
        element_type: Box<DeltaType>,
        contains_null: bool,
    },
    Map {
        key_type: Box<DeltaType>,
        value_type: Box<DeltaType>,
        value_contains_null: bool,
    },
    Struct(DeltaStructSchema),
}

#[derive(Deserialize)]
struct RawStructSchema {
    #[serde(rename = "type")]
    schema_type: String,
    fields: Vec<RawField>,
}

#[derive(Deserialize)]
struct RawField {
    name: String,
    #[serde(rename = "type")]
    data_type: RawDeltaType,
    nullable: bool,
    metadata: serde_json::Map<String, serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawDeltaType {
    Primitive(String),
    Complex(RawComplexType),
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum RawComplexType {
    #[serde(rename = "struct")]
    Struct { fields: Vec<RawField> },
    #[serde(rename = "array")]
    Array {
        #[serde(rename = "elementType")]
        element_type: Box<RawDeltaType>,
        #[serde(rename = "containsNull")]
        contains_null: bool,
    },
    #[serde(rename = "map")]
    Map {
        #[serde(rename = "keyType")]
        key_type: Box<RawDeltaType>,
        #[serde(rename = "valueType")]
        value_type: Box<RawDeltaType>,
        #[serde(rename = "valueContainsNull")]
        value_contains_null: bool,
    },
}

/// Returns the two-field binary struct layout used to represent a Delta `variant` column on
/// legacy/Preview Unity Catalog servers (`POST /api/2.1/unity-catalog/tables`).
pub(crate) fn variant_as_struct() -> DeltaStructSchema {
    let mut metadata_field_metadata = serde_json::Map::new();
    metadata_field_metadata.insert(
        VARIANT_METADATA_MARKER_KEY.to_string(),
        serde_json::Value::String(VARIANT_METADATA_MARKER_VALUE.to_string()),
    );
    DeltaStructSchema {
        fields: vec![
            DeltaStructField {
                name: VARIANT_VALUE_FIELD_NAME.to_string(),
                data_type: DeltaType::Binary,
                nullable: false,
                metadata: serde_json::Map::new(),
            },
            DeltaStructField {
                name: VARIANT_METADATA_FIELD_NAME.to_string(),
                data_type: DeltaType::Binary,
                nullable: false,
                metadata: metadata_field_metadata,
            },
        ],
    }
}

impl DeltaStructSchema {
    /// Parses and validates a Delta log `schemaString` JSON document into a typed AST.
    pub(crate) fn parse(schema_string: &str) -> CatalogResult<Self> {
        let raw = serde_json::from_str::<RawStructSchema>(schema_string).map_err(|e| {
            CatalogError::InvalidArgument(format!("invalid Delta table schema: {e}"))
        })?;
        if raw.schema_type != "struct" {
            return Err(CatalogError::InvalidArgument(format!(
                "invalid Delta struct type: expected type \"struct\", got {:?}",
                raw.schema_type
            )));
        }
        build_struct_schema(raw.fields)
    }

    /// Encodes this schema for the Unity Catalog Delta REST API (`v1`), emitting `"variant"`
    /// for [`DeltaType::Variant`] and kebab-case array/map keys with flattened field metadata.
    pub(crate) fn to_delta_wire_json(&self) -> serde_json::Value {
        let fields = self
            .fields
            .iter()
            .map(|field| {
                serde_json::json!({
                    "name": field.name,
                    "type": field.data_type.to_delta_wire_json(),
                    "nullable": field.nullable,
                    "metadata": field.metadata,
                })
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "type": "struct",
            "fields": fields,
        })
    }

    /// Converts top-level fields into Unity Catalog [`r#gen::ColumnInfo`] entries.
    ///
    /// When `encode_variant_as_struct` is `false` (legacy commit API), [`DeltaType::Variant`]
    /// returns [`CatalogError::NotSupported`]. When `true` (Preview `POST /tables`),
    /// [`DeltaType::Variant`] is encoded using [`variant_as_struct`].
    pub(crate) fn to_column_infos(
        &self,
        partition_columns: &[String],
        encode_variant_as_struct: bool,
    ) -> CatalogResult<Vec<r#gen::ColumnInfo>> {
        self.fields
            .iter()
            .enumerate()
            .map(|(position, field)| {
                let position = i32::try_from(position).map_err(|_| {
                    CatalogError::InvalidArgument(format!(
                        "Delta column position {position} exceeds i32::MAX"
                    ))
                })?;
                let partition_index = partition_columns
                    .iter()
                    .position(|column| column.to_lowercase() == field.name.to_lowercase())
                    .map(|idx| {
                        i32::try_from(idx).map_err(|_| {
                            CatalogError::InvalidArgument(format!(
                                "Delta partition index {idx} exceeds i32::MAX"
                            ))
                        })
                    })
                    .transpose()?;
                let column_type = field.data_type.to_column_type(encode_variant_as_struct)?;
                let type_json = field
                    .to_spark_field_json(encode_variant_as_struct)?
                    .to_string();
                let comment = field
                    .metadata
                    .get("comment")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string);

                Ok(r#gen::ColumnInfo {
                    comment,
                    name: Some(field.name.clone()),
                    nullable: Some(field.nullable),
                    partition_index,
                    position: Some(position),
                    type_interval_type: None,
                    type_json: Some(type_json),
                    type_name: Some(Box::new(column_type.type_name)),
                    type_precision: column_type.type_precision,
                    type_scale: column_type.type_scale,
                    type_text: Some(column_type.type_text),
                })
            })
            .collect()
    }
}

impl DeltaStructField {
    fn to_spark_field_json(
        &self,
        encode_variant_as_struct: bool,
    ) -> CatalogResult<serde_json::Value> {
        Ok(serde_json::json!({
            "name": self.name,
            "type": self.data_type.to_spark_type_json(encode_variant_as_struct)?,
            "nullable": self.nullable,
            "metadata": self.metadata,
        }))
    }
}

struct LegacyColumnType {
    type_text: String,
    type_name: r#gen::ColumnTypeName,
    type_precision: Option<i32>,
    type_scale: Option<i32>,
}

impl DeltaType {
    /// Encodes this type for the Unity Catalog Delta REST API (`v1`).
    pub(crate) fn to_delta_wire_json(&self) -> serde_json::Value {
        match self {
            Self::Void => serde_json::Value::String("void".to_string()),
            Self::String => serde_json::Value::String("string".to_string()),
            Self::Long => serde_json::Value::String("long".to_string()),
            Self::Integer => serde_json::Value::String("integer".to_string()),
            Self::Short => serde_json::Value::String("short".to_string()),
            Self::Byte => serde_json::Value::String("byte".to_string()),
            Self::Float => serde_json::Value::String("float".to_string()),
            Self::Double => serde_json::Value::String("double".to_string()),
            Self::Boolean => serde_json::Value::String("boolean".to_string()),
            Self::Binary => serde_json::Value::String("binary".to_string()),
            Self::Date => serde_json::Value::String("date".to_string()),
            Self::Timestamp => serde_json::Value::String("timestamp".to_string()),
            Self::TimestampNtz => serde_json::Value::String("timestamp_ntz".to_string()),
            Self::Decimal { precision, scale } => {
                serde_json::Value::String(format!("decimal({precision},{scale})"))
            }
            Self::Variant => serde_json::Value::String("variant".to_string()),
            Self::Array {
                element_type,
                contains_null,
            } => serde_json::json!({
                "type": "array",
                "element-type": element_type.to_delta_wire_json(),
                "contains-null": contains_null,
            }),
            Self::Map {
                key_type,
                value_type,
                value_contains_null,
            } => serde_json::json!({
                "type": "map",
                "key-type": key_type.to_delta_wire_json(),
                "value-type": value_type.to_delta_wire_json(),
                "value-contains-null": value_contains_null,
            }),
            Self::Struct(schema) => schema.to_delta_wire_json(),
        }
    }

    fn to_spark_type_json(
        &self,
        encode_variant_as_struct: bool,
    ) -> CatalogResult<serde_json::Value> {
        match self {
            Self::Void => Ok(serde_json::Value::String("void".to_string())),
            Self::String => Ok(serde_json::Value::String("string".to_string())),
            Self::Long => Ok(serde_json::Value::String("long".to_string())),
            Self::Integer => Ok(serde_json::Value::String("integer".to_string())),
            Self::Short => Ok(serde_json::Value::String("short".to_string())),
            Self::Byte => Ok(serde_json::Value::String("byte".to_string())),
            Self::Float => Ok(serde_json::Value::String("float".to_string())),
            Self::Double => Ok(serde_json::Value::String("double".to_string())),
            Self::Boolean => Ok(serde_json::Value::String("boolean".to_string())),
            Self::Binary => Ok(serde_json::Value::String("binary".to_string())),
            Self::Date => Ok(serde_json::Value::String("date".to_string())),
            Self::Timestamp => Ok(serde_json::Value::String("timestamp".to_string())),
            Self::TimestampNtz => Ok(serde_json::Value::String("timestamp_ntz".to_string())),
            Self::Decimal { precision, scale } => Ok(serde_json::Value::String(format!(
                "decimal({precision},{scale})"
            ))),
            Self::Variant => {
                if encode_variant_as_struct {
                    Self::Struct(variant_as_struct()).to_spark_type_json(encode_variant_as_struct)
                } else {
                    Err(CatalogError::NotSupported(
                        "Unity Catalog metadata payloads for Delta variant columns".to_string(),
                    ))
                }
            }
            Self::Array {
                element_type,
                contains_null,
            } => Ok(serde_json::json!({
                "type": "array",
                "elementType": element_type.to_spark_type_json(encode_variant_as_struct)?,
                "containsNull": contains_null,
            })),
            Self::Map {
                key_type,
                value_type,
                value_contains_null,
            } => Ok(serde_json::json!({
                "type": "map",
                "keyType": key_type.to_spark_type_json(encode_variant_as_struct)?,
                "valueType": value_type.to_spark_type_json(encode_variant_as_struct)?,
                "valueContainsNull": value_contains_null,
            })),
            Self::Struct(schema) => {
                let fields = schema
                    .fields
                    .iter()
                    .map(|field| field.to_spark_field_json(encode_variant_as_struct))
                    .collect::<CatalogResult<Vec<_>>>()?;
                Ok(serde_json::json!({
                    "type": "struct",
                    "fields": fields,
                }))
            }
        }
    }

    fn to_column_type(&self, encode_variant_as_struct: bool) -> CatalogResult<LegacyColumnType> {
        let named = |text: &str, type_name: r#gen::ColumnTypeName| {
            Ok(LegacyColumnType {
                type_text: text.to_string(),
                type_name,
                type_precision: None,
                type_scale: None,
            })
        };
        match self {
            Self::Void => named("void", r#gen::ColumnTypeName::Null),
            Self::String => named("string", r#gen::ColumnTypeName::String),
            Self::Long => named("long", r#gen::ColumnTypeName::Long),
            Self::Integer => named("int", r#gen::ColumnTypeName::Int),
            Self::Short => named("short", r#gen::ColumnTypeName::Short),
            Self::Byte => named("byte", r#gen::ColumnTypeName::Byte),
            Self::Float => named("float", r#gen::ColumnTypeName::Float),
            Self::Double => named("double", r#gen::ColumnTypeName::Double),
            Self::Boolean => named("boolean", r#gen::ColumnTypeName::Boolean),
            Self::Binary => named("binary", r#gen::ColumnTypeName::Binary),
            Self::Date => named("date", r#gen::ColumnTypeName::Date),
            Self::Timestamp => named("timestamp", r#gen::ColumnTypeName::Timestamp),
            Self::TimestampNtz => named("timestamp_ntz", r#gen::ColumnTypeName::TimestampNtz),
            Self::Decimal { precision, scale } => Ok(LegacyColumnType {
                type_text: format!("decimal({precision},{scale})"),
                type_name: r#gen::ColumnTypeName::Decimal,
                type_precision: Some(i32::from(*precision)),
                type_scale: Some(i32::from(*scale)),
            }),
            Self::Variant => {
                if encode_variant_as_struct {
                    Self::Struct(variant_as_struct()).to_column_type(encode_variant_as_struct)
                } else {
                    Err(CatalogError::NotSupported(
                        "Unity Catalog metadata payloads for Delta variant columns".to_string(),
                    ))
                }
            }
            Self::Array { element_type, .. } => Ok(LegacyColumnType {
                type_text: format!(
                    "array<{}>",
                    element_type
                        .to_column_type(encode_variant_as_struct)?
                        .type_text
                ),
                type_name: r#gen::ColumnTypeName::Array,
                type_precision: None,
                type_scale: None,
            }),
            Self::Map {
                key_type,
                value_type,
                ..
            } => Ok(LegacyColumnType {
                type_text: format!(
                    "map<{},{}>",
                    key_type.to_column_type(encode_variant_as_struct)?.type_text,
                    value_type
                        .to_column_type(encode_variant_as_struct)?
                        .type_text,
                ),
                type_name: r#gen::ColumnTypeName::Map,
                type_precision: None,
                type_scale: None,
            }),
            Self::Struct(schema) => {
                let mut parts = Vec::with_capacity(schema.fields.len());
                for field in &schema.fields {
                    let child = field.data_type.to_column_type(encode_variant_as_struct)?;
                    parts.push(format!("{}:{}", field.name, child.type_text));
                }
                Ok(LegacyColumnType {
                    type_text: format!("struct<{}>", parts.join(",")),
                    type_name: r#gen::ColumnTypeName::Struct,
                    type_precision: None,
                    type_scale: None,
                })
            }
        }
    }
}

fn build_struct_schema(fields: Vec<RawField>) -> CatalogResult<DeltaStructSchema> {
    let mut names = HashSet::with_capacity(fields.len());
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        if !names.insert(field.name.to_lowercase()) {
            return Err(CatalogError::InvalidArgument(format!(
                "duplicate Delta field name: {}",
                field.name
            )));
        }
        let metadata =
            flatten_spark_field_metadata(&field.metadata).map_err(CatalogError::InvalidArgument)?;
        let data_type = build_delta_type(field.data_type)?;
        out.push(DeltaStructField {
            name: field.name,
            data_type,
            nullable: field.nullable,
            metadata,
        });
    }
    Ok(DeltaStructSchema { fields: out })
}

fn contains_void_type(delta_type: &DeltaType) -> bool {
    match delta_type {
        DeltaType::Void => true,
        DeltaType::Array { element_type, .. } => contains_void_type(element_type),
        DeltaType::Map {
            key_type,
            value_type,
            ..
        } => contains_void_type(key_type) || contains_void_type(value_type),
        DeltaType::Struct(schema) => schema
            .fields
            .iter()
            .any(|field| contains_void_type(&field.data_type)),
        _ => false,
    }
}

fn build_delta_type(raw: RawDeltaType) -> CatalogResult<DeltaType> {
    match raw {
        RawDeltaType::Primitive(name) => parse_primitive(&name),
        RawDeltaType::Complex(complex) => match complex {
            RawComplexType::Struct { fields } => {
                Ok(DeltaType::Struct(build_struct_schema(fields)?))
            }
            RawComplexType::Array {
                element_type,
                contains_null,
            } => {
                let element_type = build_delta_type(*element_type)?;
                if contains_void_type(&element_type) {
                    return Err(CatalogError::InvalidArgument(
                        "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Delta array cannot \
                         contain void type"
                            .to_string(),
                    ));
                }
                Ok(DeltaType::Array {
                    element_type: Box::new(element_type),
                    contains_null,
                })
            }
            RawComplexType::Map {
                key_type,
                value_type,
                value_contains_null,
            } => {
                let key_type = build_delta_type(*key_type)?;
                let value_type = build_delta_type(*value_type)?;
                if contains_void_type(&key_type) || contains_void_type(&value_type) {
                    return Err(CatalogError::InvalidArgument(
                        "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Delta map cannot \
                         contain void type"
                            .to_string(),
                    ));
                }
                Ok(DeltaType::Map {
                    key_type: Box::new(key_type),
                    value_type: Box::new(value_type),
                    value_contains_null,
                })
            }
        },
    }
}

fn parse_primitive(name: &str) -> CatalogResult<DeltaType> {
    match name {
        "void" => Ok(DeltaType::Void),
        "string" => Ok(DeltaType::String),
        "long" => Ok(DeltaType::Long),
        "integer" => Ok(DeltaType::Integer),
        "short" => Ok(DeltaType::Short),
        "byte" => Ok(DeltaType::Byte),
        "float" => Ok(DeltaType::Float),
        "double" => Ok(DeltaType::Double),
        "boolean" => Ok(DeltaType::Boolean),
        "binary" => Ok(DeltaType::Binary),
        "date" => Ok(DeltaType::Date),
        "timestamp" => Ok(DeltaType::Timestamp),
        "timestamp_ntz" => Ok(DeltaType::TimestampNtz),
        "variant" => Ok(DeltaType::Variant),
        _ => {
            let (precision, scale) = decimal_type(name).ok_or_else(|| {
                CatalogError::InvalidArgument(format!("invalid Delta data type: {name}"))
            })?;
            Ok(DeltaType::Decimal { precision, scale })
        }
    }
}

/// Parses a decimal type of the Delta log, such as `decimal(10,2)`.
fn decimal_type(name: &str) -> Option<(u8, u8)> {
    let inner = name.strip_prefix("decimal(")?.strip_suffix(')')?;
    let mut parts = inner.split(',');
    let precision = parts.next()?.trim().parse::<u8>().ok()?;
    let scale = parts.next()?.trim().parse::<u8>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    ((1..=38).contains(&precision) && scale <= precision).then_some((precision, scale))
}

/// Returns the typed `metadata` of a commit in the legacy Delta commit API, with the columns,
/// the comment, and the properties of the table.
pub(crate) fn legacy_commit_metadata(
    metadata: &DeltaMetadataInfo,
    base_metadata: Option<&DeltaMetadataInfo>,
) -> CatalogResult<r#gen::DeltaMetadata> {
    let schema = DeltaStructSchema::parse(&metadata.schema_string)?;
    let columns = schema.to_column_infos(&metadata.partition_columns, true)?;
    let description = match &metadata.description {
        Some(desc) => Some(desc.clone()),
        None if base_metadata.is_some_and(|base| base.description.is_some()) => Some(String::new()),
        None => None,
    };
    Ok(r#gen::DeltaMetadata {
        description,
        schema: Some(Box::new(r#gen::ColumnInfos {
            columns: Some(columns),
        })),
        properties: (!metadata.configuration.is_empty()).then(|| {
            Box::new(r#gen::DeltaCommitMetadataProperties {
                properties: Some(Box::new(r#gen::SecurablePropertiesMap(
                    metadata
                        .configuration
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                ))),
            })
        }),
    })
}

/// Converts a Delta log [`DeltaMetadataInfo`] into Unity Catalog [`r#gen::ColumnInfo`]
/// entries for Preview `POST /tables`, encoding [`DeltaType::Variant`] as a two-field binary
/// `STRUCT`.
pub(crate) fn preview_table_columns(
    metadata: &DeltaMetadataInfo,
) -> CatalogResult<Vec<r#gen::ColumnInfo>> {
    let schema = DeltaStructSchema::parse(&metadata.schema_string)?;
    schema.to_column_infos(&metadata.partition_columns, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(fields: serde_json::Value, partition_columns: &[&str]) -> DeltaMetadataInfo {
        DeltaMetadataInfo {
            schema_string: serde_json::json!({"type": "struct", "fields": fields}).to_string(),
            partition_columns: partition_columns.iter().map(|x| x.to_string()).collect(),
            configuration: Default::default(),
            description: None,
        }
    }

    #[test]
    fn test_legacy_commit_metadata_errors() {
        let field = |data_type: serde_json::Value, field_metadata: serde_json::Value| {
            metadata(
                serde_json::json!([{"name": "c", "type": data_type, "nullable": true, "metadata": field_metadata}]),
                &[],
            )
        };
        for (metadata, expected) in [
            (
                field(serde_json::json!("decimal(39,0)"), serde_json::json!({})),
                "invalid Delta data type",
            ),
            (
                field(
                    serde_json::json!("decimal(10,2,extra)"),
                    serde_json::json!({}),
                ),
                "invalid Delta data type",
            ),
            (
                field(serde_json::json!("interval"), serde_json::json!({})),
                "invalid Delta data type",
            ),
            (
                field(
                    serde_json::json!("string"),
                    serde_json::json!({"SPARK::metadata::json": "{"}),
                ),
                "contains invalid JSON",
            ),
            (
                field(
                    serde_json::json!("string"),
                    serde_json::json!({"SPARK::metadata::json": "[]"}),
                ),
                "must contain a JSON object",
            ),
            (
                metadata(
                    serde_json::json!([
                        {"name": "c", "type": "long", "nullable": true, "metadata": {}},
                        {"name": "C", "type": "long", "nullable": true, "metadata": {}}
                    ]),
                    &[],
                ),
                "duplicate Delta field name",
            ),
            (
                metadata(
                    serde_json::json!([{"name": "c", "type": "long", "nullable": true}]),
                    &[],
                ),
                "missing field `metadata`",
            ),
        ] {
            let result = legacy_commit_metadata(&metadata, None);
            assert!(
                matches!(&result, Err(CatalogError::InvalidArgument(error)) if error.contains(expected)),
                "{result:?}"
            );
        }

        let variant_meta = field(serde_json::json!("variant"), serde_json::json!({}));
        assert!(legacy_commit_metadata(&variant_meta, None).is_ok());
        let void_meta = field(serde_json::json!("void"), serde_json::json!({}));
        assert!(legacy_commit_metadata(&void_meta, None).is_ok());
        let invalid_void_array = field(
            serde_json::json!({"type": "array", "elementType": "void", "containsNull": true}),
            serde_json::json!({}),
        );
        assert!(matches!(
            legacy_commit_metadata(&invalid_void_array, None),
            Err(CatalogError::InvalidArgument(_))
        ));
    }
}
