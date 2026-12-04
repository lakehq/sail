// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DataType, Field, Fields, IntervalUnit,
    Metadata, TimeUnit,
};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_common::spec::{
    self, SAIL_LIST_FIELD_NAME, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME,
    SAIL_MAP_VALUE_FIELD_NAME, SAIL_SPARK_UDT_METADATA_KEY, SPARK_METADATA_JSON_KEY,
};
use sail_common_datafusion::variant::{
    is_marked_variant_storage_type, is_variant_storage_type,
    with_variant_extension_if_marked_storage,
};

use crate::r#gen;

const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
const ARROW_EXTENSION_METADATA_KEY: &str = "ARROW:extension:metadata";
const ARROW_PARQUET_VARIANT_EXTENSION_NAME: &str = "arrow.parquet.variant";
const PARQUET_VARIANT_EXTENSION_NAME: &str = "parquet.variant";

/// Whether an Arrow field/type represents a Variant, either via Sail's internal storage
/// marker or standard Arrow extension metadata (`ARROW:extension:name = arrow.parquet.variant`
/// or `parquet.variant`).
pub(crate) fn is_variant_type_with_metadata<'a>(
    data_type: &DataType,
    mut metadata: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    is_marked_variant_storage_type(data_type)
        || (is_variant_storage_type(data_type)
            && metadata.any(|(key, value)| {
                key == ARROW_EXTENSION_NAME_KEY
                    && matches!(
                        value,
                        ARROW_PARQUET_VARIANT_EXTENSION_NAME | PARQUET_VARIANT_EXTENSION_NAME
                    )
            }))
}

fn is_arrow_extension_metadata_key(key: &str) -> bool {
    key == ARROW_EXTENSION_NAME_KEY || key == ARROW_EXTENSION_METADATA_KEY
}

// There is no clarity on the expected format for `type_json` and `type_text`.
// Open source code and docs have various inconsistencies and contradictions.
// So, we parse with flexibility throughout this file.

pub(crate) struct UnityColumnType {
    pub type_text: String,
    pub type_json: serde_json::Value,
    pub type_name: r#gen::ColumnTypeName,
}

pub(crate) fn unity_struct_field_type_json(
    name: &str,
    data_type: &DataType,
    nullable: bool,
    metadata: &Metadata,
    variant_type: bool,
) -> CatalogResult<serde_json::Value> {
    let is_variant = variant_type
        && is_variant_type_with_metadata(
            data_type,
            metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        );
    let data_type_json = if is_variant {
        serde_json::Value::String("variant".to_string())
    } else {
        spark_data_type_json(data_type, variant_type)?
    };
    Ok(serde_json::json!({
        "name": name,
        "type": data_type_json,
        "nullable": nullable,
        "metadata": spark_field_metadata_json(metadata, is_variant)?,
    }))
}

fn spark_struct_field_json(field: &Field, variant_type: bool) -> CatalogResult<serde_json::Value> {
    unity_struct_field_type_json(
        field.name(),
        field.data_type(),
        field.is_nullable(),
        field.metadata(),
        variant_type,
    )
}

fn spark_field_metadata_json(
    metadata: &Metadata,
    strip_arrow_extension: bool,
) -> CatalogResult<serde_json::Value> {
    let metadata = metadata
        .iter()
        .filter(|(key, _)| !strip_arrow_extension || !is_arrow_extension_metadata_key(key))
        .map(|(key, value)| (key.clone(), serde_json::Value::String(value.clone())))
        .collect();
    flatten_spark_field_metadata(&metadata)
        .map(serde_json::Value::Object)
        .map_err(CatalogError::InvalidArgument)
}

/// Returns the metadata of a field in the catalog, where the entries of the Spark field
/// metadata are entries of the field metadata rather than the JSON object under a single
/// key. The keys that only Sail uses are not part of it.
pub(crate) fn flatten_spark_field_metadata(
    metadata: &serde_json::Map<String, serde_json::Value>,
) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let mut out = match metadata.get(SPARK_METADATA_JSON_KEY) {
        Some(serde_json::Value::String(value)) => serde_json::from_str(value)
            .map_err(|e| format!("{SPARK_METADATA_JSON_KEY} contains invalid JSON: {e}"))?,
        Some(value) => value.clone(),
        None => serde_json::Value::Object(serde_json::Map::new()),
    };
    let serde_json::Value::Object(out) = &mut out else {
        return Err(format!(
            "{SPARK_METADATA_JSON_KEY} must contain a JSON object, got {out:?}",
        ));
    };
    for (key, value) in metadata {
        if key == SPARK_METADATA_JSON_KEY || key == SAIL_SPARK_UDT_METADATA_KEY {
            continue;
        }
        out.entry(key.clone()).or_insert_with(|| value.clone());
    }
    Ok(std::mem::take(out))
}

fn validate_decimal(precision: u8, scale: i8) -> CatalogResult<()> {
    if !(1..=DECIMAL128_MAX_PRECISION).contains(&precision)
        || !(0..=DECIMAL128_MAX_SCALE).contains(&scale)
        || i16::from(scale) > i16::from(precision)
    {
        return Err(CatalogError::InvalidArgument(format!(
            "Decimal({precision},{scale}) is not supported in Unity Catalog"
        )));
    }
    Ok(())
}

fn parse_decimal_precision_scale(precision: i64, scale: i64) -> CatalogResult<(u8, i8)> {
    let precision = u8::try_from(precision).map_err(|_| {
        CatalogError::InvalidArgument(format!(
            "Decimal({precision},{scale}) is not supported in Unity Catalog"
        ))
    })?;
    let scale = i8::try_from(scale).map_err(|_| {
        CatalogError::InvalidArgument(format!(
            "Decimal({precision},{scale}) is not supported in Unity Catalog"
        ))
    })?;
    validate_decimal(precision, scale)?;
    Ok((precision, scale))
}

fn spark_field_data_type_json(
    field: &Field,
    variant_type: bool,
) -> CatalogResult<serde_json::Value> {
    if variant_type
        && is_variant_type_with_metadata(
            field.data_type(),
            field
                .metadata()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )
    {
        return Ok(serde_json::Value::String("variant".to_string()));
    }
    spark_data_type_json(field.data_type(), variant_type)
}

fn spark_data_type_json(
    data_type: &DataType,
    variant_type: bool,
) -> CatalogResult<serde_json::Value> {
    if variant_type && is_marked_variant_storage_type(data_type) {
        return Ok(serde_json::Value::String("variant".to_string()));
    }
    match data_type {
        DataType::Null => Ok(serde_json::Value::String("void".to_string())),
        DataType::Boolean => Ok(serde_json::Value::String("boolean".to_string())),
        // Align unsigned integer mapping with Delta Lake (`arrow_conversions.rs`) and HMS so
        // legacy Unity Catalog, Delta REST API, and `_delta_log` agree on column types.
        DataType::Int8 | DataType::UInt8 => Ok(serde_json::Value::String("byte".to_string())),
        DataType::Int16 | DataType::UInt16 => Ok(serde_json::Value::String("short".to_string())),
        DataType::Int32 | DataType::UInt32 => Ok(serde_json::Value::String("integer".to_string())),
        DataType::Int64 | DataType::UInt64 => Ok(serde_json::Value::String("long".to_string())),
        DataType::Float32 => Ok(serde_json::Value::String("float".to_string())),
        DataType::Float64 => Ok(serde_json::Value::String("double".to_string())),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            Ok(serde_json::Value::String("timestamp".to_string()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Ok(serde_json::Value::String("timestamp_ntz".to_string()))
        }
        DataType::Date32 | DataType::Date64 => Ok(serde_json::Value::String("date".to_string())),
        DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView => Ok(serde_json::Value::String("binary".to_string())),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Ok(serde_json::Value::String("string".to_string()))
        }
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::DayTime) => {
            Ok(serde_json::Value::String(
                "interval day to second".to_string(),
            ))
        }
        DataType::Interval(IntervalUnit::YearMonth) => Ok(serde_json::Value::String(
            "interval year to month".to_string(),
        )),
        DataType::Interval(IntervalUnit::MonthDayNano) => Err(CatalogError::InvalidArgument(
            "MonthDayNano interval is not supported in Unity Catalog".to_string(),
        )),
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            validate_decimal(*precision, *scale)?;
            Ok(serde_json::Value::String(format!(
                "decimal({precision},{scale})"
            )))
        }
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => Ok(serde_json::json!({
            "type": "array",
            "elementType": spark_field_data_type_json(field.as_ref(), variant_type)?,
            "containsNull": field.is_nullable(),
        })),
        DataType::Map(field, _) => {
            let DataType::Struct(fields) = field.data_type() else {
                return Err(CatalogError::InvalidArgument(format!(
                    "Map type must be a struct with key and value fields, found {field:?}"
                )));
            };
            let [key_field, value_field] = fields.as_ref() else {
                return Err(CatalogError::InvalidArgument(format!(
                    "Map type struct must have exactly two fields, found {fields:?}"
                )));
            };
            Ok(serde_json::json!({
                "type": "map",
                "keyType": spark_field_data_type_json(key_field.as_ref(), variant_type)?,
                "valueType": spark_field_data_type_json(value_field.as_ref(), variant_type)?,
                "valueContainsNull": value_field.is_nullable(),
            }))
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| spark_struct_field_json(field.as_ref(), variant_type))
                .collect::<CatalogResult<Vec<_>>>()?;
            Ok(serde_json::json!({
                "type": "struct",
                "fields": fields,
            }))
        }
        DataType::Dictionary(_, value_type) => spark_data_type_json(value_type, variant_type),
        DataType::Float16
        | DataType::Timestamp(TimeUnit::Second, _)
        | DataType::Timestamp(TimeUnit::Millisecond, _)
        | DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond)
        | DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _) => Err(CatalogError::NotSupported(format!(
            "{data_type:?} type is not supported in Unity Catalog",
        ))),
    }
}

/// Converts the data type to the type of a column in Unity Catalog.
/// The variant type is the struct of its storage fields unless the server is known
/// to have the variant type.
pub(crate) fn data_type_to_unity_type(
    data_type: &DataType,
    variant_type: bool,
) -> CatalogResult<UnityColumnType> {
    data_type_to_unity_type_inner(
        data_type,
        variant_type && is_marked_variant_storage_type(data_type),
        variant_type,
    )
}

/// Converts the data type and optional Arrow field metadata to the type of a column in
/// Unity Catalog.
pub(crate) fn data_type_to_unity_type_with_metadata<'a>(
    data_type: &DataType,
    metadata: impl Iterator<Item = (&'a str, &'a str)>,
    variant_type: bool,
) -> CatalogResult<UnityColumnType> {
    let is_variant = variant_type && is_variant_type_with_metadata(data_type, metadata);
    data_type_to_unity_type_inner(data_type, is_variant, variant_type)
}

fn data_type_to_unity_type_for_field(
    field: &Field,
    variant_type: bool,
) -> CatalogResult<UnityColumnType> {
    let is_variant = variant_type
        && is_variant_type_with_metadata(
            field.data_type(),
            field
                .metadata()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
    data_type_to_unity_type_inner(field.data_type(), is_variant, variant_type)
}

fn data_type_to_unity_type_inner(
    data_type: &DataType,
    is_variant: bool,
    variant_type: bool,
) -> CatalogResult<UnityColumnType> {
    // TODO: UserDefinedType
    if is_variant {
        let type_text = r#gen::ColumnTypeName::Variant.to_string().to_lowercase();
        return Ok(UnityColumnType {
            type_json: serde_json::Value::String(type_text.clone()),
            type_text,
            type_name: r#gen::ColumnTypeName::Variant,
        });
    }
    match data_type {
        DataType::Null => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Null.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Null.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Null,
        }),
        DataType::Boolean => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Boolean.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Boolean.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Boolean,
        }),
        DataType::Int8 | DataType::UInt8 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Byte.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Byte.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Byte,
        }),
        DataType::Int16 | DataType::UInt16 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Short.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Short.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Short,
        }),
        DataType::Int32 | DataType::UInt32 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Int.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Int.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Int,
        }),
        DataType::Int64 | DataType::UInt64 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Long.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Long.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Long,
        }),
        DataType::Float32 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Float.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Float.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Float,
        }),
        DataType::Float64 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Double.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Double.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Double,
        }),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Timestamp.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Timestamp.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Timestamp,
        }),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::TimestampNtz
                .to_string()
                .to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::TimestampNtz
                    .to_string()
                    .to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::TimestampNtz,
        }),
        DataType::Date32 | DataType::Date64 => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Date.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Date.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Date,
        }),
        DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::Binary.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::Binary.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::Binary,
        }),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(UnityColumnType {
            type_text: r#gen::ColumnTypeName::String.to_string().to_lowercase(),
            type_json: serde_json::Value::String(
                r#gen::ColumnTypeName::String.to_string().to_lowercase(),
            ),
            type_name: r#gen::ColumnTypeName::String,
        }),
        DataType::Duration(TimeUnit::Microsecond) => {
            let type_json = serde_json::json!({
                // FIXME: I don't think this is correct.
                "type": serde_json::json!({
                    "type": "interval",
                    "startUnit": "day",
                    "endUnit": "time"
                })
            });
            Ok(UnityColumnType {
                type_text: r#gen::ColumnTypeName::Interval.to_string().to_lowercase(),
                type_json,
                type_name: r#gen::ColumnTypeName::Interval,
            })
        }
        DataType::Interval(interval_unit) => {
            let (start_unit, end_unit) = match interval_unit {
                // FIXME: I don't think this is correct.
                IntervalUnit::YearMonth => Ok(("year", "month")),
                IntervalUnit::DayTime => Ok(("day", "time")),
                IntervalUnit::MonthDayNano => Err(CatalogError::InvalidArgument(
                    "MonthDayNano interval is not supported in Unity Catalog".to_string(),
                )),
            }?;
            let type_json = serde_json::json!({
                "type": serde_json::json!({
                    "type": "interval",
                    "startUnit": start_unit,
                    "endUnit": end_unit
                })
            });
            Ok(UnityColumnType {
                type_text: r#gen::ColumnTypeName::Interval.to_string().to_lowercase(),
                type_json,
                type_name: r#gen::ColumnTypeName::Interval,
            })
        }
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            validate_decimal(*precision, *scale)?;
            let type_text = format!("decimal({precision},{scale})");
            let type_json = serde_json::json!({
                "type": serde_json::json!({
                    "type": "decimal",
                    "precision": precision,
                    "scale": scale,
                })
            });
            Ok(UnityColumnType {
                type_text,
                type_json,
                type_name: r#gen::ColumnTypeName::Decimal,
            })
        }
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => {
            let field_type = data_type_to_unity_type_for_field(field.as_ref(), variant_type)?;
            let is_variant_element = matches!(field_type.type_name, r#gen::ColumnTypeName::Variant);
            let type_text = format!("array<{}>", field_type.type_text);
            let mut metadata_map = serde_json::Map::new();
            for (k, v) in field.metadata().iter() {
                if is_variant_element && is_arrow_extension_metadata_key(k) {
                    continue;
                }
                metadata_map.insert(k.clone(), serde_json::Value::String(v.clone()));
            }
            let type_json = serde_json::json!({
                "type": serde_json::json!({
                    "type": "array",
                    "elementType": field_type.type_json,
                    "containsNull": field.is_nullable()
                }),
                "metadata": metadata_map
            });
            Ok(UnityColumnType {
                type_text,
                type_json,
                type_name: r#gen::ColumnTypeName::Array,
            })
        }
        DataType::Map(field, _) => {
            if let DataType::Struct(fields) = field.data_type() {
                if let [key_field, value_field] = fields.as_ref() {
                    let key_type =
                        data_type_to_unity_type_for_field(key_field.as_ref(), variant_type)?;
                    let value_type =
                        data_type_to_unity_type_for_field(value_field.as_ref(), variant_type)?;
                    let type_text = format!("map<{},{}>", key_type.type_text, value_type.type_text);
                    let mut metadata_map = serde_json::Map::new();
                    for (k, v) in field.metadata().iter() {
                        metadata_map.insert(k.clone(), serde_json::Value::String(v.clone()));
                    }
                    let type_json = serde_json::json!({
                        "type": serde_json::json!({
                            "type": "map",
                            "keyType": key_type.type_json,
                            "valueType": value_type.type_json,
                            "valueContainsNull": value_field.is_nullable()
                        }),
                        "metadata": metadata_map
                    });
                    Ok(UnityColumnType {
                        type_text,
                        type_json,
                        type_name: r#gen::ColumnTypeName::Map,
                    })
                } else {
                    Err(CatalogError::InvalidArgument(format!(
                        "Map type struct must have exactly two fields, found {fields:?}"
                    )))
                }
            } else {
                Err(CatalogError::InvalidArgument(format!(
                    "Map type must be a struct with key and value fields, found {field:?}"
                )))
            }
        }
        DataType::Struct(fields) => {
            let mut type_text_parts = Vec::new();
            let mut json_fields = Vec::new();
            for field in fields.iter() {
                let field_type = data_type_to_unity_type_for_field(field.as_ref(), variant_type)?;
                let is_variant_field =
                    matches!(field_type.type_name, r#gen::ColumnTypeName::Variant);
                type_text_parts.push(format!("{}:{}", field.name(), field_type.type_text));
                let mut metadata_map = serde_json::Map::new();
                for (k, v) in field.metadata().iter() {
                    if is_variant_field && is_arrow_extension_metadata_key(k) {
                        continue;
                    }
                    metadata_map.insert(k.clone(), serde_json::Value::String(v.clone()));
                }
                json_fields.push(serde_json::json!({
                    "name": field.name(),
                    "type": field_type.type_json,
                    "nullable": field.is_nullable(),
                    "metadata": metadata_map,
                }));
            }
            let type_text = format!("struct<{}>", type_text_parts.join(","));
            let type_json = serde_json::json!({
                "type": serde_json::json!({
                    "type": "struct",
                    "fields": json_fields
                }),
            });
            Ok(UnityColumnType {
                type_text,
                type_json,
                type_name: r#gen::ColumnTypeName::Struct,
            })
        }
        DataType::Dictionary(_, value_type) => data_type_to_unity_type(value_type, variant_type),
        DataType::Float16
        | DataType::Timestamp(TimeUnit::Second, _)
        | DataType::Timestamp(TimeUnit::Millisecond, _)
        | DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond)
        | DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _) => Err(CatalogError::NotSupported(format!(
            "{data_type:?} type is not supported in Unity Catalog",
        ))),
    }
}

pub(crate) fn unity_type_to_data_type(
    type_name: Option<r#gen::ColumnTypeName>,
    type_json: Option<String>,
    type_text: Option<String>,
    type_precision: Option<i32>,
    type_scale: Option<i32>,
    type_interval_type: Option<String>,
) -> CatalogResult<DataType> {
    // TODO:
    //  1. Handle `UserDefinedType` and `TableType`.
    //  2. Parse precision and scale for `Decimal` if type_precision and type_scale aren't provided.
    //  3. Parse interval type for `Interval` if type_interval_type and type_scale aren't provided.
    if let Some(type_name) = type_name {
        match type_name {
            r#gen::ColumnTypeName::Boolean => Ok(DataType::Boolean),
            r#gen::ColumnTypeName::Byte => Ok(DataType::Int8),
            r#gen::ColumnTypeName::Short => Ok(DataType::Int16),
            r#gen::ColumnTypeName::Int => Ok(DataType::Int32),
            r#gen::ColumnTypeName::Long => Ok(DataType::Int64),
            r#gen::ColumnTypeName::Float => Ok(DataType::Float32),
            r#gen::ColumnTypeName::Double => Ok(DataType::Float64),
            r#gen::ColumnTypeName::Date => Ok(DataType::Date32),
            r#gen::ColumnTypeName::Timestamp => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("UTC".to_string())),
            )),
            r#gen::ColumnTypeName::TimestampNtz => {
                Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
            }
            r#gen::ColumnTypeName::String | r#gen::ColumnTypeName::Char => Ok(DataType::Utf8),
            r#gen::ColumnTypeName::Binary => Ok(DataType::Binary),
            r#gen::ColumnTypeName::Variant => parse_simple_type_from_string("variant"),
            r#gen::ColumnTypeName::Null => Ok(DataType::Null),
            r#gen::ColumnTypeName::Decimal => {
                if let (Some(precision), Some(scale)) = (type_precision, type_scale) {
                    let (precision, scale) =
                        parse_decimal_precision_scale(i64::from(precision), i64::from(scale))?;
                    Ok(DataType::Decimal128(precision, scale))
                } else if let Some(type_json) = type_json {
                    parse_unity_type_json(&type_json)
                } else {
                    Err(CatalogError::NotSupported(
                        "Unable to parse precision and scale for Decimal type".to_string(),
                    ))
                }
            }
            r#gen::ColumnTypeName::Interval => {
                if let Some(type_interval_type) = &type_interval_type {
                    match type_interval_type.trim().to_uppercase().as_str() {
                        "INTERVAL_YEAR_MONTH"
                        | "INTERVAL_YEARMONTH"
                        | "INTERVALYEARMONTH"
                        | "YEAR_MONTH"
                        | "YEARMONTH" => Ok(DataType::Interval(IntervalUnit::YearMonth)),
                        "INTERVAL_DAY_TIME" | "INTERVAL_DAYTIME" | "INTERVALDAYTIME"
                        | "DAY_TIME" | "DAYTIME" => Ok(DataType::Interval(IntervalUnit::DayTime)),
                        "INTERVAL_MONTH_DAY_NANO"
                        | "INTERVAL_MONTHDAYNANO"
                        | "INTERVALMONTHDAYNANO"
                        | "MONTH_DAY_NANO"
                        | "MONTHDAYNANO" => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
                        other => Err(CatalogError::NotSupported(format!(
                            "Unable to parse interval type: {other}"
                        ))),
                    }
                } else if let Some(type_json) = type_json {
                    parse_unity_type_json(&type_json)
                } else {
                    Err(CatalogError::NotSupported(
                        "Unable to parse interval type for Interval".to_string(),
                    ))
                }
            }
            r#gen::ColumnTypeName::Array
            | r#gen::ColumnTypeName::Struct
            | r#gen::ColumnTypeName::Map => {
                parse_unity_type_json(type_json.as_deref().ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "type_json is required for complex types".to_string(),
                    )
                })?)
            }
            r#gen::ColumnTypeName::UserDefinedType | r#gen::ColumnTypeName::TableType => Err(
                CatalogError::InvalidArgument(format!("{type_name:?} type is not supported yet",)),
            ),
            r#gen::ColumnTypeName::Unknown(name) => Err(CatalogError::NotSupported(format!(
                "Unity Catalog column type: {name}"
            ))),
        }
    } else {
        parse_from_text_or_json(type_text, type_json)
    }
}

pub(crate) fn parse_from_text_or_json(
    type_text: Option<String>,
    type_json: Option<String>,
) -> CatalogResult<DataType> {
    if let Some(text) = type_text {
        let result = parse_simple_type_from_string(&text);
        match result {
            Ok(data_type) => Ok(data_type),
            Err(_) => {
                if let Some(json) = type_json {
                    parse_unity_type_json(&json)
                } else {
                    Err(CatalogError::InvalidArgument(format!(
                        "Unable to parse type from type_text: {text}"
                    )))
                }
            }
        }
    } else if let Some(json) = type_json {
        parse_unity_type_json(&json)
    } else {
        Err(CatalogError::InvalidArgument(
            "Type information missing: no `type_text` or `type_json` provided".to_string(),
        ))
    }
}

pub(crate) fn parse_simple_type_from_string(raw: &str) -> CatalogResult<DataType> {
    // Catalogs may omit the length of character types.
    let raw = match raw.trim().to_ascii_lowercase().as_str() {
        "char" | "character" | "varchar" => "string",
        _ => raw,
    };
    let data_type = sail_sql_analyzer::data_type::parse_data_type(raw)
        .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;

    // Complex types must use the JSON schema to preserve nullability and metadata.
    if matches!(
        &data_type,
        spec::DataType::Struct { .. } | spec::DataType::List { .. } | spec::DataType::Map { .. }
    ) {
        return Err(CatalogError::InvalidArgument(format!(
            "Complex type requires type_json: {raw}"
        )));
    }

    sail_common_datafusion::data_type::DataTypeResolver {
        session_timezone: Arc::from("UTC"),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    }
    .resolve_data_type(&data_type)
    .map_err(|e| CatalogError::InvalidArgument(e.to_string()))
}

pub(crate) fn parse_unity_type_json(json_str: &str) -> CatalogResult<DataType> {
    let value: serde_json::Value = serde_json::from_str(json_str)
        .map_err(|e| CatalogError::InvalidArgument(format!("Failed to parse type_json: {e}")))?;

    match value {
        serde_json::Value::String(s) => parse_simple_type_from_string(&s),
        serde_json::Value::Object(obj) => parse_complex_type_from_json_object(&obj),
        _ => Err(CatalogError::InvalidArgument(format!(
            "Invalid type_json format: expected string or object, got {value:?}"
        ))),
    }
}

pub(crate) fn parse_complex_type_from_json_object(
    serde_object: &serde_json::Map<String, serde_json::Value>,
) -> CatalogResult<DataType> {
    let type_field = serde_object.get("type").ok_or_else(|| {
        CatalogError::InvalidArgument("Complex type_json missing 'type' field".to_string())
    })?;
    // The metadata of a named field describes the field itself, such as a column with
    // its column mapping, and not the element of an array or the entries of a map
    // that the field has as its type.
    let metadata = if serde_object.contains_key("name") {
        HashMap::new()
    } else {
        get_field_metadata(serde_object)
    };

    let (type_info, type_field, metadata) = match type_field {
        serde_json::Value::String(s) => Ok((serde_object, s.trim().to_lowercase(), metadata)),
        serde_json::Value::Object(inner_obj) => {
            let type_field = inner_obj
                .get("type")
                .or(inner_obj.get("name"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "Complex type_json missing 'type' field".to_string(),
                    )
                })?
                .trim()
                .to_lowercase();
            let inner_metadata = get_field_metadata(inner_obj);
            let metadata = if metadata.is_empty() {
                inner_metadata
            } else {
                let mut combined = metadata;
                combined.extend(inner_metadata);
                combined
            };
            Ok((inner_obj, type_field, metadata))
        }
        other => Err(CatalogError::InvalidArgument(format!(
            "Invalid type_json format: expected string or object, got {other:?}"
        ))),
    }?;

    match type_field.as_str() {
        "interval" => {
            let start_unit = type_info
                .get("startUnit")
                .or(type_info.get("start_unit"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    CatalogError::NotSupported(
                        "Interval type missing 'startUnit' field".to_string(),
                    )
                })?
                .trim()
                .to_uppercase();
            let end_unit = type_info
                .get("endUnit")
                .or(type_info.get("end_unit"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    CatalogError::NotSupported("Interval type missing 'endUnit' field".to_string())
                })?
                .trim()
                .to_uppercase();
            match (start_unit.as_str(), end_unit.as_str()) {
                ("YEAR", "MONTH") => Ok(DataType::Interval(IntervalUnit::YearMonth)),
                ("DAY", "TIME") => Ok(DataType::Interval(IntervalUnit::DayTime)),
                _ => Err(CatalogError::NotSupported(format!(
                    "Unsupported interval units: startUnit={start_unit}, endUnit={end_unit}"
                ))),
            }
        }
        "decimal" => {
            let precision = type_info
                .get("precision")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| {
                    CatalogError::NotSupported("Decimal type missing 'precision' field".to_string())
                })?;
            let scale = type_info
                .get("scale")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| {
                    CatalogError::NotSupported("Decimal type missing 'scale' field".to_string())
                })?;

            let (precision, scale) = parse_decimal_precision_scale(precision, scale)?;
            Ok(DataType::Decimal128(precision, scale))
        }
        "array" => {
            let element_type_json = type_info
                .get("elementType")
                .or(type_info.get("element_type"))
                .or(type_info.get("itemType"))
                .or(type_info.get("item_type"))
                .ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "Array type missing 'elementType', 'element_type', 'itemType', or 'item_type' field".to_string(),
                    )
                })?;
            let contains_null = type_info
                .get("containsNull")
                .or(type_info.get("contains_null"))
                .or(type_info.get("elementNullable"))
                .or(type_info.get("element_nullable"))
                .or(type_info.get("itemNullable"))
                .or(type_info.get("item_nullable"))
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let element_type = match element_type_json {
                serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                _ => {
                    return Err(CatalogError::InvalidArgument(
                        "Invalid elementType format".to_string(),
                    ));
                }
            };
            Ok(DataType::List(Arc::new(
                with_variant_extension_if_marked_storage(
                    Field::new(SAIL_LIST_FIELD_NAME, element_type, contains_null)
                        .with_metadata(metadata),
                ),
            )))
        }
        "map" => {
            let key_type_json = type_info
                .get("keyType")
                .or(type_info.get("key_type"))
                .ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "Map type missing 'keyType' or 'key_type' field".to_string(),
                    )
                })?;
            let value_type_json = type_info
                .get("valueType")
                .or(type_info.get("value_type"))
                .ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "Map type missing 'valueType' or 'value_type' field".to_string(),
                    )
                })?;
            let value_contains_null = type_info
                .get("valueContainsNull")
                .or(type_info.get("value_contains_null"))
                .or(type_info.get("elementNullable"))
                .or(type_info.get("element_nullable"))
                .or(type_info.get("itemNullable"))
                .or(type_info.get("item_nullable"))
                .and_then(|v| v.as_bool())
                .unwrap_or(true);

            let key_type = match key_type_json {
                serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                _ => {
                    return Err(CatalogError::InvalidArgument(
                        "Invalid keyType format".to_string(),
                    ));
                }
            };
            let value_type = match value_type_json {
                serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                _ => {
                    return Err(CatalogError::InvalidArgument(
                        "Invalid valueType format".to_string(),
                    ));
                }
            };

            Ok(DataType::Map(
                Arc::new(
                    Field::new(
                        SAIL_MAP_FIELD_NAME,
                        DataType::Struct(Fields::from(vec![
                            with_variant_extension_if_marked_storage(Field::new(
                                SAIL_MAP_KEY_FIELD_NAME,
                                key_type,
                                false,
                            )),
                            with_variant_extension_if_marked_storage(Field::new(
                                SAIL_MAP_VALUE_FIELD_NAME,
                                value_type,
                                value_contains_null,
                            )),
                        ])),
                        false,
                    )
                    .with_metadata(metadata),
                ),
                false,
            ))
        }
        "struct" => {
            let fields_json = type_info
                .get("fields")
                .and_then(|v| v.as_array())
                .ok_or_else(|| {
                    CatalogError::InvalidArgument("Struct type missing 'fields' array".to_string())
                })?;

            let mut fields = Vec::new();
            for field_json in fields_json {
                let field_obj = field_json.as_object().ok_or_else(|| {
                    CatalogError::InvalidArgument("Struct field must be an object".to_string())
                })?;

                let field_name =
                    field_obj
                        .get("name")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            CatalogError::InvalidArgument("Struct field missing 'name'".to_string())
                        })?;

                let field_type_json = field_obj.get("type").ok_or_else(|| {
                    CatalogError::InvalidArgument("Struct field missing 'type'".to_string())
                })?;

                let nullable = field_obj
                    .get("nullable")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);

                let field_metadata = get_field_metadata(field_obj);

                let field_type = match field_type_json {
                    serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                    serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                    _ => {
                        return Err(CatalogError::InvalidArgument(
                            "Invalid field type format".to_string(),
                        ));
                    }
                };

                fields.push(with_variant_extension_if_marked_storage(
                    Field::new(field_name, field_type, nullable).with_metadata(field_metadata),
                ));
            }

            Ok(DataType::Struct(Fields::from(fields)))
        }
        // The type of a field can be a primitive type, such as `decimal(10,2)`.
        _ => parse_simple_type_from_string(&type_field).map_err(|_| {
            CatalogError::InvalidArgument(format!("Unsupported complex type: {type_field}"))
        }),
    }
}

fn get_field_metadata(
    field_obj: &serde_json::map::Map<String, serde_json::value::Value>,
) -> HashMap<String, String> {
    if let Some(serde_json::Value::Object(map)) = field_obj.get("metadata") {
        map.into_iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.to_string(), s.to_string())))
            .collect()
    } else {
        HashMap::new()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn complex_type_text_preserves_json_nullability_and_metadata() -> CatalogResult<()> {
        let cases = [
            (
                "struct<x:int>",
                json!({
                    "type": "struct",
                    "fields": [{
                        "name": "x",
                        "type": "integer",
                        "nullable": false,
                        "metadata": {"comment": "nested field"}
                    }]
                }),
                DataType::Struct(Fields::from(vec![
                    Field::new("x", DataType::Int32, false).with_metadata(HashMap::from([(
                        "comment".to_string(),
                        "nested field".to_string(),
                    )])),
                ])),
            ),
            (
                "array<int>",
                json!({"type": "array", "elementType": "integer", "containsNull": false}),
                DataType::List(Arc::new(Field::new(
                    SAIL_LIST_FIELD_NAME,
                    DataType::Int32,
                    false,
                ))),
            ),
            (
                "map<string,int>",
                json!({
                    "type": "map",
                    "keyType": "string",
                    "valueType": "integer",
                    "valueContainsNull": false
                }),
                DataType::Map(
                    Arc::new(Field::new(
                        SAIL_MAP_FIELD_NAME,
                        DataType::Struct(Fields::from(vec![
                            Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                            Field::new(SAIL_MAP_VALUE_FIELD_NAME, DataType::Int32, false),
                        ])),
                        false,
                    )),
                    false,
                ),
            ),
        ];

        for (type_text, type_json, expected) in cases {
            assert_eq!(
                unity_type_to_data_type(
                    None,
                    Some(type_json.to_string()),
                    Some(type_text.to_string()),
                    None,
                    None,
                    None,
                )?,
                expected,
                "{type_text}"
            );
            assert!(parse_from_text_or_json(Some(type_text.to_string()), None).is_err());
        }

        Ok(())
    }

    /// The column mapping of an array column or a map column is in the metadata of
    /// the column field, which is not the metadata of the element or the entries.
    #[test]
    fn column_field_metadata_is_not_nested_field_metadata() -> CatalogResult<()> {
        let metadata = json!({
            "delta.columnMapping.id": 3,
            "delta.columnMapping.physicalName": "col-3",
            "comment": "a column"
        });
        let item = json!({
            "type": "struct",
            "fields": [{
                "name": "x",
                "type": {"type": "array", "elementType": "integer", "containsNull": true},
                "nullable": true,
                "metadata": {"delta.columnMapping.physicalName": "col-1"}
            }]
        });
        let item_type = DataType::Struct(Fields::from(vec![
            Field::new(
                "x",
                DataType::List(Arc::new(Field::new(
                    SAIL_LIST_FIELD_NAME,
                    DataType::Int32,
                    true,
                ))),
                true,
            )
            .with_metadata(HashMap::from([(
                "delta.columnMapping.physicalName".to_string(),
                "col-1".to_string(),
            )])),
        ]));
        let cases = [
            (
                r#gen::ColumnTypeName::Array,
                json!({"type": "array", "elementType": item, "containsNull": true}),
                DataType::List(Arc::new(Field::new(
                    SAIL_LIST_FIELD_NAME,
                    item_type.clone(),
                    true,
                ))),
            ),
            (
                r#gen::ColumnTypeName::Map,
                json!({
                    "type": "map",
                    "keyType": "string",
                    "valueType": item,
                    "valueContainsNull": true
                }),
                DataType::Map(
                    Arc::new(Field::new(
                        SAIL_MAP_FIELD_NAME,
                        DataType::Struct(Fields::from(vec![
                            Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                            Field::new(SAIL_MAP_VALUE_FIELD_NAME, item_type.clone(), true),
                        ])),
                        false,
                    )),
                    false,
                ),
            ),
            (
                r#gen::ColumnTypeName::Struct,
                item.clone(),
                item_type.clone(),
            ),
        ];
        for (type_name, data_type, expected) in cases {
            let field = json!({
                "name": "c",
                "type": data_type,
                "nullable": true,
                "metadata": metadata
            });
            assert_eq!(
                unity_type_to_data_type(
                    Some(type_name),
                    Some(field.to_string()),
                    None,
                    None,
                    None,
                    None,
                )?,
                expected,
                "{field}"
            );
        }
        Ok(())
    }

    #[test]
    fn simple_type_text_still_takes_precedence() -> CatalogResult<()> {
        assert_eq!(
            parse_from_text_or_json(Some("INT".to_string()), Some(r#""string""#.to_string()))?,
            DataType::Int32
        );
        assert_eq!(parse_simple_type_from_string(" VARCHAR ")?, DataType::Utf8);
        assert_eq!(
            parse_simple_type_from_string("DECIMAL(10,2)")?,
            DataType::Decimal128(10, 2)
        );
        Ok(())
    }

    /// The columns of a table created with the Delta REST API have the type as a field
    /// of the Delta schema in `type_json`, without the precision and the scale.
    #[test]
    fn primitive_types_in_delta_schema_fields() -> CatalogResult<()> {
        use r#gen::ColumnTypeName;

        let timestamp =
            |tz: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, tz.map(Arc::from));
        let cases = [
            (
                ColumnTypeName::Boolean,
                "boolean",
                "boolean",
                DataType::Boolean,
            ),
            (ColumnTypeName::Byte, "byte", "tinyint", DataType::Int8),
            (ColumnTypeName::Short, "short", "smallint", DataType::Int16),
            (ColumnTypeName::Int, "integer", "int", DataType::Int32),
            (ColumnTypeName::Long, "long", "bigint", DataType::Int64),
            (ColumnTypeName::Float, "float", "float", DataType::Float32),
            (
                ColumnTypeName::Double,
                "double",
                "double",
                DataType::Float64,
            ),
            (ColumnTypeName::Date, "date", "date", DataType::Date32),
            (
                ColumnTypeName::Timestamp,
                "timestamp",
                "timestamp",
                timestamp(Some("UTC")),
            ),
            (
                ColumnTypeName::TimestampNtz,
                "timestamp_ntz",
                "timestamp_ntz",
                timestamp(None),
            ),
            (ColumnTypeName::String, "string", "string", DataType::Utf8),
            (ColumnTypeName::Binary, "binary", "binary", DataType::Binary),
            (
                ColumnTypeName::Decimal,
                "decimal(10,2)",
                "decimal(10,2)",
                DataType::Decimal128(10, 2),
            ),
            (
                ColumnTypeName::Decimal,
                "decimal(38,18)",
                "decimal(38,18)",
                DataType::Decimal128(38, 18),
            ),
        ];
        for (type_name, delta_type, type_text, expected) in cases {
            let field = json!({"name": "c", "type": delta_type, "nullable": true, "metadata": {}});
            let actual = unity_type_to_data_type(
                Some(type_name),
                Some(field.to_string()),
                Some(type_text.to_string()),
                None,
                None,
                None,
            )?;
            assert_eq!(actual, expected, "{delta_type}");
            // The type is also parsed from the field without the type name.
            assert_eq!(
                parse_unity_type_json(&field.to_string())?,
                expected,
                "{delta_type}"
            );

            // The primitive type is parsed when it is nested in complex types.
            let field = json!({
                "name": "c",
                "type": {
                    "type": "struct",
                    "fields": [{
                        "name": "m",
                        "type": {
                            "type": "map",
                            "keyType": "string",
                            "valueType": {
                                "type": "array",
                                "elementType": delta_type,
                                "containsNull": true
                            },
                            "valueContainsNull": true
                        },
                        "nullable": true,
                        "metadata": {}
                    }]
                },
                "nullable": true,
                "metadata": {}
            });
            let actual = unity_type_to_data_type(
                Some(ColumnTypeName::Struct),
                Some(field.to_string()),
                None,
                None,
                None,
                None,
            )?;
            let DataType::Struct(fields) = &actual else {
                return Err(CatalogError::Internal(format!(
                    "unexpected type: {actual:?}"
                )));
            };
            let DataType::Map(entries, _) = fields[0].data_type() else {
                return Err(CatalogError::Internal(format!(
                    "unexpected type: {actual:?}"
                )));
            };
            let DataType::Struct(entries) = entries.data_type() else {
                return Err(CatalogError::Internal(format!(
                    "unexpected type: {actual:?}"
                )));
            };
            let DataType::List(element) = entries[1].data_type() else {
                return Err(CatalogError::Internal(format!(
                    "unexpected type: {actual:?}"
                )));
            };
            assert_eq!(element.data_type(), &expected, "{delta_type}");
        }

        let field = json!({"name": "c", "type": "unknown", "nullable": true, "metadata": {}});
        let error = parse_unity_type_json(&field.to_string());
        assert!(
            matches!(&error, Err(CatalogError::InvalidArgument(message))
                if message == "Unsupported complex type: unknown"),
            "{error:?}"
        );
        Ok(())
    }

    #[test]
    fn variant_type() -> CatalogResult<()> {
        let field = json!({"name": "v", "type": "variant", "nullable": true, "metadata": {}});
        let data_type = unity_type_to_data_type(
            Some(r#gen::ColumnTypeName::Variant),
            Some(field.to_string()),
            Some("variant".to_string()),
            None,
            None,
            None,
        )?;
        assert!(is_marked_variant_storage_type(&data_type), "{data_type:?}");
        assert_eq!(parse_unity_type_json(&field.to_string())?, data_type);
        let type_name: r#gen::ColumnTypeName = serde_json::from_value(json!("VARIANT"))
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        assert!(matches!(type_name, r#gen::ColumnTypeName::Variant));

        // The variant type is parsed when it is nested in complex types, and the nested
        // Arrow field carries the Parquet variant extension metadata so Delta schema
        // evolution under column mapping recognizes it as Variant rather than a plain struct.
        let field = json!({
            "name": "a",
            "type": {"type": "array", "elementType": "variant", "containsNull": true},
            "nullable": true,
            "metadata": {
                "delta.columnMapping.id": 4,
                "delta.columnMapping.physicalName": "col-array"
            }
        });
        let DataType::List(element) = parse_unity_type_json(&field.to_string())? else {
            return Err(CatalogError::Internal("expected a list".to_string()));
        };
        assert_eq!(element.data_type(), &data_type);
        assert!(
            sail_common_datafusion::variant::is_variant_arrow_field(element.as_ref()),
            "array element missing variant extension: {element:?}"
        );

        for nv_metadata in [
            json!({
                "delta.columnMapping.id": 3,
                "delta.columnMapping.physicalName": "col-nv"
            }),
            json!({}),
        ] {
            let struct_field = json!({
                "name": "s",
                "type": {
                    "type": "struct",
                    "fields": [{
                        "name": "nv",
                        "type": "variant",
                        "nullable": true,
                        "metadata": nv_metadata
                    }]
                },
                "nullable": true,
                "metadata": {
                    "delta.columnMapping.id": 2,
                    "delta.columnMapping.physicalName": "col-s"
                }
            });
            let DataType::Struct(fields) = parse_unity_type_json(&struct_field.to_string())? else {
                return Err(CatalogError::Internal("expected a struct".to_string()));
            };
            let nv = &fields[0];
            assert_eq!(nv.name(), "nv");
            assert_eq!(nv.data_type(), &data_type);
            assert!(
                sail_common_datafusion::variant::is_variant_arrow_field(nv.as_ref()),
                "struct child missing variant extension: {nv:?}"
            );
            if nv_metadata
                .get("delta.columnMapping.physicalName")
                .is_some()
            {
                assert_eq!(
                    nv.metadata()
                        .get("delta.columnMapping.physicalName")
                        .map(String::as_str),
                    Some("col-nv")
                );
            }
        }

        let map_field = json!({
            "name": "m",
            "type": {
                "type": "map",
                "keyType": "string",
                "valueType": "variant",
                "valueContainsNull": true
            },
            "nullable": true,
            "metadata": {
                "delta.columnMapping.id": 5,
                "delta.columnMapping.physicalName": "col-map"
            }
        });
        let DataType::Map(entries, _) = parse_unity_type_json(&map_field.to_string())? else {
            return Err(CatalogError::Internal("expected a map".to_string()));
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return Err(CatalogError::Internal("expected map struct".to_string()));
        };
        assert_eq!(entry_fields[1].data_type(), &data_type);
        assert!(
            sail_common_datafusion::variant::is_variant_arrow_field(entry_fields[1].as_ref()),
            "map value missing variant extension: {:?}",
            entry_fields[1]
        );

        // The variant type is a struct of its storage fields when a table is created
        // in a server that is not known to have the variant type.
        let unity_type = data_type_to_unity_type(&data_type, false)?;
        assert!(matches!(
            unity_type.type_name,
            r#gen::ColumnTypeName::Struct
        ));
        let field = unity_struct_field_type_json("v", &data_type, true, &Metadata::new(), false)?;
        assert_eq!(field["type"]["type"], json!("struct"));

        let unity_type = data_type_to_unity_type(&data_type, true)?;
        assert!(matches!(
            unity_type.type_name,
            r#gen::ColumnTypeName::Variant
        ));
        assert_eq!(unity_type.type_text, "variant");
        assert_eq!(unity_type.type_json, json!("variant"));
        let field = unity_struct_field_type_json("v", &data_type, true, &Metadata::new(), true)?;
        assert_eq!(field["type"], json!("variant"));
        let array = DataType::List(Arc::new(Field::new("element", data_type.clone(), true)));
        assert_eq!(
            data_type_to_unity_type(&array, true)?.type_text,
            "array<variant>"
        );
        let field = unity_struct_field_type_json("a", &array, true, &Metadata::new(), true)?;
        assert_eq!(field["type"]["elementType"], json!("variant"));
        let fixed_array =
            DataType::FixedSizeList(Arc::new(Field::new("element", data_type.clone(), true)), 2);
        assert_eq!(
            data_type_to_unity_type(&fixed_array, true)?.type_text,
            "array<variant>"
        );
        let field = unity_struct_field_type_json("fa", &fixed_array, true, &Metadata::new(), true)?;
        assert_eq!(field["type"]["elementType"], json!("variant"));
        Ok(())
    }

    #[test]
    fn arrow_extension_metadata_detects_variant() -> CatalogResult<()> {
        let unmarked_variant_storage = DataType::Struct(Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
        ]));
        let ext_metadata = Metadata::from([
            (
                ARROW_EXTENSION_NAME_KEY.to_string(),
                PARQUET_VARIANT_EXTENSION_NAME.to_string(),
            ),
            ("comment".to_string(), "payload".to_string()),
        ]);
        let arrow_ext_metadata = Metadata::from([(
            ARROW_EXTENSION_NAME_KEY.to_string(),
            ARROW_PARQUET_VARIANT_EXTENSION_NAME.to_string(),
        )]);
        assert!(is_variant_type_with_metadata(
            &unmarked_variant_storage,
            arrow_ext_metadata
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        ));

        // Top-level column marked solely with `ARROW:extension:name = parquet.variant`.
        let unity_type = data_type_to_unity_type_with_metadata(
            &unmarked_variant_storage,
            ext_metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            true,
        )?;
        assert!(matches!(
            unity_type.type_name,
            r#gen::ColumnTypeName::Variant
        ));
        assert_eq!(unity_type.type_text, "variant");
        assert_eq!(unity_type.type_json, json!("variant"));

        let field = unity_struct_field_type_json(
            "v",
            &unmarked_variant_storage,
            true,
            &ext_metadata,
            true,
        )?;
        assert_eq!(field["type"], json!("variant"));
        // Arrow extension metadata must not leak into Unity Catalog field metadata,
        // while ordinary metadata (like comments) is preserved.
        assert_eq!(field["metadata"], json!({"comment": "payload"}));

        // When `variant_type` is false, it falls back to struct storage.
        let fallback = data_type_to_unity_type_with_metadata(
            &unmarked_variant_storage,
            ext_metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            false,
        )?;
        assert!(matches!(fallback.type_name, r#gen::ColumnTypeName::Struct));

        // Nested inside List, Struct, and Map.
        let variant_field = Field::new("element", unmarked_variant_storage.clone(), true)
            .with_metadata(ext_metadata.clone());
        let list_type = DataType::List(Arc::new(variant_field));
        assert_eq!(
            data_type_to_unity_type(&list_type, true)?.type_text,
            "array<variant>"
        );
        let list_json =
            unity_struct_field_type_json("a", &list_type, true, &Metadata::new(), true)?;
        assert_eq!(list_json["type"]["elementType"], json!("variant"));

        let struct_type = DataType::Struct(Fields::from(vec![
            Field::new("inner", unmarked_variant_storage.clone(), true)
                .with_metadata(ext_metadata.clone()),
        ]));
        assert_eq!(
            data_type_to_unity_type(&struct_type, true)?.type_text,
            "struct<inner:variant>"
        );
        let struct_json =
            unity_struct_field_type_json("s", &struct_type, true, &Metadata::new(), true)?;
        assert_eq!(struct_json["type"]["fields"][0]["type"], json!("variant"));
        assert_eq!(
            struct_json["type"]["fields"][0]["metadata"],
            json!({"comment": "payload"})
        );

        let map_type = DataType::Map(
            Arc::new(Field::new(
                SAIL_MAP_FIELD_NAME,
                DataType::Struct(Fields::from(vec![
                    Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                    Field::new(SAIL_MAP_VALUE_FIELD_NAME, unmarked_variant_storage, true)
                        .with_metadata(ext_metadata),
                ])),
                false,
            )),
            false,
        );
        assert_eq!(
            data_type_to_unity_type(&map_type, true)?.type_text,
            "map<string,variant>"
        );
        let map_json = unity_struct_field_type_json("m", &map_type, true, &Metadata::new(), true)?;
        assert_eq!(map_json["type"]["valueType"], json!("variant"));
        Ok(())
    }

    /// The type of the column in Unity Catalog for each Arrow type, or nothing when the
    /// Arrow type cannot be the type of a column, and the Arrow type of the column that is
    /// read back from the type the column is created with.
    #[test]
    fn arrow_types_are_converted_to_unity_types() -> CatalogResult<()> {
        use arrow::datatypes::{UnionFields, UnionMode};

        let utc = || Some(Arc::from("UTC"));
        let element = |data_type| Arc::new(Field::new(SAIL_LIST_FIELD_NAME, data_type, true));
        let entries = |key: DataType, value: DataType| {
            Arc::new(Field::new(
                SAIL_MAP_FIELD_NAME,
                DataType::Struct(Fields::from(vec![
                    Field::new(SAIL_MAP_KEY_FIELD_NAME, key, false),
                    Field::new(SAIL_MAP_VALUE_FIELD_NAME, value, true),
                ])),
                false,
            ))
        };
        let nested = DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new(
                "b",
                DataType::Map(
                    entries(DataType::Utf8, DataType::List(element(DataType::Date32))),
                    false,
                ),
                true,
            ),
        ]));
        let cases: Vec<(DataType, Option<&str>, Option<DataType>)> = vec![
            (DataType::Null, Some("null"), Some(DataType::Null)),
            (DataType::Boolean, Some("boolean"), Some(DataType::Boolean)),
            (DataType::Int8, Some("byte"), Some(DataType::Int8)),
            (DataType::Int16, Some("short"), Some(DataType::Int16)),
            (DataType::Int32, Some("int"), Some(DataType::Int32)),
            (DataType::Int64, Some("long"), Some(DataType::Int64)),
            // Unsigned integers map to the signed integer of the same width, matching
            // Delta Lake (`arrow_conversions.rs`) and HMS so legacy UC, Delta REST API,
            // and `_delta_log` agree on column types.
            (DataType::UInt8, Some("byte"), Some(DataType::Int8)),
            (DataType::UInt16, Some("short"), Some(DataType::Int16)),
            (DataType::UInt32, Some("int"), Some(DataType::Int32)),
            (DataType::UInt64, Some("long"), Some(DataType::Int64)),
            (DataType::Float16, None, None),
            (DataType::Float32, Some("float"), Some(DataType::Float32)),
            (DataType::Float64, Some("double"), Some(DataType::Float64)),
            (DataType::Utf8, Some("string"), Some(DataType::Utf8)),
            (DataType::LargeUtf8, Some("string"), Some(DataType::Utf8)),
            (DataType::Utf8View, Some("string"), Some(DataType::Utf8)),
            (DataType::Binary, Some("binary"), Some(DataType::Binary)),
            (
                DataType::LargeBinary,
                Some("binary"),
                Some(DataType::Binary),
            ),
            (DataType::BinaryView, Some("binary"), Some(DataType::Binary)),
            (
                DataType::FixedSizeBinary(4),
                Some("binary"),
                Some(DataType::Binary),
            ),
            (DataType::Date32, Some("date"), Some(DataType::Date32)),
            (DataType::Date64, Some("date"), Some(DataType::Date32)),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                Some("timestamp_ntz"),
                Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
            ),
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("+05:30"))),
                Some("timestamp"),
                Some(DataType::Timestamp(TimeUnit::Microsecond, utc())),
            ),
            (DataType::Timestamp(TimeUnit::Second, None), None, None),
            (
                DataType::Timestamp(TimeUnit::Millisecond, utc()),
                None,
                None,
            ),
            (DataType::Timestamp(TimeUnit::Nanosecond, None), None, None),
            (DataType::Time32(TimeUnit::Millisecond), None, None),
            (DataType::Time64(TimeUnit::Microsecond), None, None),
            (DataType::Duration(TimeUnit::Nanosecond), None, None),
            (
                DataType::Interval(IntervalUnit::YearMonth),
                Some("interval"),
                Some(DataType::Interval(IntervalUnit::YearMonth)),
            ),
            (DataType::Interval(IntervalUnit::MonthDayNano), None, None),
            (
                DataType::Decimal32(9, 2),
                Some("decimal(9,2)"),
                Some(DataType::Decimal128(9, 2)),
            ),
            (
                DataType::Decimal64(18, 3),
                Some("decimal(18,3)"),
                Some(DataType::Decimal128(18, 3)),
            ),
            (
                DataType::Decimal128(38, 10),
                Some("decimal(38,10)"),
                Some(DataType::Decimal128(38, 10)),
            ),
            (DataType::Decimal128(10, -2), None, None),
            (DataType::Decimal128(0, 0), None, None),
            (DataType::Decimal128(5, 6), None, None),
            (
                DataType::Decimal256(20, 4),
                Some("decimal(20,4)"),
                Some(DataType::Decimal128(20, 4)),
            ),
            (DataType::Decimal256(76, 4), None, None),
            (
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                Some("string"),
                Some(DataType::Utf8),
            ),
            (
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float16)),
                None,
                None,
            ),
            (
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
                None,
                None,
            ),
            (
                DataType::Union(UnionFields::empty(), UnionMode::Dense),
                None,
                None,
            ),
            (
                DataType::FixedSizeList(element(DataType::Int32), 2),
                Some("array<int>"),
                Some(DataType::List(element(DataType::Int32))),
            ),
            (
                DataType::List(element(DataType::Int32)),
                Some("array<int>"),
                Some(DataType::List(element(DataType::Int32))),
            ),
            (
                DataType::LargeList(element(DataType::Utf8)),
                Some("array<string>"),
                Some(DataType::List(element(DataType::Utf8))),
            ),
            (
                DataType::ListView(element(DataType::Int64)),
                Some("array<long>"),
                Some(DataType::List(element(DataType::Int64))),
            ),
            (
                DataType::LargeListView(element(DataType::Boolean)),
                Some("array<boolean>"),
                Some(DataType::List(element(DataType::Boolean))),
            ),
            (
                DataType::Map(entries(DataType::Utf8, DataType::Decimal128(5, 1)), false),
                Some("map<string,decimal(5,1)>"),
                Some(DataType::Map(
                    entries(DataType::Utf8, DataType::Decimal128(5, 1)),
                    false,
                )),
            ),
            (
                nested.clone(),
                Some("struct<a:int,b:map<string,array<date>>>"),
                Some(nested),
            ),
            (
                DataType::List(element(DataType::UInt64)),
                Some("array<long>"),
                Some(DataType::List(element(DataType::Int64))),
            ),
            (DataType::List(element(DataType::Float16)), None, None),
        ];
        for (data_type, type_text, read_type) in cases {
            let unity_type = data_type_to_unity_type(&data_type, false);
            let field =
                unity_struct_field_type_json("c", &data_type, true, &Metadata::new(), false);
            let Some(type_text) = type_text else {
                assert!(unity_type.is_err(), "{data_type}");
                assert!(field.is_err(), "{data_type}");
                continue;
            };
            let unity_type = unity_type?;
            assert_eq!(unity_type.type_text, type_text, "{data_type}");
            let (type_precision, type_scale) = match &data_type {
                DataType::Decimal32(precision, scale)
                | DataType::Decimal64(precision, scale)
                | DataType::Decimal128(precision, scale)
                | DataType::Decimal256(precision, scale) => {
                    (Some(*precision as i32), Some(*scale as i32))
                }
                _ => (None, None),
            };
            let type_interval_type =
                matches!(data_type, DataType::Interval(_)).then(|| "YearMonth".to_string());
            let actual = unity_type_to_data_type(
                Some(unity_type.type_name),
                Some(field?.to_string()),
                Some(unity_type.type_text),
                type_precision,
                type_scale,
                type_interval_type,
            )?;
            assert_eq!(Some(actual), read_type, "{data_type}");
        }
        Ok(())
    }

    #[test]
    fn decimal_bounds_are_validated_on_read_and_write() {
        for (precision, scale) in [(0, 0), (39, 0), (10, -1), (5, 6), (300, 2), (10, 200)] {
            assert!(
                unity_type_to_data_type(
                    Some(r#gen::ColumnTypeName::Decimal),
                    None,
                    None,
                    Some(precision),
                    Some(scale),
                    None,
                )
                .is_err(),
                "expected error for type_precision={precision}, type_scale={scale}"
            );
            let json = json!({
                "type": {
                    "type": "decimal",
                    "precision": precision,
                    "scale": scale
                }
            })
            .to_string();
            assert!(
                parse_unity_type_json(&json).is_err(),
                "expected error for json decimal({precision},{scale})"
            );
        }
    }

    #[test]
    fn spark_field_metadata_validation() -> CatalogResult<()> {
        let metadata = Metadata::new()
            .with(SPARK_METADATA_JSON_KEY, r#"{"comment":"from spark","k":1}"#)
            .with(SAIL_SPARK_UDT_METADATA_KEY, "udt")
            .with("extra", "value");
        let field = unity_struct_field_type_json("c", &DataType::Int32, true, &metadata, false)?;
        assert_eq!(
            field["metadata"],
            json!({"comment": "from spark", "k": 1, "extra": "value"})
        );

        let invalid_json = Metadata::new().with(SPARK_METADATA_JSON_KEY, "{bad");
        assert!(matches!(
            unity_struct_field_type_json("c", &DataType::Int32, true, &invalid_json, false),
            Err(CatalogError::InvalidArgument(_))
        ));

        let non_object = Metadata::new().with(SPARK_METADATA_JSON_KEY, "[1, 2]");
        assert!(matches!(
            unity_struct_field_type_json("c", &DataType::Int32, true, &non_object, false),
            Err(CatalogError::InvalidArgument(_))
        ));
        Ok(())
    }
}
