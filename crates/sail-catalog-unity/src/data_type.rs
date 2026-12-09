// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DataType, Field, Fields, IntervalUnit, TimeUnit,
};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::provider::CreateTableColumnOptions;
use sail_common::spec::{
    self, SAIL_LIST_FIELD_NAME, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME,
    SAIL_MAP_VALUE_FIELD_NAME, SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY,
    SPARK_METADATA_JSON_KEY, SparkIntervalMetadata,
};
use sail_common_datafusion::catalog::CatalogPartitionField;
use sail_common_datafusion::uuid::is_uuid_field;
use sail_common_datafusion::variant::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
    VARIANT_METADATA_FIELD_NAME, VARIANT_VALUE_FIELD_NAME, VariantType, is_binary_variant_field,
    is_marked_variant_storage_type, is_variant_storage_field,
    with_variant_extension_if_marked_storage,
};

use crate::r#gen;

/// Strict two-field unshredded Variant storage layout (`metadata: binary`, `value: binary`).
fn is_unshredded_variant_storage_type(data_type: &DataType) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    if fields.len() != 2 {
        return false;
    }
    let has_metadata = fields
        .iter()
        .any(|field| field.name() == VARIANT_METADATA_FIELD_NAME && is_binary_variant_field(field));
    let has_value = fields
        .iter()
        .any(|field| field.name() == VARIANT_VALUE_FIELD_NAME && is_binary_variant_field(field));
    has_metadata && has_value
}

/// Validates Arrow extension metadata on a field and returns whether the field represents a
/// valid unshredded Variant type.
///
/// Any `ARROW:extension:name` other than `arrow.parquet.variant` is rejected with
/// [`CatalogError::NotSupported`], as are shredded or malformed variant storage structs.
fn classify_variant_field<'a>(
    data_type: &DataType,
    mut metadata: impl Iterator<Item = (&'a str, &'a str)>,
) -> CatalogResult<bool> {
    let extension_name =
        metadata.find_map(|(key, value)| (key == EXTENSION_TYPE_NAME_KEY).then_some(value));
    if let Some(ext_name) = extension_name {
        if ext_name != VariantType::NAME {
            return Err(CatalogError::NotSupported(format!(
                "Arrow extension type '{ext_name}' is not supported in Unity Catalog"
            )));
        }
        if !is_unshredded_variant_storage_type(data_type) {
            return Err(CatalogError::NotSupported(format!(
                "Variant field with '{EXTENSION_TYPE_NAME_KEY}={ext_name}' must use unshredded \
                 two-field binary struct storage, found {data_type:?}"
            )));
        }
        return Ok(true);
    }
    if is_marked_variant_storage_type(data_type) {
        if !is_unshredded_variant_storage_type(data_type) {
            return Err(CatalogError::NotSupported(format!(
                "Shredded or malformed variant storage type is not supported in Unity Catalog: \
                 {data_type:?}"
            )));
        }
        return Ok(true);
    }
    Ok(false)
}

/// Whether an Arrow field/type represents a valid unshredded Variant, either via Sail's
/// internal storage marker or standard Arrow extension metadata
/// (`ARROW:extension:name = arrow.parquet.variant`).
pub(crate) fn is_variant_type_with_metadata<'a>(
    data_type: &DataType,
    mut metadata: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    is_unshredded_variant_storage_type(data_type)
        && (is_marked_variant_storage_type(data_type)
            || metadata
                .any(|(key, value)| key == EXTENSION_TYPE_NAME_KEY && value == VariantType::NAME))
}

/// Whether the data type is an unshredded Variant or contains one nested inside a
/// `List`, `FixedSizeList`, `Dictionary`, `Map`, or `Struct`.
pub(crate) fn contains_variant_type<'a>(
    data_type: &DataType,
    metadata: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    let mut inner = data_type;
    while let DataType::Dictionary(_, value) = inner {
        inner = value.as_ref();
    }
    is_variant_type_with_metadata(inner, metadata) || contains_variant_in_data_type(inner)
}

fn contains_variant_in_field(field: &Field) -> bool {
    contains_variant_type(
        field.data_type(),
        field
            .metadata()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    )
}

fn contains_variant_in_data_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => contains_variant_in_field(field.as_ref()),
        DataType::Dictionary(_, value) => contains_variant_in_data_type(value.as_ref()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_variant_in_field(field.as_ref())),
        _ => false,
    }
}

/// Normalizes an Arrow [`DataType`] (with optional top-level field metadata) using Delta Lake's
/// type mapping rules so Unity Catalog Delta table registration and pre-staging validation
/// agree 1-for-1 with `sail-delta-lake`'s `normalize_delta_schema`.
pub(crate) fn normalize_unity_delta_column_type(
    data_type: &DataType,
    metadata: &BTreeMap<String, String>,
) -> DataType {
    let field = Field::new("", data_type.clone(), true).with_metadata(
        metadata
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<HashMap<_, _>>(),
    );
    normalize_unity_delta_field(&field).data_type().clone()
}

fn normalize_unity_delta_field(field: &Field) -> Field {
    if let DataType::Dictionary(_, value_type) = field.data_type() {
        let unwrapped = field.clone().with_data_type((**value_type).clone());
        return normalize_unity_delta_field(&unwrapped);
    }
    if is_variant_type_with_metadata(
        field.data_type(),
        field
            .metadata()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    ) {
        return with_variant_extension_if_marked_storage(field.clone());
    }
    let normalized_type = match field.data_type() {
        DataType::Timestamp(_, Some(_)) => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        }
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond,
            None,
        ) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Date64 => DataType::Date32,
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::FixedSizeBinary(_) if !is_uuid_field(field) => DataType::Binary,
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            DataType::List(Arc::new(normalize_unity_delta_field(elem.as_ref())))
        }
        DataType::Map(entries, sorted) => DataType::Map(
            Arc::new(normalize_unity_delta_field(entries.as_ref())),
            *sorted,
        ),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(normalize_unity_delta_field(f.as_ref())))
                .collect::<Fields>(),
        ),
        other => other.clone(),
    };
    if &normalized_type != field.data_type() {
        field.clone().with_data_type(normalized_type)
    } else {
        field.clone()
    }
}

fn reject_delta_unsupported_types_and_duplicate_fields(
    data_type: &DataType,
    is_variant: bool,
) -> CatalogResult<()> {
    if is_variant {
        return Ok(());
    }
    match data_type {
        DataType::Null => Err(CatalogError::NotSupported(
            "VOID (NullType) columns are not supported in Unity Catalog Delta tables".to_string(),
        )),
        DataType::Interval(_) | DataType::Duration(_) => Err(CatalogError::NotSupported(format!(
            "{data_type:?} type is not supported in Unity Catalog Delta tables"
        ))),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => reject_delta_unsupported_types_and_duplicate_fields(
            field.data_type(),
            is_variant_storage_field(field.as_ref()),
        ),
        DataType::Dictionary(_, value) => {
            reject_delta_unsupported_types_and_duplicate_fields(value.as_ref(), false)
        }
        DataType::Struct(fields) => {
            let mut seen = HashSet::with_capacity(fields.len());
            for field in fields.iter() {
                if !seen.insert(field.name().to_lowercase()) {
                    return Err(CatalogError::InvalidArgument(format!(
                        "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s): {}",
                        field.name()
                    )));
                }
                reject_delta_unsupported_types_and_duplicate_fields(
                    field.data_type(),
                    is_variant_storage_field(field.as_ref()),
                )?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_non_empty_physical_delta_type(
    data_type: &DataType,
    is_variant: bool,
) -> CatalogResult<bool> {
    if is_variant {
        return Ok(true);
    }
    match data_type {
        DataType::Null => Ok(false),
        DataType::Struct(fields) => {
            let mut has_physical = false;
            for field in fields.iter() {
                if validate_non_empty_physical_delta_type(
                    field.data_type(),
                    is_variant_storage_field(field.as_ref()),
                )? {
                    has_physical = true;
                }
            }
            if !has_physical {
                return Err(CatalogError::InvalidArgument(
                    "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA] Cannot write Delta table with an empty \
                     struct or a struct containing only VOID fields"
                        .to_string(),
                ));
            }
            Ok(true)
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => validate_non_empty_physical_delta_type(
            field.data_type(),
            is_variant_storage_field(field.as_ref()),
        ),
        DataType::Map(entries, _) => {
            if let DataType::Struct(fields) = entries.data_type() {
                for field in fields.iter() {
                    validate_non_empty_physical_delta_type(
                        field.data_type(),
                        is_variant_storage_field(field.as_ref()),
                    )?;
                }
            }
            Ok(true)
        }
        _ => Ok(true),
    }
}

/// Validates a Unity Catalog Delta table schema upfront before allocating staging tables
/// or writing data files (`PR4-COLD-01`).
pub(crate) fn validate_unity_delta_schema(
    columns: &[CreateTableColumnOptions],
    partition_by: &[CatalogPartitionField],
    is_write_precondition: bool,
) -> CatalogResult<()> {
    let mut seen_top = HashSet::with_capacity(columns.len());
    let partition_lower: HashSet<String> = partition_by
        .iter()
        .map(|p| p.column.trim().to_lowercase())
        .collect();
    let mut non_partition_physical_cols = 0usize;

    for column in columns {
        let folded_name = column.name.trim().to_lowercase();
        if !seen_top.insert(folded_name.clone()) {
            return Err(CatalogError::InvalidArgument(format!(
                "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s): {}",
                column.name
            )));
        }

        let raw_field = Field::new(&column.name, column.data_type.clone(), column.nullable)
            .with_metadata(
                column
                    .metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<HashMap<_, _>>(),
            );
        let normalized_field = normalize_unity_delta_field(&raw_field);
        let normalized_dt = normalized_field.data_type();
        let top_is_variant = is_variant_type_with_metadata(
            normalized_dt,
            normalized_field
                .metadata()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        reject_delta_unsupported_types_and_duplicate_fields(normalized_dt, top_is_variant)?;
        validate_unity_column_type(
            normalized_dt,
            normalized_field
                .metadata()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )?;

        let is_partition = partition_lower.contains(&folded_name);
        if is_write_precondition {
            let has_physical =
                validate_non_empty_physical_delta_type(normalized_dt, top_is_variant)?;
            if !is_partition && has_physical {
                non_partition_physical_cols = non_partition_physical_cols.saturating_add(1);
            }
        }
    }

    if is_write_precondition && !columns.is_empty() && non_partition_physical_cols == 0 {
        return Err(CatalogError::InvalidArgument(
            "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA] Cannot write Delta table with no non-partition \
             physical data columns"
                .to_string(),
        ));
    }

    Ok(())
}

fn is_arrow_extension_metadata_key(key: &str) -> bool {
    key == EXTENSION_TYPE_NAME_KEY || key == EXTENSION_TYPE_METADATA_KEY
}

// There is no clarity on the expected format for `type_json` and `type_text`.
// Open source code and docs have various inconsistencies and contradictions.
// So, we parse with flexibility throughout this file.

/// Unity Catalog wire representation of a top-level column type produced in a single pass.
pub(crate) struct UnityColumnType {
    pub type_text: String,
    pub type_json: String,
    pub type_name: r#gen::ColumnTypeName,
    pub type_precision: Option<i32>,
    pub type_scale: Option<i32>,
    pub type_interval_type: Option<String>,
}

/// Resolved Arrow data type and field metadata decoded from a Unity Catalog `ColumnInfo`.
pub(crate) struct ResolvedUnityColumnType {
    pub data_type: DataType,
    pub metadata: Vec<(String, String)>,
}

struct ConvertedType {
    type_text: String,
    spark_type_json: serde_json::Value,
    type_name: r#gen::ColumnTypeName,
    type_precision: Option<i32>,
    type_scale: Option<i32>,
    type_interval_type: Option<String>,
}

/// Converts a top-level Arrow column (name, data type, nullability, metadata) into all
/// Unity Catalog `ColumnInfo` type fields in a single pass.
///
/// The variant type is emitted as its underlying `STRUCT` storage unless `variant_type` is
/// `true` (servers supporting the Delta REST API).
pub(crate) fn field_to_unity_column_type(
    name: &str,
    data_type: &DataType,
    nullable: bool,
    metadata: &[(String, String)],
    variant_type: bool,
) -> CatalogResult<UnityColumnType> {
    let (converted, strip_arrow_extension) = convert_type_with_metadata(
        data_type,
        metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        variant_type,
    )?;
    let field_json = serde_json::json!({
        "name": name,
        "type": converted.spark_type_json,
        "nullable": nullable,
        "metadata": spark_field_metadata_json(
            metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            strip_arrow_extension,
        )?,
    });
    Ok(UnityColumnType {
        type_text: converted.type_text,
        type_json: field_json.to_string(),
        type_name: converted.type_name,
        type_precision: converted.type_precision,
        type_scale: converted.type_scale,
        type_interval_type: converted.type_interval_type,
    })
}

/// Validates that a column's Arrow data type and field metadata are supported by Unity Catalog.
pub(crate) fn validate_unity_column_type<'a>(
    data_type: &DataType,
    metadata: impl Iterator<Item = (&'a str, &'a str)> + Clone,
) -> CatalogResult<()> {
    let (_, strip_arrow_extension) = convert_type_with_metadata(data_type, metadata.clone(), true)?;
    let _ = spark_field_metadata_json(metadata, strip_arrow_extension)?;
    Ok(())
}

fn spark_field_metadata_json<'a>(
    metadata: impl Iterator<Item = (&'a str, &'a str)>,
    strip_arrow_extension: bool,
) -> CatalogResult<serde_json::Value> {
    let metadata = metadata
        .filter(|(key, _)| !strip_arrow_extension || !is_arrow_extension_metadata_key(key))
        .map(|(key, value)| {
            (
                key.to_string(),
                serde_json::Value::String(value.to_string()),
            )
        })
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
        if key == SPARK_METADATA_JSON_KEY
            || key == SAIL_SPARK_UDT_METADATA_KEY
            || key == SAIL_SPARK_INTERVAL_METADATA_KEY
        {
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

fn interval_field_name(field: spec::IntervalFieldType) -> &'static str {
    match field {
        spec::IntervalFieldType::Year => "year",
        spec::IntervalFieldType::Month => "month",
        spec::IntervalFieldType::Day => "day",
        spec::IntervalFieldType::Hour => "hour",
        spec::IntervalFieldType::Minute => "minute",
        spec::IntervalFieldType::Second => "second",
    }
}

fn spark_interval_catalog_string(interval: SparkIntervalMetadata) -> String {
    let start = interval.start_field();
    let end = interval.end_field();
    if start == end {
        format!("interval {}", interval_field_name(start))
    } else {
        format!(
            "interval {} to {}",
            interval_field_name(start),
            interval_field_name(end)
        )
    }
}

fn is_default_interval(interval: SparkIntervalMetadata) -> bool {
    matches!(
        interval,
        SparkIntervalMetadata::YearMonth {
            start_field: spec::YearMonthIntervalField::Year,
            end_field: spec::YearMonthIntervalField::Month,
        } | SparkIntervalMetadata::DayTime {
            start_field: spec::DayTimeIntervalField::Day,
            end_field: spec::DayTimeIntervalField::Second,
        }
    )
}

fn interval_metadata_entry(
    interval: Option<SparkIntervalMetadata>,
) -> CatalogResult<Option<(String, String)>> {
    let Some(interval) = interval else {
        return Ok(None);
    };
    if is_default_interval(interval) {
        return Ok(None);
    }
    let json = interval
        .to_json()
        .map_err(|e| CatalogError::Internal(e.to_string()))?;
    Ok(Some((SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), json)))
}

fn read_interval_metadata<'a>(
    mut metadata: impl Iterator<Item = (&'a str, &'a str)>,
) -> CatalogResult<Option<SparkIntervalMetadata>> {
    let Some(raw) =
        metadata.find_map(|(k, v)| (k == SAIL_SPARK_INTERVAL_METADATA_KEY).then_some(v))
    else {
        return Ok(None);
    };
    SparkIntervalMetadata::from_json(raw)
        .map(Some)
        .map_err(|e| CatalogError::InvalidArgument(e.to_string()))
}

fn convert_field_type(field: &Field, variant_type: bool) -> CatalogResult<(ConvertedType, bool)> {
    convert_type_with_metadata(
        field.data_type(),
        field
            .metadata()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
        variant_type,
    )
}

fn simple_type(
    type_text: &str,
    spark_json: &str,
    type_name: r#gen::ColumnTypeName,
) -> ConvertedType {
    ConvertedType {
        type_text: type_text.to_string(),
        spark_type_json: serde_json::Value::String(spark_json.to_string()),
        type_name,
        type_precision: None,
        type_scale: None,
        type_interval_type: None,
    }
}

fn convert_type_with_metadata<'a>(
    data_type: &DataType,
    metadata: impl Iterator<Item = (&'a str, &'a str)> + Clone,
    variant_type: bool,
) -> CatalogResult<(ConvertedType, bool)> {
    let is_variant_field = classify_variant_field(data_type, metadata.clone())?;
    if variant_type && is_variant_field {
        return Ok((
            simple_type("variant", "variant", r#gen::ColumnTypeName::Variant),
            true,
        ));
    }

    let converted = match data_type {
        DataType::Null => simple_type("void", "void", r#gen::ColumnTypeName::Null),
        DataType::Boolean => simple_type("boolean", "boolean", r#gen::ColumnTypeName::Boolean),
        DataType::Int8 => simple_type("byte", "byte", r#gen::ColumnTypeName::Byte),
        DataType::Int16 | DataType::UInt8 => {
            simple_type("short", "short", r#gen::ColumnTypeName::Short)
        }
        DataType::Int32 | DataType::UInt16 => {
            simple_type("int", "integer", r#gen::ColumnTypeName::Int)
        }
        DataType::Int64 | DataType::UInt32 => {
            simple_type("long", "long", r#gen::ColumnTypeName::Long)
        }
        DataType::Float32 => simple_type("float", "float", r#gen::ColumnTypeName::Float),
        DataType::Float64 => simple_type("double", "double", r#gen::ColumnTypeName::Double),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            simple_type("timestamp", "timestamp", r#gen::ColumnTypeName::Timestamp)
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => simple_type(
            "timestamp_ntz",
            "timestamp_ntz",
            r#gen::ColumnTypeName::TimestampNtz,
        ),
        DataType::Date32 => simple_type("date", "date", r#gen::ColumnTypeName::Date),
        DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView => simple_type("binary", "binary", r#gen::ColumnTypeName::Binary),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            simple_type("string", "string", r#gen::ColumnTypeName::String)
        }
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::DayTime) => {
            let catalog_string = match read_interval_metadata(metadata)? {
                Some(interval @ SparkIntervalMetadata::DayTime { .. }) => {
                    spark_interval_catalog_string(interval)
                }
                Some(other) => {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Incompatible Spark interval metadata for DayTime interval: {other:?}"
                    )));
                }
                None => "interval day to second".to_string(),
            };
            ConvertedType {
                spark_type_json: serde_json::Value::String(catalog_string.clone()),
                type_text: catalog_string,
                type_name: r#gen::ColumnTypeName::Interval,
                type_precision: None,
                type_scale: None,
                type_interval_type: Some("DayTime".to_string()),
            }
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let catalog_string = match read_interval_metadata(metadata)? {
                Some(interval @ SparkIntervalMetadata::YearMonth { .. }) => {
                    spark_interval_catalog_string(interval)
                }
                Some(other) => {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Incompatible Spark interval metadata for YearMonth interval: {other:?}"
                    )));
                }
                None => "interval year to month".to_string(),
            };
            ConvertedType {
                spark_type_json: serde_json::Value::String(catalog_string.clone()),
                type_text: catalog_string,
                type_name: r#gen::ColumnTypeName::Interval,
                type_precision: None,
                type_scale: None,
                type_interval_type: Some("YearMonth".to_string()),
            }
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            return Err(CatalogError::NotSupported(
                "MonthDayNano interval is not supported in Unity Catalog".to_string(),
            ));
        }
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            validate_decimal(*precision, *scale)?;
            let text = format!("decimal({precision},{scale})");
            ConvertedType {
                spark_type_json: serde_json::Value::String(text.clone()),
                type_text: text,
                type_name: r#gen::ColumnTypeName::Decimal,
                type_precision: Some(i32::from(*precision)),
                type_scale: Some(i32::from(*scale)),
                type_interval_type: None,
            }
        }
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::LargeList(field)
        | DataType::LargeListView(field) => {
            let (elem, _) = convert_field_type(field.as_ref(), variant_type)?;
            ConvertedType {
                type_text: format!("array<{}>", elem.type_text),
                spark_type_json: serde_json::json!({
                    "type": "array",
                    "elementType": elem.spark_type_json,
                    "containsNull": field.is_nullable(),
                }),
                type_name: r#gen::ColumnTypeName::Array,
                type_precision: None,
                type_scale: None,
                type_interval_type: None,
            }
        }
        DataType::Map(field, _) => {
            classify_variant_field(
                field.data_type(),
                field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str())),
            )?;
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
            let (key, _) = convert_field_type(key_field.as_ref(), variant_type)?;
            let (value, _) = convert_field_type(value_field.as_ref(), variant_type)?;
            ConvertedType {
                type_text: format!("map<{},{}>", key.type_text, value.type_text),
                spark_type_json: serde_json::json!({
                    "type": "map",
                    "keyType": key.spark_type_json,
                    "valueType": value.spark_type_json,
                    "valueContainsNull": value_field.is_nullable(),
                }),
                type_name: r#gen::ColumnTypeName::Map,
                type_precision: None,
                type_scale: None,
                type_interval_type: None,
            }
        }
        DataType::Struct(fields) => {
            let mut type_text_parts = Vec::with_capacity(fields.len());
            let mut json_fields = Vec::with_capacity(fields.len());
            for field in fields.iter() {
                let (child, child_strip_extension) =
                    convert_field_type(field.as_ref(), variant_type)?;
                type_text_parts.push(format!("{}:{}", field.name(), child.type_text));
                json_fields.push(serde_json::json!({
                    "name": field.name(),
                    "type": child.spark_type_json,
                    "nullable": field.is_nullable(),
                    "metadata": spark_field_metadata_json(
                        field.metadata().iter().map(|(k, v)| (k.as_str(), v.as_str())),
                        child_strip_extension,
                    )?,
                }));
            }
            ConvertedType {
                type_text: format!("struct<{}>", type_text_parts.join(",")),
                spark_type_json: serde_json::json!({
                    "type": "struct",
                    "fields": json_fields,
                }),
                type_name: r#gen::ColumnTypeName::Struct,
                type_precision: None,
                type_scale: None,
                type_interval_type: None,
            }
        }
        DataType::UInt64
        | DataType::Float16
        | DataType::Timestamp(TimeUnit::Second, _)
        | DataType::Timestamp(TimeUnit::Millisecond, _)
        | DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond)
        | DataType::FixedSizeList(_, _)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::RunEndEncoded(_, _) => {
            return Err(CatalogError::NotSupported(format!(
                "{data_type:?} type is not supported in Unity Catalog",
            )));
        }
    };

    Ok((converted, is_variant_field))
}

struct ParsedType {
    data_type: DataType,
    interval: Option<SparkIntervalMetadata>,
}

impl ParsedType {
    fn plain(data_type: DataType) -> Self {
        Self {
            data_type,
            interval: None,
        }
    }
}

enum IntervalQualifier {
    Exact(ParsedType),
    CoarseYearMonth,
    CoarseDayTime,
}

fn parse_interval_qualifier(raw: &str) -> Option<IntervalQualifier> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    match upper.as_str() {
        "INTERVAL_YEAR_MONTH"
        | "INTERVAL_YEARMONTH"
        | "INTERVALYEARMONTH"
        | "YEAR_MONTH"
        | "YEARMONTH" => return Some(IntervalQualifier::CoarseYearMonth),
        "INTERVAL_DAY_TIME" | "INTERVAL_DAYTIME" | "INTERVALDAYTIME" | "DAY_TIME" | "DAYTIME" => {
            return Some(IntervalQualifier::CoarseDayTime);
        }
        "INTERVAL_MONTH_DAY_NANO"
        | "INTERVAL_MONTHDAYNANO"
        | "INTERVALMONTHDAYNANO"
        | "MONTH_DAY_NANO"
        | "MONTHDAYNANO" => {
            return Some(IntervalQualifier::Exact(ParsedType::plain(
                DataType::Interval(IntervalUnit::MonthDayNano),
            )));
        }
        _ => {}
    }

    let sql = if upper.starts_with("INTERVAL ") {
        trimmed.to_string()
    } else {
        format!("interval {trimmed}")
    };
    let parsed = parse_simple_type_from_string(&sql).ok()?;
    match parsed.data_type {
        DataType::Interval(IntervalUnit::YearMonth) | DataType::Duration(TimeUnit::Microsecond) => {
            Some(IntervalQualifier::Exact(parsed))
        }
        _ => None,
    }
}

fn parse_interval_fallback(type_json: Option<&str>, type_text: Option<&str>) -> Option<ParsedType> {
    if let Some(json) = type_json
        && let Ok(parsed) = parse_unity_type_json(json)
        && matches!(
            parsed.data_type,
            DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
                | DataType::Duration(TimeUnit::Microsecond)
        )
    {
        return Some(parsed);
    }
    if let Some(text) = type_text
        && let Ok(parsed) = parse_simple_type_from_string(text)
        && matches!(
            parsed.data_type,
            DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
                | DataType::Duration(TimeUnit::Microsecond)
        )
    {
        return Some(parsed);
    }
    None
}

fn extract_top_level_field_metadata(type_json: Option<&str>) -> HashMap<String, String> {
    let Some(json_str) = type_json else {
        return HashMap::new();
    };
    let Ok(serde_json::Value::Object(obj)) = serde_json::from_str::<serde_json::Value>(json_str)
    else {
        return HashMap::new();
    };
    if obj.contains_key("name") {
        get_field_metadata(&obj)
    } else {
        HashMap::new()
    }
}

/// Decodes a Unity Catalog column into its Arrow [`DataType`] and column-level metadata
/// (including `ARROW:extension:name` for variants, `SAIL::spark::interval` for non-default
/// interval sub-qualifiers, and `SPARK::metadata::json` for non-string field metadata).
pub(crate) fn unity_type_to_data_type_with_metadata(
    type_name: Option<r#gen::ColumnTypeName>,
    type_json: Option<String>,
    type_text: Option<String>,
    type_precision: Option<i32>,
    type_scale: Option<i32>,
    type_interval_type: Option<String>,
) -> CatalogResult<ResolvedUnityColumnType> {
    let mut metadata = extract_top_level_field_metadata(type_json.as_deref());
    let parsed = unity_type_to_parsed_type(
        type_name,
        type_json,
        type_text,
        type_precision,
        type_scale,
        type_interval_type,
    )?;

    if let Some((key, value)) = interval_metadata_entry(parsed.interval)? {
        metadata.insert(key, value);
    }
    if is_marked_variant_storage_type(&parsed.data_type) {
        metadata
            .entry(EXTENSION_TYPE_NAME_KEY.to_string())
            .or_insert_with(|| VariantType::NAME.to_string());
    }

    let mut metadata: Vec<(String, String)> = metadata.into_iter().collect();
    metadata.sort_by(|(left, _), (right, _)| left.cmp(right));

    Ok(ResolvedUnityColumnType {
        data_type: parsed.data_type,
        metadata,
    })
}

fn unity_type_to_parsed_type(
    type_name: Option<r#gen::ColumnTypeName>,
    type_json: Option<String>,
    type_text: Option<String>,
    type_precision: Option<i32>,
    type_scale: Option<i32>,
    type_interval_type: Option<String>,
) -> CatalogResult<ParsedType> {
    if let Some(type_name) = type_name {
        match type_name {
            r#gen::ColumnTypeName::Boolean => Ok(ParsedType::plain(DataType::Boolean)),
            r#gen::ColumnTypeName::Byte => Ok(ParsedType::plain(DataType::Int8)),
            r#gen::ColumnTypeName::Short => Ok(ParsedType::plain(DataType::Int16)),
            r#gen::ColumnTypeName::Int => Ok(ParsedType::plain(DataType::Int32)),
            r#gen::ColumnTypeName::Long => Ok(ParsedType::plain(DataType::Int64)),
            r#gen::ColumnTypeName::Float => Ok(ParsedType::plain(DataType::Float32)),
            r#gen::ColumnTypeName::Double => Ok(ParsedType::plain(DataType::Float64)),
            r#gen::ColumnTypeName::Date => Ok(ParsedType::plain(DataType::Date32)),
            r#gen::ColumnTypeName::Timestamp => Ok(ParsedType::plain(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("UTC".to_string())),
            ))),
            r#gen::ColumnTypeName::TimestampNtz => Ok(ParsedType::plain(DataType::Timestamp(
                TimeUnit::Microsecond,
                None,
            ))),
            r#gen::ColumnTypeName::String | r#gen::ColumnTypeName::Char => {
                Ok(ParsedType::plain(DataType::Utf8))
            }
            r#gen::ColumnTypeName::Binary => Ok(ParsedType::plain(DataType::Binary)),
            r#gen::ColumnTypeName::Variant => parse_simple_type_from_string("variant"),
            r#gen::ColumnTypeName::Null => Ok(ParsedType::plain(DataType::Null)),
            r#gen::ColumnTypeName::DecimalWithParams(precision, scale) => {
                let (precision, scale) =
                    parse_decimal_precision_scale(i64::from(precision), i64::from(scale))?;
                Ok(ParsedType::plain(DataType::Decimal128(precision, scale)))
            }
            r#gen::ColumnTypeName::Decimal => {
                if let (Some(precision), Some(scale)) = (type_precision, type_scale)
                    && precision > 0
                {
                    let (precision, scale) =
                        parse_decimal_precision_scale(i64::from(precision), i64::from(scale))?;
                    Ok(ParsedType::plain(DataType::Decimal128(precision, scale)))
                } else if type_text.as_deref().is_some_and(|text| text.contains('(')) {
                    parse_from_text_or_json(type_text, type_json)
                } else if let Some(json) = type_json {
                    parse_unity_type_json(&json)
                        .or_else(|_| parse_from_text_or_json(type_text, None))
                } else {
                    parse_from_text_or_json(type_text, None)
                }
            }
            r#gen::ColumnTypeName::Interval => {
                if let Some(raw_interval) = &type_interval_type {
                    match parse_interval_qualifier(raw_interval) {
                        Some(IntervalQualifier::Exact(parsed)) => Ok(parsed),
                        Some(IntervalQualifier::CoarseYearMonth) => {
                            if let Some(refined) =
                                parse_interval_fallback(type_json.as_deref(), type_text.as_deref())
                                && matches!(
                                    refined.data_type,
                                    DataType::Interval(IntervalUnit::YearMonth)
                                )
                            {
                                Ok(refined)
                            } else {
                                Ok(ParsedType::plain(DataType::Interval(
                                    IntervalUnit::YearMonth,
                                )))
                            }
                        }
                        Some(IntervalQualifier::CoarseDayTime) => {
                            if let Some(refined) =
                                parse_interval_fallback(type_json.as_deref(), type_text.as_deref())
                                && matches!(
                                    refined.data_type,
                                    DataType::Duration(TimeUnit::Microsecond)
                                )
                            {
                                Ok(refined)
                            } else {
                                Ok(ParsedType::plain(DataType::Duration(TimeUnit::Microsecond)))
                            }
                        }
                        None => {
                            if let Some(fallback) =
                                parse_interval_fallback(type_json.as_deref(), type_text.as_deref())
                            {
                                Ok(fallback)
                            } else {
                                Err(CatalogError::NotSupported(format!(
                                    "Unable to parse interval type: {raw_interval}"
                                )))
                            }
                        }
                    }
                } else if let Some(type_json) = type_json {
                    parse_unity_type_json(&type_json)
                } else if let Some(type_text) = type_text {
                    parse_simple_type_from_string(&type_text)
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

fn parse_from_text_or_json(
    type_text: Option<String>,
    type_json: Option<String>,
) -> CatalogResult<ParsedType> {
    if let Some(text) = type_text {
        match parse_simple_type_from_string(&text) {
            Ok(parsed) => Ok(parsed),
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

fn parse_simple_type_from_string(raw: &str) -> CatalogResult<ParsedType> {
    // Catalogs may omit the length of character types.
    let raw = match raw.trim().to_ascii_lowercase().as_str() {
        "char" | "character" | "varchar" => "string",
        _ => raw,
    };
    let spec_type = sail_sql_analyzer::data_type::parse_data_type(raw)
        .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;

    // Complex types must use the JSON schema to preserve nullability and metadata.
    if matches!(
        &spec_type,
        spec::DataType::Struct { .. } | spec::DataType::List { .. } | spec::DataType::Map { .. }
    ) {
        return Err(CatalogError::InvalidArgument(format!(
            "Complex type requires type_json: {raw}"
        )));
    }

    let interval = match &spec_type {
        spec::DataType::Interval {
            interval_unit,
            start_field,
            end_field,
        } => SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)
            .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?,
        _ => None,
    };

    let resolved = sail_common_datafusion::data_type::DataTypeResolver {
        session_timezone: Arc::from("UTC"),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    }
    .resolve_data_type(&spec_type)
    .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;

    let data_type = match resolved {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            validate_decimal(precision, scale)?;
            DataType::Decimal128(precision, scale)
        }
        other => other,
    };

    Ok(ParsedType {
        data_type,
        interval,
    })
}

fn parse_unity_type_json(json_str: &str) -> CatalogResult<ParsedType> {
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

fn parse_complex_type_from_json_object(
    serde_object: &serde_json::Map<String, serde_json::Value>,
) -> CatalogResult<ParsedType> {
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
                ("YEAR", "MONTH") => Ok(ParsedType::plain(DataType::Interval(
                    IntervalUnit::YearMonth,
                ))),
                ("DAY", "TIME") | ("DAY", "SECOND") => {
                    Ok(ParsedType::plain(DataType::Duration(TimeUnit::Microsecond)))
                }
                _ => {
                    let qualifier = if start_unit == end_unit {
                        start_unit.clone()
                    } else {
                        format!("{start_unit} TO {end_unit}")
                    };
                    match parse_interval_qualifier(&qualifier) {
                        Some(IntervalQualifier::Exact(parsed)) => Ok(parsed),
                        _ => Err(CatalogError::NotSupported(format!(
                            "Unsupported interval units: startUnit={start_unit}, endUnit={end_unit}"
                        ))),
                    }
                }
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
            Ok(ParsedType::plain(DataType::Decimal128(precision, scale)))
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
            let element = match element_type_json {
                serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                _ => {
                    return Err(CatalogError::InvalidArgument(
                        "Invalid elementType format".to_string(),
                    ));
                }
            };
            let mut element_metadata = metadata;
            if let Some((key, value)) = interval_metadata_entry(element.interval)? {
                element_metadata.insert(key, value);
            }
            Ok(ParsedType::plain(DataType::List(Arc::new(
                with_variant_extension_if_marked_storage(
                    Field::new(SAIL_LIST_FIELD_NAME, element.data_type, contains_null)
                        .with_metadata(element_metadata),
                ),
            ))))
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

            let key = match key_type_json {
                serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                _ => {
                    return Err(CatalogError::InvalidArgument(
                        "Invalid keyType format".to_string(),
                    ));
                }
            };
            let value = match value_type_json {
                serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                _ => {
                    return Err(CatalogError::InvalidArgument(
                        "Invalid valueType format".to_string(),
                    ));
                }
            };

            let mut key_metadata = HashMap::new();
            if let Some((k, v)) = interval_metadata_entry(key.interval)? {
                key_metadata.insert(k, v);
            }
            let mut value_metadata = HashMap::new();
            if let Some((k, v)) = interval_metadata_entry(value.interval)? {
                value_metadata.insert(k, v);
            }

            Ok(ParsedType::plain(DataType::Map(
                Arc::new(
                    Field::new(
                        SAIL_MAP_FIELD_NAME,
                        DataType::Struct(Fields::from(vec![
                            with_variant_extension_if_marked_storage(
                                Field::new(SAIL_MAP_KEY_FIELD_NAME, key.data_type, false)
                                    .with_metadata(key_metadata),
                            ),
                            with_variant_extension_if_marked_storage(
                                Field::new(
                                    SAIL_MAP_VALUE_FIELD_NAME,
                                    value.data_type,
                                    value_contains_null,
                                )
                                .with_metadata(value_metadata),
                            ),
                        ])),
                        false,
                    )
                    .with_metadata(metadata),
                ),
                false,
            )))
        }
        "struct" => {
            let fields_json = type_info
                .get("fields")
                .and_then(|v| v.as_array())
                .ok_or_else(|| {
                    CatalogError::InvalidArgument("Struct type missing 'fields' array".to_string())
                })?;

            let mut fields = Vec::with_capacity(fields_json.len());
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

                let mut field_metadata = get_field_metadata(field_obj);

                let parsed_field = match field_type_json {
                    serde_json::Value::String(s) => parse_simple_type_from_string(s)?,
                    serde_json::Value::Object(o) => parse_complex_type_from_json_object(o)?,
                    _ => {
                        return Err(CatalogError::InvalidArgument(
                            "Invalid field type format".to_string(),
                        ));
                    }
                };

                if let Some((key, value)) = interval_metadata_entry(parsed_field.interval)? {
                    field_metadata.insert(key, value);
                }

                fields.push(with_variant_extension_if_marked_storage(
                    Field::new(field_name, parsed_field.data_type, nullable)
                        .with_metadata(field_metadata),
                ));
            }

            Ok(ParsedType::plain(DataType::Struct(Fields::from(fields))))
        }
        // The type of a field can be a primitive type, such as `decimal(10,2)` or
        // `interval day to hour`.
        _ => parse_simple_type_from_string(&type_field).map_err(|_| {
            CatalogError::InvalidArgument(format!("Unsupported complex type: {type_field}"))
        }),
    }
}

/// Returns `true` for internal Delta / Parquet column-mapping metadata keys that
/// Delta Spark strips from user-facing schemas (and that `sail-delta-lake` tracks
/// directly from `_delta_log` snapshots rather than catalog column metadata).
fn is_internal_column_mapping_metadata_key(key: &str) -> bool {
    key.starts_with("delta.columnMapping.")
        || key == "PARQUET:field_id"
        || key == "parquet.field.id"
        || key == "parquet.field.nested.ids"
}

fn is_delta_identity_metadata_key(key: &str) -> bool {
    matches!(
        key,
        "delta.identity.start"
            | "delta.identity.step"
            | "delta.identity.highWaterMark"
            | "delta.identity.allowExplicitInsert"
    )
}

/// Extracts Arrow field metadata from a Spark/UC JSON field object's `"metadata"` map.
///
/// String entries are stored directly in `Field::metadata()`. Non-string JSON values
/// (integers, booleans, arrays, objects, null) are preserved with their original JSON types
/// under [`SPARK_METADATA_JSON_KEY`] instead of coercing them into strings, while Delta
/// identity column feature scalars (`delta.identity.*`) are also projected as strings for
/// [`sail_common_datafusion::column_features::ColumnFeatures::identity`].
/// Internal Delta column-mapping keys are omitted so they do not leak into user-facing
/// Spark schemas or trigger synthetic [`SPARK_METADATA_JSON_KEY`] wrappers.
fn get_field_metadata(
    field_obj: &serde_json::Map<String, serde_json::Value>,
) -> HashMap<String, String> {
    let Some(serde_json::Value::Object(map)) = field_obj.get("metadata") else {
        return HashMap::new();
    };
    let mut out = HashMap::new();
    let mut has_non_string = false;
    for (k, v) in map {
        if is_internal_column_mapping_metadata_key(k) {
            continue;
        }
        if let Some(s) = v.as_str() {
            out.insert(k.clone(), s.to_string());
        } else {
            has_non_string = true;
            if is_delta_identity_metadata_key(k) {
                match v {
                    serde_json::Value::Number(n) => {
                        out.insert(k.clone(), n.to_string());
                    }
                    serde_json::Value::Bool(b) => {
                        out.insert(k.clone(), b.to_string());
                    }
                    _ => {}
                }
            }
        }
    }
    if has_non_string {
        let mut spark_json = match map.get(SPARK_METADATA_JSON_KEY) {
            Some(serde_json::Value::String(raw)) => {
                serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(raw)
                    .unwrap_or_default()
            }
            Some(serde_json::Value::Object(obj)) => obj.clone(),
            _ => serde_json::Map::new(),
        };
        spark_json.retain(|k, _| !is_internal_column_mapping_metadata_key(k));
        for (k, v) in map {
            if k == SPARK_METADATA_JSON_KEY || is_internal_column_mapping_metadata_key(k) {
                continue;
            }
            spark_json.insert(k.clone(), v.clone());
        }
        out.insert(
            SPARK_METADATA_JSON_KEY.to_string(),
            serde_json::Value::Object(spark_json).to_string(),
        );
    }
    out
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
                unity_type_to_data_type_with_metadata(
                    None,
                    Some(type_json.to_string()),
                    Some(type_text.to_string()),
                    None,
                    None,
                    None,
                )?
                .data_type,
                expected,
                "{type_text}"
            );
            assert!(parse_from_text_or_json(Some(type_text.to_string()), None).is_err());
        }

        Ok(())
    }

    #[test]
    fn simple_type_text_still_takes_precedence() -> CatalogResult<()> {
        assert_eq!(
            parse_from_text_or_json(Some("INT".to_string()), Some(r#""string""#.to_string()))?
                .data_type,
            DataType::Int32
        );
        assert_eq!(
            parse_simple_type_from_string(" VARCHAR ")?.data_type,
            DataType::Utf8
        );
        assert_eq!(
            parse_simple_type_from_string("DECIMAL(10,2)")?.data_type,
            DataType::Decimal128(10, 2)
        );
        assert!(parse_simple_type_from_string("DECIMAL(39,0)").is_err());
        assert!(parse_simple_type_from_string("DECIMAL(5,6)").is_err());
        Ok(())
    }

    #[test]
    fn deserialize_onelake_column_type_names() -> Result<(), Box<dyn std::error::Error>> {
        let int_type: r#gen::ColumnTypeName = serde_json::from_str(r#""integer""#)?;
        assert_eq!(int_type, r#gen::ColumnTypeName::Int);
        assert_eq!(
            unity_type_to_data_type_with_metadata(
                Some(int_type),
                None,
                None,
                Some(0),
                Some(0),
                None,
            )?
            .data_type,
            DataType::Int32
        );

        let dec_type: r#gen::ColumnTypeName = serde_json::from_str(r#""decimal(10,2)""#)?;
        assert_eq!(dec_type, r#gen::ColumnTypeName::DecimalWithParams(10, 2));
        assert_eq!(
            unity_type_to_data_type_with_metadata(
                Some(dec_type),
                None,
                None,
                Some(0),
                Some(0),
                None,
            )?
            .data_type,
            DataType::Decimal128(10, 2)
        );

        let fallback_dec: r#gen::ColumnTypeName = serde_json::from_str(r#""decimal""#)?;
        assert_eq!(
            unity_type_to_data_type_with_metadata(
                Some(fallback_dec.clone()),
                None,
                Some("decimal(12, 3)".to_string()),
                Some(0),
                Some(0),
                None,
            )?
            .data_type,
            DataType::Decimal128(12, 3)
        );
        assert_eq!(
            unity_type_to_data_type_with_metadata(
                Some(fallback_dec.clone()),
                Some(r#"{"name":"price","type":"decimal(12,3)"}"#.to_string()),
                Some("decimal(12,3)".to_string()),
                Some(0),
                Some(0),
                None,
            )?
            .data_type,
            DataType::Decimal128(12, 3)
        );
        assert_eq!(
            unity_type_to_data_type_with_metadata(
                Some(fallback_dec.clone()),
                Some(r#"{"name":"price","type":"decimal(18,4)"}"#.to_string()),
                Some("decimal".to_string()),
                Some(0),
                Some(0),
                None,
            )?
            .data_type,
            DataType::Decimal128(18, 4)
        );
        assert_eq!(
            unity_type_to_data_type_with_metadata(
                Some(fallback_dec),
                Some(r#"{"type":{"type":"decimal","precision":18,"scale":4}}"#.to_string()),
                Some("decimal".to_string()),
                Some(0),
                Some(0),
                None,
            )?
            .data_type,
            DataType::Decimal128(18, 4)
        );

        assert_eq!(
            serde_json::to_string(&r#gen::ColumnTypeName::DecimalWithParams(10, 2))?,
            r#""DECIMAL""#
        );
        Ok(())
    }
}
