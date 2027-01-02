// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_schema as adt;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType, Uuid,
};
use parquet_variant_compute::VariantType;
use sail_common::error::{CommonError, CommonResult};
use sail_common::geoarrow::extension::GeoArrowWkbType;
use sail_common::spec;
use sail_common::spec::{
    SAIL_LIST_FIELD_NAME, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
};
use serde_json::json;

use crate::variant::{VARIANT_VALUE_FIELD_NAME, variant_metadata_field};

/// Returns whether the data type is a dictionary or has a dictionary at any depth.
///
/// Arrays of such a type cannot always be combined into one array: each array
/// can have its own dictionary, and the dictionary of the combined array can
/// have more values than the type of the keys can refer to.
pub fn contains_dictionary(data_type: &adt::DataType) -> bool {
    use adt::DataType;
    match data_type {
        DataType::Dictionary(_, _) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_dictionary(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_dictionary(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_dictionary(field.data_type())),
        DataType::RunEndEncoded(_, values) => contains_dictionary(values.data_type()),
        _ => false,
    }
}

/// Returns the maximum batch size that can safely coalesce or sort batches of
/// `schema` without overflowing narrow dictionary keys or narrow run-end
/// index types, or `None` when coalescing must be skipped altogether.
pub fn coalesce_batch_size(schema: &adt::Schema, batch_size: usize) -> Option<usize> {
    if schema
        .fields()
        .iter()
        .any(|field| contains_dictionary(field.data_type()))
    {
        return None;
    }
    run_end_batch_size(schema, batch_size)
}

/// Returns the maximum batch size that can safely concatenate `RunEndEncoded`
/// columns of `schema` without overflowing narrow 16-bit or 32-bit run-end
/// indices, or `None` when a narrow `RunEndEncoded` column is nested inside a
/// multi-element container (`List`, `LargeList`, `ListView`, `LargeListView`,
/// `FixedSizeList(_, > 1)`, `Map`, or `Union`).
pub fn run_end_batch_size(schema: &adt::Schema, batch_size: usize) -> Option<usize> {
    let limit = schema.fields().iter().try_fold(usize::MAX, |acc, field| {
        Some(acc.min(field_run_end_limit(field.data_type(), false)?))
    })?;
    Some(batch_size.min(limit).max(1))
}

fn field_run_end_limit(data_type: &adt::DataType, multi_element: bool) -> Option<usize> {
    use adt::DataType;
    match data_type {
        DataType::Dictionary(_, values) => field_run_end_limit(values, multi_element),
        DataType::RunEndEncoded(run_ends, values) => {
            let inner = field_run_end_limit(values.data_type(), multi_element)?;
            match run_ends.data_type() {
                DataType::Int16 if multi_element => None,
                DataType::Int16 => Some(inner.min(i16::MAX as usize)),
                DataType::Int32 if multi_element => None,
                DataType::Int32 => Some(inner.min(i32::MAX as usize)),
                _ => Some(inner),
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => field_run_end_limit(field.data_type(), true),
        DataType::FixedSizeList(field, size) => {
            field_run_end_limit(field.data_type(), multi_element || *size > 1)
        }
        DataType::Struct(fields) => fields.iter().try_fold(usize::MAX, |acc, field| {
            Some(acc.min(field_run_end_limit(field.data_type(), multi_element)?))
        }),
        DataType::Union(fields, _) => fields.iter().try_fold(usize::MAX, |acc, (_, field)| {
            Some(acc.min(field_run_end_limit(field.data_type(), true)?))
        }),
        _ => Some(usize::MAX),
    }
}

/// Peels outer `Dictionary` and `RunEndEncoded` wrappers to reach the underlying leaf value type.
pub fn unwrap_dictionary_and_ree(mut data_type: &adt::DataType) -> &adt::DataType {
    loop {
        match data_type {
            adt::DataType::Dictionary(_, values) => data_type = values.as_ref(),
            adt::DataType::RunEndEncoded(_, values) => data_type = values.data_type(),
            _ => return data_type,
        }
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/arrow-rs/blob/60.2.0/arrow-cast/src/cast/union.rs#L16-L74

fn same_union_cast_type_family(a: &adt::DataType, b: &adt::DataType) -> bool {
    use adt::DataType::*;
    matches!(
        (a, b),
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View)
            | (
                Binary | LargeBinary | BinaryView,
                Binary | LargeBinary | BinaryView
            )
            | (Int8 | Int16 | Int32 | Int64, Int8 | Int16 | Int32 | Int64)
            | (
                UInt8 | UInt16 | UInt32 | UInt64,
                UInt8 | UInt16 | UInt32 | UInt64
            )
            | (Float16 | Float32 | Float64, Float16 | Float32 | Float64)
    )
}

/// Selects the best-matching child field from [`adt::UnionFields`] for casting to `target_type`,
/// mirroring Arrow's `arrow_cast::cast::union::resolve_child_array`:
/// 1. Exact type match (`f.data_type() == target_type`, without unwrapping encodings).
/// 2. Same type family (`Utf8*`, `Binary*`, signed ints, unsigned ints, floats).
/// 3. For non-nested targets, first variant where `arrow::compute::can_cast_types` succeeds.
pub fn resolve_union_cast_variant<'a>(
    fields: &'a adt::UnionFields,
    target_type: &adt::DataType,
) -> Option<(i8, &'a adt::FieldRef)> {
    fields
        .iter()
        .find(|(_, f)| f.data_type() == target_type)
        .or_else(|| {
            fields
                .iter()
                .find(|(_, f)| same_union_cast_type_family(f.data_type(), target_type))
        })
        .or_else(|| {
            if target_type.is_nested() {
                return None;
            }
            fields
                .iter()
                .find(|(_, f)| arrow::compute::can_cast_types(f.data_type(), target_type))
        })
}
// SPDX-SnippetEnd

/// Returns `true` when casting a value of `data_type` to `target_type` via Arrow's
/// `union_extract_by_type` (recursing through `Dictionary`, `RunEndEncoded`, and nested `Union`
/// layers) can produce `NULL` values even if the outer field is declared non-nullable.
pub fn union_cast_may_produce_null(
    mut data_type: &adt::DataType,
    target_type: &adt::DataType,
) -> bool {
    let mut crossed_union = false;
    loop {
        let leaf = unwrap_dictionary_and_ree(data_type);
        if crossed_union && unpacked_values_nullable(data_type) {
            return true;
        }
        if leaf == target_type {
            return false;
        }
        let adt::DataType::Union(fields, _) = leaf else {
            return false;
        };
        let Some((_, selected)) = resolve_union_cast_variant(fields, target_type) else {
            return false;
        };
        if fields.len() > 1 || selected.is_nullable() || selected.data_type().is_null() {
            return true;
        }
        crossed_union = true;
        data_type = selected.data_type();
    }
}

/// Unwraps outer `Dictionary` and `RunEndEncoded` layers on `field`, merging any inner
/// `RunEndEncoded` value metadata (outer keys take precedence).
pub fn unwrap_encoded_field(field: &adt::Field) -> adt::Field {
    let mut current_dt = field.data_type();
    let mut metadata = field.metadata().clone();
    loop {
        match current_dt {
            adt::DataType::Dictionary(_, value_type) => current_dt = value_type.as_ref(),
            adt::DataType::RunEndEncoded(_, values_field) => {
                for (k, v) in values_field.metadata() {
                    if !metadata.contains_key(k) {
                        metadata.insert(k.clone(), v.clone());
                    }
                }
                current_dt = values_field.data_type();
            }
            _ => break,
        }
    }
    adt::Field::new(field.name(), current_dt.clone(), field.is_nullable()).with_metadata(metadata)
}

/// Returns `true` when unpacking `Dictionary` or `RunEndEncoded` can expose inner `NULL` values
/// even if the outer `Field` is declared non-nullable.
pub fn unpacked_values_nullable(data_type: &adt::DataType) -> bool {
    matches!(
        data_type,
        adt::DataType::Dictionary(_, _) | adt::DataType::RunEndEncoded(_, _)
    ) && logical_values_nullable(data_type)
}

/// Returns `true` when values of `data_type` can logically evaluate to `NULL` even when the outer
/// `Field` is declared non-nullable.
pub fn logical_values_nullable(data_type: &adt::DataType) -> bool {
    match data_type {
        adt::DataType::Dictionary(_, _) => true,
        adt::DataType::RunEndEncoded(_, values) => {
            values.is_nullable()
                || values.data_type().is_null()
                || logical_values_nullable(values.data_type())
        }
        adt::DataType::Union(fields, _) => fields.iter().any(|(_, field)| {
            field.is_nullable()
                || field.data_type().is_null()
                || logical_values_nullable(field.data_type())
        }),
        _ => false,
    }
}

fn field_can_represent_take_null(field: &adt::FieldRef) -> bool {
    field.is_nullable() && can_take_null_indices(field.data_type())
}

/// Returns whether Arrow `take` can take nullable indices from an array of type `dt` without
/// failing (mirroring `arrow-select` `take.rs` null-index propagation across `RunEndEncoded`,
/// `Union`, `Struct`, and non-zero `FixedSizeList`).
pub fn can_take_null_indices(dt: &adt::DataType) -> bool {
    use adt::DataType;
    match dt {
        DataType::RunEndEncoded(_, values) => field_can_represent_take_null(values),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, child)| field_can_represent_take_null(child)),
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| can_take_null_indices(field.data_type())),
        DataType::FixedSizeList(field, len) => {
            *len == 0 || can_take_null_indices(field.data_type())
        }
        _ => true,
    }
}

/// Returns the data type with the type of the values in place of each
/// dictionary, at any depth. The fields of a union are returned as they are.
pub fn without_dictionaries(data_type: &adt::DataType) -> adt::DataType {
    map_dictionaries(data_type, &|_, values| values)
}

/// Returns the data type with each dictionary, at any depth, replaced by
/// the data type that the function returns for the type of its keys and
/// the converted type of its values. The fields of a union are returned as they are.
pub fn map_dictionaries(
    data_type: &adt::DataType,
    f: &impl Fn(&adt::DataType, adt::DataType) -> adt::DataType,
) -> adt::DataType {
    use adt::DataType;
    let map = |field: &adt::FieldRef| -> adt::FieldRef {
        let data_type = map_dictionaries(field.data_type(), f);
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    };
    match data_type {
        DataType::Dictionary(keys, values) => f(keys, map_dictionaries(values, f)),
        DataType::List(field) => DataType::List(map(field)),
        DataType::LargeList(field) => DataType::LargeList(map(field)),
        DataType::ListView(field) => DataType::ListView(map(field)),
        DataType::LargeListView(field) => DataType::LargeListView(map(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(map(field), *size),
        DataType::Map(field, sorted) => DataType::Map(map(field), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(map).collect()),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), map(values))
        }
        other => other.clone(),
    }
}

/// Converts spec data types, fields, and schemas to Arrow without query state.
pub struct DataTypeResolver {
    pub session_timezone: Arc<str>,
    pub default_timestamp_ltz: bool,
    pub use_large_var_types: bool,
}

/// Map SRID to CRS string for Arrow metadata.
///
/// Returns `None` for SRID -1 (mixed) since there is no single CRS for the column.
/// Only SRIDs supported by Spark 4.1 are accepted.
///
/// References:
///
/// - `org.apache.spark.sql.types.GeometryType#crs`
/// - `org.apache.spark.sql.types.GeographyType#crs`
/// - `org.apache.spark.sql.catalyst.util.CartesianSpatialReferenceSystemMapper`
/// - `org.apache.spark.sql.catalyst.util.GeographicSpatialReferenceSystemMapper`
fn srid_to_crs(srid: i32) -> CommonResult<Option<String>> {
    match srid {
        4326 => Ok(Some("OGC:CRS84".to_string())),
        3857 => Ok(Some("EPSG:3857".to_string())),
        0 => Ok(Some("SRID:0".to_string())),
        -1 => Ok(None),
        _ => Err(CommonError::invalid(format!(
            "unsupported SRID: {srid}. Supported values: 0, 3857, 4326, or ANY (-1)"
        ))),
    }
}

/// Validate SRID for Geometry type against Spark 4.1's CartesianSpatialReferenceSystemMapper.
/// Valid SRIDs: 0 (unspecified), 3857 (Web Mercator), 4326 (WGS84), -1 (mixed).
fn validate_geometry_srid(srid: i32) -> CommonResult<()> {
    if !matches!(srid, 0 | 3857 | 4326 | -1) {
        return Err(CommonError::invalid(format!(
            "SRID {srid} is not valid for GEOMETRY. Valid values: 0, 3857, 4326, or ANY"
        )));
    }
    Ok(())
}

/// Validate SRID for Geography type against Spark 4.1's GeographicSpatialReferenceSystemMapper.
/// Valid SRIDs: 4326 (WGS84), -1 (mixed).
fn validate_geography_srid(srid: i32) -> CommonResult<()> {
    if !matches!(srid, 4326 | -1) {
        return Err(CommonError::invalid(format!(
            "SRID {srid} is not valid for GEOGRAPHY. Valid values: 4326 or ANY"
        )));
    }
    Ok(())
}

impl DataTypeResolver {
    fn arrow_binary_type(&self) -> adt::DataType {
        if self.use_large_var_types {
            adt::DataType::LargeBinary
        } else {
            adt::DataType::Binary
        }
    }

    fn arrow_string_type(&self) -> adt::DataType {
        if self.use_large_var_types {
            adt::DataType::LargeUtf8
        } else {
            adt::DataType::Utf8
        }
    }

    /// References:
    ///   org.apache.spark.sql.util.ArrowUtils#toArrowType
    ///   org.apache.spark.sql.connect.common.DataTypeProtoConverter
    pub fn resolve_data_type(&self, data_type: &spec::DataType) -> CommonResult<adt::DataType> {
        use spec::DataType;

        match data_type {
            DataType::Null => Ok(adt::DataType::Null),
            DataType::Boolean => Ok(adt::DataType::Boolean),
            DataType::Int8 => Ok(adt::DataType::Int8),
            DataType::Int16 => Ok(adt::DataType::Int16),
            DataType::Int32 => Ok(adt::DataType::Int32),
            DataType::Int64 => Ok(adt::DataType::Int64),
            DataType::UInt8 => Ok(adt::DataType::UInt8),
            DataType::UInt16 => Ok(adt::DataType::UInt16),
            DataType::UInt32 => Ok(adt::DataType::UInt32),
            DataType::UInt64 => Ok(adt::DataType::UInt64),
            DataType::Float16 => Ok(adt::DataType::Float16),
            DataType::Float32 => Ok(adt::DataType::Float32),
            DataType::Float64 => Ok(adt::DataType::Float64),
            DataType::Timestamp {
                time_unit,
                timestamp_type,
            } => Ok(adt::DataType::Timestamp(
                Self::resolve_time_unit(time_unit)?,
                self.resolve_timezone(timestamp_type)?,
            )),
            DataType::Date32 => Ok(adt::DataType::Date32),
            DataType::Date64 => Ok(adt::DataType::Date64),
            DataType::Time32 { time_unit } => {
                Ok(adt::DataType::Time32(Self::resolve_time_unit(time_unit)?))
            }
            DataType::Time64 { time_unit, .. } => {
                Ok(adt::DataType::Time64(Self::resolve_time_unit(time_unit)?))
            }
            DataType::Duration { time_unit } => {
                Ok(adt::DataType::Duration(Self::resolve_time_unit(time_unit)?))
            }
            DataType::Interval {
                interval_unit,
                start_field: _,
                end_field: _,
            } => match interval_unit {
                spec::IntervalUnit::YearMonth => {
                    Ok(adt::DataType::Interval(adt::IntervalUnit::YearMonth))
                }
                // Spark's DayTimeInterval has microsecond precision.
                // Arrow's IntervalUnit::DayTime has millisecond precision.
                // Use Duration to preserve microsecond precision.
                spec::IntervalUnit::DayTime => {
                    Ok(adt::DataType::Duration(adt::TimeUnit::Microsecond))
                }
                spec::IntervalUnit::MonthDayNano => {
                    Ok(adt::DataType::Interval(adt::IntervalUnit::MonthDayNano))
                }
            },
            DataType::Uuid => Ok(adt::DataType::FixedSizeBinary(16)),
            DataType::Binary => Ok(adt::DataType::Binary),
            DataType::FixedSizeBinary { size } => {
                if *size < 0 {
                    return Err(CommonError::invalid(format!(
                        "FixedSizeBinary size cannot be negative: {size}"
                    )));
                }
                Ok(adt::DataType::FixedSizeBinary(*size))
            }
            DataType::LargeBinary => Ok(adt::DataType::LargeBinary),
            DataType::BinaryView => Ok(adt::DataType::BinaryView),
            DataType::Utf8 => Ok(adt::DataType::Utf8),
            DataType::LargeUtf8 => Ok(adt::DataType::LargeUtf8),
            DataType::Utf8View => Ok(adt::DataType::Utf8View),
            DataType::List {
                data_type,
                nullable,
            } => {
                let field = spec::Field {
                    name: SAIL_LIST_FIELD_NAME.to_string(),
                    data_type: data_type.as_ref().clone(),
                    nullable: *nullable,
                    metadata: vec![],
                };
                Ok(adt::DataType::List(Arc::new(self.resolve_field(&field)?)))
            }
            DataType::FixedSizeList {
                data_type,
                nullable,
                length,
            } => {
                if *length < 0 {
                    return Err(CommonError::invalid(format!(
                        "FixedSizeList length cannot be negative: {length}"
                    )));
                }
                let field = spec::Field {
                    name: SAIL_LIST_FIELD_NAME.to_string(),
                    data_type: data_type.as_ref().clone(),
                    nullable: *nullable,
                    metadata: vec![],
                };
                Ok(adt::DataType::FixedSizeList(
                    Arc::new(self.resolve_field(&field)?),
                    *length,
                ))
            }
            DataType::LargeList {
                data_type,
                nullable,
            } => {
                let field = spec::Field {
                    name: SAIL_LIST_FIELD_NAME.to_string(),
                    data_type: data_type.as_ref().clone(),
                    nullable: *nullable,
                    metadata: vec![],
                };
                Ok(adt::DataType::LargeList(Arc::new(
                    self.resolve_field(&field)?,
                )))
            }
            DataType::Struct { fields } => Ok(adt::DataType::Struct(self.resolve_fields(fields)?)),
            DataType::Union {
                union_fields,
                union_mode,
            } => {
                let union_fields = union_fields
                    .iter()
                    .map(|(i, field)| Ok((*i, Arc::new(self.resolve_field(field)?))))
                    .collect::<CommonResult<_>>()?;
                Ok(adt::DataType::Union(
                    union_fields,
                    Self::resolve_union_mode(union_mode),
                ))
            }
            DataType::Dictionary {
                key_type,
                value_type,
            } => Ok(adt::DataType::Dictionary(
                Box::new(self.resolve_data_type(key_type)?),
                Box::new(self.resolve_data_type(value_type)?),
            )),
            DataType::Decimal128 { precision, scale } => {
                Ok(adt::DataType::Decimal128(*precision, *scale))
            }
            DataType::Decimal256 { precision, scale } => {
                Ok(adt::DataType::Decimal256(*precision, *scale))
            }
            DataType::Map {
                key_type,
                value_type,
                value_type_nullable,
                keys_sorted,
            } => {
                let fields = spec::Fields::from(vec![
                    spec::Field {
                        name: SAIL_MAP_KEY_FIELD_NAME.to_string(),
                        data_type: *key_type.clone(),
                        nullable: false,
                        metadata: vec![],
                    },
                    spec::Field {
                        name: SAIL_MAP_VALUE_FIELD_NAME.to_string(),
                        data_type: *value_type.clone(),
                        nullable: *value_type_nullable,
                        metadata: vec![],
                    },
                ]);
                Ok(adt::DataType::Map(
                    Arc::new(adt::Field::new(
                        SAIL_MAP_FIELD_NAME,
                        adt::DataType::Struct(self.resolve_fields(&fields)?),
                        false,
                    )),
                    *keys_sorted,
                ))
            }
            DataType::Geometry { srid: _ } => {
                // Geometry types are stored as Binary (WKB-encoded)
                // Extension type metadata is added at the Field level, not DataType level
                // See resolve_field() for metadata handling
                Ok(adt::DataType::Binary)
            }
            DataType::Geography {
                srid: _,
                algorithm: _,
            } => {
                // Geography types are stored as Binary (WKB-encoded)
                // Extension type metadata is added at the Field level, not DataType level
                // See resolve_field() for metadata handling
                Ok(adt::DataType::Binary)
            }
            DataType::ConfiguredUtf8 { utf8_type: _ } => {
                // FIXME: Currently `length` and `utf8_type` is lost in translation.
                //  This impacts accuracy if `spec::ConfiguredUtf8Type` is `VarChar` or `Char`.
                Ok(self.arrow_string_type())
            }
            DataType::ConfiguredBinary => Ok(self.arrow_binary_type()),
            DataType::Variant => {
                // Variant layout using Binary for PySpark compatibility.
                // parquet-variant uses BinaryView internally but we convert to Binary
                let fields = adt::Fields::from(vec![
                    adt::Field::new(VARIANT_VALUE_FIELD_NAME, adt::DataType::Binary, false),
                    variant_metadata_field(adt::DataType::Binary, false),
                ]);
                Ok(adt::DataType::Struct(fields))
            }
            DataType::UserDefined { .. } => Err(CommonError::unsupported(
                "user defined data type should only exist in a field",
            )),
        }
    }

    pub fn resolve_field(&self, field: &spec::Field) -> CommonResult<adt::Field> {
        let spec::Field {
            name,
            data_type,
            nullable,
            metadata,
        } = field;
        let mut metadata: HashMap<String, String> = metadata.iter().cloned().collect();
        if let spec::DataType::Interval {
            interval_unit,
            start_field,
            end_field,
        } = data_type
            && let Some(interval) =
                spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?
        {
            metadata.insert(
                spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                interval.to_json()?,
            );
        }
        let data_type = match data_type {
            spec::DataType::UserDefined {
                jvm_class,
                python_class,
                serialized_python_class,
                sql_type,
            } => {
                let udt = spec::SparkUdtMetadata {
                    jvm_class: jvm_class.clone(),
                    python_class: python_class.clone(),
                    serialized_python_class: serialized_python_class.clone(),
                };
                metadata.insert(
                    spec::SAIL_SPARK_UDT_METADATA_KEY.to_string(),
                    serde_json::to_string(&udt).map_err(|e| {
                        CommonError::internal(format!("failed to serialize UDT metadata: {e}"))
                    })?,
                );
                sql_type
            }
            spec::DataType::Geometry { srid } => {
                validate_geometry_srid(*srid)?;
                // Add geoarrow extension type metadata for WKB-encoded geometries.
                // ARROW:extension:* keys follow the Apache Arrow extension type standard
                // and are automatically filtered from Spark client responses.
                // Edges default to planar in GeoArrow, so we omit them for Geometry.
                metadata.insert(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    GeoArrowWkbType::NAME.to_string(),
                );
                let mut ext = json!({});
                if let Some(crs) = srid_to_crs(*srid)? {
                    ext["crs"] = serde_json::Value::String(crs);
                }
                metadata.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), ext.to_string());
                data_type
            }
            spec::DataType::Geography { srid, algorithm: _ } => {
                validate_geography_srid(*srid)?;
                // Add geoarrow extension type metadata for WKB-encoded geographies.
                // ARROW:extension:* keys follow the Apache Arrow extension type standard
                // and are automatically filtered from Spark client responses.
                metadata.insert(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    GeoArrowWkbType::NAME.to_string(),
                );
                let mut ext = json!({"edges": "spherical"});
                if let Some(crs) = srid_to_crs(*srid)? {
                    ext["crs"] = serde_json::Value::String(crs);
                }
                metadata.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), ext.to_string());
                data_type
            }
            spec::DataType::Uuid => {
                metadata.insert(EXTENSION_TYPE_NAME_KEY.to_string(), Uuid::NAME.to_string());
                metadata.remove(EXTENSION_TYPE_METADATA_KEY);
                data_type
            }
            spec::DataType::Variant => {
                metadata.insert(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    VariantType::NAME.to_string(),
                );
                data_type
            }
            x => x,
        };
        let mut resolved = adt::Field::new(name, self.resolve_data_type(data_type)?, *nullable)
            .with_metadata(metadata);
        if let spec::DataType::Time64 {
            precision: Some(precision),
            ..
        } = data_type
        {
            resolved = crate::metadata::field_with_time_precision(resolved, *precision);
        }
        Ok(resolved)
    }

    pub fn resolve_fields(&self, fields: &spec::Fields) -> CommonResult<adt::Fields> {
        let fields = fields
            .into_iter()
            .map(|f| self.resolve_field(f))
            .collect::<CommonResult<Vec<_>>>()?;
        Ok(adt::Fields::from(fields))
    }

    pub fn resolve_schema(&self, schema: spec::Schema) -> CommonResult<adt::Schema> {
        let fields = self.resolve_fields(&schema.fields)?;
        Ok(adt::Schema::new(fields))
    }

    pub fn resolve_time_unit(time_unit: &spec::TimeUnit) -> CommonResult<adt::TimeUnit> {
        match time_unit {
            spec::TimeUnit::Second => Ok(adt::TimeUnit::Second),
            spec::TimeUnit::Millisecond => Ok(adt::TimeUnit::Millisecond),
            spec::TimeUnit::Microsecond => Ok(adt::TimeUnit::Microsecond),
            spec::TimeUnit::Nanosecond => Ok(adt::TimeUnit::Nanosecond),
        }
    }

    pub fn resolve_union_mode(union_mode: &spec::UnionMode) -> adt::UnionMode {
        match union_mode {
            spec::UnionMode::Sparse => adt::UnionMode::Sparse,
            spec::UnionMode::Dense => adt::UnionMode::Dense,
        }
    }

    pub fn resolve_timezone(
        &self,
        timestamp_type: &spec::TimestampType,
    ) -> CommonResult<Option<Arc<str>>> {
        match timestamp_type {
            spec::TimestampType::Configured => match self.default_timestamp_ltz {
                true => Ok(Some(Arc::clone(&self.session_timezone))),
                false => Ok(None),
            },
            spec::TimestampType::WithLocalTimeZone => Ok(Some(Arc::clone(&self.session_timezone))),
            spec::TimestampType::WithoutTimeZone => Ok(None),
        }
    }
}

/// Returns `true` when `left` and `right` have identical logical-type metadata
/// ([`crate::metadata::TYPE_METADATA_KEYS`]) and structurally equal data types
/// independently of field names and nullability.
pub fn fields_equal_structurally_ignore_nullability(left: &adt::Field, right: &adt::Field) -> bool {
    crate::metadata::TYPE_METADATA_KEYS
        .iter()
        .all(|&key| left.metadata().get(key) == right.metadata().get(key))
        && equals_structurally_ignore_nullability(left.data_type(), right.data_type())
}

/// Compare positional types independently of nested field names and nullability,
/// while validating nested logical-type metadata (such as `SPARK::time::precision`).
pub fn equals_structurally_ignore_nullability(left: &adt::DataType, right: &adt::DataType) -> bool {
    match (left, right) {
        (adt::DataType::List(left), adt::DataType::List(right))
        | (adt::DataType::LargeList(left), adt::DataType::LargeList(right))
        | (adt::DataType::ListView(left), adt::DataType::ListView(right))
        | (adt::DataType::LargeListView(left), adt::DataType::LargeListView(right)) => {
            fields_equal_structurally_ignore_nullability(left.as_ref(), right.as_ref())
        }
        (
            adt::DataType::FixedSizeList(left, left_size),
            adt::DataType::FixedSizeList(right, right_size),
        ) => {
            left_size == right_size
                && fields_equal_structurally_ignore_nullability(left.as_ref(), right.as_ref())
        }
        (adt::DataType::Struct(left), adt::DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    fields_equal_structurally_ignore_nullability(left.as_ref(), right.as_ref())
                })
        }
        (adt::DataType::Map(left, _), adt::DataType::Map(right, _)) => {
            fields_equal_structurally_ignore_nullability(left.as_ref(), right.as_ref())
        }
        (
            adt::DataType::Dictionary(left_key, left_value),
            adt::DataType::Dictionary(right_key, right_value),
        ) => {
            left_key == right_key && equals_structurally_ignore_nullability(left_value, right_value)
        }
        (
            adt::DataType::RunEndEncoded(left_run_ends, left_values),
            adt::DataType::RunEndEncoded(right_run_ends, right_values),
        ) => {
            left_run_ends.data_type() == right_run_ends.data_type()
                && fields_equal_structurally_ignore_nullability(
                    left_values.as_ref(),
                    right_values.as_ref(),
                )
        }
        (
            adt::DataType::Union(left_fields, left_mode),
            adt::DataType::Union(right_fields, right_mode),
        ) => {
            left_mode == right_mode
                && left_fields.len() == right_fields.len()
                && left_fields.iter().zip(right_fields.iter()).all(
                    |((left_id, left_field), (right_id, right_field))| {
                        left_id == right_id
                            && fields_equal_structurally_ignore_nullability(
                                left_field.as_ref(),
                                right_field.as_ref(),
                            )
                    },
                )
        }
        _ => left == right,
    }
}

/// Returns the element [`adt::FieldRef`] for any Arrow list container variant.
pub fn list_element_field(data_type: &adt::DataType) -> Option<&adt::FieldRef> {
    match data_type {
        adt::DataType::List(field)
        | adt::DataType::LargeList(field)
        | adt::DataType::FixedSizeList(field, _)
        | adt::DataType::ListView(field)
        | adt::DataType::LargeListView(field) => Some(field),
        _ => None,
    }
}

/// Returns `true` when `left` and `right` have the same length and matching field names at every
/// position.
pub fn has_aligned_field_names(left: &[adt::FieldRef], right: &[adt::FieldRef]) -> bool {
    left.len() == right.len() && left.iter().zip(right).all(|(l, r)| l.name() == r.name())
}

/// Returns `true` when `fields` contains no duplicate field names.
pub fn has_unique_field_names(fields: &[adt::FieldRef]) -> bool {
    let mut seen = BTreeSet::new();
    fields
        .iter()
        .all(|field| seen.insert(field.name().as_str()))
}

/// Returns `true` when `left` and `right` share identical field names positionally and contain no
/// duplicate field names.
pub fn struct_names_aligned_and_unique(left: &[adt::FieldRef], right: &[adt::FieldRef]) -> bool {
    has_aligned_field_names(left, right) && has_unique_field_names(left)
}

/// Returns `true` iff `left` and `right` both have unique field names and contain the exact same
/// set of field names (aligned or permuted).
pub fn struct_names_same_unique_set(left: &[adt::FieldRef], right: &[adt::FieldRef]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut left_names = BTreeSet::new();
    if !left.iter().all(|f| left_names.insert(f.name().as_str())) {
        return false;
    }
    let mut right_names = BTreeSet::new();
    right.iter().all(|f| right_names.insert(f.name().as_str())) && left_names == right_names
}

/// Builds a name-to-field lookup map when `target_fields` and `source_fields` have the same
/// length and contain the same unique set of field names in a different order. Returns `None`
/// when names already align positionally or cannot be uniquely matched by name, signaling
/// positional lookup.
pub fn struct_fields_by_name<'a>(
    target_fields: &[adt::FieldRef],
    source_fields: &'a [adt::FieldRef],
    target_unique_names: bool,
) -> Option<BTreeMap<&'a str, &'a adt::FieldRef>> {
    if !target_unique_names
        || source_fields.len() != target_fields.len()
        || has_aligned_field_names(target_fields, source_fields)
    {
        return None;
    }
    let by_name: BTreeMap<&'a str, &'a adt::FieldRef> = source_fields
        .iter()
        .map(|field| (field.name().as_str(), field))
        .collect();
    (by_name.len() == target_fields.len()
        && target_fields
            .iter()
            .all(|field| by_name.contains_key(field.name().as_str())))
    .then_some(by_name)
}

/// Returns `true` when every matching `Struct` pair inside `left` and `right` has positionally
/// identical field names (treating `Map` `[key, value]` entries by semantic position rather than
/// technical entry field names).
pub fn data_types_have_aligned_struct_names(left: &adt::DataType, right: &adt::DataType) -> bool {
    match (
        unwrap_dictionary_and_ree(left),
        unwrap_dictionary_and_ree(right),
    ) {
        (adt::DataType::Struct(left), adt::DataType::Struct(right)) => {
            has_aligned_field_names(left, right)
                && left.iter().zip(right).all(|(l, r)| {
                    data_types_have_aligned_struct_names(l.data_type(), r.data_type())
                })
        }
        (left_list, right_list)
            if let (Some(l), Some(r)) = (
                list_element_field(left_list),
                list_element_field(right_list),
            ) =>
        {
            data_types_have_aligned_struct_names(l.data_type(), r.data_type())
        }
        (adt::DataType::Map(left_entries, _), adt::DataType::Map(right_entries, _)) => {
            if let (adt::DataType::Struct(lkv), adt::DataType::Struct(rkv)) =
                (left_entries.data_type(), right_entries.data_type())
                && let ([lk, lv], [rk, rv]) = (lkv.as_ref(), rkv.as_ref())
            {
                data_types_have_aligned_struct_names(lk.data_type(), rk.data_type())
                    && data_types_have_aligned_struct_names(lv.data_type(), rv.data_type())
            } else {
                data_types_have_aligned_struct_names(
                    left_entries.data_type(),
                    right_entries.data_type(),
                )
            }
        }
        (adt::DataType::Union(left_fields, _), adt::DataType::Union(right_fields, _)) => {
            left_fields.len() == right_fields.len()
                && left_fields
                    .iter()
                    .zip(right_fields.iter())
                    .all(|((lid, lf), (rid, rf))| {
                        lid == rid
                            && data_types_have_aligned_struct_names(lf.data_type(), rf.data_type())
                    })
        }
        _ => true,
    }
}

/// Enforces Arrow `MapArray` invariants on `entries`: the entries field itself is non-nullable,
/// and when `entries.data_type()` is a 2-field `[key, value]` `Struct`, the key field has
/// nullability `key_nullable`.
pub fn normalize_map_entries_nullability(entries: adt::Field, key_nullable: bool) -> adt::Field {
    let entries_dt = match entries.data_type() {
        adt::DataType::Struct(kv)
            if let [key, val] = kv.as_ref()
                && key.is_nullable() != key_nullable =>
        {
            let fixed_key = Arc::new(key.as_ref().clone().with_nullable(key_nullable));
            Some(adt::DataType::Struct(
                vec![fixed_key, Arc::clone(val)].into(),
            ))
        }
        _ => None,
    };
    let entries = match entries_dt {
        Some(dt) => entries.with_data_type(dt),
        None => entries,
    };
    entries.with_nullable(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ree(run_end: adt::DataType, value: adt::DataType) -> adt::DataType {
        adt::DataType::RunEndEncoded(
            Arc::new(adt::Field::new("run_ends", run_end, false)),
            Arc::new(adt::Field::new("values", value, true)),
        )
    }

    fn one_col_schema(dt: adt::DataType) -> adt::Schema {
        adt::Schema::new(vec![adt::Field::new("c", dt, true)])
    }

    #[test]
    fn test_coalesce_batch_size() {
        assert_eq!(
            coalesce_batch_size(&one_col_schema(adt::DataType::Int64), 50_000),
            Some(50_000)
        );
        let dict_utf8 = one_col_schema(adt::DataType::Dictionary(
            Box::new(adt::DataType::Int32),
            Box::new(adt::DataType::Utf8),
        ));
        assert_eq!(coalesce_batch_size(&dict_utf8, 8_192), None);
        assert_eq!(run_end_batch_size(&dict_utf8, 50_000), Some(50_000));

        let ree_i16 = ree(adt::DataType::Int16, adt::DataType::Int32);
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i16.clone()), 8_192),
            Some(8_192)
        );
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i16.clone()), 50_000),
            Some(i16::MAX as usize)
        );
        let in_struct =
            adt::DataType::Struct(vec![adt::Field::new("inner", ree_i16.clone(), true)].into());
        assert_eq!(
            coalesce_batch_size(&one_col_schema(in_struct), 50_000),
            Some(i16::MAX as usize)
        );
        let in_fsl_1 = adt::DataType::FixedSizeList(
            Arc::new(adt::Field::new("item", ree_i16.clone(), true)),
            1,
        );
        assert_eq!(
            coalesce_batch_size(&one_col_schema(in_fsl_1), 50_000),
            Some(i16::MAX as usize)
        );

        for container in [
            adt::DataType::List(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::LargeList(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::ListView(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::LargeListView(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::FixedSizeList(Arc::new(adt::Field::new("item", ree_i16, true)), 2),
        ] {
            assert_eq!(coalesce_batch_size(&one_col_schema(container), 8_192), None);
        }

        let ree_i32 = ree(adt::DataType::Int32, adt::DataType::Utf8);
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i32.clone()), 50_000),
            Some(50_000)
        );
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i32.clone()), usize::MAX),
            Some(i32::MAX as usize)
        );
        let list_ree_i32 = adt::DataType::List(Arc::new(adt::Field::new("item", ree_i32, true)));
        assert_eq!(
            coalesce_batch_size(&one_col_schema(list_ree_i32), 8_192),
            None
        );

        let list_ree_i64 = adt::DataType::List(Arc::new(adt::Field::new(
            "item",
            ree(adt::DataType::Int64, adt::DataType::Utf8),
            true,
        )));
        assert_eq!(
            coalesce_batch_size(&one_col_schema(list_ree_i64), 50_000),
            Some(50_000)
        );
    }

    #[test]
    fn test_equals_structurally_ignore_nullability() {
        let non_null_struct = adt::DataType::Struct(
            vec![
                Arc::new(adt::Field::new("a", adt::DataType::Int32, false)),
                Arc::new(adt::Field::new("b", adt::DataType::Utf8, false)),
            ]
            .into(),
        );
        let nullable_renamed_struct = adt::DataType::Struct(
            vec![
                Arc::new(adt::Field::new("x", adt::DataType::Int32, true)),
                Arc::new(adt::Field::new("y", adt::DataType::Utf8, true)),
            ]
            .into(),
        );
        assert!(equals_structurally_ignore_nullability(
            &non_null_struct,
            &nullable_renamed_struct
        ));

        let dict_a = adt::DataType::Dictionary(
            Box::new(adt::DataType::Int32),
            Box::new(non_null_struct.clone()),
        );
        let dict_b = adt::DataType::Dictionary(
            Box::new(adt::DataType::Int32),
            Box::new(nullable_renamed_struct.clone()),
        );
        assert!(equals_structurally_ignore_nullability(&dict_a, &dict_b));

        let ree_a = ree(adt::DataType::Int32, non_null_struct.clone());
        let ree_b = ree(adt::DataType::Int32, nullable_renamed_struct.clone());
        assert!(equals_structurally_ignore_nullability(&ree_a, &ree_b));

        let union_a = adt::DataType::Union(
            [(0, Arc::new(adt::Field::new("s", non_null_struct, false)))]
                .into_iter()
                .collect(),
            adt::UnionMode::Sparse,
        );
        let union_b = adt::DataType::Union(
            [(
                0,
                Arc::new(adt::Field::new("u", nullable_renamed_struct, true)),
            )]
            .into_iter()
            .collect(),
            adt::UnionMode::Sparse,
        );
        assert!(equals_structurally_ignore_nullability(&union_a, &union_b));
    }
}
