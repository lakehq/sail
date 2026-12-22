// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::i256;
use arrow_schema as adt;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType, Uuid,
};
use datafusion_common::ScalarValue;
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
/// even if the outer `Field` is declared non-nullable (`DictionaryArray::nulls()` inspects only
/// `keys`, allowing `NULL` entries in `values()`, and `RunEndEncoded` carries no top-level null
/// bitmap so inner nullable, `Null`-typed, or nullable-child `Union` `values` arrays produce
/// `NULL`s when unpacked).
pub fn unpacked_values_nullable(data_type: &adt::DataType) -> bool {
    matches!(
        data_type,
        adt::DataType::Dictionary(_, _) | adt::DataType::RunEndEncoded(_, _)
    ) && logical_values_nullable(data_type)
}

/// Returns `true` when values of `data_type` can logically evaluate to `NULL` even when the outer
/// `Field` is declared non-nullable: covers [`unpacked_values_nullable`] (`Dictionary` and
/// `RunEndEncoded`) plus `Union` types with any nullable, `Null`-typed, or recursively
/// logical-nullable child.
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

/// Returns `true` iff `dt` contains no `Dictionary` or `RunEndEncoded` wrapper at any depth.
pub fn is_recursively_unencoded(dt: &adt::DataType) -> bool {
    use adt::DataType;
    match dt {
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => false,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => is_recursively_unencoded(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .all(|f| is_recursively_unencoded(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .all(|(_, f)| is_recursively_unencoded(f.data_type())),
        _ => true,
    }
}

/// Returns `true` iff `dt` is a simple flat `Dictionary(K, V)` where `V` is a plain primitive,
/// string, binary, decimal, or temporal type (NOT `Null`, `Boolean`, `Duration`, `Interval`,
/// container, or nested `Dictionary`/`RunEndEncoded`) that Arrow 60.2 and DataFusion handle
/// safely without panics.
pub fn is_simple_flat_dictionary(dt: &adt::DataType) -> bool {
    use adt::DataType;
    matches!(
        dt,
        DataType::Dictionary(_, v)
            if matches!(
                v.as_ref(),
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float16
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal32(..)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
                    | DataType::Decimal256(..)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Timestamp(..)
            )
    )
}

/// Returns `true` iff `dt` can safely be used directly as a grouping, distinct, or sort key in
/// DataFusion / Arrow (`is_recursively_unencoded` or top-level `is_simple_flat_dictionary`).
pub fn supports_group_or_sort_encoding(dt: &adt::DataType) -> bool {
    is_recursively_unencoded(dt) || is_simple_flat_dictionary(dt)
}

fn widen_field_for_take_null(field: &adt::FieldRef) -> adt::FieldRef {
    let dt = widen_data_type_for_take_null(field.data_type());
    if field.is_nullable() && &dt == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(dt)
                .with_nullable(true),
        )
    }
}

fn widen_data_type_for_take_null(dt: &adt::DataType) -> adt::DataType {
    use adt::DataType;
    if can_take_null_indices(dt) {
        return dt.clone();
    }
    match dt {
        DataType::Union(fields, mode) => {
            let mut widened = false;
            let new_fields: adt::UnionFields = fields
                .iter()
                .map(|(id, field)| {
                    if !widened {
                        widened = true;
                        (id, widen_field_for_take_null(field))
                    } else {
                        (id, Arc::clone(field))
                    }
                })
                .collect();
            DataType::Union(new_fields, *mode)
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    let dt = widen_data_type_for_take_null(f.data_type());
                    if &dt == f.data_type() {
                        Arc::clone(f)
                    } else {
                        Arc::new(f.as_ref().clone().with_data_type(dt))
                    }
                })
                .collect(),
        ),
        DataType::FixedSizeList(field, len) if *len > 0 => {
            let dt = widen_data_type_for_take_null(field.data_type());
            if &dt == field.data_type() {
                DataType::FixedSizeList(Arc::clone(field), *len)
            } else {
                DataType::FixedSizeList(Arc::new(field.as_ref().clone().with_data_type(dt)), *len)
            }
        }
        DataType::RunEndEncoded(re, values) => {
            DataType::RunEndEncoded(Arc::clone(re), widen_field_for_take_null(values))
        }
        _ => dt.clone(),
    }
}

fn normalize_coercion_encoding_inner(
    dt: &adt::DataType,
    preserve_simple_flat_dict: bool,
    needs_take_null: bool,
) -> adt::DataType {
    use adt::DataType;
    let normalize_field = |field: &adt::FieldRef,
                           allow_widen_nullable: bool,
                           child_needs_take_null: bool|
     -> adt::FieldRef {
        let normalized =
            normalize_coercion_encoding_inner(field.data_type(), false, child_needs_take_null);
        if &normalized == field.data_type() {
            return Arc::clone(field);
        }
        let mut out = field.as_ref().clone().with_data_type(normalized);
        if allow_widen_nullable && unpacked_values_nullable(field.data_type()) {
            out = out.with_nullable(true);
        }
        if matches!(out.data_type(), DataType::Time32(_) | DataType::Time64(_))
            && !out
                .metadata()
                .contains_key(crate::metadata::SAIL_TIME_PRECISION_METADATA_KEY)
            && let Some(precision) = crate::metadata::field_time_precision(field.as_ref())
        {
            out = crate::metadata::field_with_time_precision(out, precision);
        }
        Arc::new(out)
    };
    match dt {
        DataType::Dictionary(_, _)
            if preserve_simple_flat_dict && is_simple_flat_dictionary(dt) =>
        {
            dt.clone()
        }
        DataType::Dictionary(_, v) => normalize_coercion_encoding_inner(v, false, true),
        DataType::RunEndEncoded(_, values) => {
            normalize_coercion_encoding_inner(values.data_type(), false, needs_take_null)
        }
        DataType::List(f) => DataType::List(normalize_field(f, true, false)),
        DataType::LargeList(f) => DataType::LargeList(normalize_field(f, true, false)),
        DataType::FixedSizeList(f, n) => {
            DataType::FixedSizeList(normalize_field(f, true, needs_take_null && *n > 0), *n)
        }
        DataType::ListView(f) => DataType::ListView(normalize_field(f, true, false)),
        DataType::LargeListView(f) => DataType::LargeListView(normalize_field(f, true, false)),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| normalize_field(f, true, needs_take_null))
                .collect(),
        ),
        DataType::Map(entries, sorted) => match entries.data_type() {
            DataType::Struct(kv) => {
                let fields: adt::Fields = kv
                    .iter()
                    .enumerate()
                    .map(|(idx, f)| normalize_field(f, idx != 0, false))
                    .collect();
                DataType::Map(
                    Arc::new(
                        entries
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(fields)),
                    ),
                    *sorted,
                )
            }
            _ => DataType::Map(normalize_field(entries, false, false), *sorted),
        },
        DataType::Union(fields, mode) => {
            let normalized_fields: adt::UnionFields = fields
                .iter()
                .map(|(id, f)| (id, normalize_field(f, true, false)))
                .collect();
            let normalized = DataType::Union(normalized_fields, *mode);
            if needs_take_null && !can_take_null_indices(&normalized) {
                widen_data_type_for_take_null(&normalized)
            } else {
                normalized
            }
        }
        _ => dt.clone(),
    }
}

/// Unpacks any `RunEndEncoded` or non-trivial `Dictionary` (and recursively any encoded types
/// nested inside containers including `Union`) to their logical value `DataType` at the
/// `TypeCoercion` boundary.
///
/// Only a top-level `is_simple_flat_dictionary(dt)` is preserved when `preserve_simple_flat_dict`
/// is `true` (preserving dictionary encoding on uniform dictionary inputs such as
/// `coalesce(d, d)`). When stripping a `Dictionary` that can carry NULL keys over a `Union`,
/// `Struct`, or non-zero `FixedSizeList` containing a non-nullable `Union`, widens a child to
/// `nullable = true` so Arrow `take` succeeds without error.
pub fn normalize_coercion_encoding(
    dt: &adt::DataType,
    preserve_simple_flat_dict: bool,
) -> adt::DataType {
    normalize_coercion_encoding_inner(dt, preserve_simple_flat_dict, false)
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
            DataType::Time64 { time_unit } => {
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
            DataType::FixedSizeBinary { size } => Ok(adt::DataType::FixedSizeBinary(*size)),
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
        Ok(
            adt::Field::new(name, self.resolve_data_type(data_type)?, *nullable)
                .with_metadata(metadata),
        )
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
                true => Ok(Some(Arc::from("UTC"))),
                false => Ok(None),
            },
            spec::TimestampType::WithLocalTimeZone => Ok(Some(Arc::from("UTC"))),
            spec::TimestampType::WithoutTimeZone => Ok(None),
        }
    }
}

/// Compare positional types independently of nested field names and nullability.
pub fn equals_structurally_ignore_nullability(left: &adt::DataType, right: &adt::DataType) -> bool {
    match (left, right) {
        (adt::DataType::List(left), adt::DataType::List(right))
        | (adt::DataType::LargeList(left), adt::DataType::LargeList(right))
        | (adt::DataType::ListView(left), adt::DataType::ListView(right))
        | (adt::DataType::LargeListView(left), adt::DataType::LargeListView(right)) => {
            equals_structurally_ignore_nullability(left.data_type(), right.data_type())
        }
        (
            adt::DataType::FixedSizeList(left, left_size),
            adt::DataType::FixedSizeList(right, right_size),
        ) => {
            left_size == right_size
                && equals_structurally_ignore_nullability(left.data_type(), right.data_type())
        }
        (adt::DataType::Struct(left), adt::DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    equals_structurally_ignore_nullability(left.data_type(), right.data_type())
                })
        }
        (adt::DataType::Map(left, _), adt::DataType::Map(right, _)) => {
            equals_structurally_ignore_nullability(left.data_type(), right.data_type())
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
                && equals_structurally_ignore_nullability(
                    left_values.data_type(),
                    right_values.data_type(),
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
                            && equals_structurally_ignore_nullability(
                                left_field.data_type(),
                                right_field.data_type(),
                            )
                    },
                )
        }
        _ => left == right,
    }
}

/// Returns `true` if `dt` is or recursively contains a `Map` type.
pub fn data_type_contains_map(dt: &adt::DataType) -> bool {
    match dt {
        adt::DataType::Map(_, _) => true,
        adt::DataType::List(f)
        | adt::DataType::LargeList(f)
        | adt::DataType::FixedSizeList(f, _)
        | adt::DataType::ListView(f)
        | adt::DataType::LargeListView(f)
        | adt::DataType::RunEndEncoded(_, f) => data_type_contains_map(f.data_type()),
        adt::DataType::Dictionary(_, v) => data_type_contains_map(v),
        adt::DataType::Struct(fields) => {
            fields.iter().any(|f| data_type_contains_map(f.data_type()))
        }
        adt::DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_contains_map(f.data_type())),
        _ => false,
    }
}

/// Extracts `(precision, scale)` from any Arrow `Decimal*` type.
#[inline]
pub fn decimal_params(dt: &adt::DataType) -> Option<(u8, i8)> {
    match *dt {
        adt::DataType::Decimal32(p, s)
        | adt::DataType::Decimal64(p, s)
        | adt::DataType::Decimal128(p, s)
        | adt::DataType::Decimal256(p, s) => Some((p, s)),
        _ => None,
    }
}

/// Returns `true` iff every non-null value of `src` fits into `Decimal(dst_p, dst_s)` without
/// overflow or precision loss.
pub fn can_null_safe_cast_to_decimal(src: &adt::DataType, dst_p: u8, dst_s: i8) -> bool {
    if dst_s < 0 {
        return false;
    }
    let dst_int_digits = i16::from(dst_p) - i16::from(dst_s);
    match src {
        adt::DataType::Boolean => dst_int_digits >= 1,
        adt::DataType::Int8 | adt::DataType::UInt8 => dst_int_digits >= 3,
        adt::DataType::Int16 | adt::DataType::UInt16 => dst_int_digits >= 5,
        adt::DataType::Int32 | adt::DataType::UInt32 => dst_int_digits >= 10,
        adt::DataType::Int64 => dst_int_digits >= 19,
        adt::DataType::UInt64 => dst_int_digits >= 20,
        _ => decimal_params(src).is_some_and(|(src_p, src_s)| {
            src_s >= 0 && dst_s >= src_s && dst_int_digits >= i16::from(src_p) - i16::from(src_s)
        }),
    }
}

/// Returns `true` if casting `src` to `dst` via Arrow's native cast kernel is provably total
/// (cannot fail on any input value).
pub fn is_infallible_arrow_cast(src: &adt::DataType, dst: &adt::DataType) -> bool {
    use adt::DataType;

    if src == dst {
        return true;
    }
    if let Some((dp, ds)) = decimal_params(dst) {
        return matches!(src, DataType::Null) || can_null_safe_cast_to_decimal(src, dp, ds);
    }
    matches!(
        (src, dst),
        (DataType::Null, _)
            | (
                DataType::Boolean,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float16
                    | DataType::Float32
                    | DataType::Float64,
            )
            | (
                DataType::Int8,
                DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
            )
            | (
                DataType::Int16,
                DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64,
            )
            | (
                DataType::Int32,
                DataType::Int64 | DataType::Float32 | DataType::Float64
            )
            | (DataType::Int32, DataType::Date32)
            | (DataType::Date32, DataType::Int32 | DataType::Int64)
            | (DataType::Int64, DataType::Float32 | DataType::Float64)
            | (
                DataType::UInt8,
                DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
            )
            | (
                DataType::UInt16,
                DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
            )
            | (
                DataType::UInt32,
                DataType::UInt64 | DataType::Int64 | DataType::Float32 | DataType::Float64,
            )
            | (DataType::UInt64, DataType::Float32 | DataType::Float64)
            | (DataType::Float16, DataType::Float32 | DataType::Float64)
            | (DataType::Float32, DataType::Float64)
            | (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View)
            | (
                DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Utf8View | DataType::LargeUtf8
            )
            | (
                DataType::Binary,
                DataType::LargeBinary | DataType::BinaryView
            )
            | (
                DataType::LargeBinary | DataType::BinaryView,
                DataType::BinaryView | DataType::LargeBinary,
            )
            | (
                DataType::FixedSizeBinary(_),
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            )
            | (
                DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float16
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal32(_, _)
                    | DataType::Decimal64(_, _)
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            )
    )
}

/// Matches Apache Spark `Cast.forceNullable(from, to)` (`Cast.scala:548-575`): returns `true`
/// when casting non-nullable `src_field` to `dst_field` declares `nullable = true` in Spark's
/// output schema even under `ansi_mode = true` (when `!is_try`).
pub fn cast_forces_nullable_field(src_field: &adt::Field, dst_field: &adt::Field) -> bool {
    use adt::{DataType, IntervalUnit, TimeUnit};

    let src_leaf = unwrap_encoded_field(src_field);
    let dst_leaf = unwrap_encoded_field(dst_field);
    let (s, d) = (src_leaf.data_type(), dst_leaf.data_type());
    if s.is_null() {
        return false;
    }
    let src_variant = crate::variant::is_variant_storage_field(&src_leaf)
        || crate::variant::is_marked_variant_storage_type(s);
    let dst_variant = crate::variant::is_variant_storage_field(&dst_leaf)
        || crate::variant::is_marked_variant_storage_type(d);
    if src_variant && dst_variant {
        return false;
    }
    if src_variant {
        return true;
    }
    if s == d && !dst_variant {
        return false;
    }
    if s.is_string() {
        return !d.is_string()
            && !matches!(
                d,
                DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            );
    }
    if d.is_string() {
        return false;
    }
    match (s, d) {
        (DataType::Timestamp(_, _), DataType::Int8 | DataType::Int16 | DataType::Int32) => true,
        (DataType::Time32(_) | DataType::Time64(_), DataType::Int8 | DataType::Int16) => true,
        (DataType::Float16 | DataType::Float32 | DataType::Float64, DataType::Timestamp(_, _)) => {
            true
        }
        (DataType::Timestamp(_, Some(_)), DataType::Date32 | DataType::Date64)
        | (DataType::Timestamp(TimeUnit::Nanosecond, None), DataType::Date32 | DataType::Date64)
        | (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16,
            DataType::Date32,
        ) => false,
        (_, DataType::Date32 | DataType::Date64) => true,
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_)))
        | (DataType::Date32 | DataType::Date64, DataType::Timestamp(TimeUnit::Nanosecond, None))
        | (DataType::Date32, DataType::Int32 | DataType::Int64) => false,
        (DataType::Date32 | DataType::Date64, _) => true,
        (_, DataType::Interval(IntervalUnit::MonthDayNano)) => true,
        (_, d)
            if decimal_params(d)
                .is_some_and(|(p, sc)| !can_null_safe_cast_to_decimal(s, p, sc)) =>
        {
            true
        }
        (
            DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..),
            d,
        ) if d.is_integer() => true,
        _ => false,
    }
}

/// Returns `true` if `scalar` is a non-null literal numeric divisor that cannot divide by zero
/// or trigger signed `MIN / -1` / `MIN % -1` overflow.
pub fn is_safe_divisor_scalar(scalar: &ScalarValue) -> bool {
    match scalar {
        ScalarValue::Int8(Some(v)) => *v != 0 && *v != -1,
        ScalarValue::Int16(Some(v)) => *v != 0 && *v != -1,
        ScalarValue::Int32(Some(v)) => *v != 0 && *v != -1,
        ScalarValue::Int64(Some(v)) => *v != 0 && *v != -1,
        ScalarValue::UInt8(Some(v)) => *v != 0,
        ScalarValue::UInt16(Some(v)) => *v != 0,
        ScalarValue::UInt32(Some(v)) => *v != 0,
        ScalarValue::UInt64(Some(v)) => *v != 0,
        ScalarValue::Float16(Some(v)) => {
            let f = v.to_f32();
            f.is_finite() && f != 0.0
        }
        ScalarValue::Float32(Some(v)) => v.is_finite() && *v != 0.0,
        ScalarValue::Float64(Some(v)) => v.is_finite() && *v != 0.0,
        ScalarValue::Decimal32(Some(v), _, _) => *v != 0,
        ScalarValue::Decimal64(Some(v), _, _) => *v != 0,
        ScalarValue::Decimal128(Some(v), _, _) => *v != 0,
        ScalarValue::Decimal256(Some(v), _, _) => *v != i256::ZERO,
        _ => false,
    }
}

/// Returns `true` if `scalar` is a non-null numeric literal equal to zero (including `-0.0`).
pub fn is_zero_scalar(scalar: &ScalarValue) -> bool {
    match scalar {
        ScalarValue::Int8(Some(0))
        | ScalarValue::Int16(Some(0))
        | ScalarValue::Int32(Some(0))
        | ScalarValue::Int64(Some(0))
        | ScalarValue::UInt8(Some(0))
        | ScalarValue::UInt16(Some(0))
        | ScalarValue::UInt32(Some(0))
        | ScalarValue::UInt64(Some(0))
        | ScalarValue::Decimal32(Some(0), _, _)
        | ScalarValue::Decimal64(Some(0), _, _)
        | ScalarValue::Decimal128(Some(0), _, _) => true,
        ScalarValue::Decimal256(Some(v), _, _) => *v == i256::ZERO,
        ScalarValue::Float16(Some(v)) => v.to_f32() == 0.0,
        ScalarValue::Float32(Some(v)) => *v == 0.0,
        ScalarValue::Float64(Some(v)) => *v == 0.0,
        _ => false,
    }
}

/// Returns `true` if `scalar` is a non-null, finite, strictly positive numeric literal.
pub fn is_positive_finite_scalar(scalar: &ScalarValue) -> bool {
    match scalar {
        ScalarValue::Int8(Some(v)) => *v > 0,
        ScalarValue::Int16(Some(v)) => *v > 0,
        ScalarValue::Int32(Some(v)) => *v > 0,
        ScalarValue::Int64(Some(v)) => *v > 0,
        ScalarValue::UInt8(Some(v)) => *v > 0,
        ScalarValue::UInt16(Some(v)) => *v > 0,
        ScalarValue::UInt32(Some(v)) => *v > 0,
        ScalarValue::UInt64(Some(v)) => *v > 0,
        ScalarValue::Decimal32(Some(v), _, _) => *v > 0,
        ScalarValue::Decimal64(Some(v), _, _) => *v > 0,
        ScalarValue::Decimal128(Some(v), _, _) => *v > 0,
        ScalarValue::Decimal256(Some(v), _, _) => *v > i256::ZERO,
        ScalarValue::Float16(Some(v)) => {
            let f = v.to_f32();
            f.is_finite() && f > 0.0
        }
        ScalarValue::Float32(Some(v)) => v.is_finite() && *v > 0.0,
        ScalarValue::Float64(Some(v)) => v.is_finite() && *v > 0.0,
        _ => false,
    }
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
