// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, PrimitiveArray, RecordBatch, RecordBatchOptions,
    make_array,
};
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, Field, FieldRef, Fields, IntervalDayTimeType, IntervalUnit,
    Metadata, Schema, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::calendar::{MICROS_PER_DAY, MICROS_PER_MILLI, NANOS_PER_MICRO};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::SAIL_SPARK_UDT_METADATA_KEY;

use crate::array::record_batch::{
    cast_array_positionally_recursively, cast_record_batch_positionally, mask_inactive_slots,
    relabel_array, transform_arrow_array_with_fields,
};
use crate::array::relabel::{can_relabel_zero_copy_allowing_uuid_strip, utc_tz};
use crate::data_type::unpacked_values_nullable;
use crate::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, TYPE_METADATA_KEYS, field_time_precision,
    field_with_time_precision,
};
use crate::uuid::UUID_EXTENSION_NAME;

/// Recursively widens every field in a schema to nullable while preserving
/// schema metadata, Arrow container invariants, and opaque logical storage.
pub fn nullable_query_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| nullable_query_field(field))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

/// Returns `true` when `field` represents a logical type whose underlying Arrow
/// `DataType` is an opaque storage layout whose internal nullability invariants
/// must not be widened (Arrow extension types such as Variant/GeoArrow/UUID,
/// marked Variant storage structs, and Spark UDTs matching
/// `UserDefinedType.asNullable == this`).
pub fn is_opaque_storage_field(field: &Field) -> bool {
    field.extension_type_name().is_some()
        || field.metadata().contains_key(SAIL_SPARK_UDT_METADATA_KEY)
        || crate::variant::is_variant_storage_field(field)
}

/// Spark's nullable query schema for file reads and Iceberg CTAS/RTAS.
/// Map entries/keys, RunEndEncoded run ends, and opaque storage layouts
/// (Arrow extension types, Variant, and Spark UDTs) retain their internal
/// nullability invariants.
pub fn nullable_query_field(field: &Field) -> Field {
    let data_type = if is_opaque_storage_field(field) {
        field.data_type().clone()
    } else {
        nullable_query_data_type(field.data_type())
    };
    field.clone().with_data_type(data_type).with_nullable(true)
}

fn nullable_query_data_type(data_type: &DataType) -> DataType {
    if crate::variant::is_marked_variant_storage_type(data_type) {
        return data_type.clone();
    }
    let child = |field: &FieldRef| Arc::new(nullable_query_field(field));
    match data_type {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(child).collect()),
        DataType::List(value) => DataType::List(child(value)),
        DataType::LargeList(value) => DataType::LargeList(child(value)),
        DataType::FixedSizeList(value, size) => DataType::FixedSizeList(child(value), *size),
        DataType::ListView(value) => DataType::ListView(child(value)),
        DataType::LargeListView(value) => DataType::LargeListView(child(value)),
        DataType::Map(entries, sorted) => {
            let entries_type = match entries.data_type() {
                DataType::Struct(fields) => DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(index, field)| {
                            // Arrow MapArray requires non-nullable keys (index 0),
                            // while nested types inside the key still become nullable.
                            Arc::new(nullable_query_field(field).with_nullable(index != 0))
                        })
                        .collect(),
                ),
                other => other.clone(),
            };
            // Arrow MapArray requires the entries struct field itself to stay non-nullable.
            DataType::Map(
                Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(entries_type)
                        .with_nullable(false),
                ),
                *sorted,
            )
        }
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(nullable_query_data_type(value)))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            // Arrow RunArray requires run_ends to remain non-nullable.
            DataType::RunEndEncoded(
                Arc::new(run_ends.as_ref().clone().with_nullable(false)),
                child(values),
            )
        }
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, field)| (id, child(field)))
                .collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

/// Spark exposes UUID storage as BinaryType, whose Python values must be bytes,
/// not the uuid.UUID objects produced by Arrow's canonical extension decoder.
/// Adapt only the outbound field, retaining storage and unrelated metadata.
pub fn spark_arrow_field(field: &Field) -> Field {
    let mut field = field
        .clone()
        .with_data_type(spark_arrow_data_type(field.data_type()));
    if field.extension_type_name() == Some(UUID_EXTENSION_NAME) {
        field.metadata_mut().remove(EXTENSION_TYPE_NAME_KEY);
        field.metadata_mut().remove(EXTENSION_TYPE_METADATA_KEY);
    }
    field
}

pub fn spark_arrow_data_type(data_type: &DataType) -> DataType {
    let child = |field: &FieldRef| Arc::new(spark_arrow_field(field));
    match data_type {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(child).collect()),
        DataType::List(field) => DataType::List(child(field)),
        DataType::LargeList(field) => DataType::LargeList(child(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(child(field), *size),
        DataType::ListView(field) => DataType::ListView(child(field)),
        DataType::LargeListView(field) => DataType::LargeListView(child(field)),
        DataType::Map(field, sorted) => DataType::Map(child(field), *sorted),
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, field)| (id, child(field)))
                .collect(),
            *mode,
        ),
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(spark_arrow_data_type(value)))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(child(run_ends), child(values))
        }
        _ => data_type.clone(),
    }
}

pub fn spark_arrow_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| spark_arrow_field(field))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

/// Remove Spark-incompatible UUID annotations without casting the storage.
/// Metadata-only changes must also work for types such as Union that Arrow
/// cannot cast to an otherwise identical type with different field metadata.
pub fn spark_arrow_array(array: &ArrayRef) -> Result<ArrayRef> {
    let data_type = spark_arrow_data_type(array.data_type());
    if &data_type == array.data_type() {
        return Ok(array.clone());
    }
    Ok(make_array(spark_arrow_array_data(
        array.to_data(),
        data_type,
    )?))
}

fn spark_arrow_array_data(data: ArrayData, data_type: DataType) -> Result<ArrayData> {
    if &data_type == data.data_type() {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .map(|child| {
            spark_arrow_array_data(child.clone(), spark_arrow_data_type(child.data_type()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .data_type(data_type)
        .child_data(children)
        .build()?)
}

pub fn spark_arrow_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = Arc::new(spark_arrow_schema(batch.schema().as_ref()));
    if schema.as_ref() == batch.schema().as_ref() {
        return Ok(batch.clone());
    }
    let columns = batch
        .columns()
        .iter()
        .map(spark_arrow_array)
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

pub fn record_batch_has_views(batch: &RecordBatch) -> bool {
    batch
        .schema()
        .fields()
        .iter()
        .any(|field| data_type_has_views(field.data_type()))
}

fn data_type_has_views(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::ListView(_)
        | DataType::LargeListView(_) => true,

        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => data_type_has_views(field.data_type()),

        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_has_views(field.data_type())),

        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| data_type_has_views(field.data_type())),

        DataType::Dictionary(_, value_type) => data_type_has_views(value_type),

        DataType::RunEndEncoded(_, values) => data_type_has_views(values.data_type()),

        _ => false,
    }
}

pub fn normalize_record_batch(
    batch: &RecordBatch,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> Result<RecordBatch> {
    let schema = Arc::new(normalize_schema(
        batch.schema().as_ref(),
        utf8_and_binary_to_large,
        large_to_utf8_and_binary,
    ));
    if schema.as_ref() == batch.schema().as_ref() {
        Ok(batch.clone())
    } else {
        cast_record_batch_positionally(batch.clone(), schema)
    }
}

pub fn normalize_array(
    array: &ArrayRef,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> Result<ArrayRef> {
    cast_array_positionally_recursively(
        array,
        &normalize_data_type(
            array.data_type(),
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        ),
    )
}

pub fn normalize_schema(
    schema: &Schema,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| {
                normalize_field_with_options(
                    field,
                    utf8_and_binary_to_large,
                    large_to_utf8_and_binary,
                )
            })
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

pub fn normalize_field_with_options(
    field: &FieldRef,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> FieldRef {
    Arc::new(field.as_ref().clone().with_data_type(normalize_data_type(
        field.data_type(),
        utf8_and_binary_to_large,
        large_to_utf8_and_binary,
    )))
}

pub fn normalize_data_type(
    data_type: &DataType,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> DataType {
    match data_type {
        DataType::Binary | DataType::BinaryView if utf8_and_binary_to_large => {
            DataType::LargeBinary
        }
        DataType::Utf8 | DataType::Utf8View if utf8_and_binary_to_large => DataType::LargeUtf8,
        DataType::LargeBinary if large_to_utf8_and_binary => DataType::Binary,
        DataType::LargeUtf8 if large_to_utf8_and_binary => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::Utf8View => DataType::Utf8,
        DataType::List(field) => DataType::List(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::ListView(field) => DataType::List(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            normalize_field_with_options(field, utf8_and_binary_to_large, large_to_utf8_and_binary),
            *size,
        ),
        DataType::LargeList(field) => DataType::LargeList(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::LargeListView(field) => DataType::LargeList(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    normalize_field_with_options(
                        field,
                        utf8_and_binary_to_large,
                        large_to_utf8_and_binary,
                    )
                })
                .collect(),
        ),
        DataType::Dictionary(_, value) => {
            normalize_data_type(value, utf8_and_binary_to_large, large_to_utf8_and_binary)
        }
        DataType::Map(field, sorted) => DataType::Map(
            normalize_field_with_options(field, utf8_and_binary_to_large, large_to_utf8_and_binary),
            *sorted,
        ),
        DataType::RunEndEncoded(_, values) => normalize_data_type(
            values.data_type(),
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        ),
        _ => data_type.clone(),
    }
}

fn merge_inner_ree_type_metadata(outer: &mut Field, data_type: &DataType) {
    let mut current = data_type;
    loop {
        match current {
            DataType::Dictionary(_, values) => current = values.as_ref(),
            DataType::RunEndEncoded(_, values) => {
                for (k, v) in values.metadata() {
                    if TYPE_METADATA_KEYS.contains(&k.as_str()) && !outer.metadata().contains_key(k)
                    {
                        outer.metadata_mut().insert(k.clone(), v.clone());
                    }
                }
                current = values.data_type();
            }
            _ => break,
        }
    }
}

/// Options controlling outbound PySpark Arrow IPC / PyArrow wire normalization.
///
/// - Spark Connect (`df._to_table()` / `df.toArrow()`): tags `TIMESTAMP_LTZ` with a
///   PyArrow-compatible label derived from `spark.sql.session.timeZone` (matching JVM Spark
///   `ArrowUtils.toArrowType`) and honors `spark.sql.execution.arrow.useLargeVarTypes`.
/// - Python UDF / UDTF / Pandas UDF bridges: normalizes var-width string/binary types according to
///   `large_var_types`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PySparkWireOptions {
    pub timestamp_tz: Arc<str>,
    pub utf8_and_binary_to_large: bool,
    pub large_to_utf8_and_binary: bool,
}

impl PySparkWireOptions {
    /// Converts a Spark session timezone string into a PyArrow-compatible timezone label
    /// (resolving `SHORT_IDS` like `"IST"` -> `"Asia/Kolkata"`, falling back to `"UTC"` for
    /// `SystemV/*` or sub-minute fixed offsets that PyArrow cannot parse directly).
    pub fn pyarrow_session_tz_label(session_tz: &str) -> Arc<str> {
        let label = SparkTimeZone::parse(session_tz)
            .ok()
            .and_then(|tz| tz.pyarrow_tz_label(session_tz));
        match label.as_deref() {
            None | Some("UTC") => Arc::clone(utc_tz()),
            Some(other) => Arc::from(other),
        }
    }

    pub fn spark_connect(session_tz: &str, use_large_var_types: bool) -> Self {
        Self {
            timestamp_tz: Self::pyarrow_session_tz_label(session_tz),
            utf8_and_binary_to_large: use_large_var_types,
            large_to_utf8_and_binary: false,
        }
    }

    pub fn python_udf(large_var_types: bool) -> Self {
        Self {
            timestamp_tz: Arc::clone(utc_tz()),
            utf8_and_binary_to_large: large_var_types,
            large_to_utf8_and_binary: !large_var_types,
        }
    }

    pub fn python_udf_with_session_tz(session_tz: &str, large_var_types: bool) -> Self {
        Self {
            timestamp_tz: Self::pyarrow_session_tz_label(session_tz),
            utf8_and_binary_to_large: large_var_types,
            large_to_utf8_and_binary: !large_var_types,
        }
    }
}

fn field_matches_pyspark_wire(field: &Field, options: &PySparkWireOptions) -> bool {
    if field.extension_type_name() == Some(UUID_EXTENSION_NAME) {
        return false;
    }
    if !field.is_nullable() && unpacked_values_nullable(field.data_type()) {
        return false;
    }
    if matches!(field.data_type(), DataType::Time64(TimeUnit::Nanosecond))
        && !field
            .metadata()
            .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
    {
        return false;
    }
    data_type_matches_pyspark_wire(field.data_type(), options)
}

fn data_type_matches_pyspark_wire(data_type: &DataType, options: &PySparkWireOptions) -> bool {
    match data_type {
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Dictionary(_, _)
        | DataType::RunEndEncoded(_, _)
        | DataType::Float16
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(TimeUnit::Microsecond)
        | DataType::Interval(IntervalUnit::DayTime) => false,
        DataType::Binary | DataType::Utf8 if options.utf8_and_binary_to_large => false,
        DataType::LargeBinary | DataType::LargeUtf8 if options.large_to_utf8_and_binary => false,
        DataType::Time64(TimeUnit::Nanosecond) => true,
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => {
            tz.as_ref() == options.timestamp_tz.as_ref()
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => true,
        DataType::Timestamp(_, _) => false,
        DataType::Duration(TimeUnit::Microsecond) => true,
        DataType::Duration(_) => false,
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            field_matches_pyspark_wire(field, options)
        }
        DataType::Map(entries, _) => {
            !entries.is_nullable()
                && match entries.data_type() {
                    DataType::Struct(fields) => fields.iter().enumerate().all(|(idx, f)| {
                        if idx == 0 {
                            !f.is_nullable()
                                && f.extension_type_name() != Some(UUID_EXTENSION_NAME)
                                && (!matches!(
                                    f.data_type(),
                                    DataType::Time64(TimeUnit::Nanosecond)
                                ) || f
                                    .metadata()
                                    .contains_key(SPARK_TIME_PRECISION_METADATA_KEY))
                                && data_type_matches_pyspark_wire(f.data_type(), options)
                        } else {
                            field_matches_pyspark_wire(f, options)
                        }
                    }),
                    other => data_type_matches_pyspark_wire(other, options),
                }
        }
        DataType::Struct(fields) => fields
            .iter()
            .all(|f| field_matches_pyspark_wire(f, options)),
        DataType::Union(fields, _) => fields
            .iter()
            .all(|(_, f)| field_matches_pyspark_wire(f, options)),
        _ => true,
    }
}

pub fn pyspark_wire_field(field: &Field, options: &PySparkWireOptions) -> Field {
    let nullable = field.is_nullable() || unpacked_values_nullable(field.data_type());
    let src_time_precision = field_time_precision(field);
    let mut out = field
        .clone()
        .with_nullable(nullable)
        .with_data_type(pyspark_wire_data_type(field.data_type(), options));
    merge_inner_ree_type_metadata(&mut out, field.data_type());
    if let Some(precision) = src_time_precision
        && matches!(out.data_type(), DataType::Time64(TimeUnit::Nanosecond))
    {
        // Spark 4.3 `ArrowUtils.toArrowField` always writes `SPARK::time::precision` on
        // `Time64(Nanosecond)`, and `fromArrowField` defaults untagged `Time64(Nanosecond)`
        // to `TimeType(6)`, so stamp all precisions `0..=9` explicitly on the wire.
        out.metadata_mut().remove("sail:time_precision");
        out.metadata_mut().insert(
            SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
            precision.to_string(),
        );
    }
    if out.extension_type_name() == Some(UUID_EXTENSION_NAME) {
        out.metadata_mut().remove(EXTENSION_TYPE_NAME_KEY);
        out.metadata_mut().remove(EXTENSION_TYPE_METADATA_KEY);
    }
    out
}

pub fn pyspark_wire_data_type(data_type: &DataType, options: &PySparkWireOptions) -> DataType {
    match data_type {
        DataType::Binary | DataType::BinaryView if options.utf8_and_binary_to_large => {
            DataType::LargeBinary
        }
        DataType::Utf8 | DataType::Utf8View if options.utf8_and_binary_to_large => {
            DataType::LargeUtf8
        }
        DataType::LargeBinary if options.large_to_utf8_and_binary => DataType::Binary,
        DataType::LargeUtf8 if options.large_to_utf8_and_binary => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::Utf8View => DataType::Utf8,
        DataType::Float16 => DataType::Float32,
        DataType::Date64 => DataType::Date32,
        DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => {
            DataType::Time64(TimeUnit::Nanosecond)
        }
        DataType::Timestamp(_, Some(_)) => DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::clone(&options.timestamp_tz)),
        ),
        DataType::Timestamp(_, None) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) => {
            DataType::Duration(TimeUnit::Microsecond)
        }
        DataType::List(field) | DataType::ListView(field) => {
            DataType::List(Arc::new(pyspark_wire_field(field, options)))
        }
        DataType::LargeList(field) | DataType::LargeListView(field) => {
            DataType::LargeList(Arc::new(pyspark_wire_field(field, options)))
        }
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(Arc::new(pyspark_wire_field(field, options)), *size)
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(pyspark_wire_field(f, options)))
                .collect(),
        ),
        DataType::Dictionary(_, value) => pyspark_wire_data_type(value, options),
        DataType::RunEndEncoded(_, values) => pyspark_wire_data_type(values.data_type(), options),
        DataType::Map(entries, sorted) => {
            let entries_type = match entries.data_type() {
                DataType::Struct(fields) => DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(index, field)| {
                            if index == 0 {
                                Arc::new(pyspark_wire_field(field, options).with_nullable(false))
                            } else {
                                Arc::new(pyspark_wire_field(field, options))
                            }
                        })
                        .collect(),
                ),
                other => pyspark_wire_data_type(other, options),
            };
            DataType::Map(
                Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(entries_type)
                        .with_nullable(false),
                ),
                *sorted,
            )
        }
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, f)| (id, Arc::new(pyspark_wire_field(f, options))))
                .collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

pub fn pyspark_wire_schema(schema: &Schema, options: &PySparkWireOptions) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|f| pyspark_wire_field(f, options))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

pub fn pyspark_wire_array(array: &ArrayRef, options: &PySparkWireOptions) -> Result<ArrayRef> {
    if !matches!(array.data_type(), DataType::Time64(TimeUnit::Nanosecond))
        && data_type_matches_pyspark_wire(array.data_type(), options)
    {
        return Ok(Arc::clone(array));
    }
    let stub_field = Field::new("item", array.data_type().clone(), true);
    let target_field = pyspark_wire_field(&stub_field, options);
    pyspark_wire_array_with_field(array, &stub_field, &target_field)
}

fn pyspark_wire_array_with_field(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
) -> Result<ArrayRef> {
    if array.data_type() == target_field.data_type() {
        return Ok(Arc::clone(array));
    }
    if can_relabel_zero_copy_allowing_uuid_strip(array.data_type(), target_field.data_type()) {
        return relabel_array(array, target_field.data_type());
    }
    let cast_options = CastOptions {
        safe: false,
        ..Default::default()
    };
    transform_arrow_array_with_fields(
        array,
        source_field,
        target_field,
        None,
        &cast_options,
        true,
        &mut |arr, _sf, tf, active_mask| {
            if can_relabel_zero_copy_allowing_uuid_strip(arr.data_type(), tf.data_type()) {
                return Ok(Some(relabel_array(arr, tf.data_type())?));
            }
            if matches!(arr.data_type(), DataType::Interval(IntervalUnit::DayTime))
                && matches!(tf.data_type(), DataType::Duration(TimeUnit::Microsecond))
            {
                let masked_holder;
                let leaf = if let Some(active) = active_mask
                    && active.null_count() > 0
                {
                    masked_holder = mask_inactive_slots(arr, active)?;
                    &masked_holder
                } else {
                    arr
                };
                let prim = leaf
                    .as_primitive_opt::<IntervalDayTimeType>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast IntervalDayTimeArray".to_string(),
                        )
                    })?;
                let out: PrimitiveArray<DurationMicrosecondType> = prim.try_unary(|dt| {
                    i64::from(dt.days)
                        .checked_mul(MICROS_PER_DAY)
                        .and_then(|d| {
                            i64::from(dt.milliseconds)
                                .checked_mul(MICROS_PER_MILLI)
                                .and_then(|m| d.checked_add(m))
                        })
                        .ok_or_else(|| {
                            ArrowError::ArithmeticOverflow(
                                "[INTERVAL_ARITHMETIC_OVERFLOW] Interval(DayTime) overflows Duration(Microsecond)"
                                    .to_string(),
                            )
                        })
                })?;
                return Ok(Some(Arc::new(out)));
            }
            Ok(None)
        },
    )
}

/// Converts `batch` into PySpark's Arrow IPC / PyArrow wire representation, returning
/// `Cow::Borrowed(batch)` with zero allocations when all schema fields already match.
pub fn pyspark_wire_record_batch<'a>(
    batch: &'a RecordBatch,
    options: &PySparkWireOptions,
) -> Result<Cow<'a, RecordBatch>> {
    if batch
        .schema()
        .fields()
        .iter()
        .all(|f| field_matches_pyspark_wire(f, options))
    {
        return Ok(Cow::Borrowed(batch));
    }
    let src_schema = batch.schema();
    let schema = Arc::new(pyspark_wire_schema(src_schema.as_ref(), options));
    let columns = batch
        .columns()
        .iter()
        .zip(src_schema.fields().iter())
        .zip(schema.fields().iter())
        .map(|((col, sf), tf)| pyspark_wire_array_with_field(col, sf, tf))
        .collect::<Result<Vec<_>>>()?;
    Ok(Cow::Owned(RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?))
}

/// Normalizes an inbound PySpark Arrow IPC [`Field`], converting `Time64(Nanosecond)` tagged
/// with `"SPARK::time::precision" = p` (`0..=6`) back to Sail's 2-tier `Time64(Microsecond)`
/// representation (`field_with_time_precision`) while leaving untagged foreign Arrow
/// `Time64(Nanosecond)` columns untouched at precision `9`.
pub fn inbound_pyspark_field(field: &Field) -> Field {
    let child = |f: &FieldRef| Arc::new(inbound_pyspark_field(f));
    let new_dt = match field.data_type() {
        DataType::Time64(TimeUnit::Nanosecond) => {
            let explicit_p = field
                .metadata()
                .get(SPARK_TIME_PRECISION_METADATA_KEY)
                .or_else(|| field.metadata().get("sail:time_precision"))
                .and_then(|s| s.parse::<u8>().ok());
            match explicit_p {
                Some(p @ 0..=6) => {
                    let base = field
                        .clone()
                        .with_data_type(DataType::Time64(TimeUnit::Microsecond));
                    return field_with_time_precision(base, p);
                }
                Some(p @ 7..=9) => {
                    return field_with_time_precision(field.clone(), p);
                }
                _ => DataType::Time64(TimeUnit::Nanosecond),
            }
        }
        DataType::List(f) => DataType::List(child(f)),
        DataType::LargeList(f) => DataType::LargeList(child(f)),
        DataType::FixedSizeList(f, size) => DataType::FixedSizeList(child(f), *size),
        DataType::ListView(f) => DataType::ListView(child(f)),
        DataType::LargeListView(f) => DataType::LargeListView(child(f)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(child).collect()),
        DataType::Map(entries, sorted) => DataType::Map(child(entries), *sorted),
        DataType::Union(fields, mode) => {
            DataType::Union(fields.iter().map(|(id, f)| (id, child(f))).collect(), *mode)
        }
        DataType::Dictionary(k, v) => {
            let inner = Field::new("value", v.as_ref().clone(), field.is_nullable())
                .with_metadata(field.metadata().clone());
            let mapped = inbound_pyspark_field(&inner);
            let mut out = field.clone().with_data_type(DataType::Dictionary(
                Box::new(k.as_ref().clone()),
                Box::new(mapped.data_type().clone()),
            ));
            if mapped.metadata() != field.metadata() {
                out = out.with_metadata(mapped.metadata().clone());
            }
            return out;
        }
        DataType::RunEndEncoded(re, v) => DataType::RunEndEncoded(Arc::clone(re), child(v)),
        other => other.clone(),
    };
    field.clone().with_data_type(new_dt)
}

pub fn inbound_pyspark_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|f| inbound_pyspark_field(f))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

pub fn inbound_pyspark_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let target_schema = Arc::new(inbound_pyspark_schema(batch.schema().as_ref()));
    if target_schema.as_ref() == batch.schema().as_ref() {
        return Ok(batch.clone());
    }
    let cast_options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = batch
        .columns()
        .iter()
        .zip(batch.schema().fields().iter())
        .zip(target_schema.fields().iter())
        .map(|((col, sf), tf)| {
            if sf.as_ref() == tf.as_ref() {
                return Ok(Arc::clone(col));
            }
            transform_arrow_array_with_fields(
                col,
                sf,
                tf,
                None,
                &cast_options,
                false,
                &mut |arr, _, leaf_tf, _| {
                    if matches!(
                        (arr.data_type(), leaf_tf.data_type()),
                        (
                            DataType::Time64(TimeUnit::Nanosecond),
                            DataType::Time64(TimeUnit::Microsecond),
                        )
                    ) {
                        let prim =
                            arr.as_primitive_opt::<Time64NanosecondType>()
                                .ok_or_else(|| {
                                    DataFusionError::Internal(
                                        "Failed to downcast Time64NanosecondArray".to_string(),
                                    )
                                })?;
                        let out: PrimitiveArray<Time64MicrosecondType> =
                            prim.unary(|ns| ns.div_euclid(NANOS_PER_MICRO));
                        return Ok(Some(Arc::new(out)));
                    }
                    Ok(None)
                },
            )
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        target_schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/bdd86f1da39949d09e915ca46c95f32a253689db/datafusion/datasource-parquet/src/file_format.rs#L247-L368
/// Clears all metadata (Schema level and field level) on an iterator
/// of Schemas, except for the extension type of the fields, which is part
/// of the type of a field.
pub fn clear_metadata(schemas: impl IntoIterator<Item = Schema>) -> impl Iterator<Item = Schema> {
    schemas.into_iter().map(|schema| {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let metadata = field
                    .metadata()
                    .iter()
                    .filter(|(key, _)| {
                        key.as_str() == EXTENSION_TYPE_NAME_KEY
                            || key.as_str() == EXTENSION_TYPE_METADATA_KEY
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect::<Metadata>();
                field.as_ref().clone().with_metadata(metadata)
            })
            .collect::<Fields>();
        Schema::new(fields)
    })
}

/// Widen fields missing from some of their containing schemas. An absent parent
/// produces a null parent, not a null value for each required child, so children
/// are compared only across files in which their parent exists.
pub fn mark_partially_present_fields_nullable(schema: Schema, sources: &[Schema]) -> Schema {
    if sources.len() <= 1
        || sources[1..]
            .iter()
            .all(|source| source.fields() == sources[0].fields())
    {
        return schema;
    }
    let fields = widen_fields(
        schema.fields(),
        &sources.iter().map(Schema::fields).collect::<Vec<_>>(),
    );
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn widen_fields(fields: &Fields, sources: &[&Fields]) -> Fields {
    if !sources.is_empty()
        && fields == sources[0]
        && sources[1..].iter().all(|source| *source == sources[0])
    {
        return fields.clone();
    }

    let mut present: HashMap<&str, Vec<&FieldRef>> = HashMap::new();
    for source in sources {
        for field in *source {
            present.entry(field.name()).or_default().push(field);
        }
    }
    fields
        .iter()
        .map(|field| {
            let occurrences = present
                .get(field.name().as_str())
                .map(Vec::as_slice)
                .unwrap_or_default();
            let missing = occurrences.is_empty() || occurrences.len() < sources.len();
            widen_field(field, occurrences, missing)
        })
        .collect()
}

fn widen_field(field: &FieldRef, sources: &[&FieldRef], missing: bool) -> FieldRef {
    let source_types = sources.iter().map(|f| f.data_type()).collect::<Vec<_>>();
    let data_type = widen_nested_type(field.data_type(), &source_types);
    let nullable = field.is_nullable() || missing;
    if &data_type == field.data_type() && nullable == field.is_nullable() {
        Arc::clone(field)
    } else {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable),
        )
    }
}

fn widen_nested_type(data_type: &DataType, sources: &[&DataType]) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let sources = sources
                .iter()
                .filter_map(|t| match t {
                    DataType::Struct(fields) => Some(fields),
                    _ => None,
                })
                .collect::<Vec<_>>();
            DataType::Struct(widen_fields(fields, &sources))
        }
        DataType::List(field) | DataType::LargeList(field) => {
            let sources = sources
                .iter()
                .filter_map(|t| match t {
                    DataType::List(f) | DataType::LargeList(f) => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let field = widen_field(field, &sources, false);
            if matches!(data_type, DataType::List(_)) {
                DataType::List(field)
            } else {
                DataType::LargeList(field)
            }
        }
        // Parquet cannot represent unions. Arrow requires exact type equality
        // for ListView, LargeListView, FixedSizeList, Map, Dictionary, and
        // RunEndEncoded, so nested evolution in those types is rejected earlier.
        _ => data_type.clone(),
    }
}
// SPDX-SnippetEnd

#[cfg(test)]
mod tests {
    use arrow_schema::extension::Uuid;
    use datafusion::arrow::array::{
        AsArray, FixedSizeBinaryBuilder, Int32Array, ListArray, StructArray, UnionArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::UnionMode;

    use super::*;
    use crate::uuid::is_uuid_field;

    #[test]
    fn spark_arrow_metadata_is_uuid_only_and_recursive() {
        let metadata = arrow_schema::Metadata::new().with("custom", "retained");
        let storage = Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(metadata);
        let mut uuid = storage.clone().with_extension_type(Uuid);
        uuid.metadata_mut()
            .insert(EXTENSION_TYPE_METADATA_KEY, String::new());
        assert_eq!(spark_arrow_field(&uuid), storage);
        assert!(is_uuid_field(&uuid));
        for name in ["other.extension", "uuid"] {
            let mut other = storage.clone();
            other.metadata_mut().insert(EXTENSION_TYPE_NAME_KEY, name);
            other
                .metadata_mut()
                .insert(EXTENSION_TYPE_METADATA_KEY, "parameters");
            assert_eq!(spark_arrow_field(&other), other);
        }
        assert_eq!(spark_arrow_field(&storage), storage);

        let containers: &[fn(FieldRef) -> DataType] = &[
            DataType::List,
            DataType::LargeList,
            DataType::ListView,
            DataType::LargeListView,
            |field| DataType::FixedSizeList(field, 2),
            |field| DataType::Struct(vec![field].into()),
            |field| {
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![Arc::new(Field::new("key", DataType::Utf8, false)), field].into(),
                        ),
                        false,
                    )),
                    true,
                )
            },
            |field| DataType::Union([(7, field)].into_iter().collect(), UnionMode::Dense),
            |field| {
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::List(field)))
            },
            |field| {
                DataType::RunEndEncoded(Arc::new(Field::new("ends", DataType::Int32, false)), field)
            },
        ];
        for container in containers {
            let field = Field::new("nested", container(Arc::new(uuid.clone())), false);
            let expected = field
                .clone()
                .with_data_type(container(Arc::new(storage.clone())));
            let schema =
                Schema::new_with_metadata(vec![uuid.clone(), field], storage.metadata().clone());
            let original = schema.clone();
            assert_eq!(
                spark_arrow_schema(&schema),
                Schema::new_with_metadata(
                    vec![storage.clone(), expected],
                    storage.metadata().clone(),
                )
            );
            assert_eq!(schema, original);
            assert!(is_uuid_field(schema.field(0)));
        }
    }

    #[test]
    fn spark_arrow_array_retains_nested_storage_and_internal_identity() -> Result<()> {
        let uuid = Arc::new(
            Field::new("u", DataType::FixedSizeBinary(16), true).with_extension_type(Uuid),
        );
        let mut builder = FixedSizeBinaryBuilder::new(16);
        builder.append_value([1; 16])?;
        builder.append_null();
        let values: ArrayRef = Arc::new(builder.finish());
        let children = Arc::new(StructArray::try_new(
            vec![uuid.clone()].into(),
            vec![values.clone()],
            None,
        )?);
        let element = Arc::new(Field::new("item", children.data_type().clone(), true));
        let array: ArrayRef = Arc::new(ListArray::try_new(
            element,
            OffsetBuffer::from_lengths([2, 0]),
            children,
            Some(vec![true, false].into()),
        )?);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            array.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![array.clone()])?;
        let output = spark_arrow_record_batch(&batch)?;
        let converted = spark_arrow_array(&array)?;
        assert_eq!(output.column(0), &converted);
        let list = converted.as_list::<i32>();
        assert_eq!(list.offsets(), array.as_list::<i32>().offsets());
        assert_eq!(list.nulls(), array.nulls());
        let child = list.values().as_struct();
        assert!(!is_uuid_field(&child.fields()[0]));
        assert_same_storage(&array.to_data(), &converted.to_data());
        assert!(Arc::ptr_eq(&converted, &spark_arrow_array(&converted)?));
        assert!(is_uuid_field(
            &array.as_list::<i32>().values().as_struct().fields()[0]
        ));
        assert_eq!(batch.schema(), schema);
        assert_eq!(batch.column(0).data_type(), array.data_type());
        Ok(())
    }

    fn assert_same_storage(input: &ArrayData, output: &ArrayData) {
        assert_eq!(input.len(), output.len());
        assert_eq!(input.offset(), output.offset());
        assert_eq!(input.nulls(), output.nulls());
        if let (Some(input), Some(output)) = (input.nulls(), output.nulls()) {
            assert_eq!(input.offset(), output.offset());
            assert_eq!(input.buffer().as_ptr(), output.buffer().as_ptr());
        }
        assert_eq!(input.buffers().len(), output.buffers().len());
        for (input, output) in input.buffers().iter().zip(output.buffers()) {
            assert_eq!(input, output);
            assert_eq!(input.as_ptr(), output.as_ptr());
        }
        assert_eq!(input.child_data().len(), output.child_data().len());
        for (input, output) in input.child_data().iter().zip(output.child_data()) {
            assert_same_storage(input, output);
        }
    }

    #[test]
    fn spark_arrow_union_preserves_dense_and_sparse_storage() -> Result<()> {
        let uuid = Arc::new(
            Field::new("u", DataType::FixedSizeBinary(16), true).with_extension_type(Uuid),
        );
        let integer = Arc::new(Field::new("i", DataType::Int32, false));
        let mut builder = FixedSizeBinaryBuilder::new(16);
        builder.append_value([0; 16])?;
        builder.append_value([1; 16])?;
        builder.append_null();
        builder.append_value([3; 16])?;
        let values: ArrayRef = Arc::new(builder.finish());
        for offsets in [None, Some(vec![0, 1, 2, 3].into())] {
            let array: ArrayRef = Arc::new(UnionArray::try_new(
                [(7, uuid.clone()), (3, integer.clone())]
                    .into_iter()
                    .collect(),
                vec![7, 3, 7, 7].into(),
                offsets,
                vec![
                    values.clone(),
                    Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
                ],
            )?);
            for array in [array.clone(), array.slice(1, 3), array.slice(4, 0)] {
                let input_data = array.to_data();
                let converted = spark_arrow_array(&normalize_array(&array, false, true)?)?;
                converted.to_data().validate_full()?;
                assert_eq!(
                    converted.data_type(),
                    &spark_arrow_data_type(array.data_type())
                );
                assert_ne!(converted.data_type(), array.data_type());
                assert_eq!(converted.logical_nulls(), array.logical_nulls());
                assert_same_storage(&input_data, &converted.to_data());
                assert_eq!(array.to_data(), input_data);
                assert!(Arc::ptr_eq(&converted, &spark_arrow_array(&converted)?));

                let schema = Arc::new(Schema::new(vec![Field::new(
                    "union",
                    array.data_type().clone(),
                    true,
                )]));
                let batch = RecordBatch::try_new(schema.clone(), vec![array.clone()])?;
                let output =
                    spark_arrow_record_batch(&normalize_record_batch(&batch, false, true)?)?;
                assert_eq!(output.schema().as_ref(), &spark_arrow_schema(&schema));
                assert_eq!(output.column(0), &converted);
                assert_same_storage(&input_data, &output.column(0).to_data());
                assert_eq!(batch.schema(), schema);
                let unchanged = spark_arrow_record_batch(&output)?;
                assert!(Arc::ptr_eq(&unchanged.schema(), &output.schema()));
                assert!(Arc::ptr_eq(unchanged.column(0), output.column(0)));
            }
        }
        Ok(())
    }

    #[test]
    fn spark_arrow_record_batch_retains_zero_column_rows() -> Result<()> {
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(3)),
        )?;
        let output = spark_arrow_record_batch(&batch)?;
        assert_eq!(output.num_rows(), 3);
        assert_eq!(output.num_columns(), 0);
        assert!(Arc::ptr_eq(&output.schema(), &schema));

        let connect_opts = PySparkWireOptions::spark_connect("America/Los_Angeles", false);
        assert_eq!(connect_opts.timestamp_tz.as_ref(), "America/Los_Angeles");
        let ist_opts = PySparkWireOptions::spark_connect("IST", true);
        assert_eq!(ist_opts.timestamp_tz.as_ref(), "Asia/Kolkata");
        assert!(ist_opts.utf8_and_binary_to_large);
        let wire_zero = pyspark_wire_record_batch(&batch, &connect_opts)?;
        assert!(matches!(wire_zero, Cow::Borrowed(_)));
        assert_eq!(wire_zero.num_rows(), 3);
        assert_eq!(wire_zero.num_columns(), 0);
        Ok(())
    }

    #[test]
    fn nullable_query_schema_covers_all_arrow_types_and_preserves_invariants() {
        let custom_meta = Metadata::new().with("k", "v");
        let schema_meta = Metadata::new().with("schema_key", "schema_val");
        let variant_storage = DataType::Struct(
            vec![
                crate::variant::variant_metadata_field(DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let variant_ext_storage = DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );

        let build_schema = |nullable: bool| {
            let leaf = Arc::new(
                Field::new("leaf", DataType::Int32, nullable).with_metadata(custom_meta.clone()),
            );
            // Invariants stay `false` regardless of `nullable`:
            // - Map entries struct & key field
            // - RunEndEncoded run_ends field
            // - Extension / Variant internal storage fields
            let map_field = Field::new(
                "m",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Arc::new(Field::new(
                                    "key",
                                    DataType::Struct(vec![Arc::clone(&leaf)].into()),
                                    false,
                                )),
                                Arc::new(Field::new(
                                    "value",
                                    DataType::List(Arc::clone(&leaf)),
                                    nullable,
                                )),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    true,
                ),
                nullable,
            );
            let ree_field = Field::new(
                "ree",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("ends", DataType::Int32, false)),
                    Arc::new(Field::new(
                        "vals",
                        DataType::Struct(vec![Arc::clone(&leaf)].into()),
                        nullable,
                    )),
                ),
                nullable,
            );
            let dict_field = Field::new(
                "dict",
                DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Struct(vec![Arc::clone(&leaf)].into())),
                ),
                nullable,
            );
            let dict_variant_field = Field::new(
                "dict_variant",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(variant_storage.clone())),
                nullable,
            );
            let union_dense = Field::new(
                "ud",
                DataType::Union(
                    [
                        (0, Arc::clone(&leaf)),
                        (
                            2,
                            Arc::new(Field::new(
                                "nested",
                                DataType::List(Arc::clone(&leaf)),
                                nullable,
                            )),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                    UnionMode::Dense,
                ),
                nullable,
            );
            let union_sparse = Field::new(
                "us",
                DataType::Union(
                    [(1, Arc::clone(&leaf))].into_iter().collect(),
                    UnionMode::Sparse,
                ),
                nullable,
            );
            let variant_marked_field = Field::new("v_marked", variant_storage.clone(), nullable);
            let variant_ext_field = Field::new("v_ext", variant_ext_storage.clone(), nullable)
                .with_extension_type(parquet_variant_compute::VariantType);
            let uuid_field =
                Field::new("u", DataType::FixedSizeBinary(16), nullable).with_extension_type(Uuid);

            Schema::new_with_metadata(
                vec![
                    Field::new(
                        "s",
                        DataType::Struct(vec![Arc::clone(&leaf)].into()),
                        nullable,
                    ),
                    Field::new("l", DataType::List(Arc::clone(&leaf)), nullable),
                    Field::new("ll", DataType::LargeList(Arc::clone(&leaf)), nullable),
                    Field::new(
                        "fsl",
                        DataType::FixedSizeList(Arc::clone(&leaf), 3),
                        nullable,
                    ),
                    Field::new("lv", DataType::ListView(Arc::clone(&leaf)), nullable),
                    Field::new("llv", DataType::LargeListView(Arc::clone(&leaf)), nullable),
                    map_field,
                    dict_field,
                    dict_variant_field,
                    ree_field,
                    union_dense,
                    union_sparse,
                    variant_marked_field,
                    variant_ext_field,
                    uuid_field,
                ],
                schema_meta.clone(),
            )
        };

        let input = build_schema(false);
        let expected = build_schema(true);
        let actual = nullable_query_schema(&input);
        assert_eq!(actual, expected);
        // Verify idempotency.
        assert_eq!(nullable_query_schema(&actual), expected);
    }

    #[test]
    fn nullable_query_schema_preserves_spark_udt_storage_and_recurses_normal_metadata() -> Result<()>
    {
        use sail_common::spec::SPARK_METADATA_JSON_KEY;

        let udt_meta = Metadata::new().with(
            SAIL_SPARK_UDT_METADATA_KEY,
            r#"{"pyClass":"pyspark.ml.linalg.VectorUDT"}"#,
        );
        let vector_storage = DataType::Struct(
            vec![
                Field::new("type", DataType::Int8, false),
                Field::new("size", DataType::Int32, true),
                Field::new(
                    "indices",
                    DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
                    true,
                ),
                Field::new(
                    "values",
                    DataType::List(Arc::new(Field::new("item", DataType::Float64, false))),
                    true,
                ),
            ]
            .into(),
        );
        let point_udt_meta = Metadata::new().with(
            SAIL_SPARK_UDT_METADATA_KEY,
            r#"{"pyClass":"pysail.tests.PythonPointUDT"}"#,
        );
        let point_storage = DataType::List(Arc::new(Field::new("item", DataType::Float64, false)));
        let dict_udt_storage =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(vector_storage.clone()));

        let build_schema = |nullable: bool| {
            let vector_field = |name: &str, field_nullable: bool| {
                Arc::new(
                    Field::new(name, vector_storage.clone(), field_nullable)
                        .with_metadata(udt_meta.clone()),
                )
            };
            let point_field = Field::new("pt", point_storage.clone(), nullable)
                .with_metadata(point_udt_meta.clone());
            let dict_udt_field = Field::new("dict_udt", dict_udt_storage.clone(), nullable)
                .with_metadata(udt_meta.clone());

            let vec_ref = vector_field("v", nullable);
            let normal_leaf = Arc::new(Field::new("x", DataType::Int32, nullable));

            // Map with UDT keys (staying non-nullable) and UDT values (widening to nullable).
            let map_udt_kv = Field::new(
                "map_udt_kv",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![vector_field("key", false), vector_field("value", nullable)]
                                .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                nullable,
            );
            // Map whose key is a normal Struct containing a UDT field: key stays non-nullable,
            // inner UDT field becomes nullable with its internal storage intact.
            let map_struct_udt_key = Field::new(
                "map_struct_udt_key",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Arc::new(Field::new(
                                    "key",
                                    DataType::Struct(vec![Arc::clone(&vec_ref)].into()),
                                    false,
                                )),
                                Arc::new(Field::new("value", DataType::Int32, nullable)),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                nullable,
            );

            // Control case: normal Struct carrying SPARK::metadata::json comment must still recurse.
            let commented_struct = Field::new(
                "commented",
                DataType::Struct(vec![Field::new("a", DataType::Int32, nullable)].into()),
                nullable,
            )
            .with_metadata(
                Metadata::new().with(SPARK_METADATA_JSON_KEY, r#"{"comment":"normal struct"}"#),
            );

            Schema::new(vec![
                (*vec_ref).clone(),
                point_field,
                dict_udt_field,
                Field::new(
                    "s_udt",
                    DataType::Struct(vec![Arc::clone(&vec_ref), Arc::clone(&normal_leaf)].into()),
                    nullable,
                ),
                Field::new("l_udt", DataType::List(Arc::clone(&vec_ref)), nullable),
                Field::new(
                    "ll_udt",
                    DataType::LargeList(Arc::clone(&vec_ref)),
                    nullable,
                ),
                Field::new(
                    "fsl_udt",
                    DataType::FixedSizeList(Arc::clone(&vec_ref), 2),
                    nullable,
                ),
                Field::new("lv_udt", DataType::ListView(Arc::clone(&vec_ref)), nullable),
                Field::new(
                    "llv_udt",
                    DataType::LargeListView(Arc::clone(&vec_ref)),
                    nullable,
                ),
                map_udt_kv,
                map_struct_udt_key,
                Field::new(
                    "union_dense_udt",
                    DataType::Union(
                        [(0, Arc::clone(&vec_ref)), (1, Arc::clone(&normal_leaf))]
                            .into_iter()
                            .collect(),
                        UnionMode::Dense,
                    ),
                    nullable,
                ),
                Field::new(
                    "union_sparse_udt",
                    DataType::Union(
                        [(0, Arc::clone(&vec_ref))].into_iter().collect(),
                        UnionMode::Sparse,
                    ),
                    nullable,
                ),
                Field::new(
                    "ree_udt",
                    DataType::RunEndEncoded(
                        Arc::new(Field::new("run_ends", DataType::Int32, false)),
                        Arc::clone(&vec_ref),
                    ),
                    nullable,
                ),
                Field::new(
                    "dict_struct_udt",
                    DataType::Dictionary(
                        Box::new(DataType::Int32),
                        Box::new(DataType::Struct(
                            vec![Arc::clone(&vec_ref), Arc::clone(&normal_leaf)].into(),
                        )),
                    ),
                    nullable,
                ),
                commented_struct,
            ])
        };

        let input = build_schema(false);
        let expected = build_schema(true);
        let actual = nullable_query_schema(&input);
        assert_eq!(actual, expected);
        assert_eq!(nullable_query_schema(&actual), expected);

        // Explicitly confirm the normal commented struct widened its inner field.
        let commented = actual.field_with_name("commented")?;
        assert!(commented.is_nullable());
        assert_eq!(
            commented.data_type(),
            &DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into())
        );
        Ok(())
    }
}
