// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, FixedSizeListArray, GenericListArray,
    GenericListViewArray, Int32Array, MapArray, OffsetSizeTrait, PrimitiveArray, RecordBatch,
    RecordBatchOptions, RunArray, StructArray, UnionArray, downcast_dictionary_array, make_array,
    new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, Fields, Int16Type, Int32Type,
    Int64Type, IntervalDayTimeType, IntervalUnit, Metadata, RunEndIndexType, Schema,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use sail_common::spec::SAIL_SPARK_UDT_METADATA_KEY;

use crate::array::record_batch::{
    cast_array_positionally_recursively, cast_record_batch_positionally,
};
use crate::data_type::unpacked_values_nullable;
use crate::metadata::{SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY, TYPE_METADATA_KEYS};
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

pub fn normalize_field_with_options(
    field: &FieldRef,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> FieldRef {
    let nullable = field.is_nullable() || unpacked_values_nullable(field.data_type());
    let mut out = field
        .as_ref()
        .clone()
        .with_nullable(nullable)
        .with_data_type(normalize_data_type(
            field.data_type(),
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        ));
    merge_inner_ree_type_metadata(&mut out, field.data_type());
    Arc::new(out)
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
        DataType::Map(entries, sorted) => {
            let entries_type = match entries.data_type() {
                DataType::Struct(fields) => DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(index, field)| {
                            if index == 0 {
                                // Arrow MapArray requires non-nullable keys (index 0).
                                let mut key_field =
                                    field.as_ref().clone().with_data_type(normalize_data_type(
                                        field.data_type(),
                                        utf8_and_binary_to_large,
                                        large_to_utf8_and_binary,
                                    ));
                                merge_inner_ree_type_metadata(&mut key_field, field.data_type());
                                Arc::new(key_field.with_nullable(false))
                            } else {
                                normalize_field_with_options(
                                    field,
                                    utf8_and_binary_to_large,
                                    large_to_utf8_and_binary,
                                )
                            }
                        })
                        .collect(),
                ),
                other => {
                    normalize_data_type(other, utf8_and_binary_to_large, large_to_utf8_and_binary)
                }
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
        DataType::RunEndEncoded(_, values) => normalize_data_type(
            values.data_type(),
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        ),
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, field)| {
                    (
                        id,
                        normalize_field_with_options(
                            field,
                            utf8_and_binary_to_large,
                            large_to_utf8_and_binary,
                        ),
                    )
                })
                .collect(),
            *mode,
        ),
        _ => data_type.clone(),
    }
}

fn clear_field_metadata_recursively(field: &Field) -> Field {
    let metadata = field
        .metadata()
        .iter()
        .filter(|(key, _)| {
            matches!(
                key.as_str(),
                EXTENSION_TYPE_NAME_KEY
                    | EXTENSION_TYPE_METADATA_KEY
                    | SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY
            )
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<Metadata>();
    let child = |f: &FieldRef| Arc::new(clear_field_metadata_recursively(f));
    let data_type = match field.data_type() {
        DataType::List(f) => DataType::List(child(f)),
        DataType::LargeList(f) => DataType::LargeList(child(f)),
        DataType::FixedSizeList(f, size) => DataType::FixedSizeList(child(f), *size),
        DataType::ListView(f) => DataType::ListView(child(f)),
        DataType::LargeListView(f) => DataType::LargeListView(child(f)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(child).collect()),
        DataType::Map(entries, sorted) => DataType::Map(child(entries), *sorted),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(child(run_ends), child(values))
        }
        DataType::Union(fields, mode) => {
            DataType::Union(fields.iter().map(|(id, f)| (id, child(f))).collect(), *mode)
        }
        other => other.clone(),
    };
    field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/bdd86f1da39949d09e915ca46c95f32a253689db/datafusion/datasource-parquet/src/file_format.rs#L247-L368
/// Clears all metadata (Schema level and field level) on an iterator
/// of Schemas, except for the extension type and Parquet nanosecond timestamp marker
/// of the fields, which are part of the type identity of a field.
pub fn clear_metadata(schemas: impl IntoIterator<Item = Schema>) -> impl Iterator<Item = Schema> {
    schemas.into_iter().map(|schema| {
        let fields = schema
            .fields()
            .iter()
            .map(|field| clear_field_metadata_recursively(field))
            .collect::<Fields>();
        Schema::new(fields)
    })
}

/// Options controlling outbound PySpark Arrow IPC / PyArrow wire normalization.
#[derive(Clone, Debug)]
pub struct PySparkWireOptions {
    pub tz: Arc<str>,
    pub utf8_and_binary_to_large: bool,
    pub large_to_utf8_and_binary: bool,
}

impl PySparkWireOptions {
    pub fn connect(tz: Arc<str>) -> Self {
        Self {
            tz,
            utf8_and_binary_to_large: false,
            large_to_utf8_and_binary: false,
        }
    }

    pub fn python_udf(tz: Arc<str>, large_var_types: bool) -> Self {
        Self {
            tz,
            utf8_and_binary_to_large: large_var_types,
            large_to_utf8_and_binary: !large_var_types,
        }
    }
}

pub fn field_matches_pyspark_wire(field: &Field, options: &PySparkWireOptions) -> bool {
    if field.extension_type_name() == Some(UUID_EXTENSION_NAME) {
        return false;
    }
    data_type_matches_pyspark_wire(field.data_type(), options)
}

pub fn data_type_matches_pyspark_wire(data_type: &DataType, options: &PySparkWireOptions) -> bool {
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
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => tz.as_ref() == options.tz.as_ref(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => true,
        DataType::Timestamp(_, _) => false,
        DataType::Duration(TimeUnit::Microsecond) => true,
        DataType::Duration(_) => false,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => field_matches_pyspark_wire(field, options),
        DataType::Struct(fields) => fields
            .iter()
            .all(|f| field_matches_pyspark_wire(f, options)),
        DataType::Union(fields, _) => fields
            .iter()
            .all(|(_, f)| field_matches_pyspark_wire(f, options)),
        _ => true,
    }
}

fn data_type_has_fallible_wire_conversion(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)
        | DataType::Duration(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Interval(IntervalUnit::DayTime)
        | DataType::Date64
        | DataType::Time64(TimeUnit::Microsecond) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => data_type_has_fallible_wire_conversion(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_has_fallible_wire_conversion(f.data_type())),
        DataType::Dictionary(_, v) => data_type_has_fallible_wire_conversion(v),
        DataType::RunEndEncoded(_, v) => data_type_has_fallible_wire_conversion(v.data_type()),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_has_fallible_wire_conversion(f.data_type())),
        _ => false,
    }
}

pub fn pyspark_wire_field(field: &Field, options: &PySparkWireOptions) -> Field {
    let nullable = field.is_nullable() || unpacked_values_nullable(field.data_type());
    let mut out = field
        .clone()
        .with_nullable(nullable)
        .with_data_type(pyspark_wire_data_type(field.data_type(), options));
    merge_inner_ree_type_metadata(&mut out, field.data_type());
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
        DataType::Timestamp(_, Some(_)) => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&options.tz)))
        }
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
                                let mut key_field = pyspark_wire_field(field, options);
                                key_field = key_field.with_nullable(false);
                                Arc::new(key_field)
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

fn expand_run_array_to_wire<R: RunEndIndexType>(
    array: &ArrayRef,
    target_field: &Field,
    options: &PySparkWireOptions,
) -> Result<ArrayRef>
where
    R::Native: Into<i64>,
{
    let run_array = array
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast RunArray".to_string()))?;
    let logical_len = run_array.len();
    if logical_len == 0 {
        return Ok(new_empty_array(target_field.data_type()));
    }
    let active_values = run_array.values_slice();
    let converted_values = pyspark_wire_array_with_field(&active_values, target_field, options)?;
    let start_phys = run_array.get_start_physical_index();
    let end_phys = run_array.get_end_physical_index();
    let offset = run_array.offset();
    let run_ends = run_array.run_ends().values();
    let mut indices = Vec::with_capacity(logical_len);
    let mut prev_logical_end = 0usize;
    for (rel_idx, phys_idx) in (start_phys..=end_phys).enumerate() {
        let Some(&raw_end) = run_ends.get(phys_idx) else {
            return Err(DataFusionError::Internal(
                "RunArray physical index out of bounds".to_string(),
            ));
        };
        let raw_end_usize = usize::try_from(raw_end.into()).unwrap_or(0);
        let logical_end = raw_end_usize.saturating_sub(offset).min(logical_len);
        let span = logical_end.saturating_sub(prev_logical_end);
        let rel_i32 = i32::try_from(rel_idx).map_err(|_| {
            DataFusionError::Execution("RunArray active runs exceed i32 indices".to_string())
        })?;
        indices.extend(std::iter::repeat_n(rel_i32, span));
        prev_logical_end = logical_end;
    }
    let idx_array = Int32Array::from(indices);
    Ok(take(converted_values.as_ref(), &idx_array, None)?)
}

fn convert_list_to_wire<O: OffsetSizeTrait>(
    array: &ArrayRef,
    target_elem: &FieldRef,
    options: &PySparkWireOptions,
) -> Result<ArrayRef> {
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast GenericListArray".to_string())
        })?;
    let offsets = list.offsets();
    let has_non_empty_null_slice = list.null_count() > 0
        && data_type_has_fallible_wire_conversion(&list.value_type())
        && (0..list.len()).any(|i| {
            list.is_null(i)
                && offsets
                    .get(i)
                    .zip(offsets.get(i + 1))
                    .is_some_and(|(&s, &e)| s < e)
        });
    let (active_values, rebased_offsets) = if list.is_empty() {
        (
            new_empty_array(&list.value_type()),
            OffsetBuffer::new_empty(),
        )
    } else if has_non_empty_null_slice {
        let mut lengths = Vec::with_capacity(list.len());
        let mut gather_indices = Vec::<i64>::new();
        for i in 0..list.len() {
            if list.is_null(i) {
                lengths.push(0usize);
            } else {
                let start = offsets.get(i).map_or(0, |o| o.as_usize());
                let end = offsets.get(i + 1).map_or(start, |o| o.as_usize());
                lengths.push(end.saturating_sub(start));
                for j in start..end {
                    gather_indices.push(j as i64);
                }
            }
        }
        let idx_arr = PrimitiveArray::<Int64Type>::from(gather_indices);
        let gathered = take(list.values().as_ref(), &idx_arr, None)?;
        (gathered, OffsetBuffer::from_lengths(lengths))
    } else {
        let first = offsets.first().as_usize();
        let last = offsets.last().as_usize();
        let len = last.saturating_sub(first);
        let sliced = if first == 0 && len == list.values().len() {
            Arc::clone(list.values())
        } else {
            list.values().slice(first, len)
        };
        let rebased = if first == 0 {
            offsets.clone()
        } else {
            let first_o = O::from_usize(first).unwrap_or_else(O::zero);
            let shifted: Vec<O> = offsets.iter().map(|&o| o - first_o).collect();
            OffsetBuffer::new(ScalarBuffer::from(shifted))
        };
        (sliced, rebased)
    };
    let converted_values = pyspark_wire_array_with_field(&active_values, target_elem, options)?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        rebased_offsets,
        converted_values,
        list.nulls().cloned(),
    )?))
}

fn convert_list_view_to_wire<O: OffsetSizeTrait>(
    array: &ArrayRef,
    target_elem: &FieldRef,
    options: &PySparkWireOptions,
) -> Result<ArrayRef> {
    let lv = array
        .as_any()
        .downcast_ref::<GenericListViewArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast GenericListViewArray".to_string())
        })?;
    if lv.is_empty() {
        return Ok(Arc::new(GenericListArray::<O>::try_new(
            Arc::clone(target_elem),
            OffsetBuffer::new_empty(),
            new_empty_array(target_elem.data_type()),
            None,
        )?));
    }
    let mut lengths = Vec::with_capacity(lv.len());
    let mut gather_indices = Vec::<i64>::new();
    for i in 0..lv.len() {
        if lv.is_null(i) {
            lengths.push(0usize);
        } else {
            let off = lv.value_offset(i).as_usize();
            let sz = lv.value_size(i).as_usize();
            lengths.push(sz);
            for j in off..off.saturating_add(sz) {
                gather_indices.push(j as i64);
            }
        }
    }
    let idx_arr = PrimitiveArray::<Int64Type>::from(gather_indices);
    let gathered = take(lv.values().as_ref(), &idx_arr, None)?;
    let converted_values = pyspark_wire_array_with_field(&gathered, target_elem, options)?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        OffsetBuffer::from_lengths(lengths),
        converted_values,
        lv.nulls().cloned(),
    )?))
}

fn mask_array_nulls(array: &ArrayRef, parent_nulls: &NullBuffer) -> Result<ArrayRef> {
    let combined = NullBuffer::union(Some(parent_nulls), array.nulls());
    if combined.as_ref() == array.nulls() {
        return Ok(Arc::clone(array));
    }
    let data = array.to_data().into_builder().nulls(combined).build()?;
    Ok(make_array(data))
}

pub fn pyspark_wire_array(array: &ArrayRef, options: &PySparkWireOptions) -> Result<ArrayRef> {
    let stub_field = Field::new("item", array.data_type().clone(), true);
    let target_field = pyspark_wire_field(&stub_field, options);
    pyspark_wire_array_with_field(array, &target_field, options)
}

pub fn pyspark_wire_array_with_field(
    array: &ArrayRef,
    target_field: &Field,
    options: &PySparkWireOptions,
) -> Result<ArrayRef> {
    pyspark_wire_array_inner(array, target_field, options, None)
}

fn pyspark_wire_array_inner(
    array: &ArrayRef,
    target_field: &Field,
    options: &PySparkWireOptions,
    inherited_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let masked_holder;
    let array = if let Some(parent_nulls) = inherited_nulls
        && parent_nulls.null_count() > 0
        && !matches!(array.data_type(), DataType::Union(_, _))
        && data_type_has_fallible_wire_conversion(array.data_type())
    {
        masked_holder = mask_array_nulls(array, parent_nulls)?;
        &masked_holder
    } else {
        array
    };

    if array.data_type() == target_field.data_type()
        && field_matches_pyspark_wire(target_field, options)
        && data_type_matches_pyspark_wire(array.data_type(), options)
    {
        return spark_arrow_array(array);
    }

    match array.data_type() {
        DataType::Dictionary(_, value_type) => {
            let fallible = data_type_has_fallible_wire_conversion(value_type);
            downcast_dictionary_array!(
                array => {
                    if array.len() <= array.values().len() || fallible {
                        let unpacked = take(array.values().as_ref(), array.keys(), None)?;
                        pyspark_wire_array_with_field(&unpacked, target_field, options)
                    } else {
                        let converted_values =
                            pyspark_wire_array_with_field(array.values(), target_field, options)?;
                        Ok(take(converted_values.as_ref(), array.keys(), None)?)
                    }
                }
                other => Err(DataFusionError::Internal(format!(
                    "Unsupported dictionary array type on wire: {other}"
                ))),
            )
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => expand_run_array_to_wire::<Int16Type>(array, target_field, options),
            DataType::Int32 => expand_run_array_to_wire::<Int32Type>(array, target_field, options),
            DataType::Int64 => expand_run_array_to_wire::<Int64Type>(array, target_field, options),
            other => Err(DataFusionError::Internal(format!(
                "Unsupported RunEndEncoded index type on wire: {other}"
            ))),
        },
        DataType::Float16 => Ok(cast(array, &DataType::Float32)?),
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary => Ok(cast(array, target_field.data_type())?),
        DataType::Date64 => {
            let prim = array.as_primitive_opt::<Date64Type>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast Date64Array".to_string())
            })?;
            let out: PrimitiveArray<Date32Type> = prim.try_unary(|ms| {
                i32::try_from(ms.div_euclid(86_400_000)).map_err(|_| {
                    ArrowError::ArithmeticOverflow(format!(
                        "[DATETIME_OVERFLOW] Date64 value {ms} overflows Date32"
                    ))
                })
            })?;
            Ok(Arc::new(out))
        }
        DataType::Time32(TimeUnit::Second) => {
            let prim = array
                .as_primitive_opt::<Time32SecondType>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast Time32SecondArray".to_string())
                })?;
            Ok(Arc::new(prim.unary::<_, Time64NanosecondType>(|s| {
                i64::from(s) * 1_000_000_000
            })))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let prim = array
                .as_primitive_opt::<Time32MillisecondType>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast Time32MillisecondArray".to_string(),
                    )
                })?;
            Ok(Arc::new(prim.unary::<_, Time64NanosecondType>(|ms| {
                i64::from(ms) * 1_000_000
            })))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let prim = array
                .as_primitive_opt::<Time64MicrosecondType>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast Time64MicrosecondArray".to_string(),
                    )
                })?;
            let out: PrimitiveArray<Time64NanosecondType> = prim.try_unary(|us| {
                us.checked_mul(1_000).ok_or_else(|| {
                    ArrowError::ArithmeticOverflow(format!(
                        "[DATETIME_OVERFLOW] Time64(Microsecond) value {us} overflows Time64(Nanosecond)"
                    ))
                })
            })?;
            Ok(Arc::new(out))
        }
        DataType::Timestamp(unit, tz_opt) => {
            let out_tz = tz_opt.as_ref().map(|_| Arc::clone(&options.tz));
            match unit {
                TimeUnit::Microsecond => {
                    let prim = array
                        .as_primitive_opt::<TimestampMicrosecondType>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Failed to downcast TimestampMicrosecondArray".to_string(),
                            )
                        })?;
                    Ok(Arc::new(prim.clone().with_timezone_opt(out_tz)))
                }
                TimeUnit::Second => {
                    let prim =
                        array
                            .as_primitive_opt::<TimestampSecondType>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(
                                    "Failed to downcast TimestampSecondArray".to_string(),
                                )
                            })?;
                    let out: PrimitiveArray<TimestampMicrosecondType> = prim.try_unary(|s| {
                        s.checked_mul(1_000_000).ok_or_else(|| {
                            ArrowError::ArithmeticOverflow(format!(
                                "[DATETIME_OVERFLOW] Timestamp(Second) value {s} overflows Timestamp(Microsecond)"
                            ))
                        })
                    })?;
                    Ok(Arc::new(out.with_timezone_opt(out_tz)))
                }
                TimeUnit::Millisecond => {
                    let prim = array
                        .as_primitive_opt::<TimestampMillisecondType>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Failed to downcast TimestampMillisecondArray".to_string(),
                            )
                        })?;
                    let out: PrimitiveArray<TimestampMicrosecondType> = prim.try_unary(|ms| {
                        ms.checked_mul(1_000).ok_or_else(|| {
                            ArrowError::ArithmeticOverflow(format!(
                                "[DATETIME_OVERFLOW] Timestamp(Millisecond) value {ms} overflows Timestamp(Microsecond)"
                            ))
                        })
                    })?;
                    Ok(Arc::new(out.with_timezone_opt(out_tz)))
                }
                TimeUnit::Nanosecond => {
                    let prim = array
                        .as_primitive_opt::<TimestampNanosecondType>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Failed to downcast TimestampNanosecondArray".to_string(),
                            )
                        })?;
                    let out = prim.unary::<_, TimestampMicrosecondType>(|ns| ns.div_euclid(1_000));
                    Ok(Arc::new(out.with_timezone_opt(out_tz)))
                }
            }
        }
        DataType::Duration(unit) => match unit {
            TimeUnit::Microsecond => Ok(Arc::clone(array)),
            TimeUnit::Second => {
                let prim = array
                    .as_primitive_opt::<DurationSecondType>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast DurationSecondArray".to_string(),
                        )
                    })?;
                let out: PrimitiveArray<DurationMicrosecondType> = prim.try_unary(|s| {
                    s.checked_mul(1_000_000).ok_or_else(|| {
                        ArrowError::ArithmeticOverflow(format!(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Duration(Second) value {s} overflows Duration(Microsecond)"
                        ))
                    })
                })?;
                Ok(Arc::new(out))
            }
            TimeUnit::Millisecond => {
                let prim = array
                    .as_primitive_opt::<DurationMillisecondType>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast DurationMillisecondArray".to_string(),
                        )
                    })?;
                let out: PrimitiveArray<DurationMicrosecondType> = prim.try_unary(|ms| {
                    ms.checked_mul(1_000).ok_or_else(|| {
                        ArrowError::ArithmeticOverflow(format!(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Duration(Millisecond) value {ms} overflows Duration(Microsecond)"
                        ))
                    })
                })?;
                Ok(Arc::new(out))
            }
            TimeUnit::Nanosecond => {
                let prim = array
                    .as_primitive_opt::<DurationNanosecondType>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast DurationNanosecondArray".to_string(),
                        )
                    })?;
                Ok(Arc::new(prim.unary::<_, DurationMicrosecondType>(|ns| {
                    ns.div_euclid(1_000)
                })))
            }
        },
        DataType::Interval(IntervalUnit::DayTime) => {
            let prim = array
                .as_primitive_opt::<IntervalDayTimeType>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast IntervalDayTimeArray".to_string())
                })?;
            let out: PrimitiveArray<DurationMicrosecondType> = prim.try_unary(|dt| {
                i64::from(dt.days)
                    .checked_mul(86_400_000_000)
                    .and_then(|d| {
                        i64::from(dt.milliseconds)
                            .checked_mul(1_000)
                            .and_then(|m| d.checked_add(m))
                    })
                    .ok_or_else(|| {
                        ArrowError::ArithmeticOverflow(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Interval(DayTime) overflows Duration(Microsecond)"
                                .to_string(),
                        )
                    })
            })?;
            Ok(Arc::new(out))
        }
        DataType::List(_) => {
            let DataType::List(target_elem) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected List target type, got {}",
                    target_field.data_type()
                )));
            };
            convert_list_to_wire::<i32>(array, target_elem, options)
        }
        DataType::LargeList(_) => {
            let DataType::LargeList(target_elem) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected LargeList target type, got {}",
                    target_field.data_type()
                )));
            };
            convert_list_to_wire::<i64>(array, target_elem, options)
        }
        DataType::ListView(_) => {
            let DataType::List(target_elem) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected List target type for ListView, got {}",
                    target_field.data_type()
                )));
            };
            convert_list_view_to_wire::<i32>(array, target_elem, options)
        }
        DataType::LargeListView(_) => {
            let DataType::LargeList(target_elem) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected LargeList target type for LargeListView, got {}",
                    target_field.data_type()
                )));
            };
            convert_list_view_to_wire::<i64>(array, target_elem, options)
        }
        DataType::FixedSizeList(_, size) => {
            let DataType::FixedSizeList(target_elem, _) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected FixedSizeList target type, got {}",
                    target_field.data_type()
                )));
            };
            let fsl = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast FixedSizeListArray".to_string())
                })?;
            if *size == 0 {
                return Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                    Arc::clone(target_elem),
                    0,
                    new_empty_array(target_elem.data_type()),
                    fsl.nulls().cloned(),
                    fsl.len(),
                )?));
            }
            let expanded_nulls = if let Some(parent_nulls) = fsl.nulls()
                && parent_nulls.null_count() > 0
                && data_type_has_fallible_wire_conversion(fsl.values().data_type())
            {
                Some(parent_nulls.expand(*size as usize))
            } else {
                None
            };
            let converted_values = pyspark_wire_array_inner(
                fsl.values(),
                target_elem,
                options,
                expanded_nulls.as_ref(),
            )?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(target_elem),
                *size,
                converted_values,
                fsl.nulls().cloned(),
                fsl.len(),
            )?))
        }
        DataType::Struct(_) => {
            let DataType::Struct(target_fields) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected Struct target type, got {}",
                    target_field.data_type()
                )));
            };
            let s = array.as_struct_opt().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast StructArray".to_string())
            })?;
            if target_fields.is_empty() {
                return Ok(Arc::new(StructArray::new_empty_fields(
                    s.len(),
                    s.nulls().cloned(),
                )));
            }
            let mut children = Vec::with_capacity(target_fields.len());
            for (col, tf) in s.columns().iter().zip(target_fields.iter()) {
                children.push(pyspark_wire_array_inner(col, tf, options, s.nulls())?);
            }
            Ok(Arc::new(StructArray::try_new(
                target_fields.clone(),
                children,
                s.nulls().cloned(),
            )?))
        }
        DataType::Map(_, _) => {
            let DataType::Map(target_entries, target_sorted) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected Map target type, got {}",
                    target_field.data_type()
                )));
            };
            let DataType::Struct(target_kv_fields) = target_entries.data_type() else {
                return Err(DataFusionError::Internal(
                    "Expected Struct entries in Map target type".to_string(),
                ));
            };
            let (Some(key_tf), Some(val_tf)) = (target_kv_fields.first(), target_kv_fields.get(1))
            else {
                return Err(DataFusionError::Internal(
                    "Expected 2 entry fields in Map target type".to_string(),
                ));
            };
            let map = array.as_map_opt().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast MapArray".to_string())
            })?;
            let offsets = map.offsets();
            let has_non_empty_null_slice = map.null_count() > 0
                && (data_type_has_fallible_wire_conversion(map.key_type())
                    || data_type_has_fallible_wire_conversion(map.value_type()))
                && (0..map.len()).any(|i| {
                    map.is_null(i)
                        && offsets
                            .get(i)
                            .zip(offsets.get(i + 1))
                            .is_some_and(|(&s, &e)| s < e)
                });
            let (active_keys, active_vals, rebased_offsets) = if map.is_empty() {
                (
                    new_empty_array(map.key_type()),
                    new_empty_array(map.value_type()),
                    OffsetBuffer::new_empty(),
                )
            } else if has_non_empty_null_slice {
                let mut lengths = Vec::with_capacity(map.len());
                let mut gather_indices = Vec::<i64>::new();
                for i in 0..map.len() {
                    if map.is_null(i) {
                        lengths.push(0usize);
                    } else {
                        let start = offsets
                            .get(i)
                            .and_then(|&o| usize::try_from(o).ok())
                            .unwrap_or(0);
                        let end = offsets
                            .get(i + 1)
                            .and_then(|&o| usize::try_from(o).ok())
                            .unwrap_or(start);
                        lengths.push(end.saturating_sub(start));
                        for j in start..end {
                            gather_indices.push(j as i64);
                        }
                    }
                }
                let idx_arr = PrimitiveArray::<Int64Type>::from(gather_indices);
                let keys = take(map.keys().as_ref(), &idx_arr, None)?;
                let vals = take(map.values().as_ref(), &idx_arr, None)?;
                (keys, vals, OffsetBuffer::from_lengths(lengths))
            } else {
                let first = usize::try_from(offsets.first()).unwrap_or(0);
                let last = usize::try_from(offsets.last()).unwrap_or(0);
                let len = last.saturating_sub(first);
                let (keys, vals) = if first == 0 && len == map.entries().len() {
                    (Arc::clone(map.keys()), Arc::clone(map.values()))
                } else {
                    (map.keys().slice(first, len), map.values().slice(first, len))
                };
                let rebased = if first == 0 {
                    offsets.clone()
                } else {
                    let first_i32 = first as i32;
                    let shifted: Vec<i32> = offsets.iter().map(|&o| o - first_i32).collect();
                    OffsetBuffer::new(ScalarBuffer::from(shifted))
                };
                (keys, vals, rebased)
            };
            let converted_keys = pyspark_wire_array_with_field(&active_keys, key_tf, options)?;
            let converted_vals = pyspark_wire_array_with_field(&active_vals, val_tf, options)?;
            let entries_struct = StructArray::try_new(
                target_kv_fields.clone(),
                vec![converted_keys, converted_vals],
                None,
            )?;
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(target_entries),
                rebased_offsets,
                entries_struct,
                map.nulls().cloned(),
                *target_sorted,
            )?))
        }
        DataType::Union(_, union_mode) => {
            let DataType::Union(target_fields, _) = target_field.data_type() else {
                return Err(DataFusionError::Internal(format!(
                    "Expected Union target type, got {}",
                    target_field.data_type()
                )));
            };
            let u = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast UnionArray".to_string())
            })?;
            let mut children = Vec::with_capacity(target_fields.len());
            for (type_id, tf) in target_fields.iter() {
                let child = u.child(type_id);
                let child_mask = if !data_type_has_fallible_wire_conversion(child.data_type()) {
                    None
                } else {
                    match union_mode {
                        UnionMode::Sparse if !u.is_empty() => {
                            Some(NullBuffer::from_iter((0..u.len()).map(|i| {
                                u.type_id(i) == type_id
                                    && inherited_nulls.is_none_or(|n| n.is_valid(i))
                            })))
                        }
                        UnionMode::Dense
                            if inherited_nulls.is_some_and(|n| n.null_count() > 0)
                                && !child.is_empty() =>
                        {
                            let mut active = vec![false; child.len()];
                            for i in 0..u.len() {
                                if inherited_nulls.is_none_or(|n| n.is_valid(i))
                                    && u.type_id(i) == type_id
                                    && let Some(slot) = active.get_mut(u.value_offset(i))
                                {
                                    *slot = true;
                                }
                            }
                            Some(NullBuffer::from(active))
                        }
                        _ => None,
                    }
                };
                children.push(pyspark_wire_array_inner(
                    child,
                    tf,
                    options,
                    child_mask.as_ref(),
                )?);
            }
            Ok(Arc::new(UnionArray::try_new(
                target_fields.clone(),
                u.type_ids().clone(),
                u.offsets().cloned(),
                children,
            )?))
        }
        _ => spark_arrow_array(array),
    }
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
    let schema = Arc::new(pyspark_wire_schema(batch.schema().as_ref(), options));
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields().iter())
        .map(|(col, tf)| pyspark_wire_array_with_field(col, tf, options))
        .collect::<Result<Vec<_>>>()?;
    Ok(Cow::Owned(RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?))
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
