// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, DictionaryArray, FixedSizeListArray, GenericListArray, GenericListViewArray,
    LargeListArray, ListArray, MapArray, OffsetSizeTrait, PrimitiveArray, RecordBatch,
    RecordBatchOptions, RunArray, StructArray, UnionArray, downcast_dictionary_array, make_array,
    new_null_array,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Field, FieldRef, Fields, Int16Type, Int32Type, Int64Type,
    RunEndIndexType, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UnionFields,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_expr::ColumnarValue;

use crate::data_type::normalize_map_entries_nullability;
use crate::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, field_with_time_precision,
    may_contain_nested_field_metadata, time_data_type_for_precision, time_precision_for_data_type,
};
use crate::time_truncate::truncate_array_time_to_field;

/// Adapts a [`ColumnarValue`] whose physical storage already matches `target_type` so nested
/// child [`Field`] definitions (metadata and nullability) match `target_type`.
pub fn relabel_columnar_to_type(
    value: ColumnarValue,
    target_type: &DataType,
) -> Result<ColumnarValue> {
    if !may_contain_nested_field_metadata(target_type) || &value.data_type() == target_type {
        return Ok(value);
    }
    match value {
        ColumnarValue::Array(array) => {
            cast_array_positionally_recursively(&array, target_type).map(ColumnarValue::Array)
        }
        ColumnarValue::Scalar(scalar) => {
            let array = scalar.to_array_of_size(1)?;
            let relabeled = cast_array_positionally_recursively(&array, target_type)?;
            ScalarValue::try_from_array(&relabeled, 0).map(ColumnarValue::Scalar)
        }
    }
}

pub fn cast_record_batch_positionally(
    batch: RecordBatch,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let fields = schema.fields();
    let columns = batch.columns();
    let columns = fields
        .iter()
        .zip(columns)
        .map(|(field, column)| {
            let casted = cast_array_positionally_recursively(column, field.data_type())?;
            truncate_array_time_to_field(&casted, field)
        })
        .collect::<Result<Vec<_>>>()?;
    if columns.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// Normalizes an inbound Spark Connect `LocalRelation` Arrow schema when no explicit Spark
/// schema accompanies the IPC stream, matching Spark's `ArrowUtils.fromArrowSchema`:
/// - `Time64(Nanosecond)` tagged with valid `"SPARK::time::precision"` (`0..=9`) resolves to the
///   2-tier physical `Time64` representation for `TIME(p)`.
/// - Untagged `Time64(Nanosecond)` defaults to `TIME(6)` (`Time64(Microsecond)`), because PySpark's
///   Arrow wire conversion (`to_arrow_type(TimeType)`) serializes `TimeType(6)` as untagged
///   `time64[ns]`.
pub fn normalize_local_relation_schema(schema: &Schema) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|f| Arc::new(normalize_local_relation_field(f)))
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn replace_encoded_leaf_time_type(dt: &DataType, target_leaf: DataType) -> DataType {
    match dt {
        DataType::Dictionary(k, v) => DataType::Dictionary(
            k.clone(),
            Box::new(replace_encoded_leaf_time_type(v, target_leaf)),
        ),
        DataType::RunEndEncoded(run_ends, values) => {
            let mut inner = values
                .as_ref()
                .clone()
                .with_data_type(replace_encoded_leaf_time_type(
                    values.data_type(),
                    target_leaf,
                ));
            inner
                .metadata_mut()
                .remove(SPARK_TIME_PRECISION_METADATA_KEY);
            DataType::RunEndEncoded(Arc::clone(run_ends), Arc::new(inner))
        }
        _ => target_leaf,
    }
}

fn normalize_local_relation_field(field: &Field) -> Field {
    normalize_local_relation_field_inner(field, true)
}

fn normalize_local_relation_field_inner(field: &Field, promote_nullable: bool) -> Field {
    let nullable = field.is_nullable()
        || (promote_nullable && crate::data_type::logical_values_nullable(field.data_type()));
    let field = field.clone().with_nullable(nullable);
    if crate::schema::is_opaque_storage_field(&field) {
        return field;
    }
    let leaf = crate::data_type::unwrap_encoded_field(&field);
    let raw_p = leaf
        .metadata()
        .get(SPARK_TIME_PRECISION_METADATA_KEY)
        .and_then(|raw| raw.parse::<u8>().ok());
    match leaf.data_type() {
        DataType::Time64(TimeUnit::Nanosecond) => {
            let p = raw_p.filter(|&p| p <= 9).unwrap_or(6);
            let target_dt =
                replace_encoded_leaf_time_type(field.data_type(), time_data_type_for_precision(p));
            field_with_time_precision(field.with_data_type(target_dt), p)
        }
        DataType::Time64(TimeUnit::Microsecond)
        | DataType::Time32(TimeUnit::Millisecond | TimeUnit::Second) => {
            if let Some(default_p) = time_precision_for_data_type(leaf.data_type()) {
                let p = raw_p.filter(|&p| p <= default_p).unwrap_or(default_p);
                let target_dt =
                    replace_encoded_leaf_time_type(field.data_type(), leaf.data_type().clone());
                field_with_time_precision(field.with_data_type(target_dt), p)
            } else {
                field
            }
        }
        _ => {
            let normalized_dt = normalize_local_relation_data_type(field.data_type());
            field.with_data_type(normalized_dt)
        }
    }
}

fn normalize_local_relation_data_type(data_type: &DataType) -> DataType {
    if crate::variant::is_marked_variant_storage_type(data_type) {
        return data_type.clone();
    }
    match data_type {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(normalize_local_relation_field(f)))
                .collect(),
        ),
        DataType::List(item) => DataType::List(Arc::new(normalize_local_relation_field(item))),
        DataType::LargeList(item) => {
            DataType::LargeList(Arc::new(normalize_local_relation_field(item)))
        }
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(Arc::new(normalize_local_relation_field(item)), *size)
        }
        DataType::ListView(item) => {
            DataType::ListView(Arc::new(normalize_local_relation_field(item)))
        }
        DataType::LargeListView(item) => {
            DataType::LargeListView(Arc::new(normalize_local_relation_field(item)))
        }
        DataType::Map(entries, sorted) => {
            let entries_dt = match entries.data_type() {
                DataType::Struct(kv) if let [key_field, val_field] = kv.as_ref() => {
                    DataType::Struct(
                        vec![
                            Arc::new(normalize_local_relation_field_inner(key_field, false)),
                            Arc::new(normalize_local_relation_field_inner(val_field, true)),
                        ]
                        .into(),
                    )
                }
                other => normalize_local_relation_data_type(other),
            };
            let normalized_entries = normalize_map_entries_nullability(
                entries.as_ref().clone().with_data_type(entries_dt),
                false,
            );
            DataType::Map(Arc::new(normalized_entries), *sorted)
        }
        DataType::Dictionary(key_type, val_type) => DataType::Dictionary(
            key_type.clone(),
            Box::new(normalize_local_relation_data_type(val_type)),
        ),
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            Arc::clone(run_ends),
            Arc::new(normalize_local_relation_field(values)),
        ),
        DataType::Union(fields, mode) => {
            let (type_ids, new_fields): (Vec<i8>, Vec<FieldRef>) = fields
                .iter()
                .map(|(id, f)| (id, Arc::new(normalize_local_relation_field(f))))
                .unzip();
            UnionFields::try_new(type_ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| data_type.clone())
        }
        _ => data_type.clone(),
    }
}

/// Cast a RecordBatch to a target schema with relaxed timezone handling.
///
/// This function is similar to `cast_record_batch` but handles timestamp timezone
/// differences more gracefully by reinterpreting timezone metadata without converting
/// the underlying values. This is useful for Iceberg writes where timezone metadata
/// needs to be adjusted but the actual timestamp values should remain unchanged.
pub fn cast_record_batch_relaxed_tz(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch> {
    if target.fields().is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            target.clone(),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());

    for field in target.fields() {
        let idx = batch.schema().index_of(field.name());
        let src = match idx {
            Ok(i) => batch.column(i),
            Err(_) => {
                if field.is_nullable() {
                    cols.push(new_null_array(field.data_type(), batch.num_rows()));
                    continue;
                } else {
                    return Err(DataFusionError::Plan(format!(
                        "Missing required column '{}' in input batch",
                        field.name()
                    )));
                }
            }
        };

        let casted = cast_array_recursively(src, field.data_type())?;
        cols.push(casted);
    }

    if cols.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            target.clone(),
            cols,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(target.clone(), cols)?)
    }
}

/// Helper function to handle timezone adjustment for timestamp arrays.
fn adjust_timestamp_timezone<T>(array: &ArrayRef, target_tz: Option<Arc<str>>) -> Result<ArrayRef>
where
    T: ArrowTimestampType,
{
    let timestamp_array = array
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Plan(format!(
                "Failed to downcast to timestamp array type: {:?}",
                array.data_type()
            ))
        })?;

    Ok(Arc::new(
        timestamp_array.clone().with_timezone_opt(target_tz),
    ))
}

pub fn cast_array_recursively(src: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    let src_type = src.data_type();
    if src_type == target_type {
        return Ok(src.clone());
    }

    // Handle timestamp timezone metadata adjustments before diving into nested logic.
    if let (DataType::Timestamp(src_unit, _), DataType::Timestamp(target_unit, target_tz)) =
        (src_type, target_type)
        && src_unit == target_unit
    {
        let adjusted = match src_unit {
            TimeUnit::Second => {
                adjust_timestamp_timezone::<TimestampSecondType>(src, target_tz.clone())?
            }
            TimeUnit::Millisecond => {
                adjust_timestamp_timezone::<TimestampMillisecondType>(src, target_tz.clone())?
            }
            TimeUnit::Microsecond => {
                adjust_timestamp_timezone::<TimestampMicrosecondType>(src, target_tz.clone())?
            }
            TimeUnit::Nanosecond => {
                adjust_timestamp_timezone::<TimestampNanosecondType>(src, target_tz.clone())?
            }
        };
        return Ok(adjusted);
    }

    match (src_type, target_type) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            cast_struct_array(src, target_fields)
        }
        (DataType::List(_), DataType::List(target_field)) => cast_list_array(src, target_field),
        (DataType::LargeList(_), DataType::LargeList(target_field)) => {
            cast_large_list_array(src, target_field)
        }
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            cast_map_array(src, target_field, *sorted)
        }
        _ => {
            let casted = cast(src, target_type)?;
            Ok(casted)
        }
    }
}

pub fn cast_array_positionally_recursively(
    src: &ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef> {
    cast_array_positionally_recursively_with_options(src, target_type, &CastOptions::default())
}

pub fn cast_array_positionally_recursively_with_options(
    src: &ArrayRef,
    target_type: &DataType,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let src_type = src.data_type();
    if src_type == target_type {
        return Ok(src.clone());
    }

    match (src_type, target_type) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            cast_struct_array_positionally(src, target_fields, options)
        }
        (DataType::List(_), DataType::List(target_field)) => {
            cast_generic_list_array_positionally::<i32>(src, target_field, options)
        }
        (DataType::LargeList(_), DataType::LargeList(target_field)) => {
            cast_generic_list_array_positionally::<i64>(src, target_field, options)
        }
        (DataType::ListView(_), DataType::ListView(target_field)) => {
            cast_generic_list_view_array_positionally::<i32>(src, target_field, options)
        }
        (DataType::LargeListView(_), DataType::LargeListView(target_field)) => {
            cast_generic_list_view_array_positionally::<i64>(src, target_field, options)
        }
        (
            DataType::FixedSizeList(_, src_size),
            DataType::FixedSizeList(target_field, target_size),
        ) if src_size == target_size => {
            cast_fixed_size_list_array_positionally(src, target_field, *target_size, options)
        }
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            cast_map_array_positionally(src, target_field, *sorted, options)
        }
        (DataType::Dictionary(src_key, _), DataType::Dictionary(target_key, target_value))
            if src_key == target_key =>
        {
            cast_dictionary_array_positionally(src, target_value, options)
        }
        (
            DataType::RunEndEncoded(src_run_ends, _),
            DataType::RunEndEncoded(target_run_ends, target_values),
        ) if src_run_ends.data_type() == target_run_ends.data_type() => {
            cast_run_end_encoded_array_positionally(src, target_type, target_values, options)
        }
        (DataType::Union(src_fields, src_mode), DataType::Union(target_fields, target_mode))
            if src_mode == target_mode
                && src_fields.len() == target_fields.len()
                && src_fields
                    .iter()
                    .zip(target_fields.iter())
                    .all(|((left_id, _), (right_id, _))| left_id == right_id) =>
        {
            cast_union_array_positionally(src, target_fields, options)
        }
        _ => {
            let casted = cast_with_options(src, target_type, options)?;
            Ok(casted)
        }
    }
}

fn cast_struct_array(src: &ArrayRef, target_fields: &Fields) -> Result<ArrayRef> {
    let struct_array = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to StructArray".to_string())
    })?;

    let mut new_children: Vec<ArrayRef> = Vec::with_capacity(target_fields.len());
    for target_field in target_fields.iter() {
        let child = struct_array
            .column_by_name(target_field.name())
            .or_else(|| {
                struct_array
                    .fields()
                    .iter()
                    .position(|f| {
                        sail_common::utils::string::spark_case_insensitive_name_eq(
                            f.name(),
                            target_field.name(),
                        )
                    })
                    .map(|idx| struct_array.column(idx))
            });
        if let Some(child) = child {
            new_children.push(cast_array_recursively(child, target_field.data_type())?);
        } else if target_field.is_nullable() {
            new_children.push(new_null_array(target_field.data_type(), struct_array.len()));
        } else {
            return Err(DataFusionError::Plan(format!(
                "Missing required field '{}' in nested struct",
                target_field.name()
            )));
        }
    }

    let new_struct = StructArray::try_new(
        target_fields.clone(),
        new_children,
        struct_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_struct))
}

fn cast_struct_array_positionally(
    src: &ArrayRef,
    target_fields: &Fields,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let struct_array = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to StructArray".to_string())
    })?;
    if struct_array.num_columns() != target_fields.len() {
        return Err(DataFusionError::Plan(format!(
            "Struct field count mismatch: expected {} fields but found {} fields",
            target_fields.len(),
            struct_array.num_columns()
        )));
    }

    let new_children = target_fields
        .iter()
        .zip(struct_array.columns())
        .map(|(target_field, child)| {
            cast_array_positionally_recursively_with_options(
                child,
                target_field.data_type(),
                options,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let new_struct = StructArray::try_new_with_length(
        target_fields.clone(),
        new_children,
        struct_array.nulls().cloned(),
        struct_array.len(),
    )?;
    Ok(Arc::new(new_struct))
}

fn cast_list_array(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
    })?;

    let values = cast_array_recursively(list_array.values(), target_field.data_type())?;
    let new_list = ListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn visible_offset_slice<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    child: &ArrayRef,
) -> (OffsetBuffer<O>, ArrayRef) {
    let first = offsets.first();
    if first.as_usize() == 0 && offsets.last().as_usize() == child.len() {
        (offsets.clone(), Arc::clone(child))
    } else {
        (
            offsets.clone().subtract(first),
            child.slice(first.as_usize(), (offsets.last() - first).as_usize()),
        )
    }
}

fn cast_generic_list_array_positionally<O: OffsetSizeTrait>(
    src: &ArrayRef,
    target_field: &FieldRef,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "Failed to downcast array to {}ListArray",
                O::PREFIX
            ))
        })?;

    let (offsets, values) = visible_offset_slice(list_array.offsets(), list_array.values());
    let values = cast_array_positionally_recursively_with_options(
        &values,
        target_field.data_type(),
        options,
    )?;
    let new_list = GenericListArray::<O>::try_new(
        target_field.clone(),
        offsets,
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_large_list_array(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<LargeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to LargeListArray".to_string())
        })?;

    let values = cast_array_recursively(list_array.values(), target_field.data_type())?;
    let new_list = LargeListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_generic_list_view_array_positionally<O: OffsetSizeTrait>(
    src: &ArrayRef,
    target_field: &FieldRef,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let list_view = src
        .as_any()
        .downcast_ref::<GenericListViewArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "Failed to downcast array to {}ListViewArray",
                O::PREFIX
            ))
        })?;

    let offsets = list_view.offsets();
    let sizes = list_view.sizes();
    let values = list_view.values();

    let mut start = usize::MAX;
    let mut end = 0usize;
    for (offset, size) in offsets.iter().zip(sizes.iter()) {
        if size.as_usize() > 0 {
            start = start.min(offset.as_usize());
            end = end.max(offset.as_usize() + size.as_usize());
        }
    }
    if end == 0 {
        start = 0;
    }

    let (offsets, values) = if start == 0 && end == values.len() {
        (offsets.clone(), Arc::clone(values))
    } else {
        let adjusted_offsets = offsets
            .iter()
            .zip(sizes.iter())
            .map(|(offset, size)| {
                if size.as_usize() > 0 {
                    O::usize_as(offset.as_usize() - start)
                } else {
                    O::usize_as(0)
                }
            })
            .collect();
        (adjusted_offsets, values.slice(start, end - start))
    };

    let values = cast_array_positionally_recursively_with_options(
        &values,
        target_field.data_type(),
        options,
    )?;
    let new_list_view = GenericListViewArray::<O>::try_new(
        target_field.clone(),
        offsets,
        sizes.clone(),
        values,
        list_view.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list_view))
}

fn cast_fixed_size_list_array_positionally(
    src: &ArrayRef,
    target_field: &FieldRef,
    size: i32,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to FixedSizeListArray".to_string())
        })?;

    let values = cast_array_positionally_recursively_with_options(
        list_array.values(),
        target_field.data_type(),
        options,
    )?;
    let new_list = FixedSizeListArray::try_new_with_length(
        target_field.clone(),
        size,
        values,
        list_array.nulls().cloned(),
        list_array.len(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_map_array(src: &ArrayRef, target_field: &FieldRef, sorted: bool) -> Result<ArrayRef> {
    let map_array = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
    })?;
    let entries: ArrayRef = Arc::new(map_array.entries().clone());
    let cast_entries = cast_array_recursively(&entries, target_field.data_type())?;
    let struct_entries = cast_entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Map entries must be struct arrays after casting".to_string())
        })?
        .clone();
    let new_map = MapArray::try_new(
        target_field.clone(),
        map_array.offsets().clone(),
        struct_entries,
        map_array.nulls().cloned(),
        sorted,
    )?;
    Ok(Arc::new(new_map))
}

fn cast_map_array_positionally(
    src: &ArrayRef,
    target_field: &FieldRef,
    sorted: bool,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let map_array = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
    })?;
    let entries: ArrayRef = Arc::new(map_array.entries().clone());
    let (offsets, entries) = visible_offset_slice(map_array.offsets(), &entries);
    let cast_entries = cast_array_positionally_recursively_with_options(
        &entries,
        target_field.data_type(),
        options,
    )?;
    let struct_entries = cast_entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Map entries must be struct arrays after casting".to_string())
        })?
        .clone();
    let new_map = MapArray::try_new(
        target_field.clone(),
        offsets,
        struct_entries,
        map_array.nulls().cloned(),
        sorted,
    )?;
    Ok(Arc::new(new_map))
}

fn cast_dictionary_array_positionally(
    src: &ArrayRef,
    target_value: &DataType,
    options: &CastOptions,
) -> Result<ArrayRef> {
    downcast_dictionary_array! {
        src => {
            let values = cast_array_positionally_recursively_with_options(src.values(), target_value, options)?;
            Ok(Arc::new(DictionaryArray::try_new(src.keys().clone(), values)?))
        }
        other => Err(DataFusionError::Internal(format!(
            "Failed to downcast array to DictionaryArray: {other}"
        ))),
    }
}

fn cast_run_end_encoded_array_positionally(
    src: &ArrayRef,
    target_type: &DataType,
    target_values: &FieldRef,
    options: &CastOptions,
) -> Result<ArrayRef> {
    match src.data_type() {
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => {
                cast_run_array_positionally::<Int16Type>(src, target_type, target_values, options)
            }
            DataType::Int32 => {
                cast_run_array_positionally::<Int32Type>(src, target_type, target_values, options)
            }
            DataType::Int64 => {
                cast_run_array_positionally::<Int64Type>(src, target_type, target_values, options)
            }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported RunEndEncoded run_ends type: {other}"
            ))),
        },
        other => Err(DataFusionError::Internal(format!(
            "Failed to downcast array to RunArray: {other}"
        ))),
    }
}

fn cast_run_array_positionally<K: RunEndIndexType>(
    src: &ArrayRef,
    target_type: &DataType,
    target_values: &FieldRef,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let run_array = src.as_any().downcast_ref::<RunArray<K>>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to RunArray".to_string())
    })?;
    let values = cast_array_positionally_recursively_with_options(
        &run_array.values_slice(),
        target_values.data_type(),
        options,
    )?;
    if !target_values.is_nullable() && values.logical_null_count() > 0 {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Found nulls for non-nullable RunEndEncoded field {:?}",
            target_values.name()
        ))
        .into());
    }
    let run_ends = PrimitiveArray::<K>::from_iter_values(run_array.run_ends().sliced_values());
    let new_run = RunArray::<K>::try_new(&run_ends, values.as_ref())?;
    if new_run.data_type() == target_type {
        Ok(Arc::new(new_run))
    } else {
        let data = new_run
            .into_data()
            .into_builder()
            .data_type(target_type.clone())
            .build()?;
        Ok(make_array(data))
    }
}

fn cast_union_array_positionally(
    src: &ArrayRef,
    target_fields: &UnionFields,
    options: &CastOptions,
) -> Result<ArrayRef> {
    let union_array = src.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to UnionArray".to_string())
    })?;
    let children = target_fields
        .iter()
        .map(|(type_id, target_field)| {
            cast_array_positionally_recursively_with_options(
                union_array.child(type_id),
                target_field.data_type(),
                options,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let new_union = UnionArray::try_new(
        target_fields.clone(),
        union_array.type_ids().clone(),
        union_array.offsets().cloned(),
        children,
    )?;
    Ok(Arc::new(new_union))
}

pub fn read_record_batches(data: &[u8]) -> Result<Vec<RecordBatch>> {
    let cursor = Cursor::new(data);
    let reader = StreamReader::try_new(cursor, None)?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

pub fn write_record_batches(batches: &[RecordBatch], schema: &Schema) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut writer = StreamWriter::try_new(&mut output, schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(output)
}

pub fn record_batch_with_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        batch.columns().to_vec(),
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, StructArray};
    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;

    fn make_struct_array(fields: Vec<Field>, columns: Vec<ArrayRef>) -> StructArray {
        let field_refs_vec: Vec<FieldRef> = fields.into_iter().map(Arc::new).collect();
        let field_refs: Fields = field_refs_vec.into();
        StructArray::new(field_refs, columns, None)
    }

    #[test]
    fn cast_struct_reorders_fields_by_name() {
        let a_values = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let b_values = Arc::new(Int32Array::from(vec![Some(10), Some(20)]));
        let a_ref: ArrayRef = a_values.clone();
        let b_ref: ArrayRef = b_values.clone();
        let struct_array = Arc::new(make_struct_array(
            vec![
                Field::new("b", DataType::Int32, true),
                Field::new("a", DataType::Int32, true),
            ],
            vec![b_ref, a_ref],
        ));

        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("b", DataType::Int32, true)),
                    Arc::new(Field::new("a", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let batch = RecordBatch::try_new(input_schema, vec![struct_array]).unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true)),
                    Arc::new(Field::new("b", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let casted = cast_record_batch_relaxed_tz(&batch, &target_schema).unwrap();
        let payload = casted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let a_cast = payload
            .column_by_name("a")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b_cast = payload
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        assert_eq!(a_cast.values(), a_values.values());
        assert_eq!(b_cast.values(), b_values.values());
    }

    #[test]
    fn cast_struct_populates_missing_optional_fields() {
        let a_values = Arc::new(Int32Array::from(vec![Some(5), Some(6)]));
        let a_ref: ArrayRef = a_values.clone();
        let struct_array = Arc::new(make_struct_array(
            vec![Field::new("a", DataType::Int32, true)],
            vec![a_ref],
        ));
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, true))].into()),
            true,
        )]));
        let batch = RecordBatch::try_new(input_schema, vec![struct_array]).unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true)),
                    Arc::new(Field::new("b", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let casted = cast_record_batch_relaxed_tz(&batch, &target_schema).unwrap();
        let payload = casted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let b_cast = payload
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(b_cast.null_count(), b_cast.len());
    }

    #[test]
    fn cast_array_positionally_struct_swapped_names_and_nullability() {
        use datafusion::arrow::array::{AsArray, StringArray};

        let struct_array: ArrayRef = Arc::new(make_struct_array(
            vec![
                Field::new("b", DataType::Int32, false),
                Field::new("a", DataType::Utf8, false),
            ],
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        ));
        let target_type = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new("b", DataType::Utf8, true)),
            ]
            .into(),
        );

        let casted = cast_array_positionally_recursively(&struct_array, &target_type).unwrap();
        assert_eq!(casted.data_type(), &target_type);
        let s = casted.as_struct();
        assert_eq!(
            s.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[10, 20]
        );
        assert_eq!(s.column(1).as_string::<i32>().value(0), "x");
    }

    #[test]
    fn cast_array_positionally_zero_field_struct() {
        let empty = Arc::new(StructArray::new_empty_fields(3, None)) as ArrayRef;
        let target_type = DataType::Struct(Fields::empty());
        let casted = cast_array_positionally_recursively(&empty, &target_type).unwrap();
        assert_eq!(casted.len(), 3);
        assert_eq!(casted.data_type(), &target_type);
    }

    #[test]
    fn cast_array_positionally_map_and_sliced_containers() {
        use datafusion::arrow::array::types::Int32Type as ArrowInt32Type;
        use datafusion::arrow::array::{Int64Array, ListViewArray, StringArray};
        use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};

        // Map with non-null values cast to nullable values, and sliced reverse direction.
        let entries = StructArray::new(
            vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", DataType::Int64, true)),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["drop", "keep"])),
                Arc::new(Int64Array::from(vec![None, Some(7)])),
            ],
            None,
        );
        let nullable_map_field =
            Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let full_map: ArrayRef = Arc::new(
            MapArray::try_new(
                nullable_map_field,
                OffsetBuffer::from_lengths([1, 1]),
                entries,
                None,
                false,
            )
            .unwrap(),
        );
        let sliced_map = full_map.slice(1, 1);

        let non_null_map_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Utf8, false)),
                        Arc::new(Field::new("value", DataType::Int64, false)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let narrowed =
            cast_array_positionally_recursively(&sliced_map, &non_null_map_type).unwrap();
        assert_eq!(narrowed.data_type(), &non_null_map_type);
        let widened = cast_array_positionally_recursively(&narrowed, full_map.data_type()).unwrap();
        assert_eq!(widened.data_type(), full_map.data_type());

        // Sliced List with hidden leading null narrows to non-nullable element cleanly.
        let nullable_list: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::new(Field::new_list_field(DataType::Int32, true)),
                OffsetBuffer::from_lengths([1, 2]),
                Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
                None,
            )
            .unwrap(),
        );
        let non_null_list_type =
            DataType::List(Arc::new(Field::new_list_field(DataType::Int32, false)));
        let narrowed_list =
            cast_array_positionally_recursively(&nullable_list.slice(1, 1), &non_null_list_type)
                .unwrap();
        assert_eq!(narrowed_list.data_type(), &non_null_list_type);

        // Sliced ListView with hidden leading null narrows to non-nullable element cleanly.
        let list_view: ArrayRef = Arc::new(
            ListViewArray::try_new(
                Arc::new(Field::new_list_field(DataType::Int32, true)),
                ScalarBuffer::from(vec![0i32, 1]),
                ScalarBuffer::from(vec![1i32, 2]),
                Arc::new(Int32Array::from(vec![None, Some(5), Some(6)])),
                None,
            )
            .unwrap(),
        );
        let non_null_lv_type =
            DataType::ListView(Arc::new(Field::new_list_field(DataType::Int32, false)));
        let narrowed_lv =
            cast_array_positionally_recursively(&list_view.slice(1, 1), &non_null_lv_type).unwrap();
        assert_eq!(narrowed_lv.data_type(), &non_null_lv_type);

        // Degenerate FixedSizeList(Struct, 0) preserves length.
        let inner_struct = Arc::new(make_struct_array(
            vec![Field::new("x", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
        )) as ArrayRef;
        let fsl_zero: ArrayRef = Arc::new(
            FixedSizeListArray::try_new_with_length(
                Arc::new(Field::new_list_field(
                    inner_struct.data_type().clone(),
                    false,
                )),
                0,
                inner_struct,
                None,
                3,
            )
            .unwrap(),
        );
        let fsl_target = DataType::FixedSizeList(
            Arc::new(Field::new_list_field(
                DataType::Struct(vec![Arc::new(Field::new("y", DataType::Int32, true))].into()),
                true,
            )),
            0,
        );
        let fsl_cast = cast_array_positionally_recursively(&fsl_zero, &fsl_target).unwrap();
        assert_eq!(fsl_cast.len(), 3);
        assert_eq!(fsl_cast.data_type(), &fsl_target);

        // Dictionary, RunEndEncoded, and Union wrapping Struct cast positionally.
        let dict_vals: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("b", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(vec![11, 22]))],
        ));
        let dict: ArrayRef = Arc::new(
            DictionaryArray::try_new(Int32Array::from(vec![Some(0), None]), dict_vals).unwrap(),
        );
        let nullable_struct_type =
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, true))].into());
        let dict_target = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(nullable_struct_type.clone()),
        );
        let dict_cast = cast_array_positionally_recursively(&dict, &dict_target).unwrap();
        assert_eq!(dict_cast.data_type(), &dict_target);

        let ree_vals: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("b", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        ));
        let ree: ArrayRef = Arc::new(
            RunArray::<ArrowInt32Type>::try_new(&Int32Array::from(vec![2, 4]), ree_vals.as_ref())
                .unwrap(),
        );
        let ree_target = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", nullable_struct_type.clone(), true)),
        );
        let ree_cast = cast_array_positionally_recursively(&ree, &ree_target).unwrap();
        assert_eq!(ree_cast.data_type(), &ree_target);
        assert_eq!(ree_cast.len(), 4);

        let union_src_fields: UnionFields = [(
            0,
            Arc::new(Field::new(
                "s",
                DataType::Struct(vec![Arc::new(Field::new("b", DataType::Int32, false))].into()),
                false,
            )),
        )]
        .into_iter()
        .collect();
        let union_child: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("b", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(vec![9, 10]))],
        ));
        let union_arr: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_src_fields,
                ScalarBuffer::from(vec![0i8, 0]),
                None,
                vec![union_child],
            )
            .unwrap(),
        );
        let union_target = DataType::Union(
            [(0, Arc::new(Field::new("u", nullable_struct_type, true)))]
                .into_iter()
                .collect(),
            datafusion::arrow::datatypes::UnionMode::Sparse,
        );
        let union_cast = cast_array_positionally_recursively(&union_arr, &union_target).unwrap();
        assert_eq!(union_cast.data_type(), &union_target);

        // Non-nullable struct target still rejects unmasked nulls.
        let nullable_struct: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("a", DataType::Int32, true)],
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
        ));
        let non_null_struct_type =
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, false))].into());
        assert!(
            cast_array_positionally_recursively(&nullable_struct, &non_null_struct_type).is_err()
        );
        let masked_null_struct: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(Field::new("a", DataType::Int32, true))].into(),
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
            Some(NullBuffer::from(vec![true, false])),
        ));
        assert!(
            cast_array_positionally_recursively(&masked_null_struct, &non_null_struct_type).is_ok()
        );
    }
}
