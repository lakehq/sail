// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_select::dictionary::garbage_collect_any_dictionary;
use arrow_select::take::take;
use datafusion::arrow::array::{
    AnyDictionaryArray, Array, ArrayData, ArrayRef, AsArray, DictionaryArray, FixedSizeListArray,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeListArray, LargeListViewArray, ListArray,
    ListViewArray, MapArray, PrimitiveArray, RecordBatch, RecordBatchOptions, StructArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array, UnionArray, downcast_integer_array,
    make_array, new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    ArrowNativeType, ArrowTimestampType, DataType, FieldRef, Fields, Int8Type, Int16Type,
    Int32Type, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type, UnionFields, UnionMode,
};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion_common::{DataFusionError, Result};

pub fn cast_record_batch_positionally(
    batch: RecordBatch,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let fields = schema.fields();
    let columns = batch.columns();
    let columns = fields
        .iter()
        .zip(columns)
        .map(|(field, column)| cast_array_positionally_recursively(column, field.data_type()))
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
    let src_type = src.data_type();
    if src_type == target_type {
        return Ok(src.clone());
    }

    match (src_type, target_type) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            cast_struct_array_positionally(src, target_fields)
        }
        (DataType::List(_), DataType::List(target_field)) => {
            cast_list_array_positionally(src, target_field)
        }
        (DataType::LargeList(_), DataType::LargeList(target_field)) => {
            cast_large_list_array_positionally(src, target_field)
        }
        (
            DataType::FixedSizeList(_, src_size),
            DataType::FixedSizeList(target_field, target_size),
        ) if src_size == target_size => {
            cast_fixed_size_list_array_positionally(src, target_field, *target_size)
        }
        (DataType::ListView(_), DataType::ListView(target_field)) => {
            cast_list_view_array_positionally(src, target_field)
        }
        (DataType::LargeListView(_), DataType::LargeListView(target_field)) => {
            cast_large_list_view_array_positionally(src, target_field)
        }
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            cast_map_array_positionally(src, target_field, *sorted)
        }
        (
            DataType::RunEndEncoded(src_ends, _),
            DataType::RunEndEncoded(target_ends, target_values),
        ) if src_ends.data_type() == target_ends.data_type() => {
            cast_run_end_array_positionally(src, target_type, target_values)
        }
        (DataType::Union(src_fields, src_mode), DataType::Union(target_fields, target_mode))
            if src_mode == target_mode && src_fields.len() == target_fields.len() =>
        {
            cast_union_array_positionally(src, src_fields, target_fields)
        }
        (DataType::Dictionary(src_k, _), DataType::Dictionary(dst_k, dst_v)) if src_k == dst_k => {
            cast_dictionary_array_positionally(src, dst_v)
        }
        _ => {
            let casted = cast(src, target_type)?;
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
        if let Some(child) = struct_array.column_by_name(target_field.name()) {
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

    let new_struct = StructArray::try_new_with_length(
        target_fields.clone(),
        new_children,
        struct_array.nulls().cloned(),
        struct_array.len(),
    )?;
    Ok(Arc::new(new_struct))
}

fn cast_struct_array_positionally(src: &ArrayRef, target_fields: &Fields) -> Result<ArrayRef> {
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
            cast_array_positionally_recursively(child, target_field.data_type())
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

fn cast_list_array_positionally(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
    })?;

    let values =
        cast_array_positionally_recursively(list_array.values(), target_field.data_type())?;
    let new_list = ListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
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

fn cast_large_list_array_positionally(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<LargeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to LargeListArray".to_string())
        })?;

    let values =
        cast_array_positionally_recursively(list_array.values(), target_field.data_type())?;
    let new_list = LargeListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        values,
        list_array.nulls().cloned(),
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
) -> Result<ArrayRef> {
    let map_array = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
    })?;
    let entries: ArrayRef = Arc::new(map_array.entries().clone());
    let cast_entries = cast_array_positionally_recursively(&entries, target_field.data_type())?;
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

fn cast_fixed_size_list_array_positionally(
    src: &ArrayRef,
    target_field: &FieldRef,
    target_size: i32,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to FixedSizeListArray".to_string())
        })?;
    let values =
        cast_array_positionally_recursively(list_array.values(), target_field.data_type())?;
    let new_list = FixedSizeListArray::try_new_with_length(
        target_field.clone(),
        target_size,
        values,
        list_array.nulls().cloned(),
        list_array.len(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_list_view_array_positionally(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<ListViewArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to ListViewArray".to_string())
        })?;
    let values =
        cast_array_positionally_recursively(list_array.values(), target_field.data_type())?;
    let new_list = ListViewArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        list_array.sizes().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_large_list_view_array_positionally(
    src: &ArrayRef,
    target_field: &FieldRef,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<LargeListViewArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to LargeListViewArray".to_string())
        })?;
    let values =
        cast_array_positionally_recursively(list_array.values(), target_field.data_type())?;
    let new_list = LargeListViewArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        list_array.sizes().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_run_end_array_positionally(
    src: &ArrayRef,
    target_type: &DataType,
    target_values: &FieldRef,
) -> Result<ArrayRef> {
    let data = src.to_data();
    let [run_ends, raw_values] = data.child_data() else {
        return Err(DataFusionError::Internal(
            "RunEndEncoded array must have two child arrays".to_string(),
        ));
    };
    let values = make_array(raw_values.clone());
    let cast_values = cast_array_positionally_recursively(&values, target_values.data_type())?;
    if !target_values.is_nullable() && cast_values.logical_null_count() > 0 {
        return Err(DataFusionError::Plan(format!(
            "Non-nullable run-end values field '{}' contains nulls",
            target_values.name()
        )));
    }
    let built = ArrayData::builder(target_type.clone())
        .len(data.len())
        .offset(data.offset())
        .add_child_data(run_ends.clone())
        .add_child_data(cast_values.into_data())
        .build()?;
    Ok(make_array(built))
}

fn cast_union_array_positionally(
    src: &ArrayRef,
    src_fields: &UnionFields,
    target_fields: &UnionFields,
) -> Result<ArrayRef> {
    let union_array = src.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to UnionArray".to_string())
    })?;
    let mut children = Vec::with_capacity(target_fields.len());
    for ((src_id, _), (dst_id, target_field)) in src_fields.iter().zip(target_fields.iter()) {
        if src_id != dst_id {
            return Ok(cast(
                src,
                &DataType::Union(
                    target_fields.clone(),
                    if union_array.offsets().is_some() {
                        UnionMode::Dense
                    } else {
                        UnionMode::Sparse
                    },
                ),
            )?);
        }
        let child = union_array.child(src_id);
        let casted = cast_array_positionally_recursively(child, target_field.data_type())?;
        if !target_field.is_nullable() && casted.logical_null_count() > 0 {
            return Err(DataFusionError::Plan(format!(
                "Non-nullable union field '{}' contains nulls",
                target_field.name()
            )));
        }
        children.push(casted);
    }
    let new_union = UnionArray::try_new(
        target_fields.clone(),
        union_array.type_ids().clone(),
        union_array.offsets().cloned(),
        children,
    )?;
    Ok(Arc::new(new_union))
}

fn cast_dictionary_array_positionally(src: &ArrayRef, target_value: &DataType) -> Result<ArrayRef> {
    let dict = src.as_any_dictionary();
    let values = if let DataType::Dictionary(inner_k, inner_v) = target_value
        && !matches!(dict.values().data_type(), DataType::Dictionary(..))
    {
        wrap_as_dictionary(dict.values(), inner_k, inner_v)?
    } else {
        cast_array_positionally_recursively(dict.values(), target_value)?
    };
    if values.len() < dict.values().len() {
        return Err(DataFusionError::Internal(
            "Dictionary value positional cast produced fewer dictionary values".to_string(),
        ));
    }
    Ok(dict.with_values(values))
}

fn dict_key_capacity(key_type: &DataType) -> Option<usize> {
    match key_type {
        DataType::Int8 => Some(1 << 7),
        DataType::UInt8 => Some(1 << 8),
        DataType::Int16 => Some(1 << 15),
        DataType::UInt16 => Some(1 << 16),
        DataType::Int32 => Some(1 << 31),
        DataType::UInt32 => Some(1 << 32),
        DataType::Int64 | DataType::UInt64 => Some(usize::MAX),
        _ => None,
    }
}

fn build_dictionary_from_assigned_keys(
    key_type: &DataType,
    assigned: Vec<Option<usize>>,
    values: ArrayRef,
) -> Result<ArrayRef> {
    macro_rules! make_dict {
        ($arr_ty:ident, $dict_ty:ident, $native:ty) => {{
            let mut keys = Vec::with_capacity(assigned.len());
            for item in assigned {
                match item {
                    Some(idx) => {
                        let k = <$native>::try_from(idx).map_err(|_| {
                            DataFusionError::Execution(format!(
                                "Dictionary key index {idx} overflows {key_type:?}"
                            ))
                        })?;
                        keys.push(Some(k));
                    }
                    None => keys.push(None),
                }
            }
            let key_arr = $arr_ty::from(keys);
            Ok(Arc::new(DictionaryArray::<$dict_ty>::try_new(key_arr, values)?) as ArrayRef)
        }};
    }
    match key_type {
        DataType::Int8 => make_dict!(Int8Array, Int8Type, i8),
        DataType::UInt8 => make_dict!(UInt8Array, UInt8Type, u8),
        DataType::Int16 => make_dict!(Int16Array, Int16Type, i16),
        DataType::UInt16 => make_dict!(UInt16Array, UInt16Type, u16),
        DataType::Int32 => make_dict!(Int32Array, Int32Type, i32),
        DataType::UInt32 => make_dict!(UInt32Array, UInt32Type, u32),
        DataType::Int64 => make_dict!(Int64Array, Int64Type, i64),
        DataType::UInt64 => make_dict!(UInt64Array, UInt64Type, u64),
        other => Err(DataFusionError::Internal(format!(
            "Unsupported dictionary key type: {other:?}"
        ))),
    }
}

/// Reconstructs a `Dictionary(key_type, value_type)` array of the exact same logical
/// length as `src_values` when `src_values` was flattened from a direct nested dictionary.
fn wrap_as_dictionary(
    src_values: &ArrayRef,
    key_type: &DataType,
    value_type: &DataType,
) -> Result<ArrayRef> {
    let flat_values = if let DataType::Dictionary(next_k, next_v) = value_type
        && !matches!(src_values.data_type(), DataType::Dictionary(..))
    {
        wrap_as_dictionary(src_values, next_k, next_v)?
    } else {
        cast_array_positionally_recursively(src_values, value_type)?
    };

    let capacity = dict_key_capacity(key_type).ok_or_else(|| {
        DataFusionError::Internal(format!("Unsupported dictionary key type: {key_type:?}"))
    })?;
    let len = flat_values.len();
    let logical_nulls = flat_values.logical_nulls();
    let null_count = logical_nulls.as_ref().map_or(0, |n| n.null_count());
    let valid_count = len.saturating_sub(null_count);

    if null_count == 0 && len <= capacity {
        let assigned = (0..len).map(Some).collect();
        return build_dictionary_from_assigned_keys(key_type, assigned, flat_values);
    }

    if valid_count <= capacity {
        let mut assigned = Vec::with_capacity(len);
        let mut valid_indices = Vec::with_capacity(valid_count);
        for i in 0..len {
            if logical_nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                assigned.push(None);
            } else {
                assigned.push(Some(valid_indices.len()));
                valid_indices.push(i as u64);
            }
        }
        let compact_values = if valid_indices.is_empty() {
            new_null_array(flat_values.data_type(), 0)
        } else {
            take(
                flat_values.as_ref(),
                &UInt64Array::from(valid_indices),
                None,
            )?
        };
        return build_dictionary_from_assigned_keys(key_type, assigned, compact_values);
    }

    // `valid_count > capacity` (e.g. `Dictionary(Int32, Dictionary(Int8, V))` where outer had
    // duplicate references into <= 128 inner values): deduplicate valid entries.
    let mut assigned = Vec::with_capacity(len);
    let mut unique_indices: Vec<u64> = Vec::new();
    if let Ok(converter) = RowConverter::new(vec![SortField::new(flat_values.data_type().clone())])
    {
        let rows = converter.convert_columns(&[Arc::clone(&flat_values)])?;
        let mut seen: HashMap<&[u8], usize> = HashMap::new();
        for i in 0..len {
            if logical_nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                assigned.push(None);
            } else {
                let row_bytes = rows.row(i).data();
                let next_id = unique_indices.len();
                let id = *seen.entry(row_bytes).or_insert_with(|| {
                    unique_indices.push(i as u64);
                    next_id
                });
                assigned.push(Some(id));
            }
        }
    } else {
        for i in 0..len {
            if logical_nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                assigned.push(None);
            } else {
                let elem = flat_values.slice(i, 1);
                if let Some(pos) = unique_indices
                    .iter()
                    .position(|&u| flat_values.slice(u as usize, 1).as_ref() == elem.as_ref())
                {
                    assigned.push(Some(pos));
                } else {
                    assigned.push(Some(unique_indices.len()));
                    unique_indices.push(i as u64);
                }
            }
        }
    }
    let unique_values = take(
        flat_values.as_ref(),
        &UInt64Array::from(unique_indices),
        None,
    )?;
    build_dictionary_from_assigned_keys(key_type, assigned, unique_values)
}

/// Returns `true` when any field in `schema` contains a direct `Dictionary(K1, Dictionary(K2, V))`
/// type (at any nesting depth), which Arrow IPC FlatBuffers cannot encode directly.
pub fn has_direct_nested_dictionary(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| data_type_has_direct_nested_dictionary(f.data_type()))
}

fn data_type_has_direct_nested_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, values) => {
            matches!(values.as_ref(), DataType::Dictionary(..))
                || data_type_has_direct_nested_dictionary(values)
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => data_type_has_direct_nested_dictionary(f.data_type()),
        DataType::RunEndEncoded(_, v) => data_type_has_direct_nested_dictionary(v.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_has_direct_nested_dictionary(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_has_direct_nested_dictionary(f.data_type())),
        _ => false,
    }
}

/// Collapses every direct `Dictionary(K1, Dictionary(K2, V))` in `schema` into `Dictionary(K1, V)`
/// so Arrow IPC writers can serialize it without overflowing `K1`.
pub fn collapse_direct_nested_dictionary_schema(schema: &Schema) -> SchemaRef {
    if !has_direct_nested_dictionary(schema) {
        return Arc::new(schema.clone());
    }
    let fields: Fields = schema
        .fields()
        .iter()
        .map(collapse_field_direct_nested_dictionary)
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn collapse_field_direct_nested_dictionary(field: &FieldRef) -> FieldRef {
    if !data_type_has_direct_nested_dictionary(field.data_type()) {
        return Arc::clone(field);
    }
    let collapsed = collapse_type_direct_nested_dictionary(field.data_type());
    Arc::new(field.as_ref().clone().with_data_type(collapsed))
}

fn collapse_type_direct_nested_dictionary(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Dictionary(k, v) => {
            let collapsed_v = collapse_type_direct_nested_dictionary(v);
            match collapsed_v {
                DataType::Dictionary(_, inner_v) => DataType::Dictionary(k.clone(), inner_v),
                other => DataType::Dictionary(k.clone(), Box::new(other)),
            }
        }
        DataType::List(f) => DataType::List(collapse_field_direct_nested_dictionary(f)),
        DataType::LargeList(f) => DataType::LargeList(collapse_field_direct_nested_dictionary(f)),
        DataType::FixedSizeList(f, size) => {
            DataType::FixedSizeList(collapse_field_direct_nested_dictionary(f), *size)
        }
        DataType::ListView(f) => DataType::ListView(collapse_field_direct_nested_dictionary(f)),
        DataType::LargeListView(f) => {
            DataType::LargeListView(collapse_field_direct_nested_dictionary(f))
        }
        DataType::Map(f, sorted) => {
            DataType::Map(collapse_field_direct_nested_dictionary(f), *sorted)
        }
        DataType::RunEndEncoded(r, v) => {
            DataType::RunEndEncoded(Arc::clone(r), collapse_field_direct_nested_dictionary(v))
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(collapse_field_direct_nested_dictionary)
                .collect(),
        ),
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, f)| (id, collapse_field_direct_nested_dictionary(f)))
                .collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

/// Collapses every direct `Dictionary(K1, Dictionary(K2, V))` column in `batch` into
/// `Dictionary(K1, V)` while preserving `K1` keys and value count (`<= |K1|`).
pub fn collapse_direct_nested_dictionaries(batch: &RecordBatch) -> Result<RecordBatch> {
    if !has_direct_nested_dictionary(batch.schema_ref()) {
        return Ok(batch.clone());
    }
    let schema = collapse_direct_nested_dictionary_schema(batch.schema_ref());
    let columns = batch
        .columns()
        .iter()
        .map(collapse_array_direct_nested_dictionaries)
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

fn extract_dictionary_keys_usize(keys: &dyn Array) -> Result<Vec<Option<usize>>> {
    let mut out = Vec::with_capacity(keys.len());
    downcast_integer_array!(
        keys => {
            for i in 0..keys.len() {
                if keys.is_null(i) {
                    out.push(None);
                } else {
                    let idx = keys.value(i).to_usize().ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "Negative dictionary key index: {:?}",
                            keys.value(i)
                        ))
                    })?;
                    out.push(Some(idx));
                }
            }
            Ok(out)
        },
        other => Err(DataFusionError::Internal(format!(
            "Unsupported dictionary key array type: {other:?}"
        )))
    )
}

fn collapse_stacked_union_dictionary(
    outer_key_type: &DataType,
    outer: &dyn AnyDictionaryArray,
    inner: &dyn AnyDictionaryArray,
) -> Result<ArrayRef> {
    let outer_keys = extract_dictionary_keys_usize(outer.keys())?;
    let inner_keys = extract_dictionary_keys_usize(inner.keys())?;
    let propagated_outer: Vec<Option<usize>> = outer_keys
        .into_iter()
        .map(|opt_k| {
            let k = opt_k?;
            inner_keys.get(k).copied().flatten().map(|_| k)
        })
        .collect();
    if inner.values().is_empty() {
        return build_dictionary_from_assigned_keys(
            outer_key_type,
            propagated_outer,
            inner.values().slice(0, 0),
        );
    }
    let safe_inner_keys: UInt64Array = inner_keys
        .into_iter()
        .map(|opt| opt.unwrap_or(0) as u64)
        .collect();
    let final_values = take(inner.values().as_ref(), &safe_inner_keys, None)?;
    build_dictionary_from_assigned_keys(outer_key_type, propagated_outer, final_values)
}

fn collapse_array_direct_nested_dictionaries(src: &ArrayRef) -> Result<ArrayRef> {
    if !data_type_has_direct_nested_dictionary(src.data_type()) {
        return Ok(Arc::clone(src));
    }
    match src.data_type() {
        DataType::Dictionary(outer_k, _) => {
            let src_dict = src.as_any_dictionary();
            let gc_holder =
                if crate::data_type::contains_narrow_run_end(src_dict.values().data_type())
                    && src_dict.values().len() > i16::MAX as usize
                {
                    Some(garbage_collect_any_dictionary(src_dict)?)
                } else {
                    None
                };
            let outer = gc_holder
                .as_ref()
                .map_or(src_dict, |arr| arr.as_any_dictionary());
            let collapsed_values = collapse_array_direct_nested_dictionaries(outer.values())?;
            if let DataType::Dictionary(_, inner_v) = collapsed_values.data_type() {
                let inner = collapsed_values.as_any_dictionary();
                if matches!(inner_v.as_ref(), DataType::Union(..)) && inner.keys().null_count() > 0
                {
                    return collapse_stacked_union_dictionary(outer_k, outer, inner);
                }
                let final_values = take(inner.values().as_ref(), inner.keys(), None)?;
                if final_values.len() < outer.values().len() {
                    return Err(DataFusionError::Internal(
                        "Collapsed nested dictionary values shorter than outer dictionary"
                            .to_string(),
                    ));
                }
                Ok(outer.with_values(final_values))
            } else {
                Ok(outer.with_values(collapsed_values))
            }
        }
        DataType::Struct(fields) => {
            let struct_array = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to StructArray".to_string())
            })?;
            let new_fields: Fields = fields
                .iter()
                .map(collapse_field_direct_nested_dictionary)
                .collect();
            let new_children = struct_array
                .columns()
                .iter()
                .map(collapse_array_direct_nested_dictionaries)
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                new_fields,
                new_children,
                struct_array.nulls().cloned(),
                struct_array.len(),
            )?))
        }
        DataType::List(f) => {
            let list = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
            })?;
            let values = collapse_array_direct_nested_dictionaries(list.values())?;
            Ok(Arc::new(ListArray::try_new(
                collapse_field_direct_nested_dictionary(f),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::LargeList(f) => {
            let list = src
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListArray".to_string(),
                    )
                })?;
            let values = collapse_array_direct_nested_dictionaries(list.values())?;
            Ok(Arc::new(LargeListArray::try_new(
                collapse_field_direct_nested_dictionary(f),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::FixedSizeList(f, size) => {
            let list = src
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to FixedSizeListArray".to_string(),
                    )
                })?;
            let values = collapse_array_direct_nested_dictionaries(list.values())?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                collapse_field_direct_nested_dictionary(f),
                *size,
                values,
                list.nulls().cloned(),
                list.len(),
            )?))
        }
        DataType::ListView(f) => {
            let list = src
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to ListViewArray".to_string(),
                    )
                })?;
            let values = collapse_array_direct_nested_dictionaries(list.values())?;
            Ok(Arc::new(ListViewArray::try_new(
                collapse_field_direct_nested_dictionary(f),
                list.offsets().clone(),
                list.sizes().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::LargeListView(f) => {
            let list = src
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListViewArray".to_string(),
                    )
                })?;
            let values = collapse_array_direct_nested_dictionaries(list.values())?;
            Ok(Arc::new(LargeListViewArray::try_new(
                collapse_field_direct_nested_dictionary(f),
                list.offsets().clone(),
                list.sizes().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::Map(f, sorted) => {
            let map = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
            })?;
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let collapsed_entries = collapse_array_direct_nested_dictionaries(&entries)?;
            let struct_entries = collapsed_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Map entries must remain StructArray after nested dictionary collapse"
                            .to_string(),
                    )
                })?
                .clone();
            Ok(Arc::new(MapArray::try_new(
                collapse_field_direct_nested_dictionary(f),
                map.offsets().clone(),
                struct_entries,
                map.nulls().cloned(),
                *sorted,
            )?))
        }
        DataType::RunEndEncoded(_, _) => {
            let collapsed_type = collapse_type_direct_nested_dictionary(src.data_type());
            let data = src.to_data();
            let [run_ends, raw_values] = data.child_data() else {
                return Err(DataFusionError::Internal(
                    "RunEndEncoded array must have two child arrays".to_string(),
                ));
            };
            let values = make_array(raw_values.clone());
            let collapsed_values = collapse_array_direct_nested_dictionaries(&values)?;
            let built = ArrayData::builder(collapsed_type)
                .len(data.len())
                .offset(data.offset())
                .add_child_data(run_ends.clone())
                .add_child_data(collapsed_values.into_data())
                .build()?;
            Ok(make_array(built))
        }
        DataType::Union(fields, _) => {
            let union_array = src.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to UnionArray".to_string())
            })?;
            let collapsed_fields: UnionFields = fields
                .iter()
                .map(|(id, f)| (id, collapse_field_direct_nested_dictionary(f)))
                .collect();
            let mut children = Vec::with_capacity(fields.len());
            for (id, _) in fields.iter() {
                children.push(collapse_array_direct_nested_dictionaries(
                    union_array.child(id),
                )?);
            }
            Ok(Arc::new(UnionArray::try_new(
                collapsed_fields,
                union_array.type_ids().clone(),
                union_array.offsets().cloned(),
                children,
            )?))
        }
        _ => Ok(Arc::clone(src)),
    }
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
    fn positional_cast_preserves_nested_containers_and_dictionary_element_names() {
        use datafusion::arrow::array::{RunArray, StringArray};
        use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};

        let item_list = ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 3])),
            Arc::new(StringArray::from(vec![Some("x"), None, Some("z")])),
            None,
        );
        let dict_of_list = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(item_list.clone()),
        )
        .unwrap();

        let fsl = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            2,
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
            None,
        );
        let lv = ListViewArray::new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0, 1, 2]),
            ScalarBuffer::from(vec![1, 1, 1]),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
            None,
        );
        let llv = LargeListViewArray::new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0i64, 1, 2]),
            ScalarBuffer::from(vec![1i64, 1, 1]),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
            None,
        );
        let ree_list =
            RunArray::<Int16Type>::try_new(&Int16Array::from(vec![2i16, 3]), &item_list).unwrap();
        let item_list_3 = ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            None,
        );
        let src_union_fields: UnionFields = [(
            0i8,
            Arc::new(Field::new(
                "u",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            )),
        )]
        .into_iter()
        .collect();
        let union_arr = UnionArray::try_new(
            src_union_fields,
            ScalarBuffer::from(vec![0i8, 0, 0]),
            None,
            vec![Arc::new(item_list_3)],
        )
        .unwrap();

        let src_schema = Arc::new(Schema::new(vec![
            Field::new("d", dict_of_list.data_type().clone(), true),
            Field::new("fsl", fsl.data_type().clone(), true),
            Field::new("lv", lv.data_type().clone(), true),
            Field::new("llv", llv.data_type().clone(), true),
            Field::new("ree", ree_list.data_type().clone(), true),
            Field::new("un", union_arr.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            src_schema,
            vec![
                Arc::new(dict_of_list),
                Arc::new(fsl),
                Arc::new(lv),
                Arc::new(llv),
                Arc::new(ree_list),
                Arc::new(union_arr),
            ],
        )
        .unwrap();

        let elem_utf8_list = DataType::List(Arc::new(Field::new("element", DataType::Utf8, true)));
        let mut union_meta = HashMap::new();
        union_meta.insert("sail:tag".to_string(), "v1".to_string());
        let dst_union_fields: UnionFields = [(
            0i8,
            Arc::new(Field::new("u", elem_utf8_list.clone(), true).with_metadata(union_meta)),
        )]
        .into_iter()
        .collect();
        let dst_schema = Arc::new(Schema::new(vec![
            Field::new(
                "d",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(elem_utf8_list.clone())),
                true,
            ),
            Field::new(
                "fsl",
                DataType::FixedSizeList(Arc::new(Field::new("element", DataType::Int32, true)), 2),
                true,
            ),
            Field::new(
                "lv",
                DataType::ListView(Arc::new(Field::new("element", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "llv",
                DataType::LargeListView(Arc::new(Field::new("element", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "ree",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int16, false)),
                    Arc::new(Field::new("values", elem_utf8_list, true)),
                ),
                true,
            ),
            Field::new(
                "un",
                DataType::Union(dst_union_fields, UnionMode::Sparse),
                false,
            ),
        ]));

        let casted = cast_record_batch_positionally(batch, Arc::clone(&dst_schema)).unwrap();
        assert_eq!(casted.schema(), dst_schema);
        assert_eq!(casted.num_rows(), 3);
    }

    #[test]
    fn stacked_dictionary_collapse_ipc_and_restore_round_trips() {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::buffer::ScalarBuffer;

        // 1) Dict(Int8, Dict(Int8, Utf8)) with 128 valid strings + 1 null inner key = 128 outer values
        let inner_strings: Vec<String> = (0..128).map(|i| format!("s_{i}")).collect();
        let mut inner_keys: Vec<Option<i8>> = (0..127i8).map(Some).collect();
        inner_keys.push(None); // 127 valid + 1 null = 128 entries in inner_dict
        let inner_dict = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(inner_keys),
            Arc::new(StringArray::from(inner_strings)),
        )
        .unwrap();
        let outer_dict = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(127), None, Some(64)]),
            Arc::new(inner_dict),
        )
        .unwrap();

        // 2) Dict(Int32, Dict(Int8, Utf8)) where outer has 200 duplicate entries referencing 5 inner strings
        let inner_5 = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from_iter_values((0..200).map(|i| (i % 5) as i8)),
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
        )
        .unwrap();
        let outer_wide = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(199), Some(150), Some(3)]),
            Arc::new(inner_5),
        )
        .unwrap();

        // 3) Dict(Int16, Dict(Int8, Union)) exercising non-RowConverter dedup path (> 128 outer entries)
        let union_fields: UnionFields = [(0i8, Arc::new(Field::new("i", DataType::Int32, true)))]
            .into_iter()
            .collect();
        let union_vals = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![0i8, 0, 0]),
            None,
            vec![Arc::new(Int32Array::from(vec![10, 20, 30]))],
        )
        .unwrap();
        let inner_union_dict = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from_iter_values((0..150).map(|i| (i % 3) as i8)),
            Arc::new(union_vals),
        )
        .unwrap();
        let outer_union_dict = DictionaryArray::<Int16Type>::try_new(
            Int16Array::from(vec![Some(0), Some(149), Some(75), None]),
            Arc::new(inner_union_dict),
        )
        .unwrap();

        let orig_schema = Arc::new(Schema::new(vec![
            Field::new("c1", outer_dict.data_type().clone(), true),
            Field::new("c2", outer_wide.data_type().clone(), true),
            Field::new("c3", outer_union_dict.data_type().clone(), true),
        ]));
        let orig_batch = RecordBatch::try_new(
            Arc::clone(&orig_schema),
            vec![
                Arc::new(outer_dict),
                Arc::new(outer_wide),
                Arc::new(outer_union_dict),
            ],
        )
        .unwrap();

        assert!(has_direct_nested_dictionary(&orig_schema));
        let collapsed = collapse_direct_nested_dictionaries(&orig_batch).unwrap();
        assert!(!has_direct_nested_dictionary(collapsed.schema_ref()));

        // Must serialize through Arrow IPC StreamWriter without FlatBuffer error
        let ipc_bytes =
            write_record_batches(std::slice::from_ref(&collapsed), collapsed.schema_ref()).unwrap();
        let decoded = read_record_batches(&ipc_bytes).unwrap();
        assert_eq!(decoded.len(), 1);

        let restored = cast_record_batch_positionally(
            decoded.into_iter().next().unwrap(),
            Arc::clone(&orig_schema),
        )
        .unwrap();
        assert_eq!(restored.schema(), orig_schema);
        assert_eq!(
            cast(restored.column(0), &DataType::Utf8).unwrap().as_ref(),
            cast(orig_batch.column(0), &DataType::Utf8)
                .unwrap()
                .as_ref()
        );
        assert_eq!(
            cast(restored.column(1), &DataType::Utf8).unwrap().as_ref(),
            cast(orig_batch.column(1), &DataType::Utf8)
                .unwrap()
                .as_ref()
        );
        assert_eq!(restored.column(2).null_count(), 1);
    }

    #[test]
    fn positional_cast_and_collapse_preserve_zero_size_fixed_list_and_empty_struct() {
        let src_fsl_field = Arc::new(Field::new("item", DataType::Int32, true));
        let dst_fsl_field = Arc::new(Field::new("element", DataType::Int32, true));
        let fsl0 = FixedSizeListArray::try_new_with_length(
            Arc::clone(&src_fsl_field),
            0,
            Arc::new(Int32Array::from(Vec::<i32>::new())),
            None,
            3,
        )
        .unwrap();
        let empty_struct =
            StructArray::try_new_with_length(Fields::empty(), vec![], None, 3).unwrap();

        let src_schema = Arc::new(Schema::new(vec![
            Field::new("fsl0", DataType::FixedSizeList(src_fsl_field, 0), false),
            Field::new("empty_s", DataType::Struct(Fields::empty()), false),
        ]));
        let dst_schema = Arc::new(Schema::new(vec![
            Field::new("fsl0", DataType::FixedSizeList(dst_fsl_field, 0), false),
            Field::new("empty_s", DataType::Struct(Fields::empty()), false),
        ]));
        let batch =
            RecordBatch::try_new(src_schema, vec![Arc::new(fsl0), Arc::new(empty_struct)]).unwrap();

        let cast_batch = cast_record_batch_positionally(batch, Arc::clone(&dst_schema)).unwrap();
        assert_eq!(cast_batch.schema(), dst_schema);
        assert_eq!(cast_batch.num_rows(), 3);
        assert_eq!(cast_batch.column(0).len(), 3);
        assert_eq!(cast_batch.column(1).len(), 3);

        // Also exercise collapse_direct_nested_dictionaries on FixedSizeList(Dictionary(Int8, Dictionary(Int8, Utf8)), 0)
        let stacked = DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Utf8),
            )),
        );
        let stacked_field = Arc::new(Field::new("item", stacked.clone(), true));
        let empty_stacked = new_null_array(&stacked, 0);
        let fsl0_stacked = FixedSizeListArray::try_new_with_length(
            Arc::clone(&stacked_field),
            0,
            empty_stacked,
            None,
            3,
        )
        .unwrap();
        let stacked_schema = Arc::new(Schema::new(vec![Field::new(
            "fsl0_stacked",
            DataType::FixedSizeList(stacked_field, 0),
            false,
        )]));
        let stacked_batch =
            RecordBatch::try_new(stacked_schema, vec![Arc::new(fsl0_stacked)]).unwrap();
        let collapsed = collapse_direct_nested_dictionaries(&stacked_batch).unwrap();
        assert_eq!(collapsed.num_rows(), 3);
        assert_eq!(collapsed.column(0).len(), 3);
    }

    #[test]
    fn stacked_union_dictionary_with_null_inner_keys_round_trips() {
        use datafusion::arrow::buffer::ScalarBuffer;

        // Non-nullable union child: raw `take` with null inner keys would error without null propagation!
        let union_fields: UnionFields = [(0i8, Arc::new(Field::new("i", DataType::Int32, false)))]
            .into_iter()
            .collect();
        let union_vals = UnionArray::try_new(
            union_fields.clone(),
            ScalarBuffer::from(vec![0i8, 0]),
            None,
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();
        // Inner dict has a null at index 1!
        let inner = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(union_vals),
        )
        .unwrap();
        // Outer dict indexes: valid->10, valid->inner_null (index 1), outer_null, valid->20
        let outer = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), None, Some(2)]),
            Arc::new(inner),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "su",
            outer.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(outer)]).unwrap();

        let collapsed = collapse_direct_nested_dictionaries(&batch).unwrap();
        assert_eq!(collapsed.column(0).logical_null_count(), 2);
        let nulls = collapsed.column(0).logical_nulls().unwrap();
        assert!(nulls.is_valid(0));
        assert!(nulls.is_null(1));
        assert!(nulls.is_null(2));
        assert!(nulls.is_valid(3));

        let ipc_bytes =
            write_record_batches(std::slice::from_ref(&collapsed), collapsed.schema_ref()).unwrap();
        let decoded = read_record_batches(&ipc_bytes).unwrap();
        let restored = cast_record_batch_positionally(
            decoded.into_iter().next().unwrap(),
            Arc::clone(&schema),
        )
        .unwrap();
        assert_eq!(restored.schema(), schema);
        let restored_nulls = restored.column(0).logical_nulls().unwrap();
        assert!(restored_nulls.is_valid(0));
        assert!(restored_nulls.is_null(1));
        assert!(restored_nulls.is_null(2));
        assert!(restored_nulls.is_valid(3));

        // Also test all-null inner dictionary with 0 union values!
        let empty_union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(Vec::<i8>::new()),
            None,
            vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
        )
        .unwrap();
        let inner_empty = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![None, None]),
            Arc::new(empty_union),
        )
        .unwrap();
        let outer_empty = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(inner_empty),
        )
        .unwrap();
        let empty_batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(outer_empty)]).unwrap();
        let collapsed_empty = collapse_direct_nested_dictionaries(&empty_batch).unwrap();
        assert_eq!(collapsed_empty.column(0).logical_null_count(), 3);
    }
}
