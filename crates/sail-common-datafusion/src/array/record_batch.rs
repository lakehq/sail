// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray,
    ListViewArray, MapArray, PrimitiveArray, RecordBatch, RecordBatchOptions, StructArray,
    new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, FieldRef, Fields, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion_common::{DataFusionError, Result};
use sail_common::utils::string::spark_case_insensitive_name_eq;

use crate::variant::{is_marked_variant_storage_type, is_variant_storage_field};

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
    cast_array_recursively_impl(src, target_type, false)
}

pub fn cast_array_recursively_case_insensitive(
    src: &ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef> {
    cast_array_recursively_impl(src, target_type, true)
}

fn find_struct_child<'a>(
    struct_array: &'a StructArray,
    target_name: &str,
    case_insensitive: bool,
) -> Result<Option<&'a ArrayRef>> {
    if !case_insensitive {
        return Ok(struct_array.column_by_name(target_name));
    }
    let mut matched: Option<&ArrayRef> = None;
    for (index, field) in struct_array.fields().iter().enumerate() {
        if spark_case_insensitive_name_eq(field.name(), target_name) {
            if matched.is_some() {
                return Err(DataFusionError::Plan(format!(
                    "Found duplicate field '{target_name}' in nested struct under case-insensitive matching"
                )));
            }
            matched = struct_array.columns().get(index);
        }
    }
    Ok(matched)
}

fn cast_array_recursively_impl(
    src: &ArrayRef,
    target_type: &DataType,
    case_insensitive: bool,
) -> Result<ArrayRef> {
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
            let struct_case_insensitive = case_insensitive
                && !is_marked_variant_storage_type(src_type)
                && !is_marked_variant_storage_type(target_type);
            cast_struct_array_impl(src, target_fields, struct_case_insensitive)
        }
        (DataType::List(_), DataType::List(target_field)) => cast_list_array_impl(
            src,
            target_field,
            case_insensitive && !is_variant_storage_field(target_field),
        ),
        (DataType::LargeList(_), DataType::LargeList(target_field)) => cast_large_list_array_impl(
            src,
            target_field,
            case_insensitive && !is_variant_storage_field(target_field),
        ),
        (
            DataType::FixedSizeList(_, src_len),
            DataType::FixedSizeList(target_field, target_len),
        ) if src_len == target_len => cast_fixed_size_list_array_impl(
            src,
            target_field,
            *target_len,
            case_insensitive && !is_variant_storage_field(target_field),
        ),
        (DataType::ListView(_), DataType::ListView(target_field)) => cast_list_view_array_impl(
            src,
            target_field,
            case_insensitive && !is_variant_storage_field(target_field),
        ),
        (DataType::LargeListView(_), DataType::LargeListView(target_field)) => {
            cast_large_list_view_array_impl(
                src,
                target_field,
                case_insensitive && !is_variant_storage_field(target_field),
            )
        }
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            cast_map_array_impl(src, target_field, *sorted, case_insensitive)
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
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            cast_map_array_positionally(src, target_field, *sorted)
        }
        _ => {
            let casted = cast(src, target_type)?;
            Ok(casted)
        }
    }
}

fn cast_struct_array_impl(
    src: &ArrayRef,
    target_fields: &Fields,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let struct_array = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to StructArray".to_string())
    })?;

    let mut new_children: Vec<ArrayRef> = Vec::with_capacity(target_fields.len());
    for target_field in target_fields.iter() {
        if let Some(child) = find_struct_child(struct_array, target_field.name(), case_insensitive)?
        {
            let child_case_insensitive =
                case_insensitive && !is_variant_storage_field(target_field);
            new_children.push(cast_array_recursively_impl(
                child,
                target_field.data_type(),
                child_case_insensitive,
            )?);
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

fn cast_list_array_impl(
    src: &ArrayRef,
    target_field: &FieldRef,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let list_array = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
    })?;

    let values = cast_array_recursively_impl(
        list_array.values(),
        target_field.data_type(),
        case_insensitive,
    )?;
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

fn cast_large_list_array_impl(
    src: &ArrayRef,
    target_field: &FieldRef,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<LargeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to LargeListArray".to_string())
        })?;

    let values = cast_array_recursively_impl(
        list_array.values(),
        target_field.data_type(),
        case_insensitive,
    )?;
    let new_list = LargeListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_fixed_size_list_array_impl(
    src: &ArrayRef,
    target_field: &FieldRef,
    target_len: i32,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to FixedSizeListArray".to_string())
        })?;
    if list_array.value_length() != target_len {
        return Err(DataFusionError::Plan(format!(
            "Fixed-size list length mismatch: source length {} differs from target length {}",
            list_array.value_length(),
            target_len
        )));
    }

    let values = cast_array_recursively_impl(
        list_array.values(),
        target_field.data_type(),
        case_insensitive,
    )?;
    let new_list = FixedSizeListArray::try_new(
        target_field.clone(),
        target_len,
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_list_view_array_impl(
    src: &ArrayRef,
    target_field: &FieldRef,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<ListViewArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to ListViewArray".to_string())
        })?;

    let values = cast_array_recursively_impl(
        list_array.values(),
        target_field.data_type(),
        case_insensitive,
    )?;
    let new_list = ListViewArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        list_array.sizes().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_large_list_view_array_impl(
    src: &ArrayRef,
    target_field: &FieldRef,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<LargeListViewArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to LargeListViewArray".to_string())
        })?;

    let values = cast_array_recursively_impl(
        list_array.values(),
        target_field.data_type(),
        case_insensitive,
    )?;
    let new_list = LargeListViewArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        list_array.sizes().clone(),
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

fn cast_map_array_impl(
    src: &ArrayRef,
    target_field: &FieldRef,
    sorted: bool,
    case_insensitive: bool,
) -> Result<ArrayRef> {
    let map_array = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
    })?;
    let DataType::Struct(target_entries) = target_field.data_type() else {
        return Err(DataFusionError::Internal(
            "Map entries target type must be a struct".to_string(),
        ));
    };
    let [target_key, target_value] = target_entries.as_ref() else {
        return Err(DataFusionError::Internal(format!(
            "Map entries target struct must have 2 fields, got {}",
            target_entries.len()
        )));
    };
    let key_case_insensitive = case_insensitive && !is_variant_storage_field(target_key);
    let value_case_insensitive = case_insensitive && !is_variant_storage_field(target_value);
    let keys = cast_array_recursively_impl(
        map_array.keys(),
        target_key.data_type(),
        key_case_insensitive,
    )?;
    let values = cast_array_recursively_impl(
        map_array.values(),
        target_value.data_type(),
        value_case_insensitive,
    )?;
    let struct_entries = StructArray::try_new_with_length(
        target_entries.clone(),
        vec![keys, values],
        map_array.entries().nulls().cloned(),
        map_array.entries().len(),
    )?;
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
}
