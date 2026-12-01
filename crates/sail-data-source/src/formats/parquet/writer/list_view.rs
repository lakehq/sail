// SPDX-License-Identifier: Apache-2.0

//! The lists of a list view array are put in the order of the rows before
//! a file is encoded with content-defined chunking.
//!
//! A list view array refers to its lists by offset and size, so the lists can
//! be in any order in the array of their values, and they are after the rows
//! were sorted. The Arrow writer of the `parquet` crate in the versions 59.2.0
//! to 60.2.0 divides a column into chunks with the assumption that the values
//! of the rows of a chunk are a range of increasing positions in the array of
//! the values (`ArrayLevels::slice_for_chunk`), and it panics when they are not.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, GenericListArray, GenericListViewArray, MapArray,
    OffsetSizeTrait, RecordBatch, RecordBatchOptions, StructArray,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::arrow::error::ArrowError;

/// Returns whether the data type is a list view or has a list view at any depth.
pub(super) fn contains_list_view(data_type: &DataType) -> bool {
    match data_type {
        DataType::ListView(_) | DataType::LargeListView(_) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => contains_list_view(field.data_type()),
        DataType::Dictionary(_, value) => contains_list_view(value),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_list_view(field.data_type())),
        _ => false,
    }
}

/// Returns the rows with the lists of each list view array, at any depth,
/// in the order of the rows in the array of their values.
/// Dictionaries and run-end encodings wrapping list views are expanded to their
/// logical value arrays, which the Arrow Parquet writer accepts directly.
pub(super) fn with_ordered_list_views(rows: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let schema = rows.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(rows.num_columns());
    let mut schema_changed = false;
    for (field, column) in schema.fields().iter().zip(rows.columns()) {
        let (ordered_f, ordered_c) = ordered_field(field, column)?;
        if !Arc::ptr_eq(&ordered_f, field) {
            schema_changed = true;
        }
        fields.push(ordered_f);
        columns.push(ordered_c);
    }
    let schema = if schema_changed {
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    } else {
        schema
    };
    let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
    RecordBatch::try_new_with_options(schema, columns, &options)
}

fn unencoded_nullable(field: &Field) -> bool {
    let mut nullable = field.is_nullable();
    let mut data_type = field.data_type();
    loop {
        match data_type {
            DataType::Dictionary(_, value) => data_type = value,
            DataType::RunEndEncoded(_, value) => {
                nullable |= value.is_nullable();
                data_type = value.data_type();
            }
            _ => return nullable,
        }
    }
}

fn ordered_field(field: &FieldRef, array: &ArrayRef) -> Result<(FieldRef, ArrayRef), ArrowError> {
    if !contains_list_view(array.data_type()) {
        return Ok((Arc::clone(field), Arc::clone(array)));
    }
    let array = ordered(array)?;
    let nullable = unencoded_nullable(field);
    let field = if field.data_type() == array.data_type() && field.is_nullable() == nullable {
        Arc::clone(field)
    } else {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(array.data_type().clone())
                .with_nullable(nullable),
        )
    };
    Ok((field, array))
}

fn ordered(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    if !contains_list_view(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
        DataType::RunEndEncoded(_, field) => ordered(&cast(array, field.data_type())?),
        DataType::Dictionary(_, value) => ordered(&cast(array, value)?),
        DataType::ListView(field) => {
            ordered_list_view::<i32>(array, field, DataType::List(Arc::clone(field)))
        }
        DataType::LargeListView(field) => {
            ordered_list_view::<i64>(array, field, DataType::LargeList(Arc::clone(field)))
        }
        DataType::List(field) => ordered_list::<i32>(array, field),
        DataType::LargeList(field) => ordered_list::<i64>(array, field),
        DataType::FixedSizeList(field, size) => {
            let list = array.as_fixed_size_list();
            let (field, values) = ordered_field(field, list.values())?;
            let list = FixedSizeListArray::try_new_with_length(
                field,
                *size,
                values,
                list.nulls().cloned(),
                list.len(),
            )?;
            Ok(Arc::new(list))
        }
        DataType::Map(field, sorted) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let (field, entries) = ordered_field(field, &entries)?;
            let map = MapArray::try_new(
                field,
                map.offsets().clone(),
                entries.as_struct().clone(),
                map.nulls().cloned(),
                *sorted,
            )?;
            Ok(Arc::new(map))
        }
        DataType::Struct(fields) => {
            let values = array.as_struct();
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut columns = Vec::with_capacity(values.num_columns());
            for (field, column) in fields.iter().zip(values.columns()) {
                let (ordered_f, ordered_c) = ordered_field(field, column)?;
                new_fields.push(ordered_f);
                columns.push(ordered_c);
            }
            let values = StructArray::try_new_with_length(
                new_fields.into(),
                columns,
                values.nulls().cloned(),
                values.len(),
            )?;
            Ok(Arc::new(values))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn ordered_list<O: OffsetSizeTrait>(
    array: &ArrayRef,
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let list = array.as_list::<O>();
    let (field, values) = ordered_field(field, list.values())?;
    let list =
        GenericListArray::try_new(field, list.offsets().clone(), values, list.nulls().cloned())?;
    Ok(Arc::new(list))
}

/// Arrow converts a list view array to a list array by copying the values
/// of each row in the order of the rows, and the lists of a list array
/// are the lists of a list view array as they are.
fn ordered_list_view<O: OffsetSizeTrait>(
    array: &ArrayRef,
    field: &FieldRef,
    list_type: DataType,
) -> Result<ArrayRef, ArrowError> {
    let list = cast(array, &list_type)?;
    let list = list.as_list::<O>();
    let offsets = list.offsets();
    let sizes: ScalarBuffer<O> = offsets.lengths().map(O::usize_as).collect();
    let offsets = offsets.inner().slice(0, list.len());
    let (field, values) = ordered_field(field, list.values())?;
    let list = GenericListViewArray::try_new(field, offsets, sizes, values, list.nulls().cloned())?;
    Ok(Arc::new(list))
}
