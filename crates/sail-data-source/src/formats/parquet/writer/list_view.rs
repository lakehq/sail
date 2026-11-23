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
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::arrow::error::ArrowError;

/// Returns whether the data type is a list view or has a list view at any depth.
pub(super) fn contains_list_view(data_type: &DataType) -> bool {
    match data_type {
        DataType::ListView(_) | DataType::LargeListView(_) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_list_view(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_list_view(field.data_type())),
        _ => false,
    }
}

/// Returns the rows with the lists of each list view array, at any depth,
/// in the order of the rows in the array of their values.
/// The rows have the same data types and the same values.
pub(super) fn with_ordered_list_views(rows: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let columns = rows
        .columns()
        .iter()
        .map(ordered)
        .collect::<Result<Vec<_>, _>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
    RecordBatch::try_new_with_options(rows.schema(), columns, &options)
}

fn ordered(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    if !contains_list_view(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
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
            let list = FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                ordered(list.values())?,
                list.nulls().cloned(),
                list.len(),
            )?;
            Ok(Arc::new(list))
        }
        DataType::Map(field, sorted) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let map = MapArray::try_new(
                Arc::clone(field),
                map.offsets().clone(),
                ordered(&entries)?.as_struct().clone(),
                map.nulls().cloned(),
                *sorted,
            )?;
            Ok(Arc::new(map))
        }
        DataType::Struct(fields) => {
            let values = array.as_struct();
            let columns = values
                .columns()
                .iter()
                .map(ordered)
                .collect::<Result<Vec<_>, _>>()?;
            let values = StructArray::try_new_with_length(
                fields.clone(),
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
    let list = GenericListArray::try_new(
        Arc::clone(field),
        list.offsets().clone(),
        ordered(list.values())?,
        list.nulls().cloned(),
    )?;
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
    let list = GenericListViewArray::try_new(
        Arc::clone(field),
        offsets,
        sizes,
        ordered(list.values())?,
        list.nulls().cloned(),
    )?;
    Ok(Arc::new(list))
}
