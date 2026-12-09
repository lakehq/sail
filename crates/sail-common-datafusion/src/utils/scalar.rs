// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    ArrayRef, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray, ListViewArray,
    MapArray, StructArray,
};
use arrow::datatypes::DataType;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err};

/// Extract a scalar without rebuilding container child fields and losing their metadata
/// or invalidating non-null child buffers on 1-row scalar nulls.
pub fn scalar_from_array(array: &ArrayRef, index: usize) -> Result<ScalarValue> {
    if index >= array.len() {
        return exec_err!(
            "scalar_from_array index {index} out of bounds for array of length {}",
            array.len()
        );
    }
    Ok(match array.data_type() {
        DataType::List(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| exec_datafusion_err!("expected ListArray"))?;
            ScalarValue::List(Arc::new(arr.slice(index, 1)))
        }
        DataType::LargeList(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| exec_datafusion_err!("expected LargeListArray"))?;
            ScalarValue::LargeList(Arc::new(arr.slice(index, 1)))
        }
        DataType::FixedSizeList(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
            ScalarValue::FixedSizeList(Arc::new(arr.slice(index, 1)))
        }
        DataType::ListView(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| exec_datafusion_err!("expected ListViewArray"))?;
            ScalarValue::ListView(Arc::new(arr.slice(index, 1)))
        }
        DataType::LargeListView(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| exec_datafusion_err!("expected LargeListViewArray"))?;
            ScalarValue::LargeListView(Arc::new(arr.slice(index, 1)))
        }
        DataType::Struct(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| exec_datafusion_err!("expected StructArray"))?;
            ScalarValue::Struct(Arc::new(arr.slice(index, 1)))
        }
        DataType::Map(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| exec_datafusion_err!("expected MapArray"))?;
            ScalarValue::Map(Arc::new(arr.slice(index, 1)))
        }
        _ => ScalarValue::try_from_array(array, index)?,
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, FixedSizeListArray, Int32Array, LargeListArray, ListArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::Field;

    use super::*;

    #[test]
    fn list_scalars_preserve_fields_and_validity() -> Result<()> {
        let field = Arc::new(
            Field::new("child", DataType::Int32, true)
                .with_metadata([("owner".to_string(), "retained".to_string())]),
        );
        let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None]));
        let validity = Some(NullBuffer::from(vec![true, true, false]));
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(ListArray::new(
                Arc::clone(&field),
                OffsetBuffer::new(vec![0, 2, 2, 2].into()),
                Arc::clone(&values),
                validity.clone(),
            )),
            Arc::new(LargeListArray::new(
                Arc::clone(&field),
                OffsetBuffer::new(vec![0_i64, 2, 2, 2].into()),
                values,
                validity,
            )),
            Arc::new(FixedSizeListArray::new(
                field,
                1,
                Arc::new(Int32Array::from(vec![Some(7), None, None])),
                Some(NullBuffer::from(vec![true, true, false])),
            )),
        ];
        for array in arrays {
            for index in 0..array.len() {
                let scalar = scalar_from_array(&array, index)?;
                assert_eq!(&scalar.data_type(), array.data_type());
                assert_eq!(scalar.is_null(), array.is_null(index));
                assert_eq!(
                    scalar.to_array()?.to_data(),
                    array.slice(index, 1).to_data()
                );
            }
        }
        Ok(())
    }
}
