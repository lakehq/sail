// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, GenericListArray, OffsetSizeTrait, as_large_list_array,
    as_list_array,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::metadata::field_with_type_metadata;

use crate::scalar::utils::make_scalar_function;

/// `array_compact` removes all null values from the array.
/// This is the Spark-compatible implementation.
///
/// Returns null if the input array is null.
/// Returns an empty array if all elements are null.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayCompact {
    signature: Signature,
}

impl Default for ArrayCompact {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayCompact {
    pub fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayCompact {
    fn name(&self) -> &str {
        "spark_array_compact"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [arg] = take_function_args(self.name(), args.arg_fields)?;
        let data_type = match arg.data_type() {
            DataType::List(f) => DataType::List(Arc::new(field_with_type_metadata(
                f.name(),
                f.as_ref(),
                false,
            ))),
            DataType::LargeList(f) => DataType::LargeList(Arc::new(field_with_type_metadata(
                f.name(),
                f.as_ref(),
                false,
            ))),
            DataType::Null => DataType::Null,
            other => {
                return plan_err!(
                    "spark_array_compact can only accept List or LargeList, got {other:?}"
                );
            }
        };
        let nullable = arg.is_nullable() || arg.data_type().is_null();
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, return_field, ..
        } = args;
        let [arg] = args.as_slice() else {
            return exec_err!("spark_array_compact needs exactly one argument");
        };
        if arg.data_type() == DataType::Null {
            return Ok(ColumnarValue::Scalar(ScalarValue::Null));
        }
        let target_field = match return_field.data_type() {
            DataType::List(f) | DataType::LargeList(f) => Arc::clone(f),
            other => {
                return exec_err!(
                    "spark_array_compact return type must be List or LargeList, got {other:?}"
                );
            }
        };
        make_scalar_function(move |arrays| array_compact_inner(arrays, &target_field))(&args)
    }
}

fn array_compact_inner(args: &[ArrayRef], target_field: &FieldRef) -> Result<ArrayRef> {
    let [arg] = args else {
        return exec_err!("spark_array_compact needs exactly one argument");
    };
    match arg.data_type() {
        DataType::List(_) => {
            let list = as_list_array(arg);
            array_compact_generic::<i32>(list, target_field)
        }
        DataType::LargeList(_) => {
            let list = as_large_list_array(arg);
            array_compact_generic::<i64>(list, target_field)
        }
        other => exec_err!("spark_array_compact does not support type: {:?}", other),
    }
}

fn array_compact_generic<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    target_field: &FieldRef,
) -> Result<ArrayRef> {
    let offsets = list.offsets();
    let base = offsets.first().as_usize();
    let end_all = offsets.last().as_usize();
    let values = list.values().slice(base, end_all.saturating_sub(base));
    let values_nulls = values.logical_nulls();

    // Build a boolean filter mask for the active slice of the flattened values array.
    // We keep a value if its parent row is not null AND the value itself is not null.
    let mut keep: Vec<bool> = Vec::with_capacity(values.len());
    // New offsets after compaction: one entry per row, counting retained values.
    let mut new_offsets: Vec<O> = Vec::with_capacity(list.len() + 1);
    new_offsets.push(O::usize_as(0));
    let mut total_kept: usize = 0;

    for (i, pair) in offsets.windows(2).enumerate() {
        let [raw_start, raw_end] = pair else {
            return internal_err!("offset window must have length 2");
        };
        let start = raw_start.as_usize().saturating_sub(base);
        let end = raw_end.as_usize().saturating_sub(base);

        if list.is_null(i) {
            // Null row: mark all values in the range as not kept.
            keep.extend(std::iter::repeat_n(false, end.saturating_sub(start)));
            // Null row: offset stays the same (empty slice).
            new_offsets.push(O::usize_as(total_kept));
        } else {
            // Non-null row: keep only non-null values.
            for j in start..end {
                let keep_value = values_nulls.as_ref().is_none_or(|nulls| nulls.is_valid(j));
                keep.push(keep_value);
                if keep_value {
                    total_kept += 1;
                }
            }
            new_offsets.push(O::usize_as(total_kept));
        }
    }

    let keep_mask = BooleanArray::from(keep);
    let new_values = compute::filter(values.as_ref(), &keep_mask)?;

    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_field),
        OffsetBuffer::new(new_offsets.into()),
        new_values,
        list.nulls().cloned(),
    )?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, LargeListArray, ListArray};
    use datafusion::arrow::buffer::NullBuffer;

    use super::*;

    #[test]
    fn array_compact_handles_sliced_list_and_large_list() -> Result<()> {
        let elem_in = Arc::new(Field::new_list_field(DataType::Int32, true));
        let elem_out = Arc::new(Field::new_list_field(DataType::Int32, false));
        let raw_values: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(10),
            None,
            Some(20),
            None,
            Some(30),
            Some(40),
            None,
            Some(50),
        ]));
        let nulls = NullBuffer::from(vec![true, true, false, true]);

        // ListArray rows: [[10, null], [20, null, 30], null ([40, null]), [50]]
        let list = ListArray::try_new(
            Arc::clone(&elem_in),
            OffsetBuffer::new(vec![0_i32, 2, 5, 7, 8].into()),
            Arc::clone(&raw_values),
            Some(nulls.clone()),
        )?;
        let sliced = list.slice(1, 3);
        let out = array_compact_generic::<i32>(&sliced, &elem_out)?;
        let out_list = as_list_array(&out);
        assert_eq!(out_list.len(), 3);
        assert!(out_list.is_valid(0));
        assert!(out_list.is_null(1));
        assert!(out_list.is_valid(2));
        assert_eq!(out_list.offsets().as_ref(), &[0_i32, 2, 2, 3]);
        let vals = out_list
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected Int32Array"))?;
        assert_eq!(vals.values(), &[20, 30, 50]);

        // Empty slice at non-zero offset
        let empty_sliced = list.slice(2, 0);
        let empty_out = array_compact_generic::<i32>(&empty_sliced, &elem_out)?;
        assert_eq!(empty_out.len(), 0);

        // LargeListArray slice
        let large = LargeListArray::try_new(
            elem_in,
            OffsetBuffer::new(vec![0_i64, 2, 5, 7, 8].into()),
            raw_values,
            Some(nulls),
        )?;
        let large_sliced = large.slice(1, 3);
        let large_out = array_compact_generic::<i64>(&large_sliced, &elem_out)?;
        let large_out_list = as_large_list_array(&large_out);
        assert_eq!(large_out_list.len(), 3);
        assert!(large_out_list.is_valid(0));
        assert!(large_out_list.is_null(1));
        assert!(large_out_list.is_valid(2));
        assert_eq!(large_out_list.offsets().as_ref(), &[0_i64, 2, 2, 3]);
        let large_vals = large_out_list
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected Int32Array"))?;
        assert_eq!(large_vals.values(), &[20, 30, 50]);

        Ok(())
    }
}
