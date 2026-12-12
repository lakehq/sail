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
    let values = list.values();
    let values_nulls = values.logical_nulls();
    let offsets = list.offsets();

    // Build a boolean filter mask for the flattened values array.
    // We keep a value if its parent row is not null AND the value itself is not null.
    let mut keep: Vec<bool> = Vec::with_capacity(values.len());
    // New offsets after compaction: one entry per row, counting retained values.
    let mut new_offsets: Vec<O> = Vec::with_capacity(list.len() + 1);
    new_offsets.push(O::usize_as(0));
    let mut total_kept: usize = 0;

    for i in 0..list.len() {
        let start = offsets[i].as_usize();
        let end = offsets[i + 1].as_usize();

        if list.is_null(i) {
            // Null row: mark all values in the range as not kept.
            keep.extend(std::iter::repeat_n(false, end - start));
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
