// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/4a41173ba3df9b5d47638599c819a1e6e46ad92b/datafusion/functions-nested/src/set_ops.rs

// Adapted from DataFusion's set operation implementation with Spark-compatible empty array handling for array intersections.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, GenericListArray, OffsetSizeTrait, UInt32Array, UInt64Array, new_empty_array,
    new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion_common::cast::{as_large_list_array, as_list_array};
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, HashSet, Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    coerced_type_field, field_time_precision_metadata_raw, field_with_time_precision,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::tightest_common_type;

use crate::scalar::datetime::time::time_precision_for_data_type;
use crate::scalar::utils::make_scalar_function;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayIntersect {
    signature: Signature,
    aliases: Vec<String>,
}

impl Default for ArrayIntersect {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayIntersect {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            aliases: vec![String::from("list_intersect")],
        }
    }
}

impl ScalarUDFImpl for ArrayIntersect {
    fn name(&self) -> &str {
        "array_intersect"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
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
        let [arg1, arg2] = take_function_args(self.name(), args.arg_fields)?;
        let nullable = arg1.is_nullable()
            || arg2.is_nullable()
            || arg1.data_type().is_null()
            || arg2.data_type().is_null();
        let return_type = match (arg1.data_type(), arg2.data_type()) {
            (DataType::Null, DataType::Null) => DataType::new_list(DataType::Null, true),
            (DataType::Null, DataType::List(field)) | (DataType::List(field), DataType::Null) => {
                let target =
                    Field::new(field.name(), field.data_type().clone(), field.is_nullable());
                DataType::List(Arc::new(coerced_type_field(&target, &[field.as_ref()])?))
            }
            (DataType::Null, DataType::LargeList(field))
            | (DataType::LargeList(field), DataType::Null) => {
                let target =
                    Field::new(field.name(), field.data_type().clone(), field.is_nullable());
                DataType::LargeList(Arc::new(coerced_type_field(&target, &[field.as_ref()])?))
            }
            (DataType::Null, dt) | (dt, DataType::Null) => dt.clone(),
            (DataType::List(field1), DataType::List(field2)) => {
                DataType::List(Arc::new(intersect_element_field(field1, field2)?))
            }
            (DataType::LargeList(field1), DataType::LargeList(field2))
            | (DataType::List(field1), DataType::LargeList(field2))
            | (DataType::LargeList(field1), DataType::List(field2)) => {
                DataType::LargeList(Arc::new(intersect_element_field(field1, field2)?))
            }
            (dt, _) => dt.clone(),
        };

        Ok(Arc::new(Field::new(self.name(), return_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let return_field = Arc::clone(&args.return_field);
        make_scalar_function(move |arrays| array_intersect_inner(arrays, &return_field))(&args.args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return exec_err!(
                "Spark `array_intersect` requires exactly 2 arguments, but got {}",
                arg_types.len()
            );
        }

        let arg_types = arg_types
            .iter()
            .map(|arg_type| match arg_type {
                DataType::Null => Ok(DataType::Null),
                DataType::List(field)
                | DataType::ListView(field)
                | DataType::FixedSizeList(field, _) => Ok(DataType::List(field.clone())),
                DataType::LargeList(field) | DataType::LargeListView(field) => {
                    Ok(DataType::LargeList(field.clone()))
                }
                other => {
                    exec_err!(
                        "Spark `array_intersect` requires list or null types, but got '{other:?}'"
                    )
                }
            })
            .collect::<Result<Vec<_>>>()?;

        match arg_types.as_slice() {
            [
                DataType::List(f1) | DataType::LargeList(f1),
                DataType::List(f2) | DataType::LargeList(f2),
            ] => {
                let is_large = matches!(arg_types.first(), Some(DataType::LargeList(_)))
                    || matches!(arg_types.get(1), Some(DataType::LargeList(_)));
                let (c1, c2) = if f1.data_type().is_null()
                    || f2.data_type().is_null()
                    || f1.data_type().equals_datatype(f2.data_type())
                {
                    (Arc::clone(f1), Arc::clone(f2))
                } else {
                    let common =
                        tightest_common_type(f1.data_type(), f2.data_type()).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Spark `array_intersect` does not support element types '{:?}' and '{:?}'",
                                f1.data_type(),
                                f2.data_type()
                            ))
                        })?;
                    (
                        Arc::new(preserve_widened_time_precision(
                            f1,
                            &f1.as_ref().clone().with_data_type(common.clone()),
                        )),
                        Arc::new(preserve_widened_time_precision(
                            f2,
                            &f2.as_ref().clone().with_data_type(common),
                        )),
                    )
                };
                if is_large {
                    Ok(vec![DataType::LargeList(c1), DataType::LargeList(c2)])
                } else {
                    Ok(vec![DataType::List(c1), DataType::List(c2)])
                }
            }
            _ => Ok(arg_types),
        }
    }
}

fn preserve_widened_time_precision(src: &Field, dst: &Field) -> Field {
    let src_dt = unwrap_dictionary_and_ree(src.data_type());
    let dst_dt = unwrap_dictionary_and_ree(dst.data_type());
    if let Some(src_default) = time_precision_for_data_type(src_dt)
        && time_precision_for_data_type(dst_dt).is_some()
    {
        let src_precision = field_time_precision_metadata_raw(src)
            .and_then(|raw| raw.parse::<u8>().ok())
            .filter(|&p| p <= src_default)
            .unwrap_or(src_default);
        return field_with_time_precision(dst.clone(), src_precision);
    }
    let dt = match (src.data_type(), dst.data_type()) {
        (DataType::List(s), DataType::List(d)) => {
            DataType::List(Arc::new(preserve_widened_time_precision(s, d)))
        }
        (DataType::LargeList(s), DataType::LargeList(d)) => {
            DataType::LargeList(Arc::new(preserve_widened_time_precision(s, d)))
        }
        (DataType::FixedSizeList(s, _), DataType::FixedSizeList(d, n)) => {
            DataType::FixedSizeList(Arc::new(preserve_widened_time_precision(s, d)), *n)
        }
        (DataType::ListView(s), DataType::ListView(d)) => {
            DataType::ListView(Arc::new(preserve_widened_time_precision(s, d)))
        }
        (DataType::LargeListView(s), DataType::LargeListView(d)) => {
            DataType::LargeListView(Arc::new(preserve_widened_time_precision(s, d)))
        }
        (DataType::Map(s, _), DataType::Map(d, sorted)) => {
            DataType::Map(Arc::new(preserve_widened_time_precision(s, d)), *sorted)
        }
        (DataType::Struct(sf), DataType::Struct(df)) if sf.len() == df.len() => DataType::Struct(
            sf.iter()
                .zip(df.iter())
                .map(|(s, d)| Arc::new(preserve_widened_time_precision(s, d)))
                .collect(),
        ),
        _ => return dst.clone(),
    };
    dst.clone().with_data_type(dt)
}

fn intersect_element_field(field1: &FieldRef, field2: &FieldRef) -> Result<Field> {
    let (name, data_type) = if field1.data_type().is_null() {
        (field2.name(), field2.data_type().clone())
    } else if field2.data_type().is_null() || field1.data_type().equals_datatype(field2.data_type())
    {
        (field1.name(), field1.data_type().clone())
    } else {
        let common = tightest_common_type(field1.data_type(), field2.data_type())
            .unwrap_or_else(|| field1.data_type().clone());
        (field1.name(), common)
    };
    let contains_null = field1.is_nullable() && field2.is_nullable();
    let target = Field::new(name, data_type, contains_null);
    coerced_type_field(&target, &[field1.as_ref(), field2.as_ref()])
}

fn array_intersect_inner(args: &[ArrayRef], return_field: &FieldRef) -> Result<ArrayRef> {
    let [array1, array2] = take_function_args("array_intersect", args)?;
    general_set_op(array1, array2, return_field)
}

fn general_set_op(
    array1: &ArrayRef,
    array2: &ArrayRef,
    return_field: &FieldRef,
) -> Result<ArrayRef> {
    let len = array1.len();
    match (array1.data_type(), array2.data_type()) {
        (DataType::Null, DataType::Null)
        | (DataType::Null, DataType::List(_))
        | (DataType::Null, DataType::LargeList(_))
        | (DataType::List(_), DataType::Null)
        | (DataType::LargeList(_), DataType::Null) => {
            Ok(new_null_array(return_field.data_type(), len))
        }
        (DataType::List(_), DataType::List(_)) => {
            let DataType::List(field) = return_field.data_type() else {
                return internal_err!(
                    "array_intersect expected List return field, got {}",
                    return_field.data_type()
                );
            };
            let array1 = as_list_array(array1)?;
            let array2 = as_list_array(array2)?;
            generic_set_lists::<i32>(array1, array2, Arc::clone(field))
        }
        (DataType::LargeList(_), DataType::LargeList(_)) => {
            let DataType::LargeList(field) = return_field.data_type() else {
                return internal_err!(
                    "array_intersect expected LargeList return field, got {}",
                    return_field.data_type()
                );
            };
            let array1 = as_large_list_array(array1)?;
            let array2 = as_large_list_array(array2)?;
            generic_set_lists::<i64>(array1, array2, Arc::clone(field))
        }
        (data_type1, data_type2) => {
            internal_err!(
                "array_intersect does not support types '{data_type1:?}' and '{data_type2:?}'"
            )
        }
    }
}

fn generic_set_lists<OffsetSize: OffsetSizeTrait>(
    l: &GenericListArray<OffsetSize>,
    r: &GenericListArray<OffsetSize>,
    field: Arc<Field>,
) -> Result<ArrayRef> {
    if l.value_type().is_null() || r.value_type().is_null() {
        return null_element_intersection::<OffsetSize>(l, r, field);
    }

    if !l.value_type().equals_datatype(&r.value_type()) {
        return internal_err!("array_intersect is not implemented for '{l:?}' and '{r:?}'");
    }

    let converter = RowConverter::new(vec![SortField::new(l.value_type())])?;

    let l_first = l.offsets()[0].as_usize();
    let l_len = l.offsets()[l.len()].as_usize() - l_first;
    let rows_l = converter.convert_columns(&[l.values().slice(l_first, l_len)])?;

    let r_first = r.offsets()[0].as_usize();
    let r_len = r.offsets()[r.len()].as_usize() - r_first;
    let rows_r = converter.convert_columns(&[r.values().slice(r_first, r_len)])?;

    let l_values = l.values().slice(l_first, l_len);

    generic_set_loop::<OffsetSize>(l, r, &rows_l, &rows_r, field, &l_values)
}

fn generic_set_loop<OffsetSize: OffsetSizeTrait>(
    l: &GenericListArray<OffsetSize>,
    r: &GenericListArray<OffsetSize>,
    rows_l: &arrow::row::Rows,
    rows_r: &arrow::row::Rows,
    field: Arc<Field>,
    l_values: &ArrayRef,
) -> Result<ArrayRef> {
    let l_offsets = l.value_offsets();
    let r_offsets = r.value_offsets();
    let l_first = l.offsets()[0].as_usize();
    let r_first = r.offsets()[0].as_usize();

    let mut result_offsets = Vec::with_capacity(l.len() + 1);
    result_offsets.push(OffsetSize::usize_as(0));
    let initial_capacity = rows_l.num_rows().min(rows_r.num_rows());
    let mut indices: Vec<usize> = Vec::with_capacity(initial_capacity);

    // Reuse hash sets across iterations
    let mut seen = HashSet::new();
    let mut lookup_set = HashSet::new();
    for i in 0..l.len() {
        let last_offset = *result_offsets.last().ok_or_else(|| {
            DataFusionError::Internal(
                "result_offsets should always have at least one element".to_string(),
            )
        })?;

        if l.is_null(i) || r.is_null(i) {
            result_offsets.push(last_offset);
            continue;
        }

        let l_start = l_offsets[i].as_usize() - l_first;
        let l_end = l_offsets[i + 1].as_usize() - l_first;
        let r_start = r_offsets[i].as_usize() - r_first;
        let r_end = r_offsets[i + 1].as_usize() - r_first;

        seen.clear();

        // Always build the lookup from the right array and probe the left array so
        // that output order matches the left array (Spark's array_intersect contract).
        lookup_set.clear();
        lookup_set.reserve(r_end - r_start);

        for idx in r_start..r_end {
            lookup_set.insert(rows_r.row(idx));
        }

        for idx in l_start..l_end {
            let row = rows_l.row(idx);
            if lookup_set.contains(&row) && seen.insert(row) {
                indices.push(idx);
            }
        }

        result_offsets.push(last_offset + OffsetSize::usize_as(seen.len()));
    }

    // Gather distinct left-side values by index.
    // Use UInt64Array for LargeList to support values arrays exceeding u32::MAX.
    let final_values = if indices.is_empty() {
        new_empty_array(field.data_type())
    } else if OffsetSize::IS_LARGE {
        let indices = UInt64Array::from(indices.into_iter().map(|i| i as u64).collect::<Vec<_>>());
        take(l_values.as_ref(), &indices, None)?
    } else {
        let indices = UInt32Array::from(indices.into_iter().map(|i| i as u32).collect::<Vec<_>>());
        take(l_values.as_ref(), &indices, None)?
    };
    let final_values = if final_values.data_type() == field.data_type() {
        final_values
    } else {
        cast(&final_values, field.data_type())?
    };

    let arr = GenericListArray::<OffsetSize>::try_new(
        field,
        OffsetBuffer::new(result_offsets.into()),
        final_values,
        NullBuffer::union(l.nulls(), r.nulls()),
    )?;
    Ok(Arc::new(arr))
}

fn null_element_intersection<OffsetSize: OffsetSizeTrait>(
    l: &GenericListArray<OffsetSize>,
    r: &GenericListArray<OffsetSize>,
    field: Arc<Field>,
) -> Result<ArrayRef> {
    let l_offsets = l.value_offsets();
    let r_offsets = r.value_offsets();
    let l_values = l.values();
    let r_values = r.values();
    let l_null_elem = l.value_type().is_null();
    let r_null_elem = r.value_type().is_null();

    let mut result_offsets = Vec::with_capacity(l.len() + 1);
    result_offsets.push(OffsetSize::usize_as(0));
    let mut null_count = 0usize;

    for i in 0..l.len() {
        let last_offset = *result_offsets.last().ok_or_else(|| {
            DataFusionError::Internal(
                "result_offsets should always have at least one element".to_string(),
            )
        })?;

        if l.is_null(i) || r.is_null(i) {
            result_offsets.push(last_offset);
            continue;
        }

        let l_start = l_offsets[i].as_usize();
        let l_end = l_offsets[i + 1].as_usize();
        let r_start = r_offsets[i].as_usize();
        let r_end = r_offsets[i + 1].as_usize();

        // For DataType::Null element type every element is null; for a typed array we
        // check whether any element in the row is actually null.
        let l_has_null = if l_null_elem {
            l_end > l_start
        } else {
            (l_start..l_end).any(|idx| l_values.is_null(idx))
        };
        let r_has_null = if r_null_elem {
            r_end > r_start
        } else {
            (r_start..r_end).any(|idx| r_values.is_null(idx))
        };

        if l_has_null && r_has_null {
            null_count += 1;
            result_offsets.push(last_offset + OffsetSize::usize_as(1));
        } else {
            result_offsets.push(last_offset);
        }
    }

    let values = new_null_array(field.data_type(), null_count);

    Ok(Arc::new(GenericListArray::<OffsetSize>::try_new(
        field,
        OffsetBuffer::new(result_offsets.into()),
        values,
        NullBuffer::union(l.nulls(), r.nulls()),
    )?))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{Result, exec_err};
    use datafusion_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};

    use super::ArrayIntersect;

    fn make_sliced_pair() -> (ListArray, ListArray, Arc<Field>) {
        let l = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(3), Some(4)]),
            Some(vec![Some(5), Some(6)]),
            Some(vec![Some(7), Some(8)]),
        ]);
        let r = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), Some(3)]),
            Some(vec![Some(3), Some(5)]),
            Some(vec![Some(5), Some(7)]),
            Some(vec![Some(7), Some(1)]),
        ]);
        let field = Arc::new(Field::new("list_item", l.data_type().clone(), true));
        (l.slice(1, 2), r.slice(1, 2), field)
    }

    fn collect_i32_list(list: &ListArray) -> Result<Vec<Vec<i32>>> {
        (0..list.len())
            .map(|i| {
                let arr = list.value(i);
                let Some(arr) = arr.as_any().downcast_ref::<Int32Array>() else {
                    return exec_err!("expected Int32Array");
                };
                Ok(arr.values().to_vec())
            })
            .collect()
    }

    #[test]
    fn test_array_intersect_sliced_lists() -> Result<()> {
        let (l, r, field) = make_sliced_pair();

        let result = ArrayIntersect::new().invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(l)),
                ColumnarValue::Array(Arc::new(r)),
            ],
            arg_fields: vec![Arc::clone(&field), Arc::clone(&field)],
            number_rows: 2,
            return_field: Arc::clone(&field),
            config_options: Arc::new(ConfigOptions::default()),
        })?;

        let output = result.into_array(2)?;
        let output = output.as_list::<i32>();
        let rows = collect_i32_list(output)?;

        assert_eq!(rows[0], vec![3]);
        assert_eq!(rows[1], vec![5]);
        Ok(())
    }

    #[test]
    fn test_array_intersect_inner_nullability_result_type_match_return_field() -> Result<()> {
        let udf = ArrayIntersect::new();

        for left_nullable in [true, false] {
            for right_nullable in [true, false] {
                let left_inner = Field::new_list_field(DataType::Int32, left_nullable);
                let right_inner = Field::new_list_field(DataType::Int32, right_nullable);
                let left_field =
                    Arc::new(Field::new_list("left", Arc::new(left_inner.clone()), true));
                let right_field = Arc::new(Field::new_list(
                    "right",
                    Arc::new(right_inner.clone()),
                    true,
                ));
                let arg_fields = [Arc::clone(&left_field), Arc::clone(&right_field)];
                let return_field = udf.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &arg_fields,
                    scalar_arguments: &[None, None],
                })?;

                let DataType::List(result_inner) = return_field.data_type() else {
                    return exec_err!("expected List return type");
                };
                assert_eq!(result_inner.is_nullable(), left_nullable && right_nullable);

                let left_array = ListArray::new(
                    left_inner.into(),
                    OffsetBuffer::new(vec![0, 3].into()),
                    Arc::new(Int32Array::new(vec![1, 1, 2].into(), None)),
                    None,
                );
                let right_array = ListArray::new(
                    right_inner.into(),
                    OffsetBuffer::new(vec![0, 3].into()),
                    Arc::new(Int32Array::new(vec![1, 2, 3].into(), None)),
                    None,
                );

                let result = udf.invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(Arc::new(left_array)),
                        ColumnarValue::Array(Arc::new(right_array)),
                    ],
                    arg_fields: arg_fields.to_vec(),
                    number_rows: 1,
                    return_field: Arc::clone(&return_field),
                    config_options: Arc::new(ConfigOptions::default()),
                })?;

                assert_eq!(&result.data_type(), return_field.data_type());
            }
        }
        Ok(())
    }
}
