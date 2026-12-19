// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, PrimitiveBuilder,
    new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Field, FieldRef, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit,
};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::date_trunc::unpack_if_encoded;
use crate::scalar::datetime::utils::common::invalid_time_unit_err;
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null, scalar_string_value,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeTrunc {
    signature: Signature,
}

impl Default for TimeTrunc {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeTrunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// Returns the truncation unit size in nanoseconds, or `None` for unrecognized units.
#[inline]
fn truncation_unit_nanos(unit: &str) -> Option<i64> {
    if unit.eq_ignore_ascii_case("MICROSECOND") {
        Some(1_000)
    } else if unit.eq_ignore_ascii_case("MILLISECOND") {
        Some(1_000_000)
    } else if unit.eq_ignore_ascii_case("SECOND") {
        Some(1_000_000_000)
    } else if unit.eq_ignore_ascii_case("MINUTE") {
        Some(60_000_000_000)
    } else if unit.eq_ignore_ascii_case("HOUR") {
        Some(3_600_000_000_000)
    } else {
        None
    }
}

#[inline]
fn output_time_data_type(dt: &DataType) -> DataType {
    match unwrap_dictionary_and_ree(dt) {
        t @ (DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)) => t.clone(),
        _ => DataType::Time64(TimeUnit::Microsecond),
    }
}

#[inline]
fn time_tick_nanos(dt: &DataType) -> Result<i64> {
    match dt {
        DataType::Time32(TimeUnit::Second) => Ok(1_000_000_000),
        DataType::Time32(TimeUnit::Millisecond) => Ok(1_000_000),
        DataType::Time64(TimeUnit::Microsecond) => Ok(1_000),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(1),
        other => exec_err!("time_trunc: time must be TIME, got {other}"),
    }
}

fn eval_scalar_unit_time_array<T, F>(
    arr: &ArrayRef,
    unit_nanos: i64,
    tick_nanos: i64,
    trunc_tick: F,
) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native, i64) -> T::Native,
{
    let a: &PrimitiveArray<T> = arr
        .as_primitive_opt()
        .ok_or_else(|| exec_datafusion_err!("expected TIME primitive array"))?;
    if unit_nanos <= tick_nanos {
        return Ok(Arc::clone(arr));
    }
    let divisor = unit_nanos / tick_nanos;
    let mut b = PrimitiveBuilder::<T>::with_capacity(a.len());
    for i in 0..a.len() {
        if a.is_null(i) {
            b.append_null();
        } else {
            b.append_value(trunc_tick(a.value(i), divisor));
        }
    }
    Ok(Arc::new(b.finish()))
}

fn eval_dynamic_unit_time_array<T, F>(
    arr: &ArrayRef,
    unit_acc: &StringColumnAccessor<'_>,
    tick_nanos: i64,
    trunc_tick: F,
) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native, i64) -> T::Native,
{
    let a: &PrimitiveArray<T> = arr
        .as_primitive_opt()
        .ok_or_else(|| exec_datafusion_err!("expected TIME primitive array"))?;
    let is_scalar_time = a.len() == 1 && unit_acc.len() > 1;
    let rows = unit_acc.len();
    let mut unit_cache = StringMetadataCache::for_column(unit_acc);
    let mut b = PrimitiveBuilder::<T>::with_capacity(rows);
    for i in 0..rows {
        let t_idx = if is_scalar_time { 0 } else { i };
        if a.is_null(t_idx) {
            b.append_null();
            continue;
        }
        let Some(&unit_nanos) = unit_cache.get_or_try_parse(unit_acc, i, |raw| {
            truncation_unit_nanos(raw).ok_or_else(|| {
                match invalid_time_unit_err::<()>("time_trunc", raw) {
                    Err(e) => e,
                    Ok(()) => exec_datafusion_err!("invalid unit in time_trunc: {raw}"),
                }
            })
        })?
        else {
            b.append_null();
            continue;
        };
        let v = a.value(t_idx);
        if unit_nanos <= tick_nanos {
            b.append_value(v);
        } else {
            b.append_value(trunc_tick(v, unit_nanos / tick_nanos));
        }
    }
    Ok(Arc::new(b.finish()))
}

impl ScalarUDFImpl for TimeTrunc {
    fn name(&self) -> &str {
        "spark_time_trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark `TimeTrunc` lowers via `StaticInvoke(..., returnNullable = true)`.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let out_dt = args
            .arg_fields
            .get(1)
            .map(|f| output_time_data_type(f.data_type()))
            .unwrap_or(DataType::Time64(TimeUnit::Microsecond));
        Ok(Arc::new(Field::new(self.name(), out_dt, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;

        let [unit_arg, time_arg] = args.as_slice() else {
            return exec_err!(
                "Spark `time_trunc` function requires 2 arguments, got {}",
                args.len()
            );
        };

        let out_dt = output_time_data_type(&time_arg.data_type());
        let both_scalar = matches!(
            (unit_arg, time_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        if is_empty_or_any_all_null(number_rows, &[unit_arg, time_arg]) {
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
            } else if number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&out_dt)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&out_dt, number_rows)))
            };
        }

        let is_scalar_time = matches!(time_arg, ColumnarValue::Scalar(_));
        let time_rows = if is_scalar_time { 1 } else { number_rows };
        let time_arr = unpack_if_encoded(&time_arg.to_array(time_rows)?)?;
        let tick_nanos = time_tick_nanos(time_arr.data_type())?;

        if let ColumnarValue::Scalar(unit_sv) = unit_arg {
            let Some(unit_str) = scalar_string_value(unit_sv)? else {
                return if both_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
                } else {
                    Ok(ColumnarValue::Array(new_null_array(&out_dt, number_rows)))
                };
            };
            let Some(unit_nanos) = truncation_unit_nanos(unit_str) else {
                return invalid_time_unit_err("time_trunc", unit_str);
            };
            let out_arr = match time_arr.data_type() {
                DataType::Time32(TimeUnit::Second) => {
                    eval_scalar_unit_time_array::<Time32SecondType, _>(
                        &time_arr,
                        unit_nanos,
                        tick_nanos,
                        |v, d| v - v.rem_euclid(d as i32),
                    )?
                }
                DataType::Time32(TimeUnit::Millisecond) => {
                    eval_scalar_unit_time_array::<Time32MillisecondType, _>(
                        &time_arr,
                        unit_nanos,
                        tick_nanos,
                        |v, d| v - v.rem_euclid(d as i32),
                    )?
                }
                DataType::Time64(TimeUnit::Microsecond) => {
                    eval_scalar_unit_time_array::<Time64MicrosecondType, _>(
                        &time_arr,
                        unit_nanos,
                        tick_nanos,
                        |v, d| v - v.rem_euclid(d),
                    )?
                }
                DataType::Time64(TimeUnit::Nanosecond) => {
                    eval_scalar_unit_time_array::<Time64NanosecondType, _>(
                        &time_arr,
                        unit_nanos,
                        tick_nanos,
                        |v, d| v - v.rem_euclid(d),
                    )?
                }
                other => return exec_err!("time_trunc: time must be TIME, got {other}"),
            };
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    out_arr.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(out_arr))
            };
        }

        let unit_acc = StringColumnAccessor::try_from_columnar(unit_arg, number_rows)?;
        let out_arr = match time_arr.data_type() {
            DataType::Time32(TimeUnit::Second) => {
                eval_dynamic_unit_time_array::<Time32SecondType, _>(
                    &time_arr,
                    &unit_acc,
                    tick_nanos,
                    |v, d| v - v.rem_euclid(d as i32),
                )?
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                eval_dynamic_unit_time_array::<Time32MillisecondType, _>(
                    &time_arr,
                    &unit_acc,
                    tick_nanos,
                    |v, d| v - v.rem_euclid(d as i32),
                )?
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                eval_dynamic_unit_time_array::<Time64MicrosecondType, _>(
                    &time_arr,
                    &unit_acc,
                    tick_nanos,
                    |v, d| v - v.rem_euclid(d),
                )?
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                eval_dynamic_unit_time_array::<Time64NanosecondType, _>(
                    &time_arr,
                    &unit_acc,
                    tick_nanos,
                    |v, d| v - v.rem_euclid(d),
                )?
            }
            other => return exec_err!("time_trunc: time must be TIME, got {other}"),
        };
        Ok(ColumnarValue::Array(out_arr))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [unit_dt, time_dt] = arg_types else {
            return plan_err!(
                "Spark `time_trunc` function requires 2 arguments, got {}",
                arg_types.len()
            );
        };
        let unit_coerced = match unwrap_dictionary_and_ree(unit_dt) {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => unit_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_trunc` requires STRING type for parameter 1, got {unit_dt}"
                );
            }
        };
        let time_coerced = match unwrap_dictionary_and_ree(time_dt) {
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => time_dt.clone(),
            DataType::Null | DataType::Timestamp(_, _) => DataType::Time64(TimeUnit::Microsecond),
            dt if dt.is_string() => DataType::Time64(TimeUnit::Microsecond),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_trunc` requires TIME type for parameter 2, got {time_dt}"
                );
            }
        };
        Ok(vec![unit_coerced, time_coerced])
    }
}
