// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, PrimitiveArray, PrimitiveBuilder, new_null_array,
};
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{NANOS_PER_SECOND, ticks_per_second};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, invalid_time_unit_err, scalar_str_ref, short_circuit_empty_or_null,
    strip_dict_and_ree, unpack_array_if_encoded, with_time_array,
};

const SAIL_TIME_PRECISION_METADATA_KEY: &str = "sail:time_precision";

trait TimeTick: Copy {
    /// Truncates `self` toward zero to a multiple of `divisor` (`divisor > 1`).
    /// Never overflows or underflows, even for negative out-of-range Arrow TIME values.
    fn trunc_toward_zero(self, divisor: i64) -> Self;
}

impl TimeTick for i32 {
    #[inline]
    fn trunc_toward_zero(self, divisor: i64) -> Self {
        let v = i64::from(self);
        (v - (v % divisor)) as i32
    }
}

impl TimeTick for i64 {
    #[inline]
    fn trunc_toward_zero(self, divisor: i64) -> Self {
        self - (self % divisor)
    }
}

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

/// Returns the truncation unit size in nanoseconds, matching Spark's `toUpperCase(Locale.ROOT)`.
#[inline]
fn truncation_unit_nanos(unit: &str) -> Option<i64> {
    fn match_ascii(s: &str) -> Option<i64> {
        if s.eq_ignore_ascii_case("MICROSECOND") {
            Some(1_000)
        } else if s.eq_ignore_ascii_case("MILLISECOND") {
            Some(1_000_000)
        } else if s.eq_ignore_ascii_case("SECOND") {
            Some(1_000_000_000)
        } else if s.eq_ignore_ascii_case("MINUTE") {
            Some(60_000_000_000)
        } else if s.eq_ignore_ascii_case("HOUR") {
            Some(3_600_000_000_000)
        } else {
            None
        }
    }
    if unit.is_ascii() {
        match_ascii(unit)
    } else {
        match_ascii(&unit.to_uppercase())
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

fn time_precision_metadata(field: &Field) -> Option<&str> {
    if let Some(p) = field.metadata().get(SAIL_TIME_PRECISION_METADATA_KEY) {
        return Some(p.as_str());
    }
    let mut dt = field.data_type();
    loop {
        match dt {
            DataType::Dictionary(_, values) => dt = values.as_ref(),
            DataType::RunEndEncoded(_, values) => {
                if let Some(p) = values.metadata().get(SAIL_TIME_PRECISION_METADATA_KEY) {
                    return Some(p.as_str());
                }
                dt = values.data_type();
            }
            _ => return None,
        }
    }
}

fn eval_scalar_unit<T>(
    arr: &PrimitiveArray<T>,
    raw_arr: &ArrayRef,
    unit_nanos: i64,
    tick_nanos: i64,
) -> ArrayRef
where
    T: ArrowPrimitiveType,
    T::Native: TimeTick,
{
    if unit_nanos <= tick_nanos {
        return Arc::clone(raw_arr);
    }
    let divisor = unit_nanos / tick_nanos;
    let out: PrimitiveArray<T> = arr.unary(|v| v.trunc_toward_zero(divisor));
    Arc::new(out)
}

fn eval_dynamic_unit<T>(
    arr: &PrimitiveArray<T>,
    unit_acc: &StringArgAccessor,
    tick_nanos: i64,
) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType,
    T::Native: TimeTick,
{
    let is_scalar_time = arr.len() == 1 && unit_acc.len() > 1;
    let rows = unit_acc.len();
    let mut unit_memo = StrMemo::<i64>::new();
    let mut b = PrimitiveBuilder::<T>::with_capacity(rows);
    for i in 0..rows {
        let t_idx = if is_scalar_time { 0 } else { i };
        if t_idx >= arr.len() || arr.is_null(t_idx) {
            b.append_null();
            continue;
        }
        let Some(raw) = unit_acc.value_at(i) else {
            b.append_null();
            continue;
        };
        let unit_nanos = *unit_memo.get_or_try_insert(raw, |u| {
            truncation_unit_nanos(u)
                .map(Ok)
                .unwrap_or_else(|| invalid_time_unit_err("time_trunc", u))
        })?;
        let v = arr.value(t_idx);
        if unit_nanos <= tick_nanos {
            b.append_value(v);
        } else {
            b.append_value(v.trunc_toward_zero(unit_nanos / tick_nanos));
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

    /// Spark `TimeTrunc` lowers via `StaticInvoke(..., returnNullable = true)` and preserves
    /// `TIME(p)` precision metadata (including `TIME(7)` / `TIME(8)`).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let out_dt = args
            .arg_fields
            .get(1)
            .map(|f| output_time_data_type(f.data_type()))
            .unwrap_or(DataType::Time64(TimeUnit::Microsecond));
        let mut field = Field::new(self.name(), out_dt, true);
        if let Some(time_field) = args.arg_fields.get(1)
            && let Some(prec) = time_precision_metadata(time_field)
        {
            field = field.with_metadata(HashMap::from([(
                SAIL_TIME_PRECISION_METADATA_KEY.to_string(),
                prec.to_string(),
            )]));
        }
        Ok(Arc::new(field))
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
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &out_dt)? {
            return Ok(short);
        }

        let both_scalar = matches!(
            (unit_arg, time_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let time_rows = if matches!(time_arg, ColumnarValue::Scalar(_)) {
            1
        } else {
            number_rows
        };
        let time_arr = unpack_array_if_encoded(&time_arg.to_array(time_rows)?)?;

        if let ColumnarValue::Scalar(unit_sv) = unit_arg {
            let Some(unit_str) = scalar_str_ref(unit_sv)? else {
                return Ok(if both_scalar {
                    ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
                } else {
                    ColumnarValue::Array(new_null_array(&out_dt, number_rows))
                });
            };
            let Some(unit_nanos) = truncation_unit_nanos(unit_str) else {
                return invalid_time_unit_err("time_trunc", unit_str);
            };
            let out_arr = with_time_array!(&time_arr, |T, arr, unit| {
                let tick_nanos = NANOS_PER_SECOND / ticks_per_second(unit);
                Ok(eval_scalar_unit::<T>(
                    arr, &time_arr, unit_nanos, tick_nanos,
                ))
            })?;
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    out_arr.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(out_arr))
            };
        }

        let unit_acc = StringArgAccessor::try_from_columnar(unit_arg, number_rows)?;
        let out_arr = with_time_array!(&time_arr, |T, arr, unit| {
            let tick_nanos = NANOS_PER_SECOND / ticks_per_second(unit);
            eval_dynamic_unit::<T>(arr, &unit_acc, tick_nanos)
        })?;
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
            dt if dt.is_string() => strip_dict_and_ree(unit_dt),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_trunc` requires STRING type for parameter 1, got {unit_dt}"
                );
            }
        };
        let time_coerced = match unwrap_dictionary_and_ree(time_dt) {
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => {
                strip_dict_and_ree(time_dt)
            }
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
