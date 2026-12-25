// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, PrimitiveBuilder};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Time64MicrosecondType, TimeUnit};
use datafusion_common::types::NativeType;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MICROS_PER_HOUR, MICROS_PER_MINUTE};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::utils::common::{
    short_circuit_empty_or_null, to_decimal128_array, to_int32_array, wrap_columnar_output,
};

// Seconds argument is coerced to Decimal128(16, 6) — matching Spark's DecimalType(16, 6).
// The unscaled i128 value is therefore already in microseconds (value * 10^-6 gives seconds,
// so unscaled directly equals whole_seconds * 1_000_000 + microsecond_fraction).
const SECONDS_PRECISION: u8 = 16;
const SECONDS_SCALE: i8 = 6;
const SCALE_FACTOR: i128 = 1_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTime {
    signature: Signature,
}

impl Default for MakeTime {
    fn default() -> Self {
        Self::new()
    }
}

impl MakeTime {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MakeTime {
    fn name(&self) -> &str {
        "spark_make_time"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Time64(TimeUnit::Microsecond),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [hour_arg, minute_arg, second_arg] = take_function_args("make_time", &args)?;
        let out_dt = DataType::Time64(TimeUnit::Microsecond);
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &out_dt)? {
            return Ok(short);
        }

        let all_scalars = matches!(
            (hour_arg, minute_arg, second_arg),
            (
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_)
            )
        );
        let rows = if all_scalars { 1 } else { number_rows };
        let hours = to_int32_array(hour_arg, "hour", "make_time", rows)?;
        let minutes = to_int32_array(minute_arg, "minute", "make_time", rows)?;
        let seconds = to_decimal128_array(second_arg, "second", "make_time", rows)?;

        let mut builder = PrimitiveBuilder::<Time64MicrosecondType>::with_capacity(rows);
        for i in 0..rows {
            if hours.is_null(i) || minutes.is_null(i) || seconds.is_null(i) {
                builder.append_null();
                continue;
            }
            builder.append_value(make_time(
                hours.value(i),
                minutes.value(i),
                seconds.value(i),
            )?);
        }
        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [h_dt, m_dt, s_dt] = take_function_args("make_time", arg_types)?;
        let hour: NativeType = unwrap_dictionary_and_ree(h_dt).into();
        let minute: NativeType = unwrap_dictionary_and_ree(m_dt).into();
        let second: NativeType = unwrap_dictionary_and_ree(s_dt).into();

        if (hour.is_integer() || matches!(hour, NativeType::String | NativeType::Null))
            && (minute.is_integer() || matches!(minute, NativeType::String | NativeType::Null))
            && (second.is_numeric() || matches!(second, NativeType::String | NativeType::Null))
        {
            Ok(vec![
                DataType::Int32,
                DataType::Int32,
                DataType::Decimal128(SECONDS_PRECISION, SECONDS_SCALE),
            ])
        } else {
            plan_err!("The arguments of Spark `make_time` must be (integer, integer, numeric)")
        }
    }
}

/// Create a `TIME(6)` value (microseconds since midnight) from hour, minute, and second components.
///
/// Matches Spark `DateTimeUtils.makeTime` (`splitSecsAndMicros` followed by `LocalTime.of`):
/// `SecondOfMinute` is validated **first**, followed by `HourOfDay` and `MinuteOfHour`, raising
/// `[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION]`.
fn make_time(hour: i32, minute: i32, sec_unscaled: i128) -> Result<i64> {
    if !(0..60 * SCALE_FACTOR).contains(&sec_unscaled) {
        return exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for SecondOfMinute (valid values 0 - 59): {}",
            ScalarValue::Decimal128(Some(sec_unscaled), SECONDS_PRECISION, SECONDS_SCALE)
        );
    }
    if !(0..=23).contains(&hour) {
        return exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for HourOfDay (valid values 0 - 23): {hour}"
        );
    }
    if !(0..=59).contains(&minute) {
        return exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MinuteOfHour (valid values 0 - 59): {minute}"
        );
    }

    let sec_micros = sec_unscaled as i64;
    Ok(i64::from(hour) * MICROS_PER_HOUR + i64::from(minute) * MICROS_PER_MINUTE + sec_micros)
}
