// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, PrimitiveBuilder};
use arrow::datatypes::{DataType, Field, FieldRef, Time64MicrosecondType, TimeUnit};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MICROS_PER_HOUR, MICROS_PER_MINUTE, MICROS_PER_SECOND};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::make_date::{coerce_int32_arg_type, to_decimal128_sec_col};
use crate::scalar::datetime::utils::common::{cast_arg_to_int32, wrap_columnar_output};

// Seconds argument is coerced to Decimal128(16, 6), matching Spark's DecimalType(16, 6).
const SECONDS_PRECISION: u8 = 16;
const SCALE_FACTOR: i128 = MICROS_PER_SECOND as i128;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTime {
    signature: Signature,
    ansi_mode: bool,
}

impl Default for MakeTime {
    fn default() -> Self {
        Self::new(false)
    }
}

impl MakeTime {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            ansi_mode,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [h, m, _] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                "make_time",
                (3, 3),
                arg_types.len(),
            ));
        };
        Ok(vec![
            coerce_int32_arg_type(h),
            coerce_int32_arg_type(m),
            DataType::Decimal128(SECONDS_PRECISION, 6),
        ])
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                "make_time",
                (3, 3),
                args.arg_fields.len(),
            ));
        }
        // Spark's `MakeTime` expands to `StaticInvoke(..., returnNullable = true)`.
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

        let [hour_arg, min_arg, sec_arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("make_time", (3, 3), args.len()));
        };

        if number_rows == 0 {
            let empty = PrimitiveBuilder::<Time64MicrosecondType>::with_capacity(0).finish();
            return Ok(ColumnarValue::Array(Arc::new(empty)));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };

        let hours = cast_arg_to_int32(hour_arg, self.ansi_mode, eval_rows, self.name())?;
        let minutes = cast_arg_to_int32(min_arg, self.ansi_mode, eval_rows, self.name())?;
        let seconds = to_decimal128_sec_col(sec_arg, SECONDS_PRECISION, eval_rows, self.name())?;

        let mut builder = PrimitiveBuilder::<Time64MicrosecondType>::with_capacity(eval_rows);
        for i in 0..eval_rows {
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
}

/// Creates a TIME(6) value (microseconds since midnight) from hour, minute, and `Decimal(16, 6)`
/// seconds, raising `[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION]` in both ANSI and non-ANSI
/// modes when any field is out of range (including `sec == 60.000000`).
fn make_time(hour: i32, minute: i32, sec_unscaled: i128) -> Result<i64> {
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
    if !(0..60 * SCALE_FACTOR).contains(&sec_unscaled) {
        let floor_secs = sec_unscaled.div_euclid(SCALE_FACTOR);
        return exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for SecondOfMinute (valid values 0 - 59): {floor_secs}"
        );
    }

    let sec_micros = i64::try_from(sec_unscaled).unwrap_or(0);
    Ok(i64::from(hour) * MICROS_PER_HOUR + i64::from(minute) * MICROS_PER_MINUTE + sec_micros)
}
