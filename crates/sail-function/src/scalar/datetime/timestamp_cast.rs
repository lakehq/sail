// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, Expr, ScalarUDF, cast, lit};
use sail_common::utils::datetime::is_fixed_zero_offset_timezone;

use crate::scalar::datetime::convert_tz::ConvertTz;

/// Spark's cast of TIMESTAMP_NTZ to TIMESTAMP, which reads the value as a wall-clock time in
/// `timezone` and resolves DST gaps and overlaps like Spark.
pub fn cast_timestamp_ntz_to_ltz(expression: Expr, timezone: &Arc<str>, is_try: bool) -> Expr {
    let label =
        Arc::from(sail_common_datafusion::utils::datetime::arrow_timezone_label(timezone).as_ref());
    if is_fixed_zero_offset_timezone(timezone) {
        // The wall-clock time is the instant. Arrow's cast would compute it with Chrono, which
        // does not represent Spark's full range.
        let micros = cast(
            cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None)),
            DataType::Int64,
        );
        return cast(
            micros,
            DataType::Timestamp(TimeUnit::Microsecond, Some(label)),
        );
    }
    ScalarUDF::from(ConvertTz::cast(is_try).with_output_timezone(Some(label))).call(vec![
        lit(timezone.to_string()),
        lit("UTC"),
        cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None)),
    ])
}

/// Casts the TIMESTAMP_NTZ values of `array` to TIMESTAMP values labelled with UTC, as
/// [`cast_timestamp_ntz_to_ltz`] does in `timezone`.
pub fn cast_timestamp_ntz_array_to_ltz(array: &ArrayRef, timezone: &str) -> Result<ArrayRef> {
    let args = [
        ColumnarValue::Scalar(ScalarValue::from(timezone)),
        ColumnarValue::Scalar(ScalarValue::from("UTC")),
        ColumnarValue::Array(to_microseconds(array)?),
    ];
    ConvertTz::cast(false)
        .with_output_timezone(Some(Arc::from("UTC")))
        .invoke_cast(&args)?
        .into_array(array.len())
}

/// Spark's cast of TIMESTAMP to TIMESTAMP_NTZ, which takes the wall-clock time of the value in
/// `timezone`. Arrow would take the wall-clock time in UTC.
pub fn cast_timestamp_ltz_to_ntz(expression: Expr, timezone: &str, is_try: bool) -> Expr {
    let utc = cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None));
    if is_fixed_zero_offset_timezone(timezone) {
        return utc;
    }
    ScalarUDF::from(ConvertTz::cast(is_try)).call(vec![lit("UTC"), lit(timezone), utc])
}

/// Casts the TIMESTAMP values of `array` to TIMESTAMP_NTZ values, as
/// [`cast_timestamp_ltz_to_ntz`] does in `timezone`.
pub fn cast_timestamp_ltz_array_to_ntz(array: &ArrayRef, timezone: &str) -> Result<ArrayRef> {
    let DataType::Timestamp(_, Some(_)) = array.data_type() else {
        return exec_err!("expected TIMESTAMP values, got {}", array.data_type());
    };
    // Arrow's cast keeps the instants, which are the wall-clock times in UTC.
    let args = [
        ColumnarValue::Scalar(ScalarValue::from("UTC")),
        ColumnarValue::Scalar(ScalarValue::from(timezone)),
        ColumnarValue::Array(to_microseconds(array)?),
    ];
    ConvertTz::cast(false)
        .invoke_cast(&args)?
        .into_array(array.len())
}

/// Casts timestamps to microseconds without a time zone, as the expression casts above do, so
/// that the conversion works in microseconds whatever the unit of the input. A value out of the
/// microsecond range fails.
fn to_microseconds(array: &ArrayRef) -> Result<ArrayRef> {
    Ok(cast_with_options(
        array,
        &DataType::Timestamp(TimeUnit::Microsecond, None),
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )?)
}

/// Spark's cast of TIMESTAMP to TIMESTAMP_NTZ `data_type`, which takes the wall-clock time of the
/// value in the session time zone. Arrow's cast takes the wall-clock time in UTC.
pub fn session_wall_clock(expr: Expr, data_type: &DataType, timezone: &str) -> Expr {
    let wall = cast_timestamp_ltz_to_ntz(expr, timezone, false);
    if *data_type == DataType::Timestamp(TimeUnit::Microsecond, None) {
        wall
    } else {
        cast(wall, data_type.clone())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{AsArray, TimestampNanosecondArray, TimestampSecondArray};
    use datafusion::arrow::datatypes::TimestampMicrosecondType;

    use super::*;

    fn micros(array: &ArrayRef) -> Vec<i64> {
        assert!(matches!(
            array.data_type(),
            DataType::Timestamp(TimeUnit::Microsecond, _)
        ));
        array
            .as_primitive::<TimestampMicrosecondType>()
            .values()
            .to_vec()
    }

    /// The casts work in microseconds, so a nanosecond value converts when the result is out of
    /// the nanosecond range, and a second value out of the microsecond range fails.
    #[test]
    fn array_casts_convert_microseconds() -> Result<()> {
        // About 2262-04-11 23:47:16, the last nanosecond timestamp.
        let last_nanos = 9_223_372_036_000_000_000;
        let ntz = Arc::new(TimestampNanosecondArray::from(vec![last_nanos])) as ArrayRef;
        assert_eq!(
            micros(&cast_timestamp_ntz_array_to_ltz(&ntz, "-01:00")?),
            vec![9_223_375_636_000_000]
        );
        let ltz = Arc::new(TimestampNanosecondArray::from(vec![last_nanos]).with_timezone("UTC"))
            as ArrayRef;
        assert_eq!(
            micros(&cast_timestamp_ltz_array_to_ntz(&ltz, "+01:00")?),
            vec![9_223_375_636_000_000]
        );
        let ntz = Arc::new(TimestampSecondArray::from(vec![i64::MAX])) as ArrayRef;
        assert!(cast_timestamp_ntz_array_to_ltz(&ntz, "UTC").is_err());
        Ok(())
    }
}
