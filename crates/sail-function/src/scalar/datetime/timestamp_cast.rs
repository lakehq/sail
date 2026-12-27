// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::{Expr, ScalarUDF, cast, lit, try_cast};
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

/// Spark's cast of TIMESTAMP to TIMESTAMP_NTZ at `unit`, which takes the wall-clock time of the
/// value in `timezone`. Arrow would take the wall-clock time in UTC.
pub fn cast_timestamp_ltz_to_ntz_with_unit(
    expression: Expr,
    unit: TimeUnit,
    timezone: &str,
    is_try: bool,
) -> Expr {
    let utc = cast(expression, DataType::Timestamp(unit, None));
    if is_fixed_zero_offset_timezone(timezone) {
        return utc;
    }
    ScalarUDF::from(ConvertTz::cast(is_try)).call(vec![lit("UTC"), lit(timezone), utc])
}

/// Spark's cast of TIMESTAMP to TIMESTAMP_NTZ, which takes the wall-clock time of the value in
/// `timezone`. Arrow would take the wall-clock time in UTC.
pub fn cast_timestamp_ltz_to_ntz(expression: Expr, timezone: &str, is_try: bool) -> Expr {
    cast_timestamp_ltz_to_ntz_with_unit(expression, TimeUnit::Microsecond, timezone, is_try)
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

/// Spark's cast of TIMESTAMP (at `source_unit`) to a `Time32`/`Time64` `target_type`, which
/// extracts the wall-clock time in `timezone` while preserving sub-microsecond precision when
/// `source_unit` is [`TimeUnit::Nanosecond`].
pub fn cast_timestamp_ltz_to_time(
    expression: Expr,
    source_unit: TimeUnit,
    target_type: DataType,
    timezone: &str,
    is_try: bool,
) -> Expr {
    let wall_unit = match source_unit {
        TimeUnit::Nanosecond => TimeUnit::Nanosecond,
        _ => TimeUnit::Microsecond,
    };
    let local = cast_timestamp_ltz_to_ntz_with_unit(expression, wall_unit, timezone, is_try);
    if is_try {
        try_cast(local, target_type)
    } else {
        cast(local, target_type)
    }
}
