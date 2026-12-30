// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::{Result, ScalarValue, plan_err};
use datafusion_expr::{Expr, ScalarUDF, cast, lit, try_cast};
use sail_common::utils::datetime::{is_fixed_zero_offset_timezone, time_unit_to_multiplier};

use crate::scalar::datetime::convert_tz::ConvertTz;
use crate::scalar::datetime::timestamp::Timestamp;

/// Spark interprets numbers as seconds from the Unix epoch. Only timestamps
/// representing an instant can participate in this conversion.
pub fn cast_timestamp_numeric(
    value: Expr,
    source: &DataType,
    target: &DataType,
    is_try: bool,
) -> Result<Expr> {
    match (source, target) {
        (DataType::Timestamp(unit, Some(_)), to) if to.is_numeric() => {
            Ok(cast_seconds_to_numeric(value, unit, to, true, is_try))
        }
        (from, DataType::Timestamp(unit, Some(zone))) if from.is_numeric() => {
            let timestamp =
                ScalarUDF::from(Timestamp::try_new(Some(Arc::clone(zone)), true, is_try)?)
                    .call(vec![timestamp_seconds_literal(value)]);
            Ok(if *unit == TimeUnit::Microsecond {
                timestamp
            } else if is_try {
                try_cast(timestamp, target.clone())
            } else {
                cast(timestamp, target.clone())
            })
        }
        _ => plan_err!(
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {source} to {target}"
        ),
    }
}

/// Spark folds decimal literals using Scala BigDecimal's DECIMAL128 context
/// (34 significant digits, half even). The generated column kernel instead
/// uses Java BigDecimal's exact multiplication. Scaling by 10^6 preserves
/// significant digits, so round the literal before the shared numeric cast.
fn timestamp_seconds_literal(mut value: Expr) -> Expr {
    if let Expr::Literal(ScalarValue::Decimal128(Some(number), _, scale), _) = &mut value
        && number.unsigned_abs() >= 10_u128.pow(34)
    {
        let drop = number.unsigned_abs().ilog10() + 1 - 34;
        let divisor = 10_i128.pow(drop);
        let kept = *number / divisor;
        let remainder = (*number % divisor).abs();
        let round = remainder > divisor / 2 || (remainder == divisor / 2 && kept % 2 != 0);
        *number = if round { kept + number.signum() } else { kept };
        *scale -= drop as i8;
    }
    value
}

/// Convert a timestamp, time of day or duration to seconds. Spark floors
/// timestamps before the epoch, while interval integers truncate toward zero.
pub fn cast_seconds_to_numeric(
    value: Expr,
    unit: &TimeUnit,
    target: &DataType,
    floor: bool,
    is_try: bool,
) -> Expr {
    let ticks = cast(value, DataType::Int64);
    let multiplier = time_unit_to_multiplier(unit);
    let seconds = if target.is_integer() {
        let whole = ticks.clone() / lit(multiplier);
        if floor && multiplier > 1 {
            let negative_remainder = (ticks % lit(multiplier)).lt(lit(0_i64));
            whole - cast(negative_remainder, DataType::Int64)
        } else {
            whole
        }
    } else if target.is_decimal() {
        // Keep all 19 digits, even when the input exceeds the exact range of DOUBLE.
        let scale = multiplier.ilog10() as u8;
        cast(ticks, DataType::Decimal128(19, 0))
            * lit(ScalarValue::Decimal128(Some(1), scale.max(1), scale as i8))
    } else {
        cast(ticks, DataType::Float64) / lit(multiplier as f64)
    };
    if is_try {
        try_cast(seconds, target.clone())
    } else {
        cast(seconds, target.clone())
    }
}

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

/// Spark's cast of TIMESTAMP to TIMESTAMP_NTZ, which takes the wall-clock time of the value in
/// `timezone`. Arrow would take the wall-clock time in UTC.
pub fn cast_timestamp_ltz_to_ntz(expression: Expr, timezone: &str, is_try: bool) -> Expr {
    let utc = cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None));
    if is_fixed_zero_offset_timezone(timezone) {
        return utc;
    }
    ScalarUDF::from(ConvertTz::cast(is_try)).call(vec![lit("UTC"), lit(timezone), utc])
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
