// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, TimestampMicrosecondArray};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use datafusion_expr::{Expr, ScalarUDF, cast, lit};
use sail_common::utils::datetime::is_fixed_zero_offset_timezone;

use crate::scalar::datetime::convert_tz::{
    CastZone, ConvertTz, convert_cast_micros, parse_cast_zone,
};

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

/// Casts the TIMESTAMP_NTZ values of `array` to TIMESTAMP values in microseconds labelled with
/// UTC, as [`cast_timestamp_ntz_to_ltz`] does in `timezone`, except that nanoseconds are rounded
/// down to microseconds first.
pub fn cast_timestamp_ntz_array_to_ltz(array: &ArrayRef, timezone: &str) -> Result<ArrayRef> {
    let wall_clocks = to_microseconds(array)?;
    let instants = convert_microseconds(
        &wall_clocks,
        &parse_cast_zone(timezone)?,
        &CastZone::Fixed(0),
    )?;
    Ok(Arc::new(instants.with_timezone("UTC")))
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

/// Casts the TIMESTAMP values of `array` to TIMESTAMP_NTZ values in microseconds, as
/// [`cast_timestamp_ltz_to_ntz`] does in `timezone`, except that nanoseconds are rounded down to
/// microseconds first.
pub fn cast_timestamp_ltz_array_to_ntz(array: &ArrayRef, timezone: &str) -> Result<ArrayRef> {
    let DataType::Timestamp(_, Some(_)) = array.data_type() else {
        return exec_err!("expected TIMESTAMP values, got {}", array.data_type());
    };
    // The instants are the wall-clock times in UTC.
    let instants = to_microseconds(array)?;
    Ok(Arc::new(convert_microseconds(
        &instants,
        &CastZone::Fixed(0),
        &parse_cast_zone(timezone)?,
    )?))
}

/// Converts the wall-clock times of `array` in microseconds from the time zone `from` to `to`
/// as the [`ConvertTz`] cast does, with a single pass over the values.
fn convert_microseconds(
    array: &ArrayRef,
    from: &CastZone,
    to: &CastZone,
) -> Result<TimestampMicrosecondArray> {
    if let (CastZone::Fixed(0), CastZone::Fixed(0)) = (from, to) {
        // Converting from UTC to UTC keeps every value, so the pass is skipped, as the expression
        // casts above skip it for a zero offset.
        return Ok(array.as_primitive::<TimestampMicrosecondType>().clone());
    }
    array
        .as_primitive::<TimestampMicrosecondType>()
        .try_unary(|micros| {
            convert_cast_micros(micros, from, to).ok_or_else(|| {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] long overflow: the timestamp {micros} is out of range in the time zone"
                )
            })
        })
}

/// Casts timestamps to microseconds without a time zone, so that the conversion works in
/// microseconds whatever the unit of the input. A value out of the microsecond range fails.
/// Nanoseconds are rounded down, as Spark does, while Arrow's cast truncates toward zero.
fn to_microseconds(array: &ArrayRef) -> Result<ArrayRef> {
    if let DataType::Timestamp(TimeUnit::Nanosecond, _) = array.data_type() {
        let micros: TimestampMicrosecondArray = array
            .as_primitive::<TimestampNanosecondType>()
            .unary(|nanos| nanos.div_euclid(1_000));
        return Ok(Arc::new(micros));
    }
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
    use std::collections::HashMap;

    use datafusion::arrow::array::{RecordBatch, TimestampNanosecondArray, TimestampSecondArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::{DFSchema, ScalarValue};
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion_expr::{ColumnarValue, col};
    use datafusion_physical_expr::create_physical_expr;

    use super::*;

    fn micros(array: &ArrayRef) -> Vec<Option<i64>> {
        assert!(matches!(
            array.data_type(),
            DataType::Timestamp(TimeUnit::Microsecond, _)
        ));
        array
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect()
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
            vec![Some(9_223_375_636_000_000)]
        );
        let ltz = Arc::new(TimestampNanosecondArray::from(vec![last_nanos]).with_timezone("UTC"))
            as ArrayRef;
        assert_eq!(
            micros(&cast_timestamp_ltz_array_to_ntz(&ltz, "+01:00")?),
            vec![Some(9_223_375_636_000_000)]
        );
        let ntz = Arc::new(TimestampSecondArray::from(vec![i64::MAX])) as ArrayRef;
        assert!(cast_timestamp_ntz_array_to_ltz(&ntz, "UTC").is_err());
        Ok(())
    }

    /// Evaluates `expr` on a batch whose only column `ts` is `array`.
    fn evaluate(expr: Expr, array: ArrayRef) -> Result<ArrayRef> {
        let schema = DFSchema::from_unqualified_fields(
            vec![Field::new("ts", array.data_type().clone(), true)].into(),
            HashMap::new(),
        )?;
        let len = array.len();
        create_physical_expr(
            &expr,
            &schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?
        .evaluate(&RecordBatch::try_new(
            Arc::clone(schema.inner()),
            vec![array],
        )?)?
        .into_array(len)
    }

    /// Nanoseconds are rounded down to microseconds before the conversion, as Spark does, including
    /// the negative values next to the transitions of Los Angeles in 1969. The expression casts
    /// truncate them toward zero instead, so they are given the rounded values.
    #[test]
    fn array_casts_round_nanoseconds_down() -> Result<()> {
        // Each value is `micros * 1_000 + nanos` with `nanos` below 1_000, which rounds down to
        // `micros`.
        let mut micros_values = vec![None];
        let mut nanos_values = vec![None];
        for base in [
            0,
            // 1969-04-27 10:00Z and 1969-10-26 09:00Z, the wall clocks 02:00 of these days, and
            // the wall clock 03:00 that ends the gap.
            -21_477_600_000_000,
            -5_756_400_000_000,
            -21_506_400_000_000,
            -5_781_600_000_000,
            -21_502_800_000_000,
        ] {
            for micros in [base - 2, base - 1, base, base + 1] {
                for nanos in [0, 1, 999] {
                    micros_values.push(Some(micros));
                    nanos_values.push(Some(micros * 1_000 + nanos));
                }
            }
        }
        for timezone in ["-18:00", "+05:30", "+05:30:15", "America/Los_Angeles"] {
            let ntz = Arc::new(TimestampNanosecondArray::from(nanos_values.clone())) as ArrayRef;
            let expected = evaluate(
                cast_timestamp_ntz_to_ltz(col("ts"), &Arc::from(timezone), false),
                Arc::new(TimestampMicrosecondArray::from(micros_values.clone())),
            )?;
            let actual = cast_timestamp_ntz_array_to_ltz(&ntz, timezone)?;
            assert_eq!(micros(&actual), micros(&expected), "{timezone}");

            let ltz =
                Arc::new(TimestampNanosecondArray::from(nanos_values.clone()).with_timezone("UTC"))
                    as ArrayRef;
            let expected = evaluate(
                cast_timestamp_ltz_to_ntz(col("ts"), timezone, false),
                Arc::new(
                    TimestampMicrosecondArray::from(micros_values.clone()).with_timezone("UTC"),
                ),
            )?;
            let actual = cast_timestamp_ltz_array_to_ntz(&ltz, timezone)?;
            assert_eq!(micros(&actual), micros(&expected), "{timezone}");
        }

        // Values of Spark 4.3, which casts its nanosecond types to microseconds by rounding down.
        // The wall clock 1969-04-27 02:59:59.999999999 is in the gap of Los Angeles, so it rounds
        // down to 02:59:59.999999, which is read as 03:59:59.999999 PDT, 10:59:59.999999Z. The
        // wall clock 1969-10-26 01:59:59.999999999 is in the overlap, so it is read as PDT.
        let los_angeles = "America/Los_Angeles";
        for (timezone, nanos, expected) in [
            (los_angeles, -21_502_800_000_000_001, -21_474_000_000_001),
            (los_angeles, -5_781_600_000_000_001, -5_756_400_000_001),
            (los_angeles, -1, 28_799_999_999),
            ("-18:00", -1, 64_799_999_999),
        ] {
            let ntz = Arc::new(TimestampNanosecondArray::from(vec![nanos])) as ArrayRef;
            let actual = cast_timestamp_ntz_array_to_ltz(&ntz, timezone)?;
            assert_eq!(micros(&actual), vec![Some(expected)], "{timezone} {nanos}");
        }
        // The instant 1969-12-31 23:59:59.999999999Z rounds down to 23:59:59.999999Z, which is
        // 05:59:59.999999 in -18:00.
        let ltz =
            Arc::new(TimestampNanosecondArray::from(vec![-1]).with_timezone("UTC")) as ArrayRef;
        assert_eq!(
            micros(&cast_timestamp_ltz_array_to_ntz(&ltz, "-18:00")?),
            vec![Some(-64_800_000_001)]
        );
        Ok(())
    }

    /// Values near the ends of the microsecond range, and pseudo-random values with nulls.
    fn conversion_cases() -> Vec<Vec<Option<i64>>> {
        let mut cases: Vec<Vec<Option<i64>>> = [
            // The offsets are at most 18 hours.
            i64::MIN,
            i64::MIN + 1,
            i64::MIN + 64_800_000_000,
            -1,
            0,
            1,
            i64::MAX - 64_800_000_000,
            i64::MAX - 1,
            i64::MAX,
        ]
        .into_iter()
        .map(|micros| vec![Some(micros), None])
        .collect();
        let mut state: u64 = 3133;
        cases.push(
            (0..10_000)
                .map(|i| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    // Values over the whole microsecond range, which overflow only rarely, and
                    // values of the years 1900 to 2100.
                    let micros = match i % 3 {
                        0 => state as i64,
                        _ => -2_208_988_800_000_000 + (state >> 12) as i64 % 6_311_433_600_000_000,
                    };
                    (i % 7 != 0).then_some(micros)
                })
                .collect(),
        );
        cases
    }

    /// The `ConvertTz` cast of the wall-clock times of `array` from `from` to `to`.
    fn convert_tz(
        array: ArrayRef,
        from: &str,
        to: &str,
        output_timezone: Option<Arc<str>>,
    ) -> std::result::Result<ArrayRef, String> {
        let len = array.len();
        let args = [
            ColumnarValue::Scalar(ScalarValue::from(from)),
            ColumnarValue::Scalar(ScalarValue::from(to)),
            ColumnarValue::Array(array),
        ];
        ConvertTz::cast(false)
            .with_output_timezone(output_timezone)
            .invoke_cast(&args)
            .and_then(|value| value.into_array(len))
            .map_err(|e| e.to_string())
    }

    /// The array casts give the values, nulls and errors of the `ConvertTz` cast.
    #[test]
    fn array_casts_convert_as_convert_tz() {
        for timezone in [
            "UTC",
            "Z",
            "+00:00",
            "GMT",
            "-00:00",
            "UTC+0",
            "Etc/UTC",
            "+05:30",
            "-01:00",
            "+05:30:15",
            "-03:30:45",
            "+18:00",
            "-18:00",
            "GMT+8",
            "UTC+05:30:15",
            "America/Los_Angeles",
            "Asia/Kolkata",
            "Australia/Lord_Howe",
            "MST",
            "PST",
        ] {
            for values in conversion_cases() {
                let ntz = Arc::new(TimestampMicrosecondArray::from(values.clone())) as ArrayRef;
                assert_eq!(
                    cast_timestamp_ntz_array_to_ltz(&ntz, timezone).map_err(|e| e.to_string()),
                    convert_tz(Arc::clone(&ntz), timezone, "UTC", Some(Arc::from("UTC"))),
                    "{timezone} {:?}",
                    &values[..2]
                );
                let ltz =
                    Arc::new(TimestampMicrosecondArray::from(values.clone()).with_timezone("UTC"))
                        as ArrayRef;
                assert_eq!(
                    cast_timestamp_ltz_array_to_ntz(&ltz, timezone).map_err(|e| e.to_string()),
                    convert_tz(ntz, "UTC", timezone, None),
                    "{timezone} {:?}",
                    &values[..2]
                );
            }
        }
    }
}
