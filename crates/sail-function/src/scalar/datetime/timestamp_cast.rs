// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, cast, lit, try_cast,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::utils::datetime::is_fixed_zero_offset_timezone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::convert_tz::ConvertTz;

/// Scalar UDF extracting the local wall-clock time-of-day in a [`SparkTimeZone`] directly from a
/// UTC [`DataType::Timestamp`] across the entire `i64` tick domain without materializing an
/// intermediate `i64` wall-clock timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimestampToTime {
    target_unit: TimeUnit,
    is_try: bool,
    signature: Signature,
}

impl TimestampToTime {
    pub fn new(target_unit: TimeUnit, is_try: bool) -> Self {
        Self {
            target_unit,
            is_try,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    pub fn try_from_target_type(target_type: &DataType, is_try: bool) -> Option<Self> {
        match target_type {
            DataType::Time32(unit @ (TimeUnit::Second | TimeUnit::Millisecond))
            | DataType::Time64(unit @ (TimeUnit::Microsecond | TimeUnit::Nanosecond)) => {
                Some(Self::new(*unit, is_try))
            }
            _ => None,
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "spark_timestamp_to_time32_s" => Some(Self::new(TimeUnit::Second, false)),
            "spark_try_timestamp_to_time32_s" => Some(Self::new(TimeUnit::Second, true)),
            "spark_timestamp_to_time32_ms" => Some(Self::new(TimeUnit::Millisecond, false)),
            "spark_try_timestamp_to_time32_ms" => Some(Self::new(TimeUnit::Millisecond, true)),
            "spark_timestamp_to_time64_us" => Some(Self::new(TimeUnit::Microsecond, false)),
            "spark_try_timestamp_to_time64_us" => Some(Self::new(TimeUnit::Microsecond, true)),
            "spark_timestamp_to_time64_ns" => Some(Self::new(TimeUnit::Nanosecond, false)),
            "spark_try_timestamp_to_time64_ns" => Some(Self::new(TimeUnit::Nanosecond, true)),
            _ => None,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn target_data_type(&self) -> DataType {
        match self.target_unit {
            TimeUnit::Second => DataType::Time32(TimeUnit::Second),
            TimeUnit::Millisecond => DataType::Time32(TimeUnit::Millisecond),
            TimeUnit::Microsecond => DataType::Time64(TimeUnit::Microsecond),
            TimeUnit::Nanosecond => DataType::Time64(TimeUnit::Nanosecond),
        }
    }

    fn convert(
        &self,
        timestamp: ColumnarValue,
        source_unit: TimeUnit,
        tz: SparkTimeZone,
    ) -> Result<ColumnarValue> {
        let scalar = matches!(timestamp, ColumnarValue::Scalar(_));
        let array = timestamp.to_array(1)?;
        let ticks = datafusion::arrow::compute::cast(&array, &DataType::Int64)?;
        let ticks = datafusion_common::cast::as_int64_array(&ticks)?;
        let mut cached_span = None;
        let out: ArrayRef = match self.target_unit {
            TimeUnit::Second => Arc::new(
                ticks
                    .iter()
                    .map(|v| {
                        v.map(|t| {
                            tz.utc_ticks_to_time_ticks_with_span(
                                t,
                                source_unit,
                                TimeUnit::Second,
                                &mut cached_span,
                            ) as i32
                        })
                    })
                    .collect::<Time32SecondArray>(),
            ),
            TimeUnit::Millisecond => Arc::new(
                ticks
                    .iter()
                    .map(|v| {
                        v.map(|t| {
                            tz.utc_ticks_to_time_ticks_with_span(
                                t,
                                source_unit,
                                TimeUnit::Millisecond,
                                &mut cached_span,
                            ) as i32
                        })
                    })
                    .collect::<Time32MillisecondArray>(),
            ),
            TimeUnit::Microsecond => Arc::new(
                ticks
                    .iter()
                    .map(|v| {
                        v.map(|t| {
                            tz.utc_ticks_to_time_ticks_with_span(
                                t,
                                source_unit,
                                TimeUnit::Microsecond,
                                &mut cached_span,
                            )
                        })
                    })
                    .collect::<Time64MicrosecondArray>(),
            ),
            TimeUnit::Nanosecond => Arc::new(
                ticks
                    .iter()
                    .map(|v| {
                        v.map(|t| {
                            tz.utc_ticks_to_time_ticks_with_span(
                                t,
                                source_unit,
                                TimeUnit::Nanosecond,
                                &mut cached_span,
                            )
                        })
                    })
                    .collect::<Time64NanosecondArray>(),
            ),
        };
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

impl ScalarUDFImpl for TimestampToTime {
    fn name(&self) -> &str {
        match (self.target_unit, self.is_try) {
            (TimeUnit::Second, false) => "spark_timestamp_to_time32_s",
            (TimeUnit::Second, true) => "spark_try_timestamp_to_time32_s",
            (TimeUnit::Millisecond, false) => "spark_timestamp_to_time32_ms",
            (TimeUnit::Millisecond, true) => "spark_try_timestamp_to_time32_ms",
            (TimeUnit::Microsecond, false) => "spark_timestamp_to_time64_us",
            (TimeUnit::Microsecond, true) => "spark_try_timestamp_to_time64_us",
            (TimeUnit::Nanosecond, false) => "spark_timestamp_to_time64_ns",
            (TimeUnit::Nanosecond, true) => "spark_try_timestamp_to_time64_ns",
        }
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
        let nullable = match args.arg_fields {
            [timestamp, zone]
                if !self.is_try
                    && matches!(
                        unwrap_dictionary_and_ree(timestamp.data_type()),
                        DataType::Timestamp(_, _)
                    )
                    && (zone.data_type() == &DataType::Int32 || zone.data_type().is_string()) =>
            {
                timestamp.is_nullable() || zone.is_nullable()
            }
            _ => true,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_data_type(),
            nullable,
        )))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn evaluate_bounds(&self, _input: &[&Interval]) -> Result<Interval> {
        Interval::make_unbounded(&self.target_data_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (timestamp, zone) = args.args.two()?;
        let raw_dt = timestamp.data_type();
        let leaf_dt = unwrap_dictionary_and_ree(&raw_dt);
        let DataType::Timestamp(source_unit, _) = leaf_dt else {
            return exec_err!(
                "{} expected a TIMESTAMP argument, got {raw_dt:?}",
                self.name()
            );
        };
        let source_unit = *source_unit;
        let timestamp = if &raw_dt != leaf_dt {
            match timestamp {
                ColumnarValue::Array(arr) => {
                    ColumnarValue::Array(datafusion::arrow::compute::cast(&arr, leaf_dt)?)
                }
                ColumnarValue::Scalar(s) => ColumnarValue::Scalar(s.cast_to(leaf_dt)?),
            }
        } else {
            timestamp
        };
        match zone {
            ColumnarValue::Scalar(ScalarValue::Int32(Some(offset))) => {
                self.convert(timestamp, source_unit, SparkTimeZone::FixedOffset(offset))
            }
            ColumnarValue::Scalar(scalar) => {
                let Some(Some(tz_str)) = scalar.try_as_str() else {
                    return exec_err!("{} expected a constant time zone string", self.name());
                };
                let tz = SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;
                self.convert(timestamp, source_unit, tz)
            }
            ColumnarValue::Array(_) => {
                exec_err!("{} expects a constant time zone", self.name())
            }
        }
    }
}

fn cast_to_ltz_with_unit(
    expression: Expr,
    timezone: &Arc<str>,
    unit: TimeUnit,
    is_try: bool,
    bijective_preimage: bool,
) -> Expr {
    let label =
        Arc::from(sail_common_datafusion::utils::datetime::arrow_timezone_label(timezone).as_ref());
    if is_fixed_zero_offset_timezone(timezone) {
        // The wall-clock time is the instant. Arrow's cast would compute it with Chrono, which
        // does not represent Spark's full range.
        let cast_fn = if is_try { try_cast } else { cast };
        let ticks = cast(
            cast_fn(expression, DataType::Timestamp(unit, None)),
            DataType::Int64,
        );
        return cast(ticks, DataType::Timestamp(unit, Some(label)));
    }
    let target_field = Arc::new(Field::new(
        "cast",
        DataType::Timestamp(unit, Some(Arc::clone(&label))),
        true,
    ));
    ScalarUDF::from(
        ConvertTz::cast(is_try)
            .with_bijective_preimage(bijective_preimage)
            .with_output_timezone(Some(label))
            .with_target_field(Some(target_field)),
    )
    .call(vec![lit(timezone.to_string()), lit("UTC"), expression])
}

fn cast_to_ltz(
    expression: Expr,
    timezone: &Arc<str>,
    is_try: bool,
    bijective_preimage: bool,
) -> Expr {
    cast_to_ltz_with_unit(
        expression,
        timezone,
        TimeUnit::Microsecond,
        is_try,
        bijective_preimage,
    )
}

/// Spark's cast of TIMESTAMP_NTZ to TIMESTAMP, which reads the value as a wall-clock time in
/// `timezone` and resolves DST gaps and overlaps like Spark.
pub fn cast_timestamp_ntz_to_ltz(expression: Expr, timezone: &Arc<str>, is_try: bool) -> Expr {
    cast_to_ltz(expression, timezone, is_try, false)
}

/// Spark's cast of TIMESTAMP_NTZ to `Timestamp(unit, Some(label))`, preserving `unit` (including
/// `Nanosecond`).
pub fn cast_timestamp_ntz_to_ltz_with_unit(
    expression: Expr,
    timezone: &Arc<str>,
    unit: TimeUnit,
    is_try: bool,
) -> Expr {
    cast_to_ltz_with_unit(expression, timezone, unit, is_try, false)
}

/// Converts a non-`TIMESTAMP_NTZ` local wall-clock or `DATE` expression to `TIMESTAMP` in
/// `timezone`, unwrapping comparisons only when the `timezone` preimage is 1-to-1.
pub fn cast_local_to_ltz_bijective(expression: Expr, timezone: &Arc<str>, is_try: bool) -> Expr {
    cast_to_ltz(expression, timezone, is_try, true)
}

/// Converts a non-`TIMESTAMP_NTZ` local wall-clock or `DATE` expression to
/// `Timestamp(unit, Some(label))` in `timezone` with `at_start_of_day = true` for `DATE`.
pub fn cast_local_to_ltz_bijective_with_unit(
    expression: Expr,
    timezone: &Arc<str>,
    unit: TimeUnit,
    is_try: bool,
) -> Expr {
    cast_to_ltz_with_unit(expression, timezone, unit, is_try, true)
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

/// Spark's cast of TIMESTAMP to a `Time32`/`Time64` `target_type`, which extracts the wall-clock
/// time in `timezone` directly across the full `i64` tick range while preserving sub-microsecond
/// precision.
pub fn cast_timestamp_ltz_to_time(
    expression: Expr,
    target_type: DataType,
    timezone: &str,
    is_try: bool,
) -> Expr {
    if let Some(udf) = TimestampToTime::try_from_target_type(&target_type, is_try) {
        ScalarUDF::from(udf).call(vec![expression, lit(timezone.to_string())])
    } else if is_try {
        try_cast(expression, target_type)
    } else {
        cast(expression, target_type)
    }
}
