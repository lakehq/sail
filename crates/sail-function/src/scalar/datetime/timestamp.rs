// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, PrimitiveBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampNanosecondBuilder,
    TimestampSecondBuilder, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::calendar::{civil_from_days_wide, days_from_civil, days_in_month};
use sail_common::datetime::parse::{parse_timestamp_string, parse_timestamp_string_nanos};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, evaluate_special_timestamp,
    is_empty_or_any_all_null, local_date_for_utc_micros, parse_special_datetime_kind,
    scalar_string_value,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

mod numeric;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum NumericTimestampMode {
    #[default]
    Ansi,
    Legacy,
    TryCast,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum TimestampParser {
    Ltz { default_timezone: String },
    Ntz,
}

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}

fn local_timestamp_nanos_parts(
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    micros: u32,
    sub_micro_nanos: u32,
) -> Option<(i128, u32)> {
    let month_u8 = u8::try_from(month).ok()?;
    let day_u8 = u8::try_from(day).ok()?;
    if day_u8 == 0
        || day_u8 > days_in_month(year, month_u8)?
        || hour >= 24
        || minute >= 60
        || second >= 60
        || micros >= 1_000_000
        || sub_micro_nanos >= 1_000
    {
        return None;
    }
    let local_micros = i128::from(days_from_civil(year, month_u8, day_u8)?) * 86_400_000_000
        + i128::from(hour) * 3_600_000_000
        + i128::from(minute) * 60_000_000
        + i128::from(second) * 1_000_000
        + i128::from(micros);
    Some((local_micros, sub_micro_nanos))
}

fn scale_micros_and_sub_nanos_to_unit(
    epoch_micros: i64,
    sub_micro_nanos: u32,
    target_unit: TimeUnit,
) -> Option<i64> {
    match target_unit {
        TimeUnit::Second => Some(epoch_micros.div_euclid(1_000_000)),
        TimeUnit::Millisecond => Some(epoch_micros.div_euclid(1_000)),
        TimeUnit::Microsecond => Some(epoch_micros),
        TimeUnit::Nanosecond => epoch_micros
            .checked_mul(1_000)?
            .checked_add(i64::from(sub_micro_nanos)),
    }
}

fn cast_invalid_timestamp_err(
    value: &str,
    is_ltz: bool,
    structured_mode: bool,
) -> datafusion_common::DataFusionError {
    let target_name = if is_ltz { "TIMESTAMP" } else { "TIMESTAMP_NTZ" };
    if structured_mode {
        return exec_datafusion_err!(
            "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed as {target_name}"
        );
    }
    let sql_value = value.replace('\\', "\\\\").replace('\'', "\\'");
    exec_datafusion_err!(
        "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"{target_name}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
    )
}

#[derive(Clone, Copy)]
struct UnformattedParseMode {
    allow_special: bool,
    structured_mode: bool,
}

pub(crate) fn parse_unformatted_string_to_unit(
    value: &str,
    is_ltz: bool,
    session_tz: &SparkTimeZone,
    target_unit: TimeUnit,
    current_date_days: Option<i32>,
    now_utc_micros: i64,
    allow_special: bool,
) -> Result<i64> {
    parse_unformatted_string_to_unit_with_mode(
        value,
        is_ltz,
        session_tz,
        target_unit,
        current_date_days,
        now_utc_micros,
        UnformattedParseMode {
            allow_special,
            structured_mode: false,
        },
    )
}

fn parse_unformatted_string_to_unit_with_mode(
    value: &str,
    is_ltz: bool,
    session_tz: &SparkTimeZone,
    target_unit: TimeUnit,
    current_date_days: Option<i32>,
    now_utc_micros: i64,
    mode: UnformattedParseMode,
) -> Result<i64> {
    let UnformattedParseMode {
        allow_special,
        structured_mode,
    } = mode;
    if allow_special && !structured_mode && parse_special_datetime_kind(value).is_some() {
        return evaluate_special_timestamp(value, session_tz, now_utc_micros, is_ltz, target_unit)
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Timestamp overflow converting '{value}' to {target_unit:?}"
                )
            });
    }

    let (parsed, sub_micro_nanos) = parse_timestamp_string_nanos(value)
        .ok_or_else(|| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?;

    if !is_ltz && structured_mode && parsed.timezone.is_some() {
        return Err(exec_datafusion_err!(
            "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed: Cannot parse TIMESTAMP_NTZ with explicit timezone or offset"
        ));
    }

    let parsed_zone = match parsed.timezone.as_deref() {
        Some(tz_str) => Some(
            SparkTimeZone::parse_embedded(tz_str)
                .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?,
        ),
        None => None,
    };

    let [s0, s1, s2, s3, s4, s5, s6, ..] = parsed.segments;
    let (year, month, day) = if parsed.just_time {
        if !is_ltz {
            return Err(cast_invalid_timestamp_err(value, false, structured_mode));
        }
        let eff_tz = parsed_zone.as_ref().unwrap_or(session_tz);
        let days = match (&parsed_zone, current_date_days) {
            (None, Some(d)) => i64::from(d),
            _ => i64::from(local_date_for_utc_micros(now_utc_micros, eff_tz)),
        };
        let (y, m, d) = civil_from_days_wide(days)
            .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] current date out of range"))?;
        (y, u32::from(m), u32::from(d))
    } else {
        (
            s0,
            u32::try_from(s1)
                .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?,
            u32::try_from(s2)
                .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?,
        )
    };
    let hour = u32::try_from(s3)
        .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?;
    let minute = u32::try_from(s4)
        .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?;
    let second = u32::try_from(s5)
        .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?;
    let micros = u32::try_from(s6)
        .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?;

    let (local_micros_i128, sub_nanos) = local_timestamp_nanos_parts(
        year,
        month,
        day,
        hour,
        minute,
        second,
        micros,
        sub_micro_nanos,
    )
    .ok_or_else(|| cast_invalid_timestamp_err(value, is_ltz, structured_mode))?;

    if is_ltz {
        let eff_tz = parsed_zone.as_ref().unwrap_or(session_tz);
        if target_unit == TimeUnit::Second && i64::try_from(local_micros_i128).is_err() {
            let local_secs = i64::try_from(local_micros_i128.div_euclid(1_000_000))
                .map_err(|_| cast_invalid_timestamp_err(value, true, structured_mode))?;
            return eff_tz
                .local_to_utc_ticks(local_secs, TimeUnit::Second)
                .ok_or_else(|| cast_invalid_timestamp_err(value, true, structured_mode));
        }
        let utc_micros = eff_tz
            .local_to_utc_micros_i128(local_micros_i128)
            .ok_or_else(|| cast_invalid_timestamp_err(value, true, structured_mode))?;
        scale_micros_and_sub_nanos_to_unit(utc_micros, sub_nanos, target_unit)
            .ok_or_else(|| cast_invalid_timestamp_err(value, true, structured_mode))
    } else {
        match target_unit {
            TimeUnit::Second => i64::try_from(local_micros_i128.div_euclid(1_000_000)),
            TimeUnit::Millisecond => i64::try_from(local_micros_i128.div_euclid(1_000)),
            TimeUnit::Microsecond => i64::try_from(local_micros_i128),
            TimeUnit::Nanosecond => {
                i64::try_from(local_micros_i128 * 1_000 + i128::from(sub_nanos))
            }
        }
        .map_err(|_| cast_invalid_timestamp_err(value, false, structured_mode))
    }
}

fn parse_formatted_string_to_unit(
    value: &str,
    format: &DateTimeFormat,
    is_ltz: bool,
    session_tz: &SparkTimeZone,
    target_unit: TimeUnit,
    safe: bool,
    allow_ntz_timezone: bool,
) -> Result<Option<i64>> {
    let parsed = match format.parse_wide(value) {
        Ok(v) => v,
        Err(_) if safe => return Ok(None),
        Err(e) => {
            return Err(exec_datafusion_err!(
                "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed: {e}"
            ));
        }
    };
    let ticks = if is_ltz {
        parsed.to_utc_ticks(target_unit, session_tz)
    } else {
        parsed.to_ntz_ticks(target_unit, allow_ntz_timezone)
    };
    match ticks {
        Ok(v) => Ok(Some(v)),
        Err(_) if safe => Ok(None),
        Err(e) => Err(exec_datafusion_err!(
            "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed: {e}"
        )),
    }
}

impl TimestampParser {
    pub fn has_explicit_timezone(value: &str) -> bool {
        parse_timestamp_string(value).is_some_and(|parsed| parsed.timezone.is_some())
    }

    pub fn string_to_microseconds(&self, value: &str, safe: bool) -> Result<Option<i64>> {
        match self.parse_unformatted(value) {
            Ok(value) => Ok(Some(value)),
            Err(_error) if safe => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn parse_unformatted(&self, value: &str) -> Result<i64> {
        let (is_ltz, tz) = match self {
            TimestampParser::Ltz { default_timezone } => {
                let tz = SparkTimeZone::parse(default_timezone)
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
                (true, tz)
            }
            TimestampParser::Ntz => (false, SparkTimeZone::FixedOffset(0)),
        };
        parse_unformatted_string_to_unit(
            value,
            is_ltz,
            &tz,
            TimeUnit::Microsecond,
            None,
            system_now_utc_micros(),
            true,
        )
    }
}

fn is_numeric_or_decimal(dt: &DataType) -> bool {
    dt.is_numeric()
        || matches!(
            dt,
            DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
}

fn timestamp_scalar(value: Option<i64>, unit: TimeUnit, is_ltz: bool) -> ScalarValue {
    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(value, tz),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(value, tz),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(value, tz),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(value, tz),
    }
}

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
}

fn unit_ticks_per_day(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 86_400,
        TimeUnit::Millisecond => 86_400_000,
        TimeUnit::Microsecond => 86_400_000_000,
        TimeUnit::Nanosecond => 86_400_000_000_000,
    }
}

fn unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn unit_scale_factor(from: TimeUnit, to: TimeUnit) -> i64 {
    let diff = unit_rank(from).abs_diff(unit_rank(to));
    match diff {
        0 => 1,
        1 => 1_000,
        2 => 1_000_000,
        _ => 1_000_000_000,
    }
}

fn rescale_ticks_array<In, Out>(
    arr: &PrimitiveArray<In>,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<Out>>
where
    In: ArrowPrimitiveType<Native = i64>,
    Out: ArrowPrimitiveType<Native = i64>,
{
    let len = arr.len();
    let mut builder = PrimitiveBuilder::<Out>::with_capacity(len);
    if from_unit == to_unit {
        for i in 0..len {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(arr.value(i));
            }
        }
        return Ok(builder.finish());
    }
    let factor = unit_scale_factor(from_unit, to_unit);
    if unit_rank(from_unit) > unit_rank(to_unit) {
        for i in 0..len {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(arr.value(i).div_euclid(factor));
            }
        }
    } else {
        for i in 0..len {
            if arr.is_null(i) {
                builder.append_null();
            } else if let Some(scaled) = arr.value(i).checked_mul(factor) {
                builder.append_value(scaled);
            } else if null_on_overflow {
                builder.append_null();
            } else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Timestamp overflow converting {from_unit:?} to {to_unit:?}"
                );
            }
        }
    }
    Ok(builder.finish())
}

fn wrap_timestamp_array_for_unit(
    ticks: &PrimitiveArray<TimestampMicrosecondType>,
    target_unit: TimeUnit,
    is_ltz: bool,
) -> ArrayRef {
    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    let (_, values, nulls) = ticks.clone().into_parts();
    match target_unit {
        TimeUnit::Second => Arc::new(
            PrimitiveArray::<TimestampSecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Millisecond => Arc::new(
            PrimitiveArray::<TimestampMillisecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Microsecond => Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Nanosecond => Arc::new(
            PrimitiveArray::<TimestampNanosecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
    }
}

/// Spark-compatible `to_timestamp` / `try_to_timestamp` / `to_timestamp_ltz` / `to_timestamp_ntz`
/// and `CAST` / `TRY_CAST` to `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ` across all 4 Arrow `TimeUnit`s.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Timestamp {
    timezone: Option<Arc<str>>,
    is_ltz: bool,
    target_unit: TimeUnit,
    ansi_mode: bool,
    is_try: bool,
    current_date_days: Option<i32>,
    force_nullable: bool,
    numeric_mode: NumericTimestampMode,
    null_on_overflow: bool,
    structured_mode: bool,
    signature: Signature,
}

impl Timestamp {
    pub fn try_new(timezone: Option<Arc<str>>, ansi_mode: bool, is_try: bool) -> Result<Self> {
        if let Some(ref tz) = timezone {
            let _ = SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}"))?;
        }
        let is_ltz = timezone.is_some();
        let numeric_mode = if ansi_mode && !is_try {
            NumericTimestampMode::Ansi
        } else {
            NumericTimestampMode::Legacy
        };
        Ok(Self {
            timezone,
            is_ltz,
            target_unit: TimeUnit::Microsecond,
            ansi_mode,
            is_try,
            current_date_days: None,
            force_nullable: false,
            numeric_mode,
            null_on_overflow: false,
            structured_mode: false,
            signature: Signature::variadic_any(Volatility::Stable),
        })
    }

    pub fn with_is_ltz(mut self, is_ltz: bool) -> Self {
        self.is_ltz = is_ltz;
        self
    }

    pub fn with_target_unit(mut self, target_unit: TimeUnit) -> Self {
        self.target_unit = target_unit;
        self
    }

    pub fn with_current_date_days(mut self, current_date_days: Option<i32>) -> Self {
        self.current_date_days = current_date_days;
        self
    }

    pub fn with_force_nullable(mut self, force_nullable: bool) -> Self {
        self.force_nullable = force_nullable;
        self
    }

    pub fn with_numeric_mode(mut self, numeric_mode: NumericTimestampMode) -> Self {
        self.numeric_mode = numeric_mode;
        self
    }

    pub fn with_null_on_overflow(mut self, null_on_overflow: bool) -> Self {
        self.null_on_overflow = null_on_overflow;
        self
    }

    pub fn with_structured_mode(mut self, structured_mode: bool) -> Self {
        self.structured_mode = structured_mode;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn target_unit(&self) -> TimeUnit {
        self.target_unit
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }

    pub fn force_nullable(&self) -> bool {
        self.force_nullable
    }

    pub fn numeric_mode(&self) -> NumericTimestampMode {
        self.numeric_mode
    }

    pub fn null_on_overflow(&self) -> bool {
        self.null_on_overflow
    }

    pub fn structured_mode(&self) -> bool {
        self.structured_mode
    }

    fn timestamp_type(&self) -> DataType {
        DataType::Timestamp(self.target_unit, self.is_ltz.then(|| Arc::from("UTC")))
    }

    fn safe(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        match &self.timezone {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }

    fn typed_1arg_nullable(
        &self,
        arg1_dt: &DataType,
        arg1_nullable: bool,
        force_nullable: bool,
    ) -> bool {
        match arg1_dt {
            DataType::Date32 | DataType::Date64 => {
                if self.is_ltz {
                    arg1_nullable || self.null_on_overflow || force_nullable
                } else {
                    // `Cast.forceNullable(DateType, TimestampNTZType) == true`
                    true
                }
            }
            DataType::Timestamp(from_unit, Some(_)) => {
                if self.is_ltz {
                    if unit_rank(*from_unit) >= unit_rank(self.target_unit) {
                        arg1_nullable || force_nullable
                    } else {
                        arg1_nullable || self.null_on_overflow || force_nullable
                    }
                } else {
                    arg1_nullable || self.null_on_overflow || force_nullable
                }
            }
            DataType::Timestamp(from_unit, None) => {
                if self.is_ltz {
                    arg1_nullable || self.null_on_overflow || force_nullable
                } else if unit_rank(*from_unit) >= unit_rank(self.target_unit) {
                    arg1_nullable || force_nullable
                } else {
                    arg1_nullable || self.null_on_overflow || force_nullable
                }
            }
            dt if is_numeric_or_decimal(dt) && self.is_ltz => {
                let numeric_forces_nullable = if self.numeric_mode == NumericTimestampMode::TryCast
                {
                    !matches!(dt, DataType::Int64)
                } else {
                    matches!(
                        dt,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    )
                };
                arg1_nullable || numeric_forces_nullable || force_nullable
            }
            _ => true,
        }
    }

    fn convert_date_to_timestamp(
        &self,
        arg: &ColumnarValue,
        is_date64: bool,
        spark_tz: &SparkTimeZone,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let array = unpack_if_encoded(&arg.to_array(rows)?)?;
        let ticks_per_day = unit_ticks_per_day(self.target_unit);
        let mut out_builder = TimestampMicrosecondBuilder::with_capacity(array.len());

        let compute_days = |days: i32| -> Result<Option<i64>> {
            if self.is_ltz {
                match spark_tz.days_to_utc_ticks(days, self.target_unit) {
                    Some(u) => Ok(Some(u)),
                    None if self.null_on_overflow => Ok(None),
                    None => exec_err!(
                        "[DATETIME_OVERFLOW] Overflow converting DATE(days={days}) to TIMESTAMP"
                    ),
                }
            } else {
                let local_i128 = i128::from(days) * ticks_per_day;
                match i64::try_from(local_i128) {
                    Ok(t) => Ok(Some(t)),
                    Err(_) if self.null_on_overflow => Ok(None),
                    Err(_) => exec_err!(
                        "[DATETIME_OVERFLOW] Overflow converting DATE(days={days}) to TIMESTAMP_NTZ"
                    ),
                }
            }
        };

        if is_date64 {
            let arr = array
                .as_primitive_opt::<Date64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date64 array"))?;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    out_builder.append_null();
                } else {
                    let days_i64 = arr.value(i).div_euclid(86_400_000);
                    match i32::try_from(days_i64) {
                        Ok(d) => out_builder.append_option(compute_days(d)?),
                        Err(_) if self.null_on_overflow => out_builder.append_null(),
                        Err(_) => {
                            return exec_err!(
                                "[DATETIME_OVERFLOW] Date64 value {} overflows Date32",
                                arr.value(i)
                            );
                        }
                    }
                }
            }
        } else {
            let arr = array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    out_builder.append_null();
                } else {
                    out_builder.append_option(compute_days(arr.value(i))?);
                }
            }
        }

        let built = out_builder.finish();
        let out_arr = wrap_timestamp_array_for_unit(&built, self.target_unit, self.is_ltz);
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }

    fn convert_timestamp_to_timestamp(
        &self,
        arg: &ColumnarValue,
        from_unit: TimeUnit,
        from_is_ltz: bool,
        spark_tz: &SparkTimeZone,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let array = unpack_if_encoded(&arg.to_array(rows)?)?;

        macro_rules! shift_and_rescale {
            ($ts_ty:ty) => {{
                let a = array
                    .as_primitive_opt::<$ts_ty>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
                let shifted: PrimitiveArray<$ts_ty> = match (from_is_ltz, self.is_ltz) {
                    (true, true) | (false, false) => a.clone(),
                    (true, false) => spark_tz
                        .utc_to_local_ticks_array::<$ts_ty>(a, self.null_on_overflow)
                        .map_err(|e| exec_datafusion_err!("{e}"))?,
                    (false, true) => spark_tz
                        .local_to_utc_ticks_array::<$ts_ty>(a, self.null_on_overflow)
                        .map_err(|e| exec_datafusion_err!("{e}"))?,
                };
                let rescaled: PrimitiveArray<TimestampMicrosecondType> = rescale_ticks_array(
                    &shifted,
                    from_unit,
                    self.target_unit,
                    self.null_on_overflow,
                )?;
                wrap_timestamp_array_for_unit(&rescaled, self.target_unit, self.is_ltz)
            }};
        }

        let out_arr = match from_unit {
            TimeUnit::Second => shift_and_rescale!(TimestampSecondType),
            TimeUnit::Millisecond => shift_and_rescale!(TimestampMillisecondType),
            TimeUnit::Microsecond => shift_and_rescale!(TimestampMicrosecondType),
            TimeUnit::Nanosecond => shift_and_rescale!(TimestampNanosecondType),
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }
}

macro_rules! finish_timestamp_builder {
    ($self:expr, $unit:expr, $values:expr) => {{
        let tz: Option<Arc<str>> = $self.is_ltz.then(|| Arc::from("UTC"));
        match $unit {
            TimeUnit::Second => {
                let mut b = TimestampSecondBuilder::with_capacity($values.len());
                for v in $values {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz)) as ArrayRef
            }
            TimeUnit::Millisecond => {
                let mut b = TimestampMillisecondBuilder::with_capacity($values.len());
                for v in $values {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz)) as ArrayRef
            }
            TimeUnit::Microsecond => {
                let mut b = TimestampMicrosecondBuilder::with_capacity($values.len());
                for v in $values {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz)) as ArrayRef
            }
            TimeUnit::Nanosecond => {
                let mut b = TimestampNanosecondBuilder::with_capacity($values.len());
                for v in $values {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz)) as ArrayRef
            }
        }
    }};
}

impl ScalarUDFImpl for Timestamp {
    fn name(&self) -> &str {
        match (self.is_ltz, self.is_try) {
            (true, false) => "to_timestamp",
            (true, true) => "try_to_timestamp",
            (false, false) => "to_timestamp_ntz",
            (false, true) => "try_to_timestamp_ntz",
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
            [arg1] => {
                let dt = unwrap_dictionary_and_ree(arg1.data_type());
                let arg1_nullable = arg1.is_nullable()
                    || unpacked_values_nullable(arg1.data_type())
                    || dt.is_null();
                self.typed_1arg_nullable(dt, arg1_nullable, self.force_nullable)
            }
            [arg1, fmt] => {
                let dt = unwrap_dictionary_and_ree(arg1.data_type());
                let fmt_dt = unwrap_dictionary_and_ree(fmt.data_type());
                let arg1_nullable = arg1.is_nullable()
                    || unpacked_values_nullable(arg1.data_type())
                    || dt.is_null();
                let fmt_nullable = fmt.is_nullable()
                    || unpacked_values_nullable(fmt.data_type())
                    || fmt_dt.is_null();
                if matches!(
                    dt,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Null
                ) {
                    self.typed_1arg_nullable(
                        dt,
                        arg1_nullable,
                        self.force_nullable || self.is_try || !self.ansi_mode || fmt_nullable,
                    )
                } else {
                    self.is_try
                        || !self.ansi_mode
                        || arg1_nullable
                        || fmt_nullable
                        || self.force_nullable
                }
            }
            _ => true,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.timestamp_type(),
            nullable,
        )))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !matches!(arg_types.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        }
        let Some(first) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        match unwrap_dictionary_and_ree(first) {
            dt if is_numeric_or_decimal(dt) && arg_types.len() == 1 && self.is_ltz => {}
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Null => {}
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, TIMESTAMP, or NULL",
                    other,
                ));
            }
        }
        let mut coerced = arg_types.to_vec();
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
                DataType::Null => {
                    if let Some(slot) = coerced.get_mut(1) {
                        *slot = DataType::Utf8;
                    }
                }
                other => {
                    return Err(unsupported_data_type_exec_err(self.name(), "STRING", other));
                }
            }
        }
        Ok(coerced)
    }

    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        if let [arg] = args
            && let Ok(Some(s)) = scalar_string_value(arg)
            && ((!self.structured_mode && parse_special_datetime_kind(s).is_some())
                || parse_timestamp_string(s).is_some_and(|p| p.just_time))
        {
            return false;
        }
        true
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let spark_tz = self.resolve_spark_tz(info.config_options())?;
        let now_utc_micros = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now)
            .timestamp_micros();

        if args.len() == 1 {
            let arg = args.one()?;
            if !self.structured_mode
                && let Expr::Literal(ref sv, _) = arg
                && let Ok(Some(s)) = scalar_string_value(sv)
                && let Some(ticks) = evaluate_special_timestamp(
                    s,
                    &spark_tz,
                    now_utc_micros,
                    self.is_ltz,
                    self.target_unit,
                )
            {
                return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                    timestamp_scalar(Some(ticks), self.target_unit, self.is_ltz),
                    None,
                )));
            }
            if self.is_ltz
                && self.current_date_days.is_none()
                && unwrap_dictionary_and_ree(&info.get_data_type(&arg)?).is_string()
            {
                let seeded = self
                    .clone_with_current_date(local_date_for_utc_micros(now_utc_micros, &spark_tz));
                return Ok(ExprSimplifyResult::Simplified(
                    ScalarUDF::from(seeded).call(vec![arg]),
                ));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg]));
        }

        if args.len() == 2 {
            let (arg1, fmt) = args.two()?;
            let arg1_dt = info.get_data_type(&arg1)?;
            let leaf_dt = unwrap_dictionary_and_ree(&arg1_dt);
            if matches!(
                leaf_dt,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
            ) {
                let fmt_nullable = info.nullable(&fmt)?;
                let force_nullable =
                    self.force_nullable || self.is_try || !self.ansi_mode || fmt_nullable;
                let pruned = self.clone_with_force_nullable(force_nullable);
                return Ok(ExprSimplifyResult::Simplified(
                    ScalarUDF::from(pruned).call(vec![arg1]),
                ));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg1, fmt]));
        }

        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;
        if !matches!(args.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        let out_dt = self.timestamp_type();
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }

        let Some(first) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        let first_dt = first.data_type();
        let leaf_dt = unwrap_dictionary_and_ree(&first_dt);
        let spark_tz = self.resolve_spark_tz(&config_options)?;

        // Typed 1-arg and defense-in-depth 2-arg `DATE` / `TIMESTAMP*` conversions.
        match leaf_dt {
            DataType::Date32 => {
                return self.convert_date_to_timestamp(first, false, &spark_tz, number_rows);
            }
            DataType::Date64 => {
                return self.convert_date_to_timestamp(first, true, &spark_tz, number_rows);
            }
            DataType::Timestamp(from_unit, from_tz) => {
                return self.convert_timestamp_to_timestamp(
                    first,
                    *from_unit,
                    from_tz.is_some(),
                    &spark_tz,
                    number_rows,
                );
            }
            dt if is_numeric_or_decimal(dt) && args.len() == 1 && self.is_ltz => {
                return match first {
                    ColumnarValue::Array(array) => numeric::timestamp_from_seconds(
                        array,
                        self.target_unit,
                        self.is_ltz,
                        self.numeric_mode,
                    )
                    .map(ColumnarValue::Array),
                    ColumnarValue::Scalar(scalar) => {
                        let arr = scalar.to_array_of_size(1)?;
                        let result = numeric::timestamp_from_seconds(
                            &arr,
                            self.target_unit,
                            self.is_ltz,
                            self.numeric_mode,
                        )?;
                        ScalarValue::try_from_array(&result, 0).map(ColumnarValue::Scalar)
                    }
                };
            }
            _ => {}
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };
        if is_empty_or_any_all_null(rows, &args) {
            return if all_scalars {
                Ok(ColumnarValue::Scalar(timestamp_scalar(
                    None,
                    self.target_unit,
                    self.is_ltz,
                )))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&out_dt, rows)))
            };
        }

        let safe = self.safe();
        let now_utc_micros = system_now_utc_micros();

        match args.as_slice() {
            [arg] => {
                let val_acc = StringColumnAccessor::try_from_columnar(arg, rows)?;
                let row_count = val_acc.len();
                let mut values = Vec::with_capacity(row_count);
                for i in 0..row_count {
                    match val_acc.value_at(i) {
                        None => values.push(None),
                        Some(s) => match parse_unformatted_string_to_unit_with_mode(
                            s,
                            self.is_ltz,
                            &spark_tz,
                            self.target_unit,
                            self.current_date_days,
                            now_utc_micros,
                            UnformattedParseMode {
                                allow_special: all_scalars && !self.structured_mode,
                                structured_mode: self.structured_mode,
                            },
                        ) {
                            Ok(v) => values.push(Some(v)),
                            Err(_) if safe => values.push(None),
                            Err(e) => return Err(e),
                        },
                    }
                }
                let out = finish_timestamp_builder!(self, self.target_unit, values);
                if all_scalars {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        out.as_ref(),
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(out))
                }
            }
            [arg, fmt] => {
                let val_acc = StringColumnAccessor::try_from_columnar(arg, rows)?;
                let fmt_acc = StringColumnAccessor::try_from_columnar(fmt, rows)?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "spark_timestamp value and format arrays must have the same length"
                    );
                }
                let row_count = val_acc.len();
                let mut fmt_cache = StringMetadataCache::<DateTimeFormat>::new(&fmt_acc);
                let mut values = Vec::with_capacity(row_count);
                for i in 0..row_count {
                    let Some(s) = val_acc.value_at(i) else {
                        values.push(None);
                        continue;
                    };
                    if fmt_acc.is_null_at(i) {
                        values.push(None);
                        continue;
                    }
                    let Some(compiled_fmt) =
                        fmt_cache.get_or_try_parse(&fmt_acc, i, DateTimeFormat::for_parsing)?
                    else {
                        values.push(None);
                        continue;
                    };
                    values.push(parse_formatted_string_to_unit(
                        s,
                        compiled_fmt,
                        self.is_ltz,
                        &spark_tz,
                        self.target_unit,
                        safe,
                        !self.structured_mode,
                    )?);
                }
                let out = finish_timestamp_builder!(self, self.target_unit, values);
                if all_scalars {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        out.as_ref(),
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(out))
                }
            }
            other => Err(invalid_arg_count_exec_err(self.name(), (1, 2), other.len())),
        }
    }
}

impl Timestamp {
    fn clone_with_current_date(&self, days: i32) -> Self {
        Self {
            timezone: self.timezone.clone(),
            is_ltz: self.is_ltz,
            target_unit: self.target_unit,
            ansi_mode: self.ansi_mode,
            is_try: self.is_try,
            current_date_days: Some(days),
            force_nullable: self.force_nullable,
            numeric_mode: self.numeric_mode,
            null_on_overflow: self.null_on_overflow,
            structured_mode: self.structured_mode,
            signature: Signature::variadic_any(Volatility::Stable),
        }
    }

    fn clone_with_force_nullable(&self, force_nullable: bool) -> Self {
        Self {
            timezone: self.timezone.clone(),
            is_ltz: self.is_ltz,
            target_unit: self.target_unit,
            ansi_mode: self.ansi_mode,
            is_try: self.is_try,
            current_date_days: self.current_date_days,
            force_nullable,
            numeric_mode: self.numeric_mode,
            null_on_overflow: self.null_on_overflow,
            structured_mode: self.structured_mode,
            signature: Signature::variadic_any(Volatility::Stable),
        }
    }
}
