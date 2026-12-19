// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Builder, DurationMicrosecondBuilder,
    DurationMillisecondBuilder, DurationNanosecondBuilder, DurationSecondBuilder,
    IntervalDayTimeBuilder, IntervalMonthDayNanoBuilder, IntervalYearMonthBuilder,
    Time32MillisecondBuilder, Time32SecondBuilder, Time64MicrosecondBuilder,
    Time64NanosecondBuilder,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    Field, FieldRef, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type, i256,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{date32_add_days, date32_add_months};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{
    DayTimeIntervalField, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
    YearMonthIntervalField,
};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::field_spark_interval_metadata;

use crate::error::{unsupported_data_type_exec_err, unsupported_data_types_exec_err};
use crate::scalar::datetime::time::{time_data_type_for_precision, time_precision_for_data_type};
use crate::scalar::datetime::utils::exec::StringColumnAccessor;

const MILLIS_PER_DAY_I64: i64 = 86_400_000;
const MICROS_PER_DAY_I64: i64 = 86_400_000_000;
const NANOS_PER_DAY_I64: i64 = 86_400_000_000_000;
const NANOS_PER_DAY_I128: i128 = 86_400_000_000_000;
const SECONDS_PER_DAY_I64: i64 = 86_400;
const MICROS_PER_DAY_F64: f64 = 86_400_000_000.0;

#[inline]
fn is_interval_or_duration(dt: &DataType) -> bool {
    matches!(dt, DataType::Interval(_) | DataType::Duration(_))
}

#[inline]
fn is_time_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Time32(_) | DataType::Time64(_))
}

#[inline]
fn is_day_time_interval_or_duration(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime)
    )
}

fn expand_to_arrays(left: &ColumnarValue, right: &ColumnarValue) -> Result<(ArrayRef, ArrayRef)> {
    let len = match (left, right) {
        (ColumnarValue::Array(a), _) => a.len(),
        (_, ColumnarValue::Array(b)) => b.len(),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => 1,
    };
    let l = match left {
        ColumnarValue::Array(a) => Arc::clone(a),
        ColumnarValue::Scalar(s) => s.to_array_of_size(len)?,
    };
    let r = match right {
        ColumnarValue::Array(a) => Arc::clone(a),
        ColumnarValue::Scalar(s) => s.to_array_of_size(len)?,
    };
    Ok((l, r))
}

fn finish_binary_output(
    left: &ColumnarValue,
    right: &ColumnarValue,
    array: ArrayRef,
) -> Result<ColumnarValue> {
    if matches!(
        (left, right),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
    ) {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            array.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn date_value_at(array: &ArrayRef, idx: usize) -> Result<Option<i32>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Date32 => Ok(Some(array.as_primitive::<Date32Type>().value(idx))),
        DataType::Date64 => {
            let ms = array.as_primitive::<Date64Type>().value(idx);
            let days = ms.div_euclid(MILLIS_PER_DAY_I64);
            let days_i32 = i32::try_from(days).map_err(|_| {
                exec_datafusion_err!("[DATETIME_OVERFLOW] Date64 value out of Date32 range")
            })?;
            Ok(Some(days_i32))
        }
        other => Err(unsupported_data_type_exec_err(
            "date_arithmetic",
            "DATE",
            other,
        )),
    }
}

fn time_nanos_at(array: &ArrayRef, idx: usize) -> Result<Option<i64>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Time32(TimeUnit::Second) => {
            let s = i64::from(array.as_primitive::<Time32SecondType>().value(idx));
            s.checked_mul(1_000_000_000)
                .map(Some)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] Time32 overflow"))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let ms = i64::from(array.as_primitive::<Time32MillisecondType>().value(idx));
            ms.checked_mul(1_000_000)
                .map(Some)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] Time32 overflow"))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let us = array.as_primitive::<Time64MicrosecondType>().value(idx);
            us.checked_mul(1_000)
                .map(Some)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] Time64 overflow"))
        }
        DataType::Time64(TimeUnit::Nanosecond) => Ok(Some(
            array.as_primitive::<Time64NanosecondType>().value(idx),
        )),
        other => Err(unsupported_data_type_exec_err(
            "time_arithmetic",
            "TIME",
            other,
        )),
    }
}

fn timestamp_micros_at(array: &ArrayRef, idx: usize, is_try: bool) -> Result<Option<i64>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Some(
            array.as_primitive::<TimestampMicrosecondType>().value(idx),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let ns = array.as_primitive::<TimestampNanosecondType>().value(idx);
            Ok(Some(ns.div_euclid(1_000)))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let ms = array.as_primitive::<TimestampMillisecondType>().value(idx);
            match ms.checked_mul(1_000) {
                Some(us) => Ok(Some(us)),
                None if is_try => Ok(None),
                None => Err(exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Timestamp(Millisecond) overflow converting to Microsecond"
                )),
            }
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let s = array.as_primitive::<TimestampSecondType>().value(idx);
            match s.checked_mul(1_000_000) {
                Some(us) => Ok(Some(us)),
                None if is_try => Ok(None),
                None => Err(exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Timestamp(Second) overflow converting to Microsecond"
                )),
            }
        }
        other => Err(unsupported_data_type_exec_err(
            "spark_subtract_timestamps",
            "TIMESTAMP",
            other,
        )),
    }
}

#[derive(Clone, Copy)]
struct CalendarStep {
    months: i32,
    days: i32,
    nanoseconds: i64,
    is_calendar_interval: bool,
}

fn calendar_step_at(array: &ArrayRef, idx: usize, is_try: bool) -> Result<Option<CalendarStep>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    let ovf = || {
        exec_datafusion_err!(
            "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval conversion"
        )
    };
    match array.data_type() {
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let iv = array.as_primitive::<IntervalMonthDayNanoType>().value(idx);
            Ok(Some(CalendarStep {
                months: iv.months,
                days: iv.days,
                nanoseconds: iv.nanoseconds,
                is_calendar_interval: true,
            }))
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let months = array.as_primitive::<IntervalYearMonthType>().value(idx);
            Ok(Some(CalendarStep {
                months,
                days: 0,
                nanoseconds: 0,
                is_calendar_interval: false,
            }))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let iv = array.as_primitive::<IntervalDayTimeType>().value(idx);
            let Some(nanoseconds) = i64::from(iv.milliseconds).checked_mul(1_000_000) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            Ok(Some(CalendarStep {
                months: 0,
                days: iv.days,
                nanoseconds,
                is_calendar_interval: false,
            }))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let us = array.as_primitive::<DurationMicrosecondType>().value(idx);
            let Ok(days) = i32::try_from(us / MICROS_PER_DAY_I64) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            let Some(nanoseconds) = (us % MICROS_PER_DAY_I64).checked_mul(1_000) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            Ok(Some(CalendarStep {
                months: 0,
                days,
                nanoseconds,
                is_calendar_interval: false,
            }))
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            let ms = array.as_primitive::<DurationMillisecondType>().value(idx);
            let Ok(days) = i32::try_from(ms / MILLIS_PER_DAY_I64) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            let Some(nanoseconds) = (ms % MILLIS_PER_DAY_I64).checked_mul(1_000_000) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            Ok(Some(CalendarStep {
                months: 0,
                days,
                nanoseconds,
                is_calendar_interval: false,
            }))
        }
        DataType::Duration(TimeUnit::Second) => {
            let s = array.as_primitive::<DurationSecondType>().value(idx);
            let Ok(days) = i32::try_from(s / SECONDS_PER_DAY_I64) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            let Some(nanoseconds) = (s % SECONDS_PER_DAY_I64).checked_mul(1_000_000_000) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            Ok(Some(CalendarStep {
                months: 0,
                days,
                nanoseconds,
                is_calendar_interval: false,
            }))
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            let ns = array.as_primitive::<DurationNanosecondType>().value(idx);
            let Ok(days) = i32::try_from(ns / NANOS_PER_DAY_I64) else {
                return if is_try { Ok(None) } else { Err(ovf()) };
            };
            let nanoseconds = ns % NANOS_PER_DAY_I64;
            Ok(Some(CalendarStep {
                months: 0,
                days,
                nanoseconds,
                is_calendar_interval: false,
            }))
        }
        other => Err(unsupported_data_type_exec_err(
            "spark_date_add_calendar_interval",
            "Interval or Duration",
            other,
        )),
    }
}

/// Spark-compatible `DATE +/- CalendarInterval` (and `DATE +/- YearMonthInterval` /
/// `DATE +/- DayTimeInterval(DAY, DAY)`) (`tag 113`), declared `Volatility::Immutable`
/// so constant `DATE +/- INTERVAL` filters constant-fold for Parquet pruning.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateAddCalendarInterval {
    session_timezone: Arc<str>,
    ansi_mode: bool,
    is_try: bool,
    negated: bool,
    signature: Signature,
}

impl DateAddCalendarInterval {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool, is_try: bool, negated: bool) -> Self {
        Self {
            session_timezone,
            ansi_mode,
            is_try,
            negated,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn negated(&self) -> bool {
        self.negated
    }
}

impl ScalarUDFImpl for DateAddCalendarInterval {
    fn name(&self) -> &str {
        "spark_date_add_calendar_interval"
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
        let [left, right] = take_function_args(self.name(), arg_types)?;
        let l_raw = unwrap_dictionary_and_ree(left);
        let r_raw = unwrap_dictionary_and_ree(right);
        let l_coerced = match l_raw {
            DataType::Date32 | DataType::Date64 => l_raw.clone(),
            DataType::Null => DataType::Date32,
            _ => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "(DATE, INTERVAL)",
                    arg_types,
                ));
            }
        };
        let r_coerced = match r_raw {
            DataType::Interval(_) | DataType::Duration(_) => r_raw.clone(),
            DataType::Null => DataType::Interval(IntervalUnit::MonthDayNano),
            _ => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "(DATE, INTERVAL)",
                    arg_types,
                ));
            }
        };
        Ok(vec![l_coerced, r_coerced])
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [date_field, interval_field] = take_function_args(self.name(), args.arg_fields)?;
        let inputs_nullable = [date_field, interval_field].iter().any(|f| {
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
        });
        let iv_raw = unwrap_dictionary_and_ree(interval_field.data_type());
        let nullable = if matches!(
            iv_raw,
            DataType::Interval(IntervalUnit::MonthDayNano) | DataType::Null
        ) {
            !self.ansi_mode || self.is_try || inputs_nullable
        } else {
            self.is_try || inputs_nullable
        };
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = take_function_args(self.name(), &args.args)?;
        let (left_arr, right_arr) = expand_to_arrays(left, right)?;
        let len = left_arr.len();
        let mut builder = Date32Builder::with_capacity(len);
        let mut cached_tz: Option<SparkTimeZone> = None;

        for i in 0..len {
            let Some(start_days) = date_value_at(&left_arr, i)? else {
                builder.append_null();
                continue;
            };
            let Some(step) = calendar_step_at(&right_arr, i, self.is_try)? else {
                builder.append_null();
                continue;
            };

            let (months, iv_days, sub_nanos) = if self.negated {
                if step.is_calendar_interval && !self.ansi_mode && !self.is_try {
                    (
                        step.months.wrapping_neg(),
                        step.days.wrapping_neg(),
                        step.nanoseconds.wrapping_neg(),
                    )
                } else {
                    match (
                        step.months.checked_neg(),
                        step.days.checked_neg(),
                        step.nanoseconds.checked_neg(),
                    ) {
                        (Some(m), Some(d), Some(ns)) => (m, d, ns),
                        _ if self.is_try => {
                            builder.append_null();
                            continue;
                        }
                        _ => {
                            return Err(exec_datafusion_err!(
                                "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval negation"
                            ));
                        }
                    }
                }
            } else {
                (step.months, step.days, step.nanoseconds)
            };

            if sub_nanos == 0 {
                let result = date32_add_months(start_days, i64::from(months))
                    .and_then(|d| date32_add_days(d, i64::from(iv_days)));
                match result {
                    Some(d) => builder.append_value(d),
                    None if self.is_try => builder.append_null(),
                    None => {
                        return Err(exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Datetime operation overflow: add interval to date"
                        ));
                    }
                }
            } else if self.is_try {
                builder.append_null();
            } else if self.ansi_mode {
                return Err(exec_datafusion_err!(
                    "[INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION] Cannot add an interval with microseconds to a date"
                ));
            } else {
                let tz = match &cached_tz {
                    Some(tz) => tz,
                    None => {
                        let parsed = SparkTimeZone::parse(&self.session_timezone)
                            .map_err(|e| exec_datafusion_err!("{e}"))?;
                        cached_tz.insert(parsed)
                    }
                };
                let result = tz
                    .days_to_utc_micros(start_days)
                    .and_then(|start_ts| {
                        tz.add_interval_ticks(
                            start_ts,
                            TimeUnit::Microsecond,
                            months,
                            i64::from(iv_days),
                            i128::from(sub_nanos),
                        )
                    })
                    .and_then(|res_ts| tz.utc_ticks_to_days(res_ts, TimeUnit::Microsecond));
                match result {
                    Some(d) => builder.append_value(d),
                    None => {
                        return Err(exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Datetime operation overflow: add interval to date"
                        ));
                    }
                }
            }
        }

        finish_binary_output(left, right, Arc::new(builder.finish()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntervalMathOp {
    Multiply,
    Divide,
    TimeAdd,
    TimeSub,
    SubtractDates,
    SubtractTimes,
    SubtractTimestamps,
}

impl IntervalMathOp {
    pub fn to_proto_tag(self) -> u32 {
        match self {
            Self::Multiply => 0,
            Self::Divide => 1,
            Self::TimeAdd => 2,
            Self::TimeSub => 3,
            Self::SubtractDates => 4,
            Self::SubtractTimes => 5,
            Self::SubtractTimestamps => 6,
        }
    }

    pub fn from_proto_tag(tag: u32) -> Result<Self> {
        match tag {
            0 => Ok(Self::Multiply),
            1 => Ok(Self::Divide),
            2 => Ok(Self::TimeAdd),
            3 => Ok(Self::TimeSub),
            4 => Ok(Self::SubtractDates),
            5 => Ok(Self::SubtractTimes),
            6 => Ok(Self::SubtractTimestamps),
            other => exec_err!("unknown SparkIntervalMathUdf op tag: {other}"),
        }
    }
}

/// Unified Spark interval/time/date binary arithmetic UDF (`tag 114`: `IntervalMultiply`,
/// `IntervalDivide`, `TimeAddInterval`, `SubtractDates`, `SubtractTimes`, `SubtractTimestamps`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IntervalMathUdf {
    op: IntervalMathOp,
    ansi_mode: bool,
    is_try: bool,
    qualifier: Option<Arc<str>>,
    signature: Signature,
}

impl IntervalMathUdf {
    pub fn new(
        op: IntervalMathOp,
        ansi_mode: bool,
        is_try: bool,
        qualifier: Option<Arc<str>>,
    ) -> Self {
        Self {
            op,
            ansi_mode,
            is_try,
            qualifier,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn multiply(ansi_mode: bool, is_try: bool, qualifier: Option<Arc<str>>) -> Self {
        Self::new(IntervalMathOp::Multiply, ansi_mode, is_try, qualifier)
    }

    pub fn divide(ansi_mode: bool, is_try: bool, qualifier: Option<Arc<str>>) -> Self {
        Self::new(IntervalMathOp::Divide, ansi_mode, is_try, qualifier)
    }

    pub fn time_add(ansi_mode: bool, is_try: bool, negated: bool) -> Self {
        let op = if negated {
            IntervalMathOp::TimeSub
        } else {
            IntervalMathOp::TimeAdd
        };
        Self::new(op, ansi_mode, is_try, None)
    }

    pub fn subtract_dates(ansi_mode: bool, is_try: bool) -> Self {
        Self::new(IntervalMathOp::SubtractDates, ansi_mode, is_try, None)
    }

    pub fn subtract_times(ansi_mode: bool, is_try: bool) -> Self {
        Self::new(IntervalMathOp::SubtractTimes, ansi_mode, is_try, None)
    }

    pub fn subtract_timestamps(ansi_mode: bool, is_try: bool) -> Self {
        Self::new(IntervalMathOp::SubtractTimestamps, ansi_mode, is_try, None)
    }

    pub fn op(&self) -> IntervalMathOp {
        self.op
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn qualifier(&self) -> Option<&str> {
        self.qualifier.as_deref()
    }

    pub fn qualifier_arc(&self) -> Option<&Arc<str>> {
        self.qualifier.as_ref()
    }

    fn time_add_target_precision(&self, time_field: &Field, interval_field: &Field) -> Result<u8> {
        let time_raw = unwrap_dictionary_and_ree(time_field.data_type());
        let time_p = time_precision_for_data_type(time_raw).unwrap_or(6);
        let iv_meta = match field_spark_interval_metadata(interval_field)? {
            Some(m) => Some(m),
            None => self
                .qualifier
                .as_deref()
                .map(SparkIntervalMetadata::from_json)
                .transpose()
                .map_err(|e| DataFusionError::Plan(e.to_string()))?,
        };
        let end_lt_second = matches!(
            iv_meta,
            Some(SparkIntervalMetadata::DayTime {
                end_field: DayTimeIntervalField::Day
                    | DayTimeIntervalField::Hour
                    | DayTimeIntervalField::Minute,
                ..
            })
        );
        let iv_raw = unwrap_dictionary_and_ree(interval_field.data_type());
        let iv_p = match iv_raw {
            DataType::Duration(TimeUnit::Nanosecond) => 9,
            DataType::Duration(TimeUnit::Second) => 0,
            DataType::Duration(TimeUnit::Millisecond)
            | DataType::Interval(IntervalUnit::DayTime) => {
                if end_lt_second {
                    0
                } else {
                    3
                }
            }
            _ => {
                if end_lt_second {
                    0
                } else {
                    6
                }
            }
        };
        Ok(time_p.max(iv_p))
    }
}

fn field_with_spark_interval_metadata(
    name: &str,
    dt: DataType,
    nullable: bool,
    meta: Option<SparkIntervalMetadata>,
) -> Result<FieldRef> {
    let mut field = Field::new(name, dt, nullable);
    if let Some(meta) = meta {
        let json = meta
            .to_json()
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;
        field = field.with_metadata(HashMap::from([(
            SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
            json,
        )]));
    }
    Ok(Arc::new(field))
}

fn coerce_factor_type(factor_raw: &DataType, is_calendar_interval: bool) -> Option<DataType> {
    if factor_raw.is_numeric() {
        if is_calendar_interval {
            Some(DataType::Float64)
        } else {
            Some(factor_raw.clone())
        }
    } else if factor_raw.is_string() {
        Some(factor_raw.clone())
    } else if factor_raw.is_null() {
        if is_calendar_interval {
            Some(DataType::Float64)
        } else {
            Some(DataType::Int32)
        }
    } else {
        None
    }
}

impl ScalarUDFImpl for IntervalMathUdf {
    fn name(&self) -> &str {
        match self.op {
            IntervalMathOp::Multiply => "spark_interval_multiply",
            IntervalMathOp::Divide => "spark_interval_divide",
            IntervalMathOp::TimeAdd => "spark_time_add_interval",
            IntervalMathOp::TimeSub => "spark_time_sub_interval",
            IntervalMathOp::SubtractDates => "spark_subtract_dates",
            IntervalMathOp::SubtractTimes => "spark_subtract_times",
            IntervalMathOp::SubtractTimestamps => "spark_subtract_timestamps",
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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = take_function_args(self.name(), arg_types)?;
        let l_raw = unwrap_dictionary_and_ree(left);
        let r_raw = unwrap_dictionary_and_ree(right);

        match self.op {
            IntervalMathOp::Multiply => {
                if is_interval_or_duration(l_raw) && !is_interval_or_duration(r_raw) {
                    let is_cal = matches!(l_raw, DataType::Interval(IntervalUnit::MonthDayNano));
                    if let Some(r_c) = coerce_factor_type(r_raw, is_cal) {
                        return Ok(vec![l_raw.clone(), r_c]);
                    }
                } else if is_interval_or_duration(r_raw) && !is_interval_or_duration(l_raw) {
                    let is_cal = matches!(r_raw, DataType::Interval(IntervalUnit::MonthDayNano));
                    if let Some(l_c) = coerce_factor_type(l_raw, is_cal) {
                        return Ok(vec![l_c, r_raw.clone()]);
                    }
                }
                Err(exec_datafusion_err!(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot multiply {left:?} and {right:?}"
                ))
            }
            IntervalMathOp::Divide => {
                if is_interval_or_duration(l_raw) && !is_interval_or_duration(r_raw) {
                    let is_cal = matches!(l_raw, DataType::Interval(IntervalUnit::MonthDayNano));
                    if let Some(r_c) = coerce_factor_type(r_raw, is_cal) {
                        return Ok(vec![l_raw.clone(), r_c]);
                    }
                }
                Err(exec_datafusion_err!(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot divide {left:?} by {right:?}"
                ))
            }
            IntervalMathOp::TimeAdd => {
                if is_time_type(l_raw)
                    && (is_day_time_interval_or_duration(r_raw) || r_raw.is_null())
                {
                    let r_c = if r_raw.is_null() {
                        DataType::Duration(TimeUnit::Microsecond)
                    } else {
                        r_raw.clone()
                    };
                    Ok(vec![l_raw.clone(), r_c])
                } else if is_time_type(r_raw)
                    && (is_day_time_interval_or_duration(l_raw) || l_raw.is_null())
                {
                    let l_c = if l_raw.is_null() {
                        DataType::Duration(TimeUnit::Microsecond)
                    } else {
                        l_raw.clone()
                    };
                    Ok(vec![l_c, r_raw.clone()])
                } else {
                    Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(TIME, INTERVAL DAY TO SECOND)",
                        arg_types,
                    ))
                }
            }
            IntervalMathOp::TimeSub => {
                if is_time_type(l_raw)
                    && (is_day_time_interval_or_duration(r_raw) || r_raw.is_null())
                {
                    let r_c = if r_raw.is_null() {
                        DataType::Duration(TimeUnit::Microsecond)
                    } else {
                        r_raw.clone()
                    };
                    Ok(vec![l_raw.clone(), r_c])
                } else {
                    Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(TIME, INTERVAL DAY TO SECOND)",
                        arg_types,
                    ))
                }
            }
            IntervalMathOp::SubtractDates => {
                let l_c = match l_raw {
                    DataType::Date32 | DataType::Date64 => l_raw.clone(),
                    DataType::Null => DataType::Date32,
                    _ => {
                        return Err(unsupported_data_types_exec_err(
                            self.name(),
                            "(DATE, DATE)",
                            arg_types,
                        ));
                    }
                };
                let r_c = match r_raw {
                    DataType::Date32 | DataType::Date64 => r_raw.clone(),
                    DataType::Null => DataType::Date32,
                    _ => {
                        return Err(unsupported_data_types_exec_err(
                            self.name(),
                            "(DATE, DATE)",
                            arg_types,
                        ));
                    }
                };
                Ok(vec![l_c, r_c])
            }
            IntervalMathOp::SubtractTimes => {
                let l_c = if is_time_type(l_raw) {
                    l_raw.clone()
                } else if l_raw.is_null() {
                    if is_time_type(r_raw) {
                        r_raw.clone()
                    } else {
                        DataType::Time64(TimeUnit::Microsecond)
                    }
                } else {
                    return Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(TIME, TIME)",
                        arg_types,
                    ));
                };
                let r_c = if is_time_type(r_raw) {
                    r_raw.clone()
                } else if r_raw.is_null() {
                    l_c.clone()
                } else {
                    return Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(TIME, TIME)",
                        arg_types,
                    ));
                };
                Ok(vec![l_c, r_c])
            }
            IntervalMathOp::SubtractTimestamps => {
                let l_c = match l_raw {
                    DataType::Timestamp(..) => l_raw.clone(),
                    DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
                    _ => {
                        return Err(unsupported_data_types_exec_err(
                            self.name(),
                            "(TIMESTAMP, TIMESTAMP)",
                            arg_types,
                        ));
                    }
                };
                let r_c = match r_raw {
                    DataType::Timestamp(..) => r_raw.clone(),
                    DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
                    _ => {
                        return Err(unsupported_data_types_exec_err(
                            self.name(),
                            "(TIMESTAMP, TIMESTAMP)",
                            arg_types,
                        ));
                    }
                };
                Ok(vec![l_c, r_c])
            }
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left_field, right_field] = take_function_args(self.name(), args.arg_fields)?;
        let inputs_nullable = [left_field, right_field].iter().any(|f| {
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
        });
        let l_raw = unwrap_dictionary_and_ree(left_field.data_type());
        let r_raw = unwrap_dictionary_and_ree(right_field.data_type());

        match self.op {
            IntervalMathOp::Multiply | IntervalMathOp::Divide => {
                let iv_dt = if is_interval_or_duration(l_raw) {
                    l_raw.clone()
                } else if self.op == IntervalMathOp::Multiply && is_interval_or_duration(r_raw) {
                    r_raw.clone()
                } else {
                    DataType::Interval(IntervalUnit::MonthDayNano)
                };
                let has_string_input = l_raw.is_string() || r_raw.is_string();
                let nullable = if matches!(iv_dt, DataType::Interval(IntervalUnit::MonthDayNano))
                    && self.op == IntervalMathOp::Divide
                {
                    self.is_try || !self.ansi_mode || inputs_nullable
                } else if has_string_input && !self.ansi_mode {
                    true
                } else {
                    self.is_try || inputs_nullable
                };
                let meta = match &iv_dt {
                    DataType::Interval(IntervalUnit::YearMonth) => {
                        Some(SparkIntervalMetadata::YearMonth {
                            start_field: YearMonthIntervalField::Year,
                            end_field: YearMonthIntervalField::Month,
                        })
                    }
                    DataType::Duration(TimeUnit::Microsecond) => {
                        Some(SparkIntervalMetadata::DayTime {
                            start_field: DayTimeIntervalField::Day,
                            end_field: DayTimeIntervalField::Second,
                        })
                    }
                    _ => None,
                };
                field_with_spark_interval_metadata(self.name(), iv_dt, nullable, meta)
            }
            IntervalMathOp::TimeAdd | IntervalMathOp::TimeSub => {
                let (time_f, iv_f) = if is_time_type(l_raw) {
                    (left_field.as_ref(), right_field.as_ref())
                } else {
                    (right_field.as_ref(), left_field.as_ref())
                };
                let target_p = self.time_add_target_precision(time_f, iv_f)?;
                Ok(Arc::new(Field::new(
                    self.name(),
                    time_data_type_for_precision(target_p),
                    true,
                )))
            }
            IntervalMathOp::SubtractDates => field_with_spark_interval_metadata(
                self.name(),
                DataType::Duration(TimeUnit::Microsecond),
                self.is_try || inputs_nullable,
                Some(SparkIntervalMetadata::DayTime {
                    start_field: DayTimeIntervalField::Day,
                    end_field: DayTimeIntervalField::Day,
                }),
            ),
            IntervalMathOp::SubtractTimes => field_with_spark_interval_metadata(
                self.name(),
                DataType::Duration(TimeUnit::Microsecond),
                self.is_try || inputs_nullable,
                Some(SparkIntervalMetadata::DayTime {
                    start_field: DayTimeIntervalField::Hour,
                    end_field: DayTimeIntervalField::Second,
                }),
            ),
            IntervalMathOp::SubtractTimestamps => field_with_spark_interval_metadata(
                self.name(),
                DataType::Duration(TimeUnit::Microsecond),
                self.is_try || inputs_nullable,
                Some(SparkIntervalMetadata::DayTime {
                    start_field: DayTimeIntervalField::Day,
                    end_field: DayTimeIntervalField::Second,
                }),
            ),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = take_function_args(self.name(), &args.args)?;
        match self.op {
            IntervalMathOp::Multiply => self.eval_mul_or_div(left, right, false),
            IntervalMathOp::Divide => self.eval_mul_or_div(left, right, true),
            IntervalMathOp::TimeAdd | IntervalMathOp::TimeSub => {
                let target_p = match args.return_field.data_type() {
                    DataType::Time32(TimeUnit::Second) => 0,
                    DataType::Time32(TimeUnit::Millisecond) => 3,
                    DataType::Time64(TimeUnit::Microsecond) => 6,
                    DataType::Time64(TimeUnit::Nanosecond) => 9,
                    _ => 6,
                };
                self.eval_time_add(left, right, self.op == IntervalMathOp::TimeSub, target_p)
            }
            IntervalMathOp::SubtractDates => self.eval_subtract_dates(left, right),
            IntervalMathOp::SubtractTimes => self.eval_subtract_times(left, right),
            IntervalMathOp::SubtractTimestamps => self.eval_subtract_timestamps(left, right),
        }
    }
}

#[derive(Clone, Copy)]
enum FactorVal {
    Int(i128),
    Float(f64),
    Decimal(i256, i8),
}

fn checked_pow10_i256(exp: u32) -> Option<i256> {
    let ten = i256::from_i128(10);
    let mut acc = i256::from_i128(1);
    for _ in 0..exp {
        acc = acc.checked_mul(ten)?;
    }
    Some(acc)
}

#[inline]
fn div_round_half_up_i128(num: i128, den: i128) -> Option<i128> {
    if den == 0 {
        return None;
    }
    let mut q = num.checked_div(den)?;
    let r = num.checked_rem(den)?;
    let abs_r = r.unsigned_abs();
    let abs_den = den.unsigned_abs();
    let half_up_threshold = (abs_den >> 1) + (abs_den & 1);
    if abs_r >= half_up_threshold {
        if (num >= 0) == (den >= 0) {
            q = q.checked_add(1)?;
        } else {
            q = q.checked_sub(1)?;
        }
    }
    Some(q)
}

fn i256_abs_and_sign(v: i256) -> Option<(i256, bool)> {
    if v < i256::ZERO {
        Some((v.checked_neg()?, true))
    } else {
        Some((v, false))
    }
}

fn div_round_half_up_i256(num: i256, den: i256) -> Option<i256> {
    if den == i256::ZERO {
        return None;
    }
    let mut q = num.checked_div(den)?;
    let r = num.checked_rem(den)?;
    if r == i256::ZERO {
        return Some(q);
    }
    let (abs_r, _) = i256_abs_and_sign(r)?;
    let (abs_den, _) = i256_abs_and_sign(den)?;
    let two = i256::from_i128(2);
    let half = abs_den.checked_div(two)?;
    let rem_odd = abs_den.checked_rem(two)?;
    let threshold = half.checked_add(rem_odd)?;
    if abs_r >= threshold {
        let same_sign = (num >= i256::ZERO) == (den >= i256::ZERO);
        if same_sign {
            q = q.checked_add(i256::ONE)?;
        } else {
            q = q.checked_sub(i256::ONE)?;
        }
    }
    Some(q)
}

#[derive(Clone, Copy)]
enum AnsiMathErr {
    DivByZero,
    Overflow,
}

fn eval_ansi_tick_op(
    v: i64,
    factor: FactorVal,
    is_div: bool,
) -> std::result::Result<i128, AnsiMathErr> {
    match factor {
        FactorVal::Int(n) => {
            if is_div {
                if n == 0 {
                    return Err(AnsiMathErr::DivByZero);
                }
                div_round_half_up_i128(i128::from(v), n).ok_or(AnsiMathErr::Overflow)
            } else {
                i128::from(v).checked_mul(n).ok_or(AnsiMathErr::Overflow)
            }
        }
        FactorVal::Float(f) => {
            let x = if is_div {
                if f == 0.0 {
                    return Err(AnsiMathErr::DivByZero);
                }
                (v as f64) / f
            } else {
                (v as f64) * f
            };
            if !x.is_finite() {
                return Err(AnsiMathErr::Overflow);
            }
            let r = x.round();
            if (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&r) {
                Ok(i128::from(r as i64))
            } else {
                Err(AnsiMathErr::Overflow)
            }
        }
        FactorVal::Decimal(d, scale) => {
            let v256 = i256::from_i128(i128::from(v));
            let res256 = if is_div {
                if d == i256::ZERO {
                    return Err(AnsiMathErr::DivByZero);
                }
                if scale >= 0 {
                    let pow10 = checked_pow10_i256(scale as u32).ok_or(AnsiMathErr::Overflow)?;
                    if let Some(scaled_v) = v256.checked_mul(pow10) {
                        div_round_half_up_i256(scaled_v, d).ok_or(AnsiMathErr::Overflow)?
                    } else {
                        let q0 = v256.checked_div(d).ok_or(AnsiMathErr::Overflow)?;
                        let r0 = v256.checked_rem(d).ok_or(AnsiMathErr::Overflow)?;
                        let q_part = q0.checked_mul(pow10).ok_or(AnsiMathErr::Overflow)?;
                        let r_scaled = r0.checked_mul(pow10).ok_or(AnsiMathErr::Overflow)?;
                        let r_part =
                            div_round_half_up_i256(r_scaled, d).ok_or(AnsiMathErr::Overflow)?;
                        q_part.checked_add(r_part).ok_or(AnsiMathErr::Overflow)?
                    }
                } else {
                    let pow10 = checked_pow10_i256(scale.unsigned_abs().into())
                        .ok_or(AnsiMathErr::Overflow)?;
                    let den = d.checked_mul(pow10).ok_or(AnsiMathErr::Overflow)?;
                    div_round_half_up_i256(v256, den).ok_or(AnsiMathErr::Overflow)?
                }
            } else if scale <= 0 {
                let pow10 =
                    checked_pow10_i256(scale.unsigned_abs().into()).ok_or(AnsiMathErr::Overflow)?;
                v256.checked_mul(d)
                    .and_then(|p| p.checked_mul(pow10))
                    .ok_or(AnsiMathErr::Overflow)?
            } else {
                let pow10 = checked_pow10_i256(scale as u32).ok_or(AnsiMathErr::Overflow)?;
                let prod = v256.checked_mul(d).ok_or(AnsiMathErr::Overflow)?;
                div_round_half_up_i256(prod, pow10).ok_or(AnsiMathErr::Overflow)?
            };
            res256.to_i128().ok_or(AnsiMathErr::Overflow)
        }
    }
}

fn factor_to_f64(factor: FactorVal) -> f64 {
    match factor {
        FactorVal::Int(n) => n as f64,
        FactorVal::Float(f) => f,
        FactorVal::Decimal(d, scale) => {
            let base = match d.to_i128() {
                Some(v) => v as f64,
                None => d.to_string().parse::<f64>().unwrap_or(f64::NAN),
            };
            base / 10_f64.powi(i32::from(scale))
        }
    }
}

fn factor_at(
    array: &ArrayRef,
    str_acc: Option<&StringColumnAccessor<'_>>,
    idx: usize,
    ansi_mode: bool,
    is_try: bool,
) -> Result<Option<FactorVal>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    if let Some(acc) = str_acc {
        let Some(raw) = acc.value_at(idx) else {
            return Ok(None);
        };
        let trimmed = raw.trim();
        return match trimmed.parse::<f64>() {
            Ok(v) => Ok(Some(FactorVal::Float(v))),
            Err(_) if is_try || !ansi_mode => Ok(None),
            Err(_) => Err(exec_datafusion_err!(
                "[CAST_INVALID_INPUT] The value '{raw}' of the type \"STRING\" cannot be cast to \"DOUBLE\""
            )),
        };
    }
    match array.data_type() {
        DataType::Int8 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<Int8Type>().value(idx),
        )))),
        DataType::Int16 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<Int16Type>().value(idx),
        )))),
        DataType::Int32 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<Int32Type>().value(idx),
        )))),
        DataType::Int64 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<Int64Type>().value(idx),
        )))),
        DataType::UInt8 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<UInt8Type>().value(idx),
        )))),
        DataType::UInt16 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<UInt16Type>().value(idx),
        )))),
        DataType::UInt32 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<UInt32Type>().value(idx),
        )))),
        DataType::UInt64 => Ok(Some(FactorVal::Int(i128::from(
            array.as_primitive::<UInt64Type>().value(idx),
        )))),
        DataType::Float16 => Ok(Some(FactorVal::Float(f64::from(
            array.as_primitive::<Float16Type>().value(idx),
        )))),
        DataType::Float32 => Ok(Some(FactorVal::Float(f64::from(
            array.as_primitive::<Float32Type>().value(idx),
        )))),
        DataType::Float64 => Ok(Some(FactorVal::Float(
            array.as_primitive::<Float64Type>().value(idx),
        ))),
        DataType::Decimal32(_, s) => Ok(Some(FactorVal::Decimal(
            i256::from_i128(i128::from(array.as_primitive::<Decimal32Type>().value(idx))),
            *s,
        ))),
        DataType::Decimal64(_, s) => Ok(Some(FactorVal::Decimal(
            i256::from_i128(i128::from(array.as_primitive::<Decimal64Type>().value(idx))),
            *s,
        ))),
        DataType::Decimal128(_, s) => Ok(Some(FactorVal::Decimal(
            i256::from_i128(array.as_primitive::<Decimal128Type>().value(idx)),
            *s,
        ))),
        DataType::Decimal256(_, s) => Ok(Some(FactorVal::Decimal(
            array.as_primitive::<Decimal256Type>().value(idx),
            *s,
        ))),
        other => Err(unsupported_data_type_exec_err(
            "spark_interval_math",
            "Numeric",
            other,
        )),
    }
}

#[inline]
fn trunc_f64_to_i32_exact(x: f64) -> Option<i32> {
    if x.is_nan() {
        return Some(0);
    }
    if !x.is_finite() {
        return None;
    }
    let t = x.trunc();
    if (-2_147_483_648.0..=2_147_483_647.0).contains(&t) {
        Some(t as i32)
    } else {
        None
    }
}

#[inline]
fn java_math_round_checked_i64(x: f64) -> Option<i64> {
    if x.is_nan() {
        return Some(0);
    }
    if !x.is_finite() {
        return None;
    }
    let f = x.floor();
    let r = if x - f >= 0.5 { f + 1.0 } else { f };
    if (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&r) {
        Some(r as i64)
    } else {
        None
    }
}

fn eval_calendar_interval_op(
    iv: IntervalMonthDayNano,
    num: f64,
    is_div: bool,
    ansi_mode: bool,
    is_try: bool,
) -> Result<Option<IntervalMonthDayNano>> {
    if is_div && num == 0.0 {
        if is_try || !ansi_mode {
            return Ok(None);
        }
        return Err(exec_datafusion_err!(
            "[INTERVAL_DIVIDED_BY_ZERO] Division by zero"
        ));
    }

    let iv_micros_f = if iv.nanoseconds % 1_000 == 0 {
        (iv.nanoseconds / 1_000) as f64
    } else {
        (iv.nanoseconds as f64) / 1_000.0
    };
    let (months_f, days_f, micros_f) = if is_div {
        (
            f64::from(iv.months) / num,
            f64::from(iv.days) / num,
            iv_micros_f / num,
        )
    } else {
        (
            num * f64::from(iv.months),
            num * f64::from(iv.days),
            num * iv_micros_f,
        )
    };

    let ovf_err = || {
        exec_datafusion_err!(
            "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval operation"
        )
    };

    if ansi_mode || is_try {
        let Some(trunc_months) = trunc_f64_to_i32_exact(months_f) else {
            return if is_try { Ok(None) } else { Err(ovf_err()) };
        };
        let Some(trunc_days) = trunc_f64_to_i32_exact(days_f) else {
            return if is_try { Ok(None) } else { Err(ovf_err()) };
        };
        let total_micros_f = micros_f + MICROS_PER_DAY_F64 * (days_f - f64::from(trunc_days));
        let Some(micros) = java_math_round_checked_i64(total_micros_f) else {
            return if is_try { Ok(None) } else { Err(ovf_err()) };
        };
        let Some(nanoseconds) = micros.checked_mul(1_000) else {
            return if is_try { Ok(None) } else { Err(ovf_err()) };
        };
        Ok(Some(IntervalMonthDayNano::new(
            trunc_months,
            trunc_days,
            nanoseconds,
        )))
    } else {
        let trunc_months = months_f as i32;
        let trunc_days = days_f as i32;
        let total_micros_f = micros_f + MICROS_PER_DAY_F64 * (days_f - f64::from(trunc_days));
        let micros = if total_micros_f.is_nan() {
            0_i64
        } else {
            let f = total_micros_f.floor();
            let r = if total_micros_f - f >= 0.5 {
                f + 1.0
            } else {
                f
            };
            r as i64
        };
        let nanoseconds = micros.checked_mul(1_000).ok_or_else(ovf_err)?;
        Ok(Some(IntervalMonthDayNano::new(
            trunc_months,
            trunc_days,
            nanoseconds,
        )))
    }
}

fn day_time_interval_nanos_at(array: &ArrayRef, idx: usize) -> Result<Option<i128>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            let v = array.as_primitive::<DurationSecondType>().value(idx);
            Ok(Some(i128::from(v) * 1_000_000_000))
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            let v = array.as_primitive::<DurationMillisecondType>().value(idx);
            Ok(Some(i128::from(v) * 1_000_000))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let v = array.as_primitive::<DurationMicrosecondType>().value(idx);
            Ok(Some(i128::from(v) * 1_000))
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            let v = array.as_primitive::<DurationNanosecondType>().value(idx);
            Ok(Some(i128::from(v)))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let v = array.as_primitive::<IntervalDayTimeType>().value(idx);
            let total_ms = i128::from(v.days) * 86_400_000 + i128::from(v.milliseconds);
            Ok(Some(total_ms * 1_000_000))
        }
        other => Err(unsupported_data_type_exec_err(
            "spark_time_add_interval",
            "Duration or Interval(DayTime)",
            other,
        )),
    }
}

fn day_time_interval_neg_overflows_at(array: &ArrayRef, idx: usize) -> bool {
    if array.is_null(idx) {
        return false;
    }
    match array.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            array.as_primitive::<DurationSecondType>().value(idx) == i64::MIN
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            array.as_primitive::<DurationMillisecondType>().value(idx) == i64::MIN
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            array.as_primitive::<DurationMicrosecondType>().value(idx) == i64::MIN
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            array.as_primitive::<DurationNanosecondType>().value(idx) == i64::MIN
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let v = array.as_primitive::<IntervalDayTimeType>().value(idx);
            v.days == i32::MIN || v.milliseconds == i32::MIN
        }
        _ => false,
    }
}

impl IntervalMathUdf {
    fn map_ansi_err<T>(&self, err: AnsiMathErr) -> Result<Option<T>> {
        if self.is_try {
            return Ok(None);
        }
        match err {
            AnsiMathErr::DivByZero => Err(exec_datafusion_err!(
                "[INTERVAL_DIVIDED_BY_ZERO] Division by zero"
            )),
            AnsiMathErr::Overflow => Err(exec_datafusion_err!(
                "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval operation"
            )),
        }
    }

    fn eval_mul_or_div(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
        is_div: bool,
    ) -> Result<ColumnarValue> {
        let (left_arr, right_arr) = expand_to_arrays(left, right)?;
        let (iv_arr, num_arr) = if is_interval_or_duration(left_arr.data_type()) {
            (&left_arr, &right_arr)
        } else if !is_div && is_interval_or_duration(right_arr.data_type()) {
            (&right_arr, &left_arr)
        } else {
            return Err(exec_datafusion_err!(
                "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Invalid operand types for {}: {:?}, {:?}",
                self.name(),
                left_arr.data_type(),
                right_arr.data_type()
            ));
        };

        let len = iv_arr.len();
        let str_acc = if num_arr.data_type().is_string() {
            Some(StringColumnAccessor::try_new(num_arr.as_ref())?)
        } else {
            None
        };

        let out_arr: ArrayRef = match iv_arr.data_type() {
            DataType::Interval(IntervalUnit::YearMonth) => {
                let ivs = iv_arr.as_primitive::<IntervalYearMonthType>();
                let mut builder = IntervalYearMonthBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let v = i64::from(ivs.value(i));
                    match eval_ansi_tick_op(v, f, is_div) {
                        Ok(res) => match i32::try_from(res) {
                            Ok(m) => builder.append_value(m),
                            Err(_) => {
                                if let Some(m) = self.map_ansi_err::<i32>(AnsiMathErr::Overflow)? {
                                    builder.append_value(m);
                                } else {
                                    builder.append_null();
                                }
                            }
                        },
                        Err(e) => {
                            if let Some(m) = self.map_ansi_err::<i32>(e)? {
                                builder.append_value(m);
                            } else {
                                builder.append_null();
                            }
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                let ivs = iv_arr.as_primitive::<DurationMicrosecondType>();
                let mut builder = DurationMicrosecondBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    match eval_ansi_tick_op(ivs.value(i), f, is_div) {
                        Ok(res) => match i64::try_from(res) {
                            Ok(us) => builder.append_value(us),
                            Err(_) => {
                                if let Some(us) = self.map_ansi_err::<i64>(AnsiMathErr::Overflow)? {
                                    builder.append_value(us);
                                } else {
                                    builder.append_null();
                                }
                            }
                        },
                        Err(e) => {
                            if let Some(us) = self.map_ansi_err::<i64>(e)? {
                                builder.append_value(us);
                            } else {
                                builder.append_null();
                            }
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Duration(TimeUnit::Second) => {
                let ivs = iv_arr.as_primitive::<DurationSecondType>();
                let mut builder = DurationSecondBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    match eval_ansi_tick_op(ivs.value(i), f, is_div) {
                        Ok(res) => match i64::try_from(res) {
                            Ok(s) => builder.append_value(s),
                            Err(_) => {
                                if let Some(s) = self.map_ansi_err::<i64>(AnsiMathErr::Overflow)? {
                                    builder.append_value(s);
                                } else {
                                    builder.append_null();
                                }
                            }
                        },
                        Err(e) => {
                            if let Some(s) = self.map_ansi_err::<i64>(e)? {
                                builder.append_value(s);
                            } else {
                                builder.append_null();
                            }
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                let ivs = iv_arr.as_primitive::<DurationMillisecondType>();
                let mut builder = DurationMillisecondBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    match eval_ansi_tick_op(ivs.value(i), f, is_div) {
                        Ok(res) => match i64::try_from(res) {
                            Ok(ms) => builder.append_value(ms),
                            Err(_) => {
                                if let Some(ms) = self.map_ansi_err::<i64>(AnsiMathErr::Overflow)? {
                                    builder.append_value(ms);
                                } else {
                                    builder.append_null();
                                }
                            }
                        },
                        Err(e) => {
                            if let Some(ms) = self.map_ansi_err::<i64>(e)? {
                                builder.append_value(ms);
                            } else {
                                builder.append_null();
                            }
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                let ivs = iv_arr.as_primitive::<DurationNanosecondType>();
                let mut builder = DurationNanosecondBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    match eval_ansi_tick_op(ivs.value(i), f, is_div) {
                        Ok(res) => match i64::try_from(res) {
                            Ok(ns) => builder.append_value(ns),
                            Err(_) => {
                                if let Some(ns) = self.map_ansi_err::<i64>(AnsiMathErr::Overflow)? {
                                    builder.append_value(ns);
                                } else {
                                    builder.append_null();
                                }
                            }
                        },
                        Err(e) => {
                            if let Some(ns) = self.map_ansi_err::<i64>(e)? {
                                builder.append_value(ns);
                            } else {
                                builder.append_null();
                            }
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                let ivs = iv_arr.as_primitive::<IntervalDayTimeType>();
                let mut builder = IntervalDayTimeBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let iv = ivs.value(i);
                    let total_ms = i64::from(iv.days)
                        .checked_mul(MILLIS_PER_DAY_I64)
                        .and_then(|d| d.checked_add(i64::from(iv.milliseconds)));
                    let Some(total_ms) = total_ms else {
                        if let Some(v) =
                            self.map_ansi_err::<IntervalDayTime>(AnsiMathErr::Overflow)?
                        {
                            builder.append_value(v);
                        } else {
                            builder.append_null();
                        }
                        continue;
                    };
                    match eval_ansi_tick_op(total_ms, f, is_div) {
                        Ok(res) => {
                            let days = i32::try_from(res / i128::from(MILLIS_PER_DAY_I64));
                            let ms = i32::try_from(res % i128::from(MILLIS_PER_DAY_I64));
                            match (days, ms) {
                                (Ok(d), Ok(m)) => builder.append_value(IntervalDayTime::new(d, m)),
                                _ => {
                                    if let Some(v) =
                                        self.map_ansi_err::<IntervalDayTime>(AnsiMathErr::Overflow)?
                                    {
                                        builder.append_value(v);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            if let Some(v) = self.map_ansi_err::<IntervalDayTime>(e)? {
                                builder.append_value(v);
                            } else {
                                builder.append_null();
                            }
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let ivs = iv_arr.as_primitive::<IntervalMonthDayNanoType>();
                let mut builder = IntervalMonthDayNanoBuilder::with_capacity(len);
                for i in 0..len {
                    if ivs.is_null(i) {
                        builder.append_null();
                        continue;
                    }
                    let Some(f) =
                        factor_at(num_arr, str_acc.as_ref(), i, self.ansi_mode, self.is_try)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let num = factor_to_f64(f);
                    match eval_calendar_interval_op(
                        ivs.value(i),
                        num,
                        is_div,
                        self.ansi_mode,
                        self.is_try,
                    )? {
                        Some(v) => builder.append_value(v),
                        None => builder.append_null(),
                    }
                }
                Arc::new(builder.finish())
            }
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "Interval or Duration",
                    other,
                ));
            }
        };

        finish_binary_output(left, right, out_arr)
    }

    fn eval_time_add(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
        negated: bool,
        target_p: u8,
    ) -> Result<ColumnarValue> {
        let (left_arr, right_arr) = expand_to_arrays(left, right)?;
        let (time_arr, iv_arr) = if is_time_type(left_arr.data_type()) {
            (&left_arr, &right_arr)
        } else if !negated && is_time_type(right_arr.data_type()) {
            (&right_arr, &left_arr)
        } else {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "(TIME, INTERVAL DAY TO SECOND)",
                &[left_arr.data_type().clone(), right_arr.data_type().clone()],
            ));
        };

        let len = time_arr.len();
        let mut results: Vec<Option<i64>> = Vec::with_capacity(len);
        for i in 0..len {
            let Some(t_ns) = time_nanos_at(time_arr, i)? else {
                results.push(None);
                continue;
            };
            let Some(iv_ns) = day_time_interval_nanos_at(iv_arr, i)? else {
                results.push(None);
                continue;
            };
            if negated && day_time_interval_neg_overflows_at(iv_arr, i) {
                if self.is_try {
                    results.push(None);
                    continue;
                }
                return Err(exec_datafusion_err!(
                    "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval negation"
                ));
            }
            let signed_iv = if negated { -iv_ns } else { iv_ns };
            let sum = i128::from(t_ns) + signed_iv;
            if !(0..NANOS_PER_DAY_I128).contains(&sum) {
                if self.is_try {
                    results.push(None);
                    continue;
                }
                return Err(exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Time overflow: result is outside [00:00:00, 24:00:00)"
                ));
            }
            results.push(Some(sum as i64));
        }

        let out_arr: ArrayRef = match target_p {
            0 => {
                let mut b = Time32SecondBuilder::with_capacity(len);
                for v in results {
                    b.append_option(v.map(|ns| (ns / 1_000_000_000) as i32));
                }
                Arc::new(b.finish())
            }
            1..=3 => {
                let mut b = Time32MillisecondBuilder::with_capacity(len);
                for v in results {
                    b.append_option(v.map(|ns| (ns / 1_000_000) as i32));
                }
                Arc::new(b.finish())
            }
            4..=6 => {
                let mut b = Time64MicrosecondBuilder::with_capacity(len);
                for v in results {
                    b.append_option(v.map(|ns| ns / 1_000));
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = Time64NanosecondBuilder::with_capacity(len);
                for v in results {
                    b.append_option(v);
                }
                Arc::new(b.finish())
            }
        };

        finish_binary_output(left, right, out_arr)
    }

    fn eval_subtract_dates(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (left_arr, right_arr) = expand_to_arrays(left, right)?;
        let len = left_arr.len();
        let mut builder = DurationMicrosecondBuilder::with_capacity(len);

        for i in 0..len {
            let Some(l_days) = date_value_at(&left_arr, i)? else {
                builder.append_null();
                continue;
            };
            let Some(r_days) = date_value_at(&right_arr, i)? else {
                builder.append_null();
                continue;
            };
            match l_days
                .checked_sub(r_days)
                .and_then(|diff| i64::from(diff).checked_mul(MICROS_PER_DAY_I64))
            {
                Some(us) => builder.append_value(us),
                None if self.is_try => builder.append_null(),
                None => {
                    return Err(exec_datafusion_err!(
                        "[ARITHMETIC_OVERFLOW] Arithmetic overflow in date subtraction"
                    ));
                }
            }
        }

        finish_binary_output(left, right, Arc::new(builder.finish()))
    }

    fn eval_subtract_times(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (left_arr, right_arr) = expand_to_arrays(left, right)?;
        let len = left_arr.len();
        let mut builder = DurationMicrosecondBuilder::with_capacity(len);

        for i in 0..len {
            let Some(end_ns) = time_nanos_at(&left_arr, i)? else {
                builder.append_null();
                continue;
            };
            let Some(start_ns) = time_nanos_at(&right_arr, i)? else {
                builder.append_null();
                continue;
            };
            let diff_us = (i128::from(end_ns) - i128::from(start_ns)) / 1_000;
            match i64::try_from(diff_us) {
                Ok(us) => builder.append_value(us),
                Err(_) if self.is_try => builder.append_null(),
                Err(_) => {
                    return Err(exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Time subtraction overflow"
                    ));
                }
            }
        }

        finish_binary_output(left, right, Arc::new(builder.finish()))
    }

    fn eval_subtract_timestamps(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (left_arr, right_arr) = expand_to_arrays(left, right)?;
        let len = left_arr.len();
        let mut builder = DurationMicrosecondBuilder::with_capacity(len);

        for i in 0..len {
            let Some(end_us) = timestamp_micros_at(&left_arr, i, self.is_try)? else {
                builder.append_null();
                continue;
            };
            let Some(start_us) = timestamp_micros_at(&right_arr, i, self.is_try)? else {
                builder.append_null();
                continue;
            };
            match end_us.checked_sub(start_us) {
                Some(us) => builder.append_value(us),
                None if self.is_try => builder.append_null(),
                None => {
                    return Err(exec_datafusion_err!(
                        "[ARITHMETIC_OVERFLOW] Timestamp subtraction overflow"
                    ));
                }
            }
        }

        finish_binary_output(left, right, Arc::new(builder.finish()))
    }
}
