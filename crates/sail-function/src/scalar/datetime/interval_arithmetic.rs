// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Builder, DurationMicrosecondBuilder, PrimitiveArray,
    Time32MillisecondBuilder, Time32SecondBuilder, Time64MicrosecondBuilder,
    Time64NanosecondBuilder,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    IntervalDelta, MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_DAY, date32_add_days,
    date32_add_months,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{
    DayTimeIntervalField, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::{
    SAIL_TIME_PRECISION_METADATA_KEY, field_spark_interval_metadata,
    field_time_precision_metadata_raw,
};

use crate::error::{unsupported_data_type_exec_err, unsupported_data_types_exec_err};
use crate::scalar::datetime::time::{time_data_type_for_precision, time_precision_for_data_type};
use crate::scalar::datetime::utils::common::{
    resolve_required_spark_tz, timestamp_ticks_and_nulls, unpack_array_if_encoded,
};

#[inline]
fn is_time_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Time32(_) | DataType::Time64(_))
}

#[inline]
fn is_day_time_iv(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime)
    )
}

fn expand_arrays(left: &ColumnarValue, right: &ColumnarValue) -> Result<(ArrayRef, ArrayRef)> {
    let len = match (left, right) {
        (ColumnarValue::Array(a), _) | (_, ColumnarValue::Array(a)) => a.len(),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => 1,
    };
    Ok((
        unpack_array_if_encoded(&left.to_array(len)?)?,
        unpack_array_if_encoded(&right.to_array(len)?)?,
    ))
}

fn finish_binary(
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

fn field_with_iv_meta(
    name: &str,
    dt: DataType,
    nullable: bool,
    meta: SparkIntervalMetadata,
) -> Result<FieldRef> {
    let json = meta
        .to_json()
        .map_err(|e| DataFusionError::Internal(e.to_string()))?;
    Ok(Arc::new(Field::new(name, dt, nullable).with_metadata(
        HashMap::from([(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), json)]),
    )))
}

// ---------------------------------------------------------------------------
// Hoisted panic-free column views (zero per-row downcasts)
// ---------------------------------------------------------------------------

enum DateCol<'a> {
    D32(&'a PrimitiveArray<Date32Type>),
    D64(&'a PrimitiveArray<Date64Type>),
}

impl<'a> DateCol<'a> {
    fn from_array(a: &'a ArrayRef) -> Result<Self> {
        let err = || exec_datafusion_err!("expected DATE array, got {}", a.data_type());
        match a.data_type() {
            DataType::Date32 => a.as_primitive_opt().map(Self::D32).ok_or_else(err),
            DataType::Date64 => a.as_primitive_opt().map(Self::D64).ok_or_else(err),
            other => Err(unsupported_data_type_exec_err(
                "date_arithmetic",
                "DATE",
                other,
            )),
        }
    }

    #[inline]
    fn value_at(&self, i: usize) -> Result<Option<i32>> {
        match self {
            Self::D32(a) => Ok(a.is_valid(i).then(|| a.value(i))),
            Self::D64(a) => a
                .is_valid(i)
                .then(|| {
                    i32::try_from(a.value(i).div_euclid(MILLIS_PER_DAY)).map_err(|_| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] Date64 value out of Date32 range")
                    })
                })
                .transpose(),
        }
    }
}

enum TimeCol<'a> {
    Sec(&'a PrimitiveArray<Time32SecondType>),
    Ms(&'a PrimitiveArray<Time32MillisecondType>),
    Us(&'a PrimitiveArray<Time64MicrosecondType>),
    Ns(&'a PrimitiveArray<Time64NanosecondType>),
}

impl<'a> TimeCol<'a> {
    fn from_array(a: &'a ArrayRef) -> Result<Self> {
        let err = || exec_datafusion_err!("expected TIME array, got {}", a.data_type());
        match a.data_type() {
            DataType::Time32(TimeUnit::Second) => {
                a.as_primitive_opt().map(Self::Sec).ok_or_else(err)
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                a.as_primitive_opt().map(Self::Ms).ok_or_else(err)
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                a.as_primitive_opt().map(Self::Us).ok_or_else(err)
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                a.as_primitive_opt().map(Self::Ns).ok_or_else(err)
            }
            other => Err(unsupported_data_type_exec_err(
                "time_arithmetic",
                "TIME",
                other,
            )),
        }
    }

    #[inline]
    fn nanos_at(&self, i: usize) -> Result<Option<i64>> {
        let ovf = || exec_datafusion_err!("[DATETIME_OVERFLOW] TIME overflow");
        match self {
            Self::Sec(a) => a
                .is_valid(i)
                .then(|| {
                    i64::from(a.value(i))
                        .checked_mul(1_000_000_000)
                        .ok_or_else(ovf)
                })
                .transpose(),
            Self::Ms(a) => a
                .is_valid(i)
                .then(|| i64::from(a.value(i)).checked_mul(1_000_000).ok_or_else(ovf))
                .transpose(),
            Self::Us(a) => a
                .is_valid(i)
                .then(|| a.value(i).checked_mul(1_000).ok_or_else(ovf))
                .transpose(),
            Self::Ns(a) => Ok(a.is_valid(i).then(|| a.value(i))),
        }
    }
}

enum DayTimeCol<'a> {
    Sec(&'a PrimitiveArray<DurationSecondType>),
    Ms(&'a PrimitiveArray<DurationMillisecondType>),
    Us(&'a PrimitiveArray<DurationMicrosecondType>),
    Ns(&'a PrimitiveArray<DurationNanosecondType>),
    DayTime(&'a PrimitiveArray<IntervalDayTimeType>),
}

impl<'a> DayTimeCol<'a> {
    fn from_array(a: &'a ArrayRef) -> Result<Self> {
        let err = || exec_datafusion_err!("expected DayTime/Duration array, got {}", a.data_type());
        match a.data_type() {
            DataType::Duration(TimeUnit::Second) => {
                a.as_primitive_opt().map(Self::Sec).ok_or_else(err)
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                a.as_primitive_opt().map(Self::Ms).ok_or_else(err)
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                a.as_primitive_opt().map(Self::Us).ok_or_else(err)
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                a.as_primitive_opt().map(Self::Ns).ok_or_else(err)
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                a.as_primitive_opt().map(Self::DayTime).ok_or_else(err)
            }
            other => Err(unsupported_data_type_exec_err(
                "spark_time_add_interval",
                "Duration or Interval(DayTime)",
                other,
            )),
        }
    }

    #[inline]
    fn nanos_and_neg_ovf(&self, i: usize) -> Option<(i128, bool)> {
        match self {
            Self::Sec(a) => a.is_valid(i).then(|| {
                let v = a.value(i);
                (i128::from(v) * 1_000_000_000, v == i64::MIN)
            }),
            Self::Ms(a) => a.is_valid(i).then(|| {
                let v = a.value(i);
                (i128::from(v) * 1_000_000, v == i64::MIN)
            }),
            Self::Us(a) => a.is_valid(i).then(|| {
                let v = a.value(i);
                (i128::from(v) * 1_000, v == i64::MIN)
            }),
            Self::Ns(a) => a.is_valid(i).then(|| {
                let v = a.value(i);
                (i128::from(v), v == i64::MIN)
            }),
            Self::DayTime(a) => a.is_valid(i).then(|| {
                let v = a.value(i);
                (
                    (i128::from(v.days) * i128::from(MILLIS_PER_DAY) + i128::from(v.milliseconds))
                        * 1_000_000,
                    v.days == i32::MIN || v.milliseconds == i32::MIN,
                )
            }),
        }
    }

    #[inline]
    fn delta_at(&self, i: usize, sign: i128) -> Option<Option<IntervalDelta>> {
        match self {
            Self::Sec(a) => a
                .is_valid(i)
                .then(|| IntervalDelta::from_duration(a.value(i), TimeUnit::Second, sign)),
            Self::Ms(a) => a
                .is_valid(i)
                .then(|| IntervalDelta::from_duration(a.value(i), TimeUnit::Millisecond, sign)),
            Self::Us(a) => a
                .is_valid(i)
                .then(|| IntervalDelta::from_duration(a.value(i), TimeUnit::Microsecond, sign)),
            Self::Ns(a) => a
                .is_valid(i)
                .then(|| IntervalDelta::from_duration(a.value(i), TimeUnit::Nanosecond, sign)),
            Self::DayTime(a) => a
                .is_valid(i)
                .then(|| IntervalDelta::from_day_time(a.value(i), sign)),
        }
    }
}

enum CalendarCol<'a> {
    MonthDayNano(&'a PrimitiveArray<IntervalMonthDayNanoType>),
    YearMonth(&'a PrimitiveArray<IntervalYearMonthType>),
    DayTime(DayTimeCol<'a>),
}

impl<'a> CalendarCol<'a> {
    fn from_array(a: &'a ArrayRef) -> Result<Self> {
        let err =
            || exec_datafusion_err!("expected Interval/Duration array, got {}", a.data_type());
        match a.data_type() {
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                a.as_primitive_opt().map(Self::MonthDayNano).ok_or_else(err)
            }
            DataType::Interval(IntervalUnit::YearMonth) => {
                a.as_primitive_opt().map(Self::YearMonth).ok_or_else(err)
            }
            DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) => {
                Ok(Self::DayTime(DayTimeCol::from_array(a)?))
            }
            other => Err(unsupported_data_type_exec_err(
                "spark_date_add_calendar_interval",
                "Interval or Duration",
                other,
            )),
        }
    }

    #[inline]
    fn delta_at(
        &self,
        i: usize,
        neg: bool,
        ansi: bool,
        is_try: bool,
    ) -> Result<Option<IntervalDelta>> {
        let ovf = || {
            exec_datafusion_err!(
                "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval operation"
            )
        };
        match self {
            Self::MonthDayNano(a) => {
                if a.is_null(i) {
                    return Ok(None);
                }
                let v = a.value(i);
                if neg && !ansi && !is_try {
                    Ok(Some(IntervalDelta::new(
                        i64::from(v.months.wrapping_neg()),
                        i64::from(v.days.wrapping_neg()),
                        i128::from(v.nanoseconds.wrapping_neg()),
                    )))
                } else if neg {
                    match (
                        v.months.checked_neg(),
                        v.days.checked_neg(),
                        v.nanoseconds.checked_neg(),
                    ) {
                        (Some(m), Some(d), Some(ns)) => Ok(Some(IntervalDelta::new(
                            i64::from(m),
                            i64::from(d),
                            i128::from(ns),
                        ))),
                        _ if is_try => Ok(None),
                        _ => Err(ovf()),
                    }
                } else {
                    Ok(Some(IntervalDelta::new(
                        i64::from(v.months),
                        i64::from(v.days),
                        i128::from(v.nanoseconds),
                    )))
                }
            }
            Self::YearMonth(a) => {
                if a.is_null(i) {
                    return Ok(None);
                }
                let m = if neg {
                    match a.value(i).checked_neg() {
                        Some(v) => v,
                        None if is_try => return Ok(None),
                        None => return Err(ovf()),
                    }
                } else {
                    a.value(i)
                };
                Ok(Some(IntervalDelta::new(i64::from(m), 0, 0)))
            }
            Self::DayTime(dt) => {
                let Some((_, neg_ovf)) = dt.nanos_and_neg_ovf(i) else {
                    return Ok(None);
                };
                if neg && neg_ovf {
                    return if is_try { Ok(None) } else { Err(ovf()) };
                }
                let sign = if neg { -1 } else { 1 };
                match dt
                    .delta_at(i, sign)
                    .flatten()
                    .filter(|d| i32::try_from(d.days).is_ok())
                {
                    Some(d) => Ok(Some(d)),
                    None if is_try => Ok(None),
                    None => Err(ovf()),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// `DateAddCalendarInterval`
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateAddCalendarInterval {
    session_timezone: Arc<str>,
    parsed_tz: Option<SparkTimeZone>,
    ansi_mode: bool,
    is_try: bool,
    negated: bool,
    signature: Signature,
}

impl DateAddCalendarInterval {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool, is_try: bool, negated: bool) -> Self {
        let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_tz,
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
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = take_function_args(self.name(), arg_types)?;
        let l = match unwrap_dictionary_and_ree(left) {
            dt @ (DataType::Date32 | DataType::Date64) => dt.clone(),
            DataType::Null => DataType::Date32,
            _ => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "(DATE, INTERVAL)",
                    arg_types,
                ));
            }
        };
        let r = match unwrap_dictionary_and_ree(right) {
            dt @ (DataType::Interval(_) | DataType::Duration(_)) => dt.clone(),
            DataType::Null => DataType::Interval(IntervalUnit::MonthDayNano),
            _ => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "(DATE, INTERVAL)",
                    arg_types,
                ));
            }
        };
        Ok(vec![l, r])
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [date_f, iv_f] = take_function_args(self.name(), args.arg_fields)?;
        let in_null = [date_f, iv_f].iter().any(|f| {
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
        });
        let nullable = if matches!(
            unwrap_dictionary_and_ree(iv_f.data_type()),
            DataType::Interval(IntervalUnit::MonthDayNano) | DataType::Null
        ) {
            !self.ansi_mode || self.is_try || in_null
        } else {
            self.is_try || in_null
        };
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = take_function_args(self.name(), &args.args)?;
        let (l_arr, r_arr) = expand_arrays(left, right)?;
        let (date_col, step_col) = (
            DateCol::from_array(&l_arr)?,
            CalendarCol::from_array(&r_arr)?,
        );
        let mut builder = Date32Builder::with_capacity(l_arr.len());
        let (mut tz_opt, mut span) = (None, None);

        for i in 0..l_arr.len() {
            let (Some(days), Some(d)) = (
                date_col.value_at(i)?,
                step_col.delta_at(i, self.negated, self.ansi_mode, self.is_try)?,
            ) else {
                builder.append_null();
                continue;
            };
            if d.sub_day_nanos == 0 {
                match date32_add_months(days, d.months).and_then(|x| date32_add_days(x, d.days)) {
                    Some(v) => builder.append_value(v),
                    None if self.is_try => builder.append_null(),
                    None => {
                        return exec_err!(
                            "[DATETIME_OVERFLOW] Datetime operation overflow: add interval to date"
                        );
                    }
                }
            } else if self.is_try {
                builder.append_null();
            } else if self.ansi_mode {
                return exec_err!(
                    "[INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION] Cannot add an interval with microseconds to a date"
                );
            } else {
                let tz = match tz_opt {
                    Some(tz) => tz,
                    None => *tz_opt.insert(resolve_required_spark_tz(
                        self.parsed_tz,
                        &self.session_timezone,
                    )?),
                };
                let res = tz
                    .days_to_utc_micros(days)
                    .and_then(|ts| {
                        tz.add_interval_ticks_with_span(
                            ts,
                            TimeUnit::Microsecond,
                            d.months,
                            d.days,
                            d.sub_day_nanos,
                            &mut span,
                        )
                    })
                    .and_then(|ts| {
                        tz.utc_ticks_to_days_with_span(ts, TimeUnit::Microsecond, &mut span)
                    });
                match res {
                    Some(v) => builder.append_value(v),
                    None => {
                        return exec_err!(
                            "[DATETIME_OVERFLOW] Datetime operation overflow: add interval to date"
                        );
                    }
                }
            }
        }
        finish_binary(left, right, Arc::new(builder.finish()))
    }
}

// ---------------------------------------------------------------------------
// `IntervalMathUdf`: temporal +/- interval & temporal subtraction
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntervalMathOp {
    TimeAdd,
    TimeSub,
    SubtractDates,
    SubtractTimes,
    SubtractTimestamps,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IntervalMathUdf {
    op: IntervalMathOp,
    ansi_mode: bool,
    is_try: bool,
    qualifier: Option<Arc<str>>,
    signature: Signature,
}

fn time_precision_for_field(field: &Field) -> u8 {
    field_time_precision_metadata_raw(field)
        .and_then(|raw| raw.parse::<u8>().ok())
        .filter(|&p| p <= 9)
        .or_else(|| time_precision_for_data_type(unwrap_dictionary_and_ree(field.data_type())))
        .unwrap_or(6)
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

    fn time_add_precision(&self, time_f: &Field, iv_f: &Field) -> Result<u8> {
        let time_p = time_precision_for_field(time_f);
        let iv_meta = match field_spark_interval_metadata(iv_f)? {
            Some(m) => Some(m),
            None => self
                .qualifier
                .as_deref()
                .map(SparkIntervalMetadata::from_json)
                .transpose()
                .map_err(|e| DataFusionError::Plan(e.to_string()))?,
        };
        let end_lt_sec = matches!(
            iv_meta,
            Some(SparkIntervalMetadata::DayTime {
                end_field: DayTimeIntervalField::Day
                    | DayTimeIntervalField::Hour
                    | DayTimeIntervalField::Minute,
                ..
            })
        );
        let iv_p = match unwrap_dictionary_and_ree(iv_f.data_type()) {
            DataType::Duration(TimeUnit::Nanosecond) => 9,
            DataType::Duration(TimeUnit::Second) => 0,
            DataType::Duration(TimeUnit::Millisecond)
            | DataType::Interval(IntervalUnit::DayTime) => {
                if end_lt_sec {
                    0
                } else {
                    3
                }
            }
            _ => {
                if end_lt_sec {
                    0
                } else {
                    6
                }
            }
        };
        Ok(time_p.max(iv_p))
    }
}

impl ScalarUDFImpl for IntervalMathUdf {
    fn name(&self) -> &str {
        match self.op {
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
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = take_function_args(self.name(), arg_types)?;
        let (l, r) = (
            unwrap_dictionary_and_ree(left),
            unwrap_dictionary_and_ree(right),
        );
        let iv_or_null = |dt: &DataType| {
            if dt.is_null() {
                DataType::Duration(TimeUnit::Microsecond)
            } else {
                dt.clone()
            }
        };
        match self.op {
            IntervalMathOp::TimeAdd if is_time_type(l) && (is_day_time_iv(r) || r.is_null()) => {
                Ok(vec![l.clone(), iv_or_null(r)])
            }
            IntervalMathOp::TimeAdd if is_time_type(r) && (is_day_time_iv(l) || l.is_null()) => {
                Ok(vec![iv_or_null(l), r.clone()])
            }
            IntervalMathOp::TimeSub if is_time_type(l) && (is_day_time_iv(r) || r.is_null()) => {
                Ok(vec![l.clone(), iv_or_null(r)])
            }
            IntervalMathOp::TimeAdd | IntervalMathOp::TimeSub => {
                Err(unsupported_data_types_exec_err(
                    self.name(),
                    "(TIME, INTERVAL DAY TO SECOND)",
                    arg_types,
                ))
            }
            IntervalMathOp::SubtractDates => {
                let d = |dt: &DataType| match dt {
                    DataType::Date32 | DataType::Date64 => Ok(dt.clone()),
                    DataType::Null => Ok(DataType::Date32),
                    _ => Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(DATE, DATE)",
                        arg_types,
                    )),
                };
                Ok(vec![d(l)?, d(r)?])
            }
            IntervalMathOp::SubtractTimes => {
                let lc = if is_time_type(l) {
                    l.clone()
                } else if l.is_null() {
                    if is_time_type(r) {
                        r.clone()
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
                let rc = if is_time_type(r) {
                    r.clone()
                } else if r.is_null() {
                    lc.clone()
                } else {
                    return Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(TIME, TIME)",
                        arg_types,
                    ));
                };
                Ok(vec![lc, rc])
            }
            IntervalMathOp::SubtractTimestamps => {
                let t = |dt: &DataType| match dt {
                    DataType::Timestamp(..) => Ok(dt.clone()),
                    DataType::Null => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
                    _ => Err(unsupported_data_types_exec_err(
                        self.name(),
                        "(TIMESTAMP, TIMESTAMP)",
                        arg_types,
                    )),
                };
                Ok(vec![t(l)?, t(r)?])
            }
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [lf, rf] = take_function_args(self.name(), args.arg_fields)?;
        let in_null = [lf, rf].iter().any(|f| {
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
        });
        let dt = DataType::Duration(TimeUnit::Microsecond);
        match self.op {
            IntervalMathOp::TimeAdd | IntervalMathOp::TimeSub => {
                let (tf, ivf) = if is_time_type(unwrap_dictionary_and_ree(lf.data_type())) {
                    (lf.as_ref(), rf.as_ref())
                } else {
                    (rf.as_ref(), lf.as_ref())
                };
                let precision = self.time_add_precision(tf, ivf)?;
                let out_dt = time_data_type_for_precision(precision);
                let mut field = Field::new(self.name(), out_dt.clone(), true);
                if time_precision_for_data_type(&out_dt) != Some(precision) {
                    field = field.with_metadata(HashMap::from([(
                        SAIL_TIME_PRECISION_METADATA_KEY.to_string(),
                        precision.to_string(),
                    )]));
                }
                Ok(Arc::new(field))
            }
            IntervalMathOp::SubtractDates => field_with_iv_meta(
                self.name(),
                dt,
                self.is_try || in_null,
                SparkIntervalMetadata::DayTime {
                    start_field: DayTimeIntervalField::Day,
                    end_field: DayTimeIntervalField::Day,
                },
            ),
            IntervalMathOp::SubtractTimes => field_with_iv_meta(
                self.name(),
                dt,
                true,
                SparkIntervalMetadata::DayTime {
                    start_field: DayTimeIntervalField::Hour,
                    end_field: DayTimeIntervalField::Second,
                },
            ),
            IntervalMathOp::SubtractTimestamps => field_with_iv_meta(
                self.name(),
                dt,
                self.is_try || in_null,
                SparkIntervalMetadata::DayTime {
                    start_field: DayTimeIntervalField::Day,
                    end_field: DayTimeIntervalField::Second,
                },
            ),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = take_function_args(self.name(), &args.args)?;
        match self.op {
            IntervalMathOp::TimeAdd | IntervalMathOp::TimeSub => {
                let p = time_precision_for_field(args.return_field.as_ref());
                self.eval_time_add(left, right, self.op == IntervalMathOp::TimeSub, p)
            }
            IntervalMathOp::SubtractDates => self.eval_subtract_dates(left, right),
            IntervalMathOp::SubtractTimes => self.eval_subtract_times(left, right),
            IntervalMathOp::SubtractTimestamps => self.eval_subtract_timestamps(left, right),
        }
    }
}

impl IntervalMathUdf {
    fn eval_time_add(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
        negated: bool,
        target_p: u8,
    ) -> Result<ColumnarValue> {
        let (l_arr, r_arr) = expand_arrays(left, right)?;
        let (t_arr, iv_arr) = if is_time_type(l_arr.data_type()) {
            (&l_arr, &r_arr)
        } else if !negated && is_time_type(r_arr.data_type()) {
            (&r_arr, &l_arr)
        } else {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "(TIME, INTERVAL DAY TO SECOND)",
                &[l_arr.data_type().clone(), r_arr.data_type().clone()],
            ));
        };
        let len = t_arr.len();
        let (time_col, iv_col) = (TimeCol::from_array(t_arr)?, DayTimeCol::from_array(iv_arr)?);
        let day_ns = i128::from(NANOS_PER_DAY);
        let mut results = Vec::with_capacity(len);
        for i in 0..len {
            let (Some(t_ns), Some((iv_ns, neg_ovf))) =
                (time_col.nanos_at(i)?, iv_col.nanos_and_neg_ovf(i))
            else {
                results.push(None);
                continue;
            };
            if negated && neg_ovf {
                if self.is_try {
                    results.push(None);
                    continue;
                }
                return exec_err!(
                    "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval negation"
                );
            }
            let sum = i128::from(t_ns) + if negated { -iv_ns } else { iv_ns };
            if !(0..day_ns).contains(&sum) {
                if self.is_try {
                    results.push(None);
                    continue;
                }
                return exec_err!(
                    "[DATETIME_OVERFLOW] Time overflow: result is outside [00:00:00, 24:00:00)"
                );
            }
            results.push(Some(sum as i64));
        }
        let p = target_p.min(9);
        let trunc_factor = (!matches!(p, 0 | 3 | 6 | 9)).then(|| 10_i64.pow(9 - u32::from(p)));
        let trunc = |ns: i64| match trunc_factor {
            Some(factor) => (ns / factor) * factor,
            None => ns,
        };
        let out: ArrayRef = match target_p {
            0 => {
                let mut b = Time32SecondBuilder::with_capacity(len);
                results
                    .into_iter()
                    .for_each(|v| b.append_option(v.map(|ns| (ns / 1_000_000_000) as i32)));
                Arc::new(b.finish())
            }
            1..=3 => {
                let mut b = Time32MillisecondBuilder::with_capacity(len);
                results
                    .into_iter()
                    .for_each(|v| b.append_option(v.map(|ns| (trunc(ns) / 1_000_000) as i32)));
                Arc::new(b.finish())
            }
            4..=6 => {
                let mut b = Time64MicrosecondBuilder::with_capacity(len);
                results
                    .into_iter()
                    .for_each(|v| b.append_option(v.map(|ns| trunc(ns) / 1_000)));
                Arc::new(b.finish())
            }
            _ => {
                let mut b = Time64NanosecondBuilder::with_capacity(len);
                results
                    .into_iter()
                    .for_each(|v| b.append_option(v.map(trunc)));
                Arc::new(b.finish())
            }
        };
        finish_binary(left, right, out)
    }

    fn eval_subtract_dates(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (l_arr, r_arr) = expand_arrays(left, right)?;
        let (lc, rc) = (DateCol::from_array(&l_arr)?, DateCol::from_array(&r_arr)?);
        let mut b = DurationMicrosecondBuilder::with_capacity(l_arr.len());
        for i in 0..l_arr.len() {
            let (Some(l), Some(r)) = (lc.value_at(i)?, rc.value_at(i)?) else {
                b.append_null();
                continue;
            };
            match l
                .checked_sub(r)
                .and_then(|d| i64::from(d).checked_mul(MICROS_PER_DAY))
            {
                Some(us) => b.append_value(us),
                None if self.is_try => b.append_null(),
                None => {
                    return exec_err!(
                        "[ARITHMETIC_OVERFLOW] Arithmetic overflow in date subtraction"
                    );
                }
            }
        }
        finish_binary(left, right, Arc::new(b.finish()))
    }

    fn eval_subtract_times(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (l_arr, r_arr) = expand_arrays(left, right)?;
        let (lc, rc) = (TimeCol::from_array(&l_arr)?, TimeCol::from_array(&r_arr)?);
        let mut b = DurationMicrosecondBuilder::with_capacity(l_arr.len());
        for i in 0..l_arr.len() {
            let (Some(end_ns), Some(start_ns)) = (lc.nanos_at(i)?, rc.nanos_at(i)?) else {
                b.append_null();
                continue;
            };
            match i64::try_from((i128::from(end_ns) - i128::from(start_ns)) / 1_000) {
                Ok(us) => b.append_value(us),
                Err(_) if self.is_try => b.append_null(),
                Err(_) => return exec_err!("[DATETIME_OVERFLOW] Time subtraction overflow"),
            }
        }
        finish_binary(left, right, Arc::new(b.finish()))
    }

    fn eval_subtract_timestamps(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (l_arr, r_arr) = expand_arrays(left, right)?;
        let (lv, ln, lu) = timestamp_ticks_and_nulls(&l_arr)?;
        let (rv, rn, ru) = timestamp_ticks_and_nulls(&r_arr)?;
        let mut b = DurationMicrosecondBuilder::with_capacity(l_arr.len());
        let to_us = |ticks: i64, unit: TimeUnit| -> Result<Option<i64>> {
            let scale = match unit {
                TimeUnit::Microsecond => return Ok(Some(ticks)),
                TimeUnit::Nanosecond => return Ok(Some(ticks.div_euclid(1_000))),
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Second => 1_000_000,
            };
            match ticks.checked_mul(scale) {
                Some(us) => Ok(Some(us)),
                None if self.is_try => Ok(None),
                None => exec_err!(
                    "[DATETIME_OVERFLOW] Timestamp({unit:?}) overflow converting to Microsecond"
                ),
            }
        };
        for i in 0..l_arr.len() {
            if ln.is_some_and(|n| n.is_null(i)) || rn.is_some_and(|n| n.is_null(i)) {
                b.append_null();
                continue;
            }
            let (Some(&lr), Some(&rr)) = (lv.get(i), rv.get(i)) else {
                b.append_null();
                continue;
            };
            let (Some(e), Some(s)) = (to_us(lr, lu)?, to_us(rr, ru)?) else {
                b.append_null();
                continue;
            };
            match e.checked_sub(s) {
                Some(us) => b.append_value(us),
                None if self.is_try => b.append_null(),
                None => return exec_err!("[ARITHMETIC_OVERFLOW] Timestamp subtraction overflow"),
            }
        }
        finish_binary(left, right, Arc::new(b.finish()))
    }
}
