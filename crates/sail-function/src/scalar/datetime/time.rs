// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, PrimitiveArray, Time32MillisecondBuilder, Time32SecondBuilder,
    Time64MicrosecondArray, Time64MicrosecondBuilder, Time64NanosecondBuilder,
};
use arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, IntervalDayTimeType, IntervalUnit, TimeUnit,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND, ticks_per_day,
    ticks_per_second,
};
use sail_common::datetime::parse::parse_time_nanoseconds;
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata};
use sail_common_datafusion::metadata::{
    field_spark_interval_metadata, field_time_precision, field_with_time_precision,
    time_data_type_for_precision,
};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, TimeCol, expand_binary_arrays, short_circuit_empty_or_null,
    wrap_columnar_output,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::string::utils::memo::StrMemo;

const DEFAULT_TIME_PATTERN: &str = "HH:mm:ss.SSSSSS";

/// Truncates `nanos` to `precision` fractional digits (`0..=9`) with zero overflow risk across
/// the full `i64` domain (including `i64::MIN`).
#[inline]
pub(crate) fn truncate_nanos(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos - (nanos % factor)
    }
}

pub(crate) fn finish_time_array_from_nanos(
    values: Vec<Option<i64>>,
    precision: u8,
) -> Result<ArrayRef> {
    let p = precision.min(9);
    match p {
        0 => {
            let mut b = Time32SecondBuilder::with_capacity(values.len());
            for v in values {
                match v {
                    None => b.append_null(),
                    Some(ns) => {
                        let secs =
                            i32::try_from(truncate_nanos(ns, p).div_euclid(NANOS_PER_SECOND))
                                .map_err(|_| {
                                    exec_datafusion_err!("[DATETIME_OVERFLOW] TIME overflow")
                                })?;
                        b.append_value(secs);
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        1..=3 => {
            let mut b = Time32MillisecondBuilder::with_capacity(values.len());
            for v in values {
                match v {
                    None => b.append_null(),
                    Some(ns) => {
                        let ms = i32::try_from(truncate_nanos(ns, p).div_euclid(NANOS_PER_MILLI))
                            .map_err(|_| {
                            exec_datafusion_err!("[DATETIME_OVERFLOW] TIME overflow")
                        })?;
                        b.append_value(ms);
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        4..=6 => {
            let mut b = Time64MicrosecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|ns| truncate_nanos(ns, p).div_euclid(NANOS_PER_MICRO)));
            }
            Ok(Arc::new(b.finish()))
        }
        _ => {
            let mut b = Time64NanosecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|ns| truncate_nanos(ns, p)));
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

#[inline]
pub(crate) fn timestamp_ticks_to_tod_nanos(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
    cached_span: &mut Option<UtcSpan>,
) -> i64 {
    let tps = i128::from(ticks_per_second(unit));
    let npt = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
    let tpd = i128::from(ticks_per_day(unit));
    let local_tod = match tz {
        None => i128::from(ticks).rem_euclid(tpd),
        Some(spark_tz) => {
            let off = spark_tz.offset_secs_at_utc_ticks_with_span(ticks, unit, cached_span);
            (i128::from(ticks) + i128::from(off) * tps).rem_euclid(tpd)
        }
    };
    ((local_tod * npt).rem_euclid(i128::from(NANOS_PER_DAY))) as i64
}

/// Spark-compatible `to_time` / `try_to_time` (`Time::new(is_try)`).
/// Per Apache Spark `timeExpressions.scala:124`, `to_time` always throws `[CANNOT_PARSE_TIME]` on
/// malformed input even in legacy mode unless `is_try == true`. All `CAST(... AS TIME(p))`
/// operations route through `SparkCast`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Time {
    signature: Signature,
    is_try: bool,
}

impl Time {
    pub fn new(is_try: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            is_try,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
}

impl ScalarUDFImpl for Time {
    fn name(&self) -> &str {
        if self.is_try {
            "try_to_time"
        } else {
            "to_time"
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

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Time64(TimeUnit::Microsecond),
            true,
        )))
    }

    fn is_strict(&self) -> bool {
        !self.is_try
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(1..=2).contains(&arg_types.len()) {
            return plan_err!(
                "`{}` expects 1 or 2 arguments, got {}",
                self.name(),
                arg_types.len()
            );
        }
        let Some(first) = arg_types.first() else {
            return plan_err!("`{}` expects at least 1 argument", self.name());
        };
        let first_coerced = match first {
            dt if dt.is_string() => first.clone(),
            DataType::Null => DataType::Utf8,
            other => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The first parameter requires the \"STRING\" type, however got \"{other}\".",
                    self.name()
                );
            }
        };
        let mut coerced = vec![first_coerced];
        if let Some(format) = arg_types.get(1) {
            match format {
                dt if dt.is_string() => coerced.push(format.clone()),
                DataType::Null => coerced.push(DataType::Utf8),
                other => {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The second parameter requires the \"STRING\" type, however got \"{other}\".",
                        self.name()
                    );
                }
            }
        }
        Ok(coerced)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(first) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        for (idx, a) in args.iter().enumerate() {
            let dt = a.data_type();
            if !dt.is_string() && !dt.is_null() {
                let ord = if idx == 0 { "first" } else { "second" };
                return exec_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The {ord} parameter requires the \"STRING\" type, however got \"{dt}\".",
                    self.name()
                );
            }
        }
        let out_dt = DataType::Time64(TimeUnit::Microsecond);
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &out_dt)? {
            return Ok(short);
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };
        let val_acc = StringArgAccessor::try_from_columnar(first, rows)?;
        let is_try = self.is_try;

        let out: Time64MicrosecondArray = if let Some(fmt_arg) = args.get(1) {
            let fmt_acc = StringArgAccessor::try_from_columnar(fmt_arg, rows)?;
            if val_acc.len() != fmt_acc.len() {
                return exec_err!(
                    "{}: value array length ({}) does not match format array length ({})",
                    self.name(),
                    val_acc.len(),
                    fmt_acc.len()
                );
            }
            let parse_with = |value: &str,
                              pattern: &str,
                              fmt: Option<&DateTimeFormat>|
             -> Result<Option<i64>> {
                match fmt {
                    Some(format) => match format.parse_wide(value) {
                        Ok(parsed) => Ok(Some(parsed.to_time_nanos().div_euclid(NANOS_PER_MICRO))),
                        Err(_) if is_try => Ok(None),
                        Err(_) => exec_err!(
                            "[CANNOT_PARSE_TIME] The input string '{value}' cannot be parsed to a TIME value because it does not match to the datetime format '{pattern}'."
                        ),
                    },
                    None => Ok(None),
                }
            };

            if let Some(scalar_pat) = fmt_acc.as_scalar_str() {
                let Some(pat) = scalar_pat else {
                    return wrap_columnar_output(
                        arrow::array::new_null_array(&out_dt, val_acc.len()),
                        all_scalars,
                    );
                };
                let compiled_opt = match DateTimeFormat::for_parsing_cached(pat) {
                    Ok(f) => Some(f),
                    Err(_) if is_try => None,
                    Err(e) => return Err(e),
                };
                (0..val_acc.len())
                    .map(|i| match val_acc.value_at(i) {
                        None => Ok(None),
                        Some(value) => parse_with(value, pat, compiled_opt.as_deref()),
                    })
                    .collect::<Result<_>>()?
            } else {
                let mut fmt_memo = StrMemo::<Option<Arc<DateTimeFormat>>>::new();
                (0..val_acc.len())
                    .map(|i| {
                        let (Some(value), Some(pattern)) =
                            (val_acc.value_at(i), fmt_acc.value_at(i))
                        else {
                            return Ok(None);
                        };
                        let compiled_opt = fmt_memo.get_or_try_insert_ref(pattern, |pat| {
                            match DateTimeFormat::for_parsing_cached(pat) {
                                Ok(f) => Ok(Some(f)),
                                Err(_) if is_try => Ok(None),
                                Err(e) => Err(e),
                            }
                        })?;
                        parse_with(value, pattern, compiled_opt.as_deref())
                    })
                    .collect::<Result<_>>()?
            }
        } else {
            (0..val_acc.len())
                .map(|i| match val_acc.value_at(i) {
                    None => Ok(None),
                    Some(s) => match parse_time_nanoseconds(s) {
                        Some(ns) => Ok(Some(ns.div_euclid(NANOS_PER_MICRO))),
                        None if is_try => Ok(None),
                        None => exec_err!(
                            "[CANNOT_PARSE_TIME] The input string '{s}' cannot be parsed to a TIME value because it does not match to the datetime format '{DEFAULT_TIME_PATTERN}'."
                        ),
                    },
                })
                .collect::<Result<_>>()?
        };
        wrap_columnar_output(Arc::new(out), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// `TimeAddInterval` (`TIME + INTERVAL DAY TO SECOND` / `TIME - INTERVAL DAY TO SECOND`)
// ---------------------------------------------------------------------------

#[inline]
fn is_time_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Time32(_) | DataType::Time64(_))
}

#[inline]
fn is_day_time_interval(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime)
    )
}

/// Computes Spark's output `TIME(p)` precision for `TIME ± INTERVAL DAY TO SECOND`.
pub fn compute_time_add_precision(time_field: &Field, interval_field: &Field) -> Result<u8> {
    let time_p = field_time_precision(time_field).unwrap_or(6);
    let iv_meta = field_spark_interval_metadata(interval_field)?;
    let end_lt_sec = matches!(
        iv_meta,
        Some(SparkIntervalMetadata::DayTime {
            end_field: DayTimeIntervalField::Day
                | DayTimeIntervalField::Hour
                | DayTimeIntervalField::Minute,
            ..
        })
    );
    let iv_p = match interval_field.data_type() {
        DataType::Duration(TimeUnit::Nanosecond) => 9,
        DataType::Duration(TimeUnit::Second) => 0,
        DataType::Duration(TimeUnit::Millisecond) | DataType::Interval(IntervalUnit::DayTime) => {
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
    Ok(time_p.max(iv_p).min(9))
}

enum DayTimeNanosView<'a> {
    Null,
    Second(&'a PrimitiveArray<DurationSecondType>),
    Millisecond(&'a PrimitiveArray<DurationMillisecondType>),
    Microsecond(&'a PrimitiveArray<DurationMicrosecondType>),
    Nanosecond(&'a PrimitiveArray<DurationNanosecondType>),
    DayTime(&'a PrimitiveArray<IntervalDayTimeType>),
}

impl<'a> DayTimeNanosView<'a> {
    fn try_from_array(array: &'a ArrayRef) -> Result<Self> {
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Duration(TimeUnit::Second) => array
                .as_primitive_opt::<DurationSecondType>()
                .map(Self::Second)
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Second) array")),
            DataType::Duration(TimeUnit::Millisecond) => array
                .as_primitive_opt::<DurationMillisecondType>()
                .map(Self::Millisecond)
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Millisecond) array")),
            DataType::Duration(TimeUnit::Microsecond) => array
                .as_primitive_opt::<DurationMicrosecondType>()
                .map(Self::Microsecond)
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Microsecond) array")),
            DataType::Duration(TimeUnit::Nanosecond) => array
                .as_primitive_opt::<DurationNanosecondType>()
                .map(Self::Nanosecond)
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Nanosecond) array")),
            DataType::Interval(IntervalUnit::DayTime) => array
                .as_primitive_opt::<IntervalDayTimeType>()
                .map(Self::DayTime)
                .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime) array")),
            other => exec_err!("expected DAY-TIME interval array, got {other}"),
        }
    }

    #[inline]
    fn nanos_and_neg_ovf(&self, idx: usize) -> Option<(i128, bool)> {
        match self {
            Self::Null => None,
            Self::Second(a) => (idx < a.len() && a.is_valid(idx)).then(|| {
                let v = a.value(idx);
                (i128::from(v) * i128::from(NANOS_PER_SECOND), v == i64::MIN)
            }),
            Self::Millisecond(a) => (idx < a.len() && a.is_valid(idx)).then(|| {
                let v = a.value(idx);
                (i128::from(v) * i128::from(NANOS_PER_MILLI), v == i64::MIN)
            }),
            Self::Microsecond(a) => (idx < a.len() && a.is_valid(idx)).then(|| {
                let v = a.value(idx);
                (i128::from(v) * i128::from(NANOS_PER_MICRO), v == i64::MIN)
            }),
            Self::Nanosecond(a) => (idx < a.len() && a.is_valid(idx)).then(|| {
                let v = a.value(idx);
                (i128::from(v), v == i64::MIN)
            }),
            Self::DayTime(a) => (idx < a.len() && a.is_valid(idx)).then(|| {
                let v = a.value(idx);
                let ns = i128::from(v.days) * i128::from(NANOS_PER_DAY)
                    + i128::from(v.milliseconds) * i128::from(NANOS_PER_MILLI);
                (ns, v.days == i32::MIN || v.milliseconds == i32::MIN)
            }),
        }
    }
}

/// Spark `TIME + INTERVAL DAY TO SECOND` / `TIME - INTERVAL DAY TO SECOND` with pre-computed
/// output `target_precision` (`0..=9`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimeAddInterval {
    is_subtract: bool,
    is_try: bool,
    target_precision: u8,
    signature: Signature,
}

impl TimeAddInterval {
    pub fn new(is_subtract: bool, is_try: bool, target_precision: u8) -> Self {
        Self {
            is_subtract,
            is_try,
            target_precision: target_precision.min(9),
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn is_subtract(&self) -> bool {
        self.is_subtract
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn target_precision(&self) -> u8 {
        self.target_precision
    }
}

impl ScalarUDFImpl for TimeAddInterval {
    fn name(&self) -> &str {
        match (self.is_subtract, self.is_try) {
            (false, false) => "spark_time_add_interval",
            (false, true) => "spark_try_time_add_interval",
            (true, false) => "spark_time_sub_interval",
            (true, true) => "spark_try_time_sub_interval",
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
        let [_, _] = take_function_args(self.name(), args.arg_fields)?;
        let out_dt = time_data_type_for_precision(self.target_precision);
        let field =
            field_with_time_precision(Field::new(self.name(), out_dt, true), self.target_precision);
        Ok(Arc::new(field))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [l, r] = take_function_args(self.name(), arg_types)?;
        let iv_or_null = |dt: &DataType| {
            if dt.is_null() {
                DataType::Duration(TimeUnit::Microsecond)
            } else {
                dt.clone()
            }
        };
        if is_time_type(l) && (is_day_time_interval(r) || r.is_null()) {
            Ok(vec![l.clone(), iv_or_null(r)])
        } else if !self.is_subtract && is_time_type(r) && (is_day_time_interval(l) || l.is_null()) {
            Ok(vec![iv_or_null(l), r.clone()])
        } else {
            Err(unsupported_data_types_exec_err(
                self.name(),
                "(TIME, INTERVAL DAY TO SECOND)",
                arg_types,
            ))
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = take_function_args(self.name(), &args.args)?;
        let out_dt = time_data_type_for_precision(self.target_precision);
        if let Some(short) = short_circuit_empty_or_null(&args.args, args.number_rows, &out_dt)? {
            return Ok(short);
        }
        let (l_arr, r_arr, all_scalars) = expand_binary_arrays(left, right, args.number_rows)?;
        let (t_arr, iv_arr) = if is_time_type(l_arr.data_type()) {
            (&l_arr, &r_arr)
        } else if !self.is_subtract && is_time_type(r_arr.data_type()) {
            (&r_arr, &l_arr)
        } else {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "(TIME, INTERVAL DAY TO SECOND)",
                &[l_arr.data_type().clone(), r_arr.data_type().clone()],
            ));
        };

        let len = t_arr.len();
        let time_col = TimeCol::from_array(t_arr, self.name())?;
        let iv_view = DayTimeNanosView::try_from_array(iv_arr)?;
        let day_ns = i128::from(NANOS_PER_DAY);
        let mut results = Vec::with_capacity(len);
        for i in 0..len {
            let (Some(t_ns), Some((iv_ns, neg_ovf))) =
                (time_col.nanos_at(i)?, iv_view.nanos_and_neg_ovf(i))
            else {
                results.push(None);
                continue;
            };
            if self.is_subtract && neg_ovf {
                if self.is_try {
                    results.push(None);
                    continue;
                }
                return exec_err!(
                    "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval negation"
                );
            }
            let sum = i128::from(t_ns) + if self.is_subtract { -iv_ns } else { iv_ns };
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

        let out = finish_time_array_from_nanos(results, self.target_precision)?;
        wrap_columnar_output(out, all_scalars)
    }
}
