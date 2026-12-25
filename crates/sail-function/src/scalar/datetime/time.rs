// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, PrimitiveBuilder,
    Time64MicrosecondBuilder, new_null_array,
};
use arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, IntervalDayTimeType, IntervalUnit, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND, ticks_per_second,
};
use sail_common::datetime::parse::parse_time_nanoseconds;
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata};
use sail_common_datafusion::array::encoding::{invoke_lifted_columnar, unpack_encoded_scalar_ref};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    field_spark_interval_metadata, field_time_precision, field_with_time_precision,
    time_data_type_for_precision,
};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, TimeCol, expand_binary_arrays, scalar_str_ref, short_circuit_empty_or_null,
    time_tick_i64, with_time_array, wrap_columnar_output,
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

/// Spark-compatible `to_time` / `try_to_time` (`Time::new(is_try)`).
/// Per Apache Spark `timeExpressions.scala:124`, `to_time` always throws `[CANNOT_PARSE_TIME]` on
/// malformed input even in legacy mode unless `is_try == true`.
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

fn parse_time_with_compiled(
    value: &str,
    pattern: &str,
    fmt: Option<&DateTimeFormat>,
    is_try: bool,
) -> Result<Option<i64>> {
    let Some(format) = fmt else {
        return Ok(None);
    };
    if is_try {
        // K1: zero-alloc parse failure in `try_to_time`.
        return Ok(format
            .parse_wide_opt(value)
            .map(|parsed| parsed.to_time_nanos().div_euclid(NANOS_PER_MICRO)));
    }
    match format.parse_wide(value) {
        Ok(parsed) => Ok(Some(parsed.to_time_nanos().div_euclid(NANOS_PER_MICRO))),
        Err(_) => exec_err!(
            "[CANNOT_PARSE_TIME] The input string '{value}' cannot be parsed to a TIME value because it does not match to the datetime format '{pattern}'."
        ),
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
        let first_coerced = match unwrap_dictionary_and_ree(first) {
            dt if dt.is_string() => first.clone(),
            DataType::Null => DataType::Utf8,
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The first parameter requires the \"STRING\" type, however got \"{first}\".",
                    self.name()
                );
            }
        };
        let mut coerced = vec![first_coerced];
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                dt if dt.is_string() => coerced.push(format.clone()),
                DataType::Null => coerced.push(DataType::Utf8),
                _ => {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The second parameter requires the \"STRING\" type, however got \"{format}\".",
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
        if !matches!(args.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        for (idx, a) in args.iter().enumerate() {
            let dt = a.data_type();
            let raw = unwrap_dictionary_and_ree(&dt);
            if !raw.is_string() && !raw.is_null() {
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

        let is_try = self.is_try;
        match args.as_slice() {
            [val_arg] => invoke_lifted_columnar(val_arg, number_rows, |arr| {
                if arr.data_type() == &DataType::Null || arr.null_count() == arr.len() {
                    return Ok(new_null_array(&out_dt, arr.len()));
                }
                let val_acc = StringArgAccessor::try_from_array(arr)?;
                let mut b = Time64MicrosecondBuilder::with_capacity(val_acc.len());
                for i in 0..val_acc.len() {
                    match val_acc.value_at(i) {
                        None => b.append_null(),
                        Some(s) => match parse_time_nanoseconds(s) {
                            Some(ns) => b.append_value(ns.div_euclid(NANOS_PER_MICRO)),
                            None if is_try => b.append_null(),
                            None => {
                                return exec_err!(
                                    "[CANNOT_PARSE_TIME] The input string '{s}' cannot be parsed to a TIME value because it does not match to the datetime format '{DEFAULT_TIME_PATTERN}'."
                                );
                            }
                        },
                    }
                }
                Ok(Arc::new(b.finish()))
            }),
            [val_arg, ColumnarValue::Scalar(fmt_sv)] => {
                let Some(pat) = scalar_str_ref(fmt_sv)? else {
                    return Ok(if matches!(val_arg, ColumnarValue::Scalar(_)) {
                        ColumnarValue::Scalar(ScalarValue::Time64Microsecond(None))
                    } else {
                        ColumnarValue::Array(new_null_array(&out_dt, number_rows))
                    });
                };
                let compiled_opt = match DateTimeFormat::for_parsing_cached(pat) {
                    Ok(f) => Some(f),
                    Err(_) if is_try => None,
                    Err(e) => return Err(e),
                };
                if compiled_opt.is_none() {
                    return Ok(if matches!(val_arg, ColumnarValue::Scalar(_)) {
                        ColumnarValue::Scalar(ScalarValue::Time64Microsecond(None))
                    } else {
                        ColumnarValue::Array(new_null_array(&out_dt, number_rows))
                    });
                }
                invoke_lifted_columnar(val_arg, number_rows, |arr| {
                    if arr.data_type() == &DataType::Null || arr.null_count() == arr.len() {
                        return Ok(new_null_array(&out_dt, arr.len()));
                    }
                    let val_acc = StringArgAccessor::try_from_array(arr)?;
                    let mut b = Time64MicrosecondBuilder::with_capacity(val_acc.len());
                    for i in 0..val_acc.len() {
                        match val_acc.value_at(i) {
                            None => b.append_null(),
                            Some(value) => b.append_option(parse_time_with_compiled(
                                value,
                                pat,
                                compiled_opt.as_deref(),
                                is_try,
                            )?),
                        }
                    }
                    Ok(Arc::new(b.finish()))
                })
            }
            [val_arg, fmt_arg] => {
                let all_scalars = matches!(
                    (val_arg, fmt_arg),
                    (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
                );
                let rows = if all_scalars { 1 } else { number_rows };
                let val_acc = StringArgAccessor::try_from_columnar(val_arg, rows)?;
                let fmt_acc = StringArgAccessor::try_from_columnar(fmt_arg, rows)?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "{}: value array length ({}) does not match format array length ({})",
                        self.name(),
                        val_acc.len(),
                        fmt_acc.len()
                    );
                }
                let mut fmt_memo = StrMemo::<Option<Arc<DateTimeFormat>>>::new();
                let mut b = Time64MicrosecondBuilder::with_capacity(val_acc.len());
                for i in 0..val_acc.len() {
                    let (Some(value), Some(pattern)) = (val_acc.value_at(i), fmt_acc.value_at(i))
                    else {
                        b.append_null();
                        continue;
                    };
                    let compiled_opt = fmt_memo.get_or_try_insert_ref(pattern, |pat| {
                        match DateTimeFormat::for_parsing_cached(pat) {
                            Ok(f) => Ok(Some(f)),
                            Err(_) if is_try => Ok(None),
                            Err(e) => Err(e),
                        }
                    })?;
                    b.append_option(parse_time_with_compiled(
                        value,
                        pattern,
                        compiled_opt.as_deref(),
                        is_try,
                    )?);
                }
                wrap_columnar_output(Arc::new(b.finish()), all_scalars)
            }
            other => Err(invalid_arg_count_exec_err(self.name(), (1, 2), other.len())),
        }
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
    let iv_p = match unwrap_dictionary_and_ree(interval_field.data_type()) {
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

#[inline]
fn scalar_day_time_nanos(scalar: &ScalarValue) -> Result<Option<(i128, bool)>> {
    match unpack_encoded_scalar_ref(scalar) {
        ScalarValue::Null
        | ScalarValue::DurationSecond(None)
        | ScalarValue::DurationMillisecond(None)
        | ScalarValue::DurationMicrosecond(None)
        | ScalarValue::DurationNanosecond(None)
        | ScalarValue::IntervalDayTime(None) => Ok(None),
        ScalarValue::DurationSecond(Some(v)) => Ok(Some((
            i128::from(*v) * i128::from(NANOS_PER_SECOND),
            *v == i64::MIN,
        ))),
        ScalarValue::DurationMillisecond(Some(v)) => Ok(Some((
            i128::from(*v) * i128::from(NANOS_PER_MILLI),
            *v == i64::MIN,
        ))),
        ScalarValue::DurationMicrosecond(Some(v)) => Ok(Some((
            i128::from(*v) * i128::from(NANOS_PER_MICRO),
            *v == i64::MIN,
        ))),
        ScalarValue::DurationNanosecond(Some(v)) => Ok(Some((i128::from(*v), *v == i64::MIN))),
        ScalarValue::IntervalDayTime(Some(v)) => {
            let ns = i128::from(v.days) * i128::from(NANOS_PER_DAY)
                + i128::from(v.milliseconds) * i128::from(NANOS_PER_MILLI);
            Ok(Some((ns, v.days == i32::MIN || v.milliseconds == i32::MIN)))
        }
        other => exec_err!("expected DAY-TIME interval scalar, got {other}"),
    }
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

/// Evaluates `TIME(p)` tick quantization and bounds check directly into a 2-tier `Time64` tick
/// (`0..=6` -> `Time64(Microsecond)`, `7..=9` -> `Time64(Nanosecond)` — `K6` zero `Vec<Option<i64>>`).
#[inline]
fn eval_time_add_tick(
    t_ns: i64,
    iv_ns: i128,
    neg_ovf: bool,
    is_subtract: bool,
    is_try: bool,
    precision: u8,
    scale_div: i64,
) -> Result<Option<i64>> {
    if is_subtract && neg_ovf {
        if is_try {
            return Ok(None);
        }
        return exec_err!(
            "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval negation"
        );
    }
    let sum = i128::from(t_ns) + if is_subtract { -iv_ns } else { iv_ns };
    if !(0..i128::from(NANOS_PER_DAY)).contains(&sum) {
        if is_try {
            return Ok(None);
        }
        return exec_err!(
            "[DATETIME_OVERFLOW] Time overflow: result is outside [00:00:00, 24:00:00)"
        );
    }
    let quantized_ns = truncate_nanos(sum as i64, precision);
    Ok(Some(if scale_div == 1 {
        quantized_ns
    } else {
        quantized_ns.div_euclid(scale_div)
    }))
}

fn eval_scalar_interval_on_time_typed<Out: ArrowPrimitiveType<Native = i64>>(
    t_arr: &ArrayRef,
    iv_ns: i128,
    neg_ovf: bool,
    is_subtract: bool,
    is_try: bool,
    precision: u8,
    scale_div: i64,
) -> Result<ArrayRef> {
    if t_arr.data_type() == &DataType::Null || t_arr.null_count() == t_arr.len() {
        return Ok(new_null_array(&Out::DATA_TYPE, t_arr.len()));
    }
    with_time_array!(t_arr, |_T, arr, unit| {
        let npt = NANOS_PER_SECOND / ticks_per_second(unit);
        if !is_try {
            let out: PrimitiveArray<Out> = arr.try_unary(|raw| {
                let raw_i64 = time_tick_i64(raw);
                let Some(t_ns) = raw_i64
                    .checked_mul(npt)
                    .filter(|&v| (0..NANOS_PER_DAY).contains(&v))
                else {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] TIME value out of valid range [0, 1 day)"
                    );
                };
                match eval_time_add_tick(
                    t_ns,
                    iv_ns,
                    neg_ovf,
                    is_subtract,
                    false,
                    precision,
                    scale_div,
                )? {
                    Some(tick) => Ok(tick),
                    None => internal_err!("strict TimeAddInterval returned None without error"),
                }
            })?;
            return Ok(Arc::new(out) as ArrayRef);
        }

        let mut b = PrimitiveBuilder::<Out>::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                b.append_null();
                continue;
            }
            let raw_i64 = time_tick_i64(arr.value(i));
            let Some(t_ns) = raw_i64
                .checked_mul(npt)
                .filter(|&v| (0..NANOS_PER_DAY).contains(&v))
            else {
                return exec_err!("[DATETIME_OVERFLOW] TIME value out of valid range [0, 1 day)");
            };
            b.append_option(eval_time_add_tick(
                t_ns,
                iv_ns,
                neg_ovf,
                is_subtract,
                true,
                precision,
                scale_div,
            )?);
        }
        Ok(Arc::new(b.finish()) as ArrayRef)
    })
}

fn eval_dynamic_time_add_typed<Out: ArrowPrimitiveType<Native = i64>>(
    time_col: &TimeCol,
    iv_view: &DayTimeNanosView<'_>,
    len: usize,
    is_subtract: bool,
    is_try: bool,
    precision: u8,
    scale_div: i64,
) -> Result<ArrayRef> {
    let mut b = PrimitiveBuilder::<Out>::with_capacity(len);
    for i in 0..len {
        let (Some(t_ns), Some((iv_ns, neg_ovf))) =
            (time_col.nanos_at(i)?, iv_view.nanos_and_neg_ovf(i))
        else {
            b.append_null();
            continue;
        };
        b.append_option(eval_time_add_tick(
            t_ns,
            iv_ns,
            neg_ovf,
            is_subtract,
            is_try,
            precision,
            scale_div,
        )?);
    }
    Ok(Arc::new(b.finish()))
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
        let l_raw = unwrap_dictionary_and_ree(l);
        let r_raw = unwrap_dictionary_and_ree(r);
        let iv_or_null = |outer: &DataType, raw: &DataType| {
            if raw.is_null() {
                DataType::Duration(TimeUnit::Microsecond)
            } else {
                outer.clone()
            }
        };
        if is_time_type(l_raw) && (is_day_time_interval(r_raw) || r_raw.is_null()) {
            Ok(vec![l.clone(), iv_or_null(r, r_raw)])
        } else if !self.is_subtract
            && is_time_type(r_raw)
            && (is_day_time_interval(l_raw) || l_raw.is_null())
        {
            Ok(vec![iv_or_null(l, l_raw), r.clone()])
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

        let left_dt = left.data_type();
        let right_dt = right.data_type();
        let (time_arg, iv_arg) = if is_time_type(unwrap_dictionary_and_ree(&left_dt)) {
            (left, right)
        } else if !self.is_subtract && is_time_type(unwrap_dictionary_and_ree(&right_dt)) {
            (right, left)
        } else {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "(TIME, INTERVAL DAY TO SECOND)",
                &[left_dt, right_dt],
            ));
        };

        let p = self.target_precision.min(9);
        // K3 + K6: When the interval operand is a constant scalar, lift `time_arg` directly in
        // O(|dict|) / O(|runs|) using `PrimitiveArray::try_unary` into 2-tier `Time64`.
        if let ColumnarValue::Scalar(iv_sv) = iv_arg {
            let Some((iv_ns, neg_ovf)) = scalar_day_time_nanos(iv_sv)? else {
                return Ok(if matches!(time_arg, ColumnarValue::Scalar(_)) {
                    ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
                } else {
                    ColumnarValue::Array(new_null_array(&out_dt, args.number_rows))
                });
            };
            return invoke_lifted_columnar(time_arg, args.number_rows, |t_arr| {
                if p <= 6 {
                    eval_scalar_interval_on_time_typed::<Time64MicrosecondType>(
                        t_arr,
                        iv_ns,
                        neg_ovf,
                        self.is_subtract,
                        self.is_try,
                        p,
                        NANOS_PER_MICRO,
                    )
                } else {
                    eval_scalar_interval_on_time_typed::<Time64NanosecondType>(
                        t_arr,
                        iv_ns,
                        neg_ovf,
                        self.is_subtract,
                        self.is_try,
                        p,
                        1,
                    )
                }
            });
        }

        let (t_arr, iv_arr, all_scalars) =
            expand_binary_arrays(time_arg, iv_arg, args.number_rows)?;
        let len = t_arr.len();
        let time_col = TimeCol::from_array(&t_arr, self.name())?;
        let iv_view = DayTimeNanosView::try_from_array(&iv_arr)?;
        let out = if p <= 6 {
            eval_dynamic_time_add_typed::<Time64MicrosecondType>(
                &time_col,
                &iv_view,
                len,
                self.is_subtract,
                self.is_try,
                p,
                NANOS_PER_MICRO,
            )?
        } else {
            eval_dynamic_time_add_typed::<Time64NanosecondType>(
                &time_col,
                &iv_view,
                len,
                self.is_subtract,
                self.is_try,
                p,
                1,
            )?
        };
        wrap_columnar_output(out, all_scalars)
    }
}
