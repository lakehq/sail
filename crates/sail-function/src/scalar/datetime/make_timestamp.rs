// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Date32Builder, PrimitiveBuilder, new_empty_array};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Int32Type, TimeUnit, TimestampMicrosecondType,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_MINUTE, MICROS_PER_SECOND, NANOS_PER_MICRO, civil_to_micros_i128,
    days_from_civil,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone};

use crate::scalar::datetime::utils::common::{
    DateCol, StringArgAccessor, TimeCol, parse_spark_tz_cached, resolve_optional_spark_tz,
    short_circuit_empty_or_null, to_primitive_array, unpack_columnar_to_array,
    wrap_columnar_output,
};
use crate::scalar::string::utils::memo::StrMemo;

pub(crate) const MIN_SPARK_YEAR: i32 = 1;
pub(crate) const MAX_SPARK_YEAR: i32 = 9999;

const SECONDS_PRECISION: u8 = 16;
const SECONDS_SCALE: i8 = 6;

// ---------------------------------------------------------------------------
// Scalar-or-array lightweight primitive readers (zero broadcast allocs!)
// ---------------------------------------------------------------------------

enum Int32Arg {
    Scalar(Option<i32>),
    Array(arrow::array::Int32Array),
}

impl Int32Arg {
    fn from_columnar(
        col: &ColumnarValue,
        ansi_mode: bool,
        rows: usize,
        fn_name: &str,
    ) -> Result<Self> {
        match col {
            ColumnarValue::Scalar(ScalarValue::Int32(v)) => Ok(Self::Scalar(*v)),
            ColumnarValue::Scalar(s) if s.is_null() => Ok(Self::Scalar(None)),
            ColumnarValue::Scalar(s) => {
                let arr = unpack_columnar_to_array(&ColumnarValue::Scalar(s.clone()), 1)?;
                let casted = cast_with_options(
                    arr.as_ref(),
                    &DataType::Int32,
                    &CastOptions {
                        safe: !ansi_mode,
                        ..Default::default()
                    },
                )?;
                let p = to_primitive_array::<Int32Type>(&casted, "int", fn_name)?;
                Ok(Self::Scalar(p.iter().next().flatten()))
            }
            ColumnarValue::Array(_) => {
                let arr = unpack_columnar_to_array(col, rows)?;
                if *arr.data_type() == DataType::Int32 {
                    Ok(Self::Array(to_primitive_array::<Int32Type>(
                        &arr, "int", fn_name,
                    )?))
                } else {
                    let casted = cast_with_options(
                        arr.as_ref(),
                        &DataType::Int32,
                        &CastOptions {
                            safe: !ansi_mode,
                            ..Default::default()
                        },
                    )?;
                    Ok(Self::Array(to_primitive_array::<Int32Type>(
                        &casted, "int", fn_name,
                    )?))
                }
            }
        }
    }

    #[inline]
    fn value_at(&self, i: usize) -> Option<i32> {
        match self {
            Self::Scalar(v) => *v,
            Self::Array(a) => (i < a.len() && a.is_valid(i)).then(|| a.value(i)),
        }
    }
}

enum Dec128SecArg {
    Scalar(Option<i128>),
    Array(arrow::array::Decimal128Array),
}

impl Dec128SecArg {
    fn from_columnar(
        col: &ColumnarValue,
        ansi_mode: bool,
        rows: usize,
        fn_name: &str,
    ) -> Result<Self> {
        let target_dt = DataType::Decimal128(SECONDS_PRECISION, SECONDS_SCALE);
        match col {
            ColumnarValue::Scalar(ScalarValue::Decimal128(v, p, s))
                if *p <= SECONDS_PRECISION && *s == SECONDS_SCALE =>
            {
                Ok(Self::Scalar(*v))
            }
            ColumnarValue::Scalar(s) if s.is_null() => Ok(Self::Scalar(None)),
            ColumnarValue::Scalar(s) => {
                let arr = unpack_columnar_to_array(&ColumnarValue::Scalar(s.clone()), 1)?;
                let casted = cast_with_options(
                    arr.as_ref(),
                    &target_dt,
                    &CastOptions {
                        safe: !ansi_mode,
                        ..Default::default()
                    },
                )?;
                let p = to_primitive_array::<Decimal128Type>(&casted, "seconds", fn_name)?;
                Ok(Self::Scalar(p.iter().next().flatten()))
            }
            ColumnarValue::Array(_) => {
                let arr = unpack_columnar_to_array(col, rows)?;
                match arr.data_type() {
                    DataType::Decimal128(p, s)
                        if *p <= SECONDS_PRECISION && *s == SECONDS_SCALE =>
                    {
                        Ok(Self::Array(to_primitive_array::<Decimal128Type>(
                            &arr, "seconds", fn_name,
                        )?))
                    }
                    _ => {
                        let casted = cast_with_options(
                            arr.as_ref(),
                            &target_dt,
                            &CastOptions {
                                safe: !ansi_mode,
                                ..Default::default()
                            },
                        )?;
                        Ok(Self::Array(to_primitive_array::<Decimal128Type>(
                            &casted, "seconds", fn_name,
                        )?))
                    }
                }
            }
        }
    }

    #[inline]
    fn value_at(&self, i: usize) -> Option<i128> {
        match self {
            Self::Scalar(v) => *v,
            Self::Array(a) => (i < a.len() && a.is_valid(i)).then(|| a.value(i)),
        }
    }
}

// ---------------------------------------------------------------------------
// `MakeDate`: Spark `make_date(year, month, day)`
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeDate {
    ansi_mode: bool,
    signature: Signature,
}

impl MakeDate {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            ansi_mode,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for MakeDate {
    fn name(&self) -> &str {
        "make_date"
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
        if arg_types.len() != 3 {
            return exec_err!("`make_date` expects 3 arguments, got {}", arg_types.len());
        }
        Ok(vec![DataType::Int32, DataType::Int32, DataType::Int32])
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() != 3 {
            return exec_err!(
                "`make_date` expects 3 arguments, got {}",
                args.arg_fields.len()
            );
        }
        let nullable = !self.ansi_mode
            || args
                .arg_fields
                .iter()
                .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [y_arg, m_arg, d_arg] = args.args.as_slice() else {
            return exec_err!("`make_date` expects 3 arguments, got {}", args.args.len());
        };
        if let Some(short) =
            short_circuit_empty_or_null(&args.args, args.number_rows, &DataType::Date32)?
        {
            return Ok(short);
        }
        let all_scalars = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { args.number_rows };
        let years = Int32Arg::from_columnar(y_arg, self.ansi_mode, rows, self.name())?;
        let months = Int32Arg::from_columnar(m_arg, self.ansi_mode, rows, self.name())?;
        let days = Int32Arg::from_columnar(d_arg, self.ansi_mode, rows, self.name())?;

        let mut builder = Date32Builder::with_capacity(rows);
        for i in 0..rows {
            let (Some(year), Some(month), Some(day)) =
                (years.value_at(i), months.value_at(i), days.value_at(i))
            else {
                builder.append_null();
                continue;
            };
            let Some(epoch_days) = make_date_days(year, month, day, self.ansi_mode)? else {
                builder.append_null();
                continue;
            };
            let Ok(days_i32) = i32::try_from(epoch_days) else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: make_date({year}, {month}, {day}): int overflow."
                );
            };
            builder.append_value(days_i32);
        }
        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }
}

fn make_date_days(year: i32, month: i32, day: i32, ansi_mode: bool) -> Result<Option<i64>> {
    if !(MIN_SPARK_YEAR..=MAX_SPARK_YEAR).contains(&year) {
        return if ansi_mode {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for Year (valid values {MIN_SPARK_YEAR} - {MAX_SPARK_YEAR}): {year}"
            )
        } else {
            Ok(None)
        };
    }
    let Some(month_u8) = u8::try_from(month).ok().filter(|m| (1..=12).contains(m)) else {
        return if ansi_mode {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MonthOfYear (valid values 1 - 12): {month}"
            )
        } else {
            Ok(None)
        };
    };
    let Ok(day_u8) = u8::try_from(day) else {
        return if ansi_mode {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"
            )
        } else {
            Ok(None)
        };
    };
    match days_from_civil(i64::from(year), month_u8, day_u8) {
        Some(d) => Ok(Some(d)),
        None if ansi_mode => exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
        ),
        None => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// `MakeTimestamp`: Spark `make_timestamp*` / `try_make_timestamp*`
// ---------------------------------------------------------------------------

/// Spark-compatible `make_timestamp*` / `try_make_timestamp*` (1/2/3/6/7-arg).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTimestamp {
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    is_ltz: bool,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl MakeTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, ansi_mode: bool, is_try: bool) -> Self {
        let parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            timezone,
            parsed_timezone,
            is_ltz,
            ansi_mode,
            is_try,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
}

impl ScalarUDFImpl for MakeTimestamp {
    fn name(&self) -> &str {
        match (self.is_ltz, self.is_try) {
            (true, false) => "make_timestamp_ltz",
            (true, true) => "try_make_timestamp_ltz",
            (false, false) => "make_timestamp_ntz",
            (false, true) => "try_make_timestamp_ntz",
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
        let date_dt = |dt: &DataType| match dt {
            DataType::Date32 | DataType::Date64 => dt.clone(),
            _ => DataType::Date32,
        };
        let time_dt = |dt: &DataType| match dt {
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => dt.clone(),
            _ => DataType::Time64(TimeUnit::Microsecond),
        };
        let str_dt = |dt: &DataType| {
            if dt.is_string() {
                dt.clone()
            } else {
                DataType::Utf8
            }
        };
        match arg_types {
            [d] => Ok(vec![date_dt(d)]),
            [d, t] => Ok(vec![date_dt(d), time_dt(t)]),
            [d, t, z] => Ok(vec![date_dt(d), time_dt(t), str_dt(z)]),
            [_, _, _, _, _, _] => Ok(vec![
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Decimal128(SECONDS_PRECISION, SECONDS_SCALE),
            ]),
            [_, _, _, _, _, _, z] => Ok(vec![
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Decimal128(SECONDS_PRECISION, SECONDS_SCALE),
                str_dt(z),
            ]),
            _ => exec_err!(
                "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                self.name(),
                arg_types.len()
            ),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let any_nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        let nullable = match args.arg_fields.len() {
            2 if !self.is_ltz => true,
            1..=3 => any_nullable,
            6 | 7 => !(self.ansi_mode && !self.is_try) || any_nullable,
            n => {
                return exec_err!(
                    "`{}` expects 1, 2, 3, 6, or 7 arguments, got {n}",
                    self.name()
                );
            }
        };
        let dt = DataType::Timestamp(TimeUnit::Microsecond, self.is_ltz.then(|| Arc::from("UTC")));
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;
        if !matches!(args.len(), 1..=3 | 6 | 7) {
            return exec_err!(
                "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                self.name(),
                args.len()
            );
        }
        let out_dt =
            DataType::Timestamp(TimeUnit::Microsecond, self.is_ltz.then(|| Arc::from("UTC")));
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let default_tz = (self.is_ltz && !matches!(args.len(), 3 | 7))
            .then(|| {
                resolve_optional_spark_tz(
                    self.parsed_timezone,
                    self.timezone.as_deref(),
                    &config_options,
                )
            })
            .transpose()?;
        let mut tz_memo = StrMemo::<SparkTimeZone>::new();
        let mut local_span: Option<LocalSafeSpan> = None;
        let mut builder = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(eval_rows);

        match args.as_slice() {
            [date_arg, rest @ ..] if rest.len() <= 2 => {
                let is_scalar_date = matches!(date_arg, ColumnarValue::Scalar(_));
                let dates = DateCol::from_col(
                    date_arg,
                    if is_scalar_date { 1 } else { eval_rows },
                    self.name(),
                )?;
                let (times, is_scalar_time) = match rest.first() {
                    Some(t_arg) => {
                        let sc = matches!(t_arg, ColumnarValue::Scalar(_));
                        let arr = unpack_columnar_to_array(t_arg, if sc { 1 } else { eval_rows })?;
                        (Some(TimeCol::from_array(&arr, self.name())?), sc)
                    }
                    None => (None, true),
                };
                let tz_acc = rest
                    .get(1)
                    .map(|a| StringArgAccessor::try_from_columnar(a, eval_rows))
                    .transpose()?;
                let use_span = tz_acc.is_none();
                for i in 0..eval_rows {
                    let Some(days) = dates.days_at(if is_scalar_date { 0 } else { i }) else {
                        builder.append_null();
                        continue;
                    };
                    let time_us = match &times {
                        None => 0_i64,
                        Some(tc) => match tc.nanos_at(if is_scalar_time { 0 } else { i })? {
                            Some(ns) => ns.div_euclid(NANOS_PER_MICRO),
                            None => {
                                builder.append_null();
                                continue;
                            }
                        },
                    };
                    let Some(row_tz) =
                        resolve_row_tz(tz_acc.as_ref(), default_tz, i, &mut tz_memo)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let local_us =
                        i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(time_us);
                    append_local_micros(
                        &mut builder,
                        local_us,
                        row_tz,
                        self.is_ltz,
                        !self.is_ltz && self.is_try,
                        use_span.then_some(&mut local_span),
                    )?;
                }
            }
            [y_arg, m_arg, d_arg, h_arg, min_arg, sec_arg, rest @ ..] if rest.len() <= 1 => {
                let fail_on_error = self.ansi_mode && !self.is_try;
                let years = Int32Arg::from_columnar(y_arg, self.ansi_mode, eval_rows, self.name())?;
                let months =
                    Int32Arg::from_columnar(m_arg, self.ansi_mode, eval_rows, self.name())?;
                let days = Int32Arg::from_columnar(d_arg, self.ansi_mode, eval_rows, self.name())?;
                let hours = Int32Arg::from_columnar(h_arg, self.ansi_mode, eval_rows, self.name())?;
                let mins =
                    Int32Arg::from_columnar(min_arg, self.ansi_mode, eval_rows, self.name())?;
                let secs =
                    Dec128SecArg::from_columnar(sec_arg, self.ansi_mode, eval_rows, self.name())?;
                let tz_acc = rest
                    .first()
                    .map(|a| StringArgAccessor::try_from_columnar(a, eval_rows))
                    .transpose()?;
                let use_span = tz_acc.is_none();
                for i in 0..eval_rows {
                    let (Some(y), Some(m), Some(d), Some(h), Some(mi), Some(s)) = (
                        years.value_at(i),
                        months.value_at(i),
                        days.value_at(i),
                        hours.value_at(i),
                        mins.value_at(i),
                        secs.value_at(i),
                    ) else {
                        builder.append_null();
                        continue;
                    };
                    // Validate explicit tz BEFORE calendar field bounds (even when `!is_ltz`).
                    let Some(row_tz) =
                        resolve_row_tz(tz_acc.as_ref(), default_tz, i, &mut tz_memo)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let Some(local_us) =
                        components_to_local_micros_i128(y, m, d, h, mi, s, fail_on_error)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    append_local_micros(
                        &mut builder,
                        local_us,
                        row_tz,
                        self.is_ltz,
                        false,
                        use_span.then_some(&mut local_span),
                    )?;
                }
            }
            _ => {
                return exec_err!(
                    "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                    self.name(),
                    args.len()
                );
            }
        }

        let arr = builder.finish();
        let out: ArrayRef = if self.is_ltz {
            Arc::new(arr.with_timezone("UTC"))
        } else {
            Arc::new(arr)
        };
        wrap_columnar_output(out, all_scalars)
    }
}

/// Returns `Ok(None)` when an explicit timezone column value is NULL on row `i`.
fn resolve_row_tz<'a>(
    tz_acc: Option<&'a StringArgAccessor>,
    default_tz: Option<SparkTimeZone>,
    row: usize,
    tz_memo: &mut StrMemo<'a, SparkTimeZone>,
) -> Result<Option<Option<SparkTimeZone>>> {
    match tz_acc {
        Some(acc) => match acc.value_at(row) {
            Some(tz_str) => Ok(Some(Some(parse_spark_tz_cached(tz_memo, tz_str)?))),
            None => Ok(None),
        },
        None => Ok(Some(default_tz)),
    }
}

fn append_local_micros(
    builder: &mut PrimitiveBuilder<TimestampMicrosecondType>,
    local_micros: i128,
    row_tz: Option<SparkTimeZone>,
    is_ltz: bool,
    null_on_overflow: bool,
    local_span: Option<&mut Option<LocalSafeSpan>>,
) -> Result<()> {
    let out = if is_ltz {
        let Some(tz) = row_tz else {
            return internal_err!("missing timezone for LTZ MakeTimestamp");
        };
        match (i64::try_from(local_micros), local_span) {
            (Ok(local_i64), Some(span)) => {
                tz.local_to_utc_ticks_with_span(local_i64, TimeUnit::Microsecond, span)
            }
            _ => tz.local_to_utc_micros_i128(local_micros),
        }
    } else {
        i64::try_from(local_micros).ok()
    };
    match out {
        Some(v) => builder.append_value(v),
        None if null_on_overflow => builder.append_null(),
        None => {
            return exec_err!("[DATETIME_OVERFLOW] Datetime operation overflow: long overflow.");
        }
    }
    Ok(())
}

fn check_u8(
    val: i32,
    lo: i32,
    hi: i32,
    field: &str,
    range: &str,
    fail: bool,
) -> Result<Option<u8>> {
    if (lo..=hi).contains(&val) {
        Ok(u8::try_from(val).ok())
    } else if fail {
        exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for {field} (valid values {range}): {val}"
        )
    } else {
        Ok(None)
    }
}

fn components_to_local_micros_i128(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec_unscaled: i128,
    fail: bool,
) -> Result<Option<i128>> {
    let scale = i128::from(MICROS_PER_SECOND);
    let (full_secs, micros) = (
        sec_unscaled.div_euclid(scale),
        sec_unscaled.rem_euclid(scale),
    );
    if full_secs == 60 && micros != 0 {
        return if fail {
            let formatted =
                ScalarValue::Decimal128(Some(sec_unscaled), SECONDS_PRECISION, SECONDS_SCALE);
            exec_err!(
                "[INVALID_FRACTION_OF_SECOND] The fraction of sec must be zero. Valid range is [0, 60]. Got: {formatted}."
            )
        } else {
            Ok(None)
        };
    }
    if !(MIN_SPARK_YEAR..=MAX_SPARK_YEAR).contains(&year) {
        return if fail {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for Year (valid values {MIN_SPARK_YEAR} - {MAX_SPARK_YEAR}): {year}"
            )
        } else {
            Ok(None)
        };
    }
    let Some(m) = check_u8(month, 1, 12, "MonthOfYear", "1 - 12", fail)? else {
        return Ok(None);
    };
    let Some(d) = check_u8(day, 1, 31, "DayOfMonth", "1 - 28/31", fail)? else {
        return Ok(None);
    };
    let Some(h) = check_u8(hour, 0, 23, "HourOfDay", "0 - 23", fail)? else {
        return Ok(None);
    };
    let Some(mi) = check_u8(min, 0, 59, "MinuteOfHour", "0 - 59", fail)? else {
        return Ok(None);
    };
    if !(0..=60).contains(&full_secs) {
        return if fail {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for SecondOfMinute (valid values 0 - 59): {full_secs}"
            )
        } else {
            Ok(None)
        };
    }
    let invalid_date = || {
        if fail {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
            )
        } else {
            Ok(None)
        }
    };
    if full_secs == 60 {
        return match civil_to_micros_i128(i64::from(year), m, d, h, mi, 0, 0) {
            Some(base) => Ok(base.checked_add(i128::from(MICROS_PER_MINUTE))),
            None => invalid_date(),
        };
    }
    match civil_to_micros_i128(
        i64::from(year),
        m,
        d,
        h,
        mi,
        u8::try_from(full_secs).unwrap_or(0),
        u32::try_from(micros).unwrap_or(0),
    ) {
        Some(us) => Ok(Some(us)),
        None => invalid_date(),
    }
}
