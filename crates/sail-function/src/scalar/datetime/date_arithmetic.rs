// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Int32Array, PrimitiveArray,
    PrimitiveBuilder, StringBuilder, new_empty_array, new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Float64Type, Int32Type, Int64Type, TimeUnit,
};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_DAY, NANOS_PER_SECOND, add_months_civil,
    civil_from_days, civil_from_days_i128, date32_from_civil, days_in_month, iso_week_of_year,
    iso_weekday_zero_monday, ticks_per_second,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_ansi_mode;

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, is_valid_spark_timezone_const, timestamp_ticks_and_nulls,
    to_primitive_array, unpack_array_if_encoded,
};

const SECONDS_IN_31_DAY_MONTH: f64 = (31 * 86_400) as f64;
const WEEKDAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

#[inline]
fn resolve_tz(parsed: Option<SparkTimeZone>, raw: &str) -> Result<SparkTimeZone> {
    match parsed {
        Some(tz) => Ok(tz),
        None => is_valid_spark_timezone_const(raw),
    }
}

#[inline]
fn wrap_out(array: ArrayRef, all_scalars: bool) -> Result<ColumnarValue> {
    if all_scalars {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            array.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

#[inline]
fn any_nullable(fields: &[FieldRef]) -> bool {
    fields.iter().any(|f| {
        f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
    })
}

struct TsView<'a> {
    vals: &'a [i64],
    nulls: Option<&'a NullBuffer>,
    unit: TimeUnit,
    is_ltz: bool,
}

impl<'a> TsView<'a> {
    fn from_array(array: &'a ArrayRef, fn_name: &str) -> Result<Option<Self>> {
        match array.data_type() {
            DataType::Null => Ok(None),
            DataType::Timestamp(_, tz) => {
                let (vals, nulls, unit) = timestamp_ticks_and_nulls(array)?;
                Ok(Some(Self {
                    vals,
                    nulls,
                    unit,
                    is_ltz: tz.is_some(),
                }))
            }
            other => exec_err!("`{fn_name}` expects TIMESTAMP argument, got {other}"),
        }
    }

    #[inline]
    fn tick_at(&self, idx: usize) -> Option<i64> {
        (!self.nulls.is_some_and(|n| n.is_null(idx)))
            .then(|| self.vals.get(idx).copied())
            .flatten()
    }

    #[inline]
    fn local_nanos_at(
        &self,
        idx: usize,
        tz: &SparkTimeZone,
        span: &mut Option<UtcSpan>,
    ) -> Option<i128> {
        let ticks = self.tick_at(idx)?;
        let raw = i128::from(ticks) * i128::from(NANOS_PER_SECOND / ticks_per_second(self.unit));
        let off = if self.is_ltz {
            tz.offset_secs_at_utc_ticks_with_span(ticks, self.unit, span)
        } else {
            0
        };
        Some(raw + i128::from(off) * i128::from(NANOS_PER_SECOND))
    }

    #[inline]
    fn utc_and_off_us(
        &self,
        idx: usize,
        tz: &SparkTimeZone,
        span: &mut Option<UtcSpan>,
    ) -> Option<(i128, i32)> {
        let ticks = self.tick_at(idx)?;
        let raw_us = match self.unit {
            TimeUnit::Second => i128::from(ticks) * 1_000_000,
            TimeUnit::Millisecond => i128::from(ticks) * 1_000,
            TimeUnit::Microsecond => i128::from(ticks),
            TimeUnit::Nanosecond => i128::from(ticks).div_euclid(1_000),
        };
        let off = if self.is_ltz {
            tz.offset_secs_at_utc_ticks_with_span(ticks, self.unit, span)
        } else {
            0
        };
        Some((raw_us, off))
    }
}

enum DateCol {
    Null,
    Date32(PrimitiveArray<Date32Type>),
    Date64(PrimitiveArray<Date64Type>),
}

impl DateCol {
    fn from_col(col: &ColumnarValue, rows: usize, fn_name: &str) -> Result<Self> {
        let array = unpack_array_if_encoded(&col.to_array(rows)?)?;
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Date32 => Ok(Self::Date32(to_primitive_array(&array, "date", fn_name)?)),
            DataType::Date64 => Ok(Self::Date64(to_primitive_array(&array, "date", fn_name)?)),
            other => exec_err!("`{fn_name}` expects DATE argument, got {other}"),
        }
    }

    #[inline]
    fn days_at(&self, idx: usize) -> Option<i64> {
        match self {
            Self::Null => None,
            Self::Date32(a) => (idx < a.len() && a.is_valid(idx)).then(|| i64::from(a.value(idx))),
            Self::Date64(a) => {
                (idx < a.len() && a.is_valid(idx)).then(|| a.value(idx).div_euclid(MILLIS_PER_DAY))
            }
        }
    }
}

fn cast_arg_to_int32(col: &ColumnarValue, ansi_mode: bool, rows: usize) -> Result<Int32Array> {
    if unwrap_dictionary_and_ree(&col.data_type()).is_string() {
        let acc = StringArgAccessor::try_from_columnar(col, rows)?;
        let mut b = PrimitiveBuilder::<Int32Type>::with_capacity(rows);
        for i in 0..rows {
            let Some(s) = acc.value_at(i) else {
                b.append_null();
                continue;
            };
            if ansi_mode {
                let v = s
                    .trim_matches(|c: char| c <= ' ' || c == '\x7f')
                    .parse::<i32>()
                    .map_err(|_| {
                        exec_datafusion_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"INT\" because it is malformed."
                        )
                    })?;
                b.append_value(v);
            } else {
                b.append_option(
                    parse_spark_legacy_string_to_i64(s).and_then(|v| i32::try_from(v).ok()),
                );
            }
        }
        return Ok(b.finish());
    }
    let unpacked = unpack_array_if_encoded(&col.to_array(rows)?)?;
    if unpacked.data_type() == &DataType::Null {
        return Ok(Int32Array::new_null(rows));
    }
    if !unpacked.data_type().is_numeric() {
        return exec_err!("Unsupported INT parameter type: {}", unpacked.data_type());
    }
    let casted = cast_with_options(
        unpacked.as_ref(),
        &DataType::Int32,
        &CastOptions {
            safe: !ansi_mode,
            ..Default::default()
        },
    )
    .map_err(|e| {
        exec_datafusion_err!(
            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Cannot cast {} to INT: {e}",
            unpacked.data_type()
        )
    })?;
    to_primitive_array::<Int32Type>(&casted, "delta", "date_arithmetic")
}

fn extract_boolean_arg(col: &ColumnarValue, ansi_mode: bool, rows: usize) -> Result<BooleanArray> {
    if unwrap_dictionary_and_ree(&col.data_type()).is_string() {
        let acc = StringArgAccessor::try_from_columnar(col, rows)?;
        let mut b = BooleanBuilder::with_capacity(rows);
        for i in 0..rows {
            let Some(s) = acc.value_at(i) else {
                b.append_null();
                continue;
            };
            let t = s.trim();
            if ["t", "true", "y", "yes", "1"]
                .iter()
                .any(|k| t.eq_ignore_ascii_case(k))
            {
                b.append_value(true);
            } else if ["f", "false", "n", "no", "0"]
                .iter()
                .any(|k| t.eq_ignore_ascii_case(k))
            {
                b.append_value(false);
            } else if ansi_mode {
                return exec_err!(
                    "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"BOOLEAN\" because it is malformed."
                );
            } else {
                b.append_null();
            }
        }
        return Ok(b.finish());
    }
    let unpacked = unpack_array_if_encoded(&col.to_array(rows)?)?;
    match unpacked.data_type() {
        DataType::Null => Ok(BooleanArray::new_null(rows)),
        DataType::Boolean => unpacked
            .as_boolean_opt()
            .cloned()
            .ok_or_else(|| exec_datafusion_err!("expected BooleanArray for `months_between`")),
        other => exec_err!("`months_between` roundOff must be BOOLEAN, got {other}"),
    }
}

// ---------------------------------------------------------------------------
// `timestampdiff(unit, start, end)`
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiffUnit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl DiffUnit {
    fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let norm = trimmed
            .get(..8)
            .filter(|p| p.eq_ignore_ascii_case("SQL_TSI_"))
            .and_then(|_| trimmed.get(8..))
            .unwrap_or(trimmed);
        const UNITS: [(&str, DiffUnit); 11] = [
            ("MICROSECOND", DiffUnit::Microsecond),
            ("FRAC_SECOND", DiffUnit::Microsecond),
            ("MILLISECOND", DiffUnit::Millisecond),
            ("SECOND", DiffUnit::Second),
            ("MINUTE", DiffUnit::Minute),
            ("HOUR", DiffUnit::Hour),
            ("DAY", DiffUnit::Day),
            ("WEEK", DiffUnit::Week),
            ("MONTH", DiffUnit::Month),
            ("QUARTER", DiffUnit::Quarter),
            ("YEAR", DiffUnit::Year),
        ];
        UNITS
            .iter()
            .find_map(|&(k, u)| norm.eq_ignore_ascii_case(k).then_some(u))
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `TIMESTAMPDIFF` is invalid: expects one of [MICROSECOND, MILLISECOND, SECOND, MINUTE, HOUR, DAY, WEEK, MONTH, QUARTER, YEAR], but got \"{raw}\"."
                )
            })
    }

    fn compute(self, s_ns: i128, e_ns: i128) -> Result<i64> {
        let day_ns = i128::from(NANOS_PER_DAY);
        let q = match self {
            Self::Microsecond => (e_ns - s_ns) / 1_000,
            Self::Millisecond => (e_ns - s_ns) / 1_000_000,
            Self::Second => (e_ns - s_ns) / 1_000_000_000,
            Self::Minute => (e_ns - s_ns) / 60_000_000_000,
            Self::Hour => (e_ns - s_ns) / 3_600_000_000_000,
            Self::Day => (e_ns - s_ns) / day_ns,
            Self::Week => (e_ns - s_ns) / (7 * day_ns),
            Self::Month | Self::Quarter | Self::Year => {
                let (s_day, s_tod) = (s_ns.div_euclid(day_ns), s_ns.rem_euclid(day_ns));
                let (mut e_day, e_tod) = (e_ns.div_euclid(day_ns), e_ns.rem_euclid(day_ns));
                if e_day > s_day && e_tod < s_tod {
                    e_day -= 1;
                } else if e_day < s_day && e_tod > s_tod {
                    e_day += 1;
                }
                let ovf = || {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: timestampdiff; long overflow."
                    )
                };
                let (sy, sm, sd) = civil_from_days_i128(s_day).ok_or_else(ovf)?;
                let (ey, em, ed) = civil_from_days_i128(e_day).ok_or_else(ovf)?;
                let ps = (i128::from(sy) * 12 + i128::from(sm - 1)) * 32 + i128::from(sd);
                let pe = (i128::from(ey) * 12 + i128::from(em - 1)) * 32 + i128::from(ed);
                let months = (pe - ps) / 32;
                match self {
                    Self::Quarter => months / 3,
                    Self::Year => months / 12,
                    _ => months,
                }
            }
        };
        i64::try_from(q).map_err(|_| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: timestampdiff; long overflow."
            )
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampDiff {
    session_timezone: Arc<str>,
    parsed_tz: Option<SparkTimeZone>,
    signature: Signature,
}

impl TimestampDiff {
    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_tz,
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for TimestampDiff {
    fn name(&self) -> &str {
        "timestampdiff"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (3, 3),
                args.arg_fields.len(),
            ));
        }
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Int64,
            any_nullable(args.arg_fields),
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [unit_arg, start_arg, end_arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (3, 3),
                args.args.len(),
            ));
        };
        let all_scalars = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if !all_scalars && args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Int64)));
        }
        let rows = if all_scalars { 1 } else { args.number_rows };
        let tz = resolve_tz(self.parsed_tz, &self.session_timezone)?;
        if matches!(unit_arg, ColumnarValue::Scalar(sv) if sv.is_null()) {
            return wrap_out(new_null_array(&DataType::Int64, rows), all_scalars);
        }
        let unit_acc = StringArgAccessor::try_from_columnar(unit_arg, rows)?;
        let s_arr = unpack_array_if_encoded(&start_arg.to_array(rows)?)?;
        let e_arr = unpack_array_if_encoded(&end_arg.to_array(rows)?)?;
        let (s_view, e_view) = (
            TsView::from_array(&s_arr, self.name())?,
            TsView::from_array(&e_arr, self.name())?,
        );
        let (mut s_span, mut e_span) = (None, None);
        let mut memo = StrMemo::<DiffUnit>::new();
        let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(rows);
        for i in 0..rows {
            let (Some(u_str), Some(s_ns), Some(e_ns)) = (
                unit_acc.value_at(i),
                s_view
                    .as_ref()
                    .and_then(|v| v.local_nanos_at(i, &tz, &mut s_span)),
                e_view
                    .as_ref()
                    .and_then(|v| v.local_nanos_at(i, &tz, &mut e_span)),
            ) else {
                b.append_null();
                continue;
            };
            let u = *memo.get_or_try_insert(u_str, DiffUnit::parse)?;
            b.append_value(u.compute(s_ns, e_ns)?);
        }
        wrap_out(Arc::new(b.finish()), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// `DateArithmetic`: `add_months`, `date_add`/`date_sub`/`add_days`, `add_years`, `datediff`
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DateArithmeticOp {
    AddMonths,
    DateAddDays,
    AddYears,
    DateDiff,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateArithmetic {
    op: DateArithmeticOp,
    ansi_mode: bool,
    signature: Signature,
}

impl DateArithmetic {
    pub fn new(op: DateArithmeticOp, ansi_mode: bool) -> Self {
        Self {
            op,
            ansi_mode,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
    pub fn add_months(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::AddMonths, ansi_mode)
    }
    pub fn date_add_days(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::DateAddDays, ansi_mode)
    }
    pub fn add_years(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::AddYears, ansi_mode)
    }
    pub fn date_diff(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::DateDiff, ansi_mode)
    }
    pub fn op(&self) -> DateArithmeticOp {
        self.op
    }
    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for DateArithmetic {
    fn name(&self) -> &str {
        match self.op {
            DateArithmeticOp::AddMonths => "add_months",
            DateArithmeticOp::DateAddDays => "date_add",
            DateArithmeticOp::AddYears => "add_years",
            DateArithmeticOp::DateDiff => "datediff",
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
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let valid = match self.op {
            DateArithmeticOp::DateAddDays => matches!(args.arg_fields.len(), 2 | 3),
            _ => args.arg_fields.len() == 2,
        };
        if !valid {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 2),
                args.arg_fields.len(),
            ));
        }
        let delta_nullable = self.op != DateArithmeticOp::DateDiff
            && args.arg_fields.get(1).is_some_and(|f| {
                let leaf = unwrap_dictionary_and_ree(f.data_type());
                leaf.is_string()
                    || matches!(
                        leaf,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    )
            });
        let dt = if self.op == DateArithmeticOp::DateDiff {
            DataType::Int32
        } else {
            DataType::Date32
        };
        Ok(Arc::new(Field::new(
            self.name(),
            dt,
            any_nullable(args.arg_fields) || delta_nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (arg0, arg1, neg_days) = match args.args.as_slice() {
            [a0, a1] => (a0, a1, false),
            [
                a0,
                a1,
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(neg))),
            ] if self.op == DateArithmeticOp::DateAddDays => (a0, a1, *neg),
            other => return Err(invalid_arg_count_exec_err(self.name(), (2, 2), other.len())),
        };
        let all_scalars = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let out_dt = if self.op == DateArithmeticOp::DateDiff {
            DataType::Int32
        } else {
            DataType::Date32
        };
        if !all_scalars && args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        let rows = if all_scalars { 1 } else { args.number_rows };

        if self.op == DateArithmeticOp::DateDiff {
            let (end_c, start_c) = (
                DateCol::from_col(arg0, rows, self.name())?,
                DateCol::from_col(arg1, rows, self.name())?,
            );
            let mut b = PrimitiveBuilder::<Int32Type>::with_capacity(rows);
            for i in 0..rows {
                match (end_c.days_at(i), start_c.days_at(i)) {
                    (Some(e), Some(s)) => b.append_value((e as i32).wrapping_sub(s as i32)),
                    _ => b.append_null(),
                }
            }
            return wrap_out(Arc::new(b.finish()), all_scalars);
        }

        let dates = DateCol::from_col(arg0, rows, self.name())?;
        let deltas = cast_arg_to_int32(arg1, self.ansi_mode, rows)?;
        let mut b = PrimitiveBuilder::<Date32Type>::with_capacity(rows);
        for i in 0..rows {
            let Some(days) = dates.days_at(i).filter(|_| deltas.is_valid(i)) else {
                b.append_null();
                continue;
            };
            let delta = i64::from(deltas.value(i));
            let res = match self.op {
                DateArithmeticOp::DateAddDays => (if neg_days {
                    days.checked_sub(delta)
                } else {
                    days.checked_add(delta)
                })
                .and_then(|d| i32::try_from(d).ok()),
                DateArithmeticOp::AddMonths | DateArithmeticOp::AddYears => {
                    let dm = if self.op == DateArithmeticOp::AddYears {
                        delta.checked_mul(12)
                    } else {
                        Some(delta)
                    };
                    dm.and_then(|m| {
                        let (y, mo, d) = civil_from_days(days);
                        let (ny, nmo, nd) = add_months_civil(y, mo, d, m)?;
                        date32_from_civil(ny, nmo, nd)
                    })
                }
                DateArithmeticOp::DateDiff => None,
            };
            let Some(d32) = res else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow in `{}`: int overflow.",
                    self.name()
                );
            };
            b.append_value(d32);
        }
        wrap_out(Arc::new(b.finish()), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// `months_between(ts1, ts2[, roundOff])`
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MonthsBetween {
    session_timezone: Arc<str>,
    parsed_tz: Option<SparkTimeZone>,
    signature: Signature,
}

impl MonthsBetween {
    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_tz,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for MonthsBetween {
    fn name(&self) -> &str {
        "months_between"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if !matches!(args.arg_fields.len(), 2 | 3) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 3),
                args.arg_fields.len(),
            ));
        }
        let nullable = any_nullable(args.arg_fields)
            || args
                .arg_fields
                .iter()
                .any(|f| unwrap_dictionary_and_ree(f.data_type()).is_string());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Float64,
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (ts1_arg, ts2_arg, round_opt) = match args.args.as_slice() {
            [a, b] => (a, b, None),
            [a, b, c] => (a, b, Some(c)),
            other => return Err(invalid_arg_count_exec_err(self.name(), (2, 3), other.len())),
        };
        let all_scalars = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if !all_scalars && args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Float64)));
        }
        let rows = if all_scalars { 1 } else { args.number_rows };
        if matches!(round_opt, Some(ColumnarValue::Scalar(sv)) if sv.is_null()) {
            return wrap_out(new_null_array(&DataType::Float64, rows), all_scalars);
        }
        let tz = resolve_tz(self.parsed_tz, &self.session_timezone)?;
        let ansi = session_ansi_mode(&args.config_options);
        let (a1, a2) = (
            unpack_array_if_encoded(&ts1_arg.to_array(rows)?)?,
            unpack_array_if_encoded(&ts2_arg.to_array(rows)?)?,
        );
        let (v1, v2) = (
            TsView::from_array(&a1, self.name())?,
            TsView::from_array(&a2, self.name())?,
        );
        let (scalar_r, arr_r) = match round_opt {
            None => (Some(true), None),
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(b)))) => (Some(*b), None),
            Some(col) => (None, Some(extract_boolean_arg(col, ansi, rows)?)),
        };

        let day_us = i128::from(MICROS_PER_DAY);
        let ltz1 = v1.as_ref().is_some_and(|v| v.is_ltz);
        let ltz2 = v2.as_ref().is_some_and(|v| v.is_ltz);
        let local_info =
            |utc_us: i128, off: i32, is_ltz: bool| -> Option<(i64, u8, u8, bool, i128)> {
                let local_us = utc_us + i128::from(off) * 1_000_000;
                let local_days = local_us.div_euclid(day_us);
                let (y, m, d) = civil_from_days_i128(local_days)?;
                let day_start = if is_ltz {
                    i32::try_from(local_days)
                        .ok()
                        .and_then(|d32| tz.days_to_utc_micros(d32))
                        .map(i128::from)
                        .unwrap_or_else(|| local_days * day_us - i128::from(off) * 1_000_000)
                } else {
                    local_days * day_us
                };
                Some((
                    y,
                    m,
                    d,
                    Some(d) == days_in_month(y, m),
                    (utc_us - day_start) / 1_000_000,
                ))
            };

        let (mut s1, mut s2) = (None, None);
        let mut b = PrimitiveBuilder::<Float64Type>::with_capacity(rows);
        for i in 0..rows {
            let r_flag = scalar_r.or_else(|| {
                arr_r
                    .as_ref()
                    .and_then(|a| a.is_valid(i).then(|| a.value(i)))
            });
            let (Some((u1, off1)), Some((u2, off2)), Some(round_off)) = (
                v1.as_ref().and_then(|v| v.utc_and_off_us(i, &tz, &mut s1)),
                v2.as_ref().and_then(|v| v.utc_and_off_us(i, &tz, &mut s2)),
                r_flag,
            ) else {
                b.append_null();
                continue;
            };
            let ovf = || exec_datafusion_err!("[DATETIME_OVERFLOW] Overflow in `months_between`");
            let (y1, m1, d1, last1, sec1) = local_info(u1, off1, ltz1).ok_or_else(ovf)?;
            let (y2, m2, d2, last2, sec2) = local_info(u2, off2, ltz2).ok_or_else(ovf)?;
            let m_diff = ((i128::from(y1) * 12 + i128::from(m1))
                - (i128::from(y2) * 12 + i128::from(m2))) as f64;
            let val = if d1 == d2 || (last1 && last2) {
                m_diff
            } else {
                let sec_diff = (i128::from(d1) - i128::from(d2)) * 86_400 + (sec1 - sec2);
                let diff = m_diff + (sec_diff as f64) / SECONDS_IN_31_DAY_MONTH;
                if round_off {
                    let x = diff * 1e8;
                    if x.abs() >= 4_503_599_627_370_496.0 {
                        x / 1e8
                    } else {
                        let f = x.floor();
                        (if x - f >= 0.5 { f + 1.0 } else { f }) / 1e8
                    }
                } else {
                    diff
                }
            };
            b.append_value(val);
        }
        wrap_out(Arc::new(b.finish()), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// Unary DATE UDFs (`dayname`, `monthname`, `weekofyear`)
// ---------------------------------------------------------------------------

macro_rules! define_unary_date_udf {
    ($name:ident, $sql:expr_2021, $dt:expr_2021, $eval:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $name {
            signature: Signature,
        }
        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
        impl $name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
        }
        impl ScalarUDFImpl for $name {
            fn name(&self) -> &str {
                $sql
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }
            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                if args.arg_fields.len() != 1 {
                    return Err(invalid_arg_count_exec_err(
                        self.name(),
                        (1, 1),
                        args.arg_fields.len(),
                    ));
                }
                Ok(Arc::new(Field::new(
                    self.name(),
                    $dt,
                    any_nullable(args.arg_fields),
                )))
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                let [arg] = args.args.as_slice() else {
                    return Err(invalid_arg_count_exec_err(
                        self.name(),
                        (1, 1),
                        args.args.len(),
                    ));
                };
                let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
                if !is_scalar && args.number_rows == 0 {
                    return Ok(ColumnarValue::Array(new_empty_array(&$dt)));
                }
                let rows = if is_scalar { 1 } else { args.number_rows };
                let dates = DateCol::from_col(arg, rows, self.name())?;
                wrap_out(($eval)(&dates, rows)?, is_scalar)
            }
        }
    };
}

define_unary_date_udf!(DayName, "dayname", DataType::Utf8, |dates: &DateCol,
                                                            rows: usize|
 -> Result<ArrayRef> {
    let mut b = StringBuilder::with_capacity(rows, rows.saturating_mul(3));
    for i in 0..rows {
        match dates.days_at(i) {
            Some(d) => b.append_value(
                WEEKDAYS
                    .get(usize::from(iso_weekday_zero_monday(d)))
                    .copied()
                    .unwrap_or("Sun"),
            ),
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()) as ArrayRef)
});

define_unary_date_udf!(MonthName, "monthname", DataType::Utf8, |dates: &DateCol,
                                                                rows: usize|
 -> Result<
    ArrayRef,
> {
    let mut b = StringBuilder::with_capacity(rows, rows.saturating_mul(3));
    for i in 0..rows {
        match dates.days_at(i) {
            Some(d) => {
                let (_, m, _) = civil_from_days(d);
                b.append_value(
                    MONTHS
                        .get(usize::from(m.saturating_sub(1)))
                        .copied()
                        .ok_or_else(|| internal_datafusion_err!("invalid calendar month {m}"))?,
                );
            }
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()) as ArrayRef)
});

define_unary_date_udf!(
    WeekOfYear,
    "weekofyear",
    DataType::Int32,
    |dates: &DateCol, rows: usize| -> Result<ArrayRef> {
        let mut b = PrimitiveBuilder::<Int32Type>::with_capacity(rows);
        for i in 0..rows {
            match dates.days_at(i) {
                Some(d) => {
                    let (y, m, day) = civil_from_days(d);
                    let w = iso_week_of_year(y, m, day).ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Date out of range in `weekofyear`"
                        )
                    })?;
                    b.append_value(i32::from(w));
                }
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()) as ArrayRef)
    }
);
