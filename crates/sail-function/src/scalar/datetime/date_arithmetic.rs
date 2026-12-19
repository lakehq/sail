// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Float64Array, Int32Array, Int64Array,
    PrimitiveBuilder, StringArray, StringBuilder,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Float64Type, Int32Type, Int64Type, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_DAY, add_months_civil, civil_from_days_i128, civil_from_days_wide,
    date32_from_civil, days_in_month, iso_weekday_zero_monday,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_ansi_mode;

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::date_part::iso_week_of_year;
use crate::scalar::datetime::make_date::{
    extract_int32_arg, finish_columnar, int32_arg_forces_nullable, unwrap_encoded_array,
};
use crate::scalar::datetime::utils::exec::StringColumnAccessor;

const MICROS_PER_DAY_I128: i128 = 86_400_000_000;
const NANOS_PER_DAY_I128: i128 = NANOS_PER_DAY as i128;
const SECONDS_IN_31_DAY_MONTH: f64 = (31 * 86_400) as f64;

enum DecodedTimestampColumn {
    Null(usize),
    Ticks {
        unit: TimeUnit,
        is_ltz: bool,
        values: Vec<Option<i64>>,
    },
}

impl DecodedTimestampColumn {
    fn from_columnar(col: &ColumnarValue, eval_rows: usize, fn_name: &str) -> Result<Self> {
        let array = unwrap_encoded_array(col.to_array(eval_rows)?)?;
        match array.data_type() {
            DataType::Null => Ok(Self::Null(eval_rows)),
            DataType::Timestamp(unit, tz) => {
                let is_ltz = tz.is_some();
                let values: Vec<Option<i64>> = match unit {
                    TimeUnit::Second => {
                        array.as_primitive::<TimestampSecondType>().iter().collect()
                    }
                    TimeUnit::Millisecond => array
                        .as_primitive::<TimestampMillisecondType>()
                        .iter()
                        .collect(),
                    TimeUnit::Microsecond => array
                        .as_primitive::<TimestampMicrosecondType>()
                        .iter()
                        .collect(),
                    TimeUnit::Nanosecond => array
                        .as_primitive::<TimestampNanosecondType>()
                        .iter()
                        .collect(),
                };
                Ok(Self::Ticks {
                    unit: *unit,
                    is_ltz,
                    values,
                })
            }
            other => exec_err!("`{fn_name}` expects TIMESTAMP argument, got {other}"),
        }
    }

    #[inline]
    fn local_nanos_at(&self, idx: usize, tz: &SparkTimeZone) -> Option<i128> {
        match self {
            Self::Null(len) => {
                let _ = (idx, len);
                None
            }
            Self::Ticks {
                unit,
                is_ltz,
                values,
            } => {
                let ticks = (*values.get(idx)?)?;
                let raw_nanos = match unit {
                    TimeUnit::Second => i128::from(ticks) * 1_000_000_000,
                    TimeUnit::Millisecond => i128::from(ticks) * 1_000_000,
                    TimeUnit::Microsecond => i128::from(ticks) * 1_000,
                    TimeUnit::Nanosecond => i128::from(ticks),
                };
                if *is_ltz {
                    let offset_secs = tz.offset_secs_at_utc_ticks(ticks, *unit);
                    Some(raw_nanos + i128::from(offset_secs) * 1_000_000_000)
                } else {
                    Some(raw_nanos)
                }
            }
        }
    }

    #[inline]
    fn utc_and_offset_micros_at(&self, idx: usize, tz: &SparkTimeZone) -> Option<(i128, i32)> {
        match self {
            Self::Null(_) => None,
            Self::Ticks {
                unit,
                is_ltz,
                values,
            } => {
                let ticks = (*values.get(idx)?)?;
                let raw_micros = match unit {
                    TimeUnit::Second => i128::from(ticks) * 1_000_000,
                    TimeUnit::Millisecond => i128::from(ticks) * 1_000,
                    TimeUnit::Microsecond => i128::from(ticks),
                    TimeUnit::Nanosecond => i128::from(ticks).div_euclid(1_000),
                };
                if *is_ltz {
                    let offset_secs = tz.offset_secs_at_utc_ticks(ticks, *unit);
                    Some((raw_micros, offset_secs))
                } else {
                    Some((raw_micros, 0))
                }
            }
        }
    }
}

fn extract_epoch_days_vec(
    col: &ColumnarValue,
    eval_rows: usize,
    fn_name: &str,
) -> Result<Vec<Option<i64>>> {
    let array = unwrap_encoded_array(col.to_array(eval_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(vec![None; eval_rows]),
        DataType::Date32 => Ok(array
            .as_primitive::<Date32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect()),
        DataType::Date64 => Ok(array
            .as_primitive::<Date64Type>()
            .iter()
            .map(|v| v.map(|ms| ms.div_euclid(MILLIS_PER_DAY)))
            .collect()),
        other => exec_err!("`{fn_name}` expects DATE argument, got {other}"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimestampDiffUnit {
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

impl TimestampDiffUnit {
    fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let upper = trimmed.to_ascii_uppercase();
        let normalized = upper.strip_prefix("SQL_TSI_").unwrap_or(upper.as_str());
        match normalized {
            "MICROSECOND" | "FRAC_SECOND" => Ok(Self::Microsecond),
            "MILLISECOND" => Ok(Self::Millisecond),
            "SECOND" => Ok(Self::Second),
            "MINUTE" => Ok(Self::Minute),
            "HOUR" => Ok(Self::Hour),
            "DAY" => Ok(Self::Day),
            "WEEK" => Ok(Self::Week),
            "MONTH" => Ok(Self::Month),
            "QUARTER" => Ok(Self::Quarter),
            "YEAR" => Ok(Self::Year),
            _ => exec_err!(
                "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `TIMESTAMPDIFF` is invalid: expects one of [MICROSECOND, MILLISECOND, SECOND, MINUTE, HOUR, DAY, WEEK, MONTH, QUARTER, YEAR], but got \"{raw}\"."
            ),
        }
    }

    fn compute(self, start_local_nanos: i128, end_local_nanos: i128) -> Result<i64> {
        let quotient: i128 = match self {
            Self::Microsecond => (end_local_nanos - start_local_nanos) / 1_000,
            Self::Millisecond => (end_local_nanos - start_local_nanos) / 1_000_000,
            Self::Second => (end_local_nanos - start_local_nanos) / 1_000_000_000,
            Self::Minute => (end_local_nanos - start_local_nanos) / 60_000_000_000,
            Self::Hour => (end_local_nanos - start_local_nanos) / 3_600_000_000_000,
            Self::Day => (end_local_nanos - start_local_nanos) / NANOS_PER_DAY_I128,
            Self::Week => (end_local_nanos - start_local_nanos) / (7 * NANOS_PER_DAY_I128),
            Self::Month | Self::Quarter | Self::Year => {
                let start_day = start_local_nanos.div_euclid(NANOS_PER_DAY_I128);
                let start_tod = start_local_nanos.rem_euclid(NANOS_PER_DAY_I128);
                let mut end_day = end_local_nanos.div_euclid(NANOS_PER_DAY_I128);
                let end_tod = end_local_nanos.rem_euclid(NANOS_PER_DAY_I128);
                if end_day > start_day && end_tod < start_tod {
                    end_day -= 1;
                } else if end_day < start_day && end_tod > start_tod {
                    end_day += 1;
                }
                let (sy, sm, sd) = civil_from_days_i128(start_day).ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: timestampdiff; long overflow."
                    )
                })?;
                let (ey, em, ed) = civil_from_days_i128(end_day).ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: timestampdiff; long overflow."
                    )
                })?;
                let packed_s = (i128::from(sy) * 12 + i128::from(sm - 1)) * 32 + i128::from(sd);
                let packed_e = (i128::from(ey) * 12 + i128::from(em - 1)) * 32 + i128::from(ed);
                let months = (packed_e - packed_s) / 32;
                match self {
                    Self::Month => months,
                    Self::Quarter => months / 3,
                    Self::Year => months / 12,
                    _ => months,
                }
            }
        };
        i64::try_from(quotient).map_err(|_| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: timestampdiff; long overflow."
            )
        })
    }
}

/// Spark-compatible `timestampdiff(unit, start, end)` (`tag 136`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampDiff {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl TimestampDiff {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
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

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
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
        let nullable = args.arg_fields.iter().any(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [unit_arg, start_arg, end_arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (3, 3), args.len()));
        };

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if !all_scalars && number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(
                PrimitiveBuilder::<Int64Type>::with_capacity(0).finish(),
            )));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;

        if let ColumnarValue::Scalar(sv) = unit_arg
            && sv.is_null()
        {
            return finish_columnar(Arc::new(Int64Array::new_null(eval_rows)), all_scalars);
        }

        let unit_acc = StringColumnAccessor::try_from_columnar(unit_arg, eval_rows)?;
        let starts = DecodedTimestampColumn::from_columnar(start_arg, eval_rows, self.name())?;
        let ends = DecodedTimestampColumn::from_columnar(end_arg, eval_rows, self.name())?;

        let is_scalar_unit = matches!(unit_arg, ColumnarValue::Scalar(_));
        let mut cached_unit: Option<TimestampDiffUnit> = None;

        let mut builder = PrimitiveBuilder::<Int64Type>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            let (Some(u_str), Some(s_nanos), Some(e_nanos)) = (
                unit_acc.value_at(i),
                starts.local_nanos_at(i, &tz),
                ends.local_nanos_at(i, &tz),
            ) else {
                builder.append_null();
                continue;
            };
            let diff_unit = if is_scalar_unit {
                if let Some(u) = cached_unit {
                    u
                } else {
                    let u = TimestampDiffUnit::parse(u_str)?;
                    cached_unit = Some(u);
                    u
                }
            } else {
                TimestampDiffUnit::parse(u_str)?
            };
            builder.append_value(diff_unit.compute(s_nanos, e_nanos)?);
        }

        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DateArithmeticOp {
    AddMonths,
    DateAddDays,
    AddYears,
    DateDiff,
}

impl DateArithmeticOp {
    pub fn to_proto_tag(self) -> u32 {
        match self {
            Self::AddMonths => 0,
            Self::DateAddDays => 1,
            Self::AddYears => 2,
            Self::DateDiff => 3,
        }
    }

    pub fn from_proto_tag(tag: u32) -> Result<Self> {
        match tag {
            0 => Ok(Self::AddMonths),
            1 => Ok(Self::DateAddDays),
            2 => Ok(Self::AddYears),
            3 => Ok(Self::DateDiff),
            other => exec_err!("unknown SparkDateArithmeticUdf op tag: {other}"),
        }
    }
}

/// Spark-compatible `add_months`, `date_add` / `date_sub` / `add_days`, `add_years`, and 2-arg
/// `datediff` (`tag 137`).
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

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let valid_len = match self.op {
            DateArithmeticOp::DateAddDays => matches!(args.arg_fields.len(), 2 | 3),
            _ => args.arg_fields.len() == 2,
        };
        if !valid_len {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 2),
                args.arg_fields.len(),
            ));
        }
        let f0_nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        let f1_nullable = match self.op {
            DateArithmeticOp::DateDiff => args.arg_fields.get(1).is_none_or(|f| {
                f.is_nullable()
                    || f.data_type().is_null()
                    || unpacked_values_nullable(f.data_type())
            }),
            _ => args
                .arg_fields
                .get(1)
                .is_none_or(|f| int32_arg_forces_nullable(f.as_ref())),
        };
        let dt = match self.op {
            DateArithmeticOp::DateDiff => DataType::Int32,
            _ => DataType::Date32,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            dt,
            f0_nullable || f1_nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let (arg0, arg1, negate_days) = match args.as_slice() {
            [a0, a1] => (a0, a1, false),
            [
                a0,
                a1,
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(neg))),
            ] if self.op == DateArithmeticOp::DateAddDays => (a0, a1, *neg),
            other => return Err(invalid_arg_count_exec_err(self.name(), (2, 2), other.len())),
        };

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if !all_scalars && number_rows == 0 {
            let empty: ArrayRef = match self.op {
                DateArithmeticOp::DateDiff => {
                    Arc::new(PrimitiveBuilder::<Int32Type>::with_capacity(0).finish())
                }
                _ => Arc::new(PrimitiveBuilder::<Date32Type>::with_capacity(0).finish()),
            };
            return Ok(ColumnarValue::Array(empty));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };

        if self.op == DateArithmeticOp::DateDiff {
            let end_days = extract_epoch_days_vec(arg0, eval_rows, self.name())?;
            let start_days = extract_epoch_days_vec(arg1, eval_rows, self.name())?;
            let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(eval_rows);
            for (end_opt, start_opt) in end_days.into_iter().zip(start_days) {
                match (end_opt, start_opt) {
                    (Some(e), Some(s)) => builder.append_value((e as i32).wrapping_sub(s as i32)),
                    _ => builder.append_null(),
                }
            }
            return finish_columnar(Arc::new(builder.finish()), all_scalars);
        }

        let dates = extract_epoch_days_vec(arg0, eval_rows, self.name())?;
        let deltas = extract_int32_arg(arg1, self.ansi_mode, eval_rows)?;
        let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(eval_rows);
        for (i, date_opt) in dates.into_iter().enumerate() {
            let Some(days) = date_opt else {
                builder.append_null();
                continue;
            };
            if deltas.is_null(i) {
                builder.append_null();
                continue;
            }
            let delta = deltas.value(i);
            let result_opt = match self.op {
                DateArithmeticOp::DateAddDays if negate_days => days
                    .checked_sub(i64::from(delta))
                    .and_then(|d| i32::try_from(d).ok()),
                DateArithmeticOp::DateAddDays => days
                    .checked_add(i64::from(delta))
                    .and_then(|d| i32::try_from(d).ok()),
                DateArithmeticOp::AddMonths => civil_from_days_wide(days)
                    .and_then(|(y, m, d)| add_months_civil(y, m, d, i64::from(delta)))
                    .and_then(|(ny, nm, nd)| date32_from_civil(ny, nm, nd)),
                DateArithmeticOp::AddYears => i64::from(delta)
                    .checked_mul(12)
                    .and_then(|dm| {
                        civil_from_days_wide(days)
                            .and_then(|(y, m, d)| add_months_civil(y, m, d, dm))
                    })
                    .and_then(|(ny, nm, nd)| date32_from_civil(ny, nm, nd)),
                DateArithmeticOp::DateDiff => None,
            };
            let Some(out_d32) = result_opt else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow in `{}`: int overflow.",
                    self.name()
                );
            };
            builder.append_value(out_d32);
        }

        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

fn extract_boolean_arg(
    col: &ColumnarValue,
    ansi_mode: bool,
    eval_rows: usize,
) -> Result<BooleanArray> {
    let leaf = unwrap_dictionary_and_ree(&col.data_type()).clone();
    if leaf.is_string() {
        let acc = StringColumnAccessor::try_from_columnar(col, eval_rows)?;
        let mut b = BooleanBuilder::with_capacity(eval_rows);
        for i in 0..eval_rows {
            let Some(s) = acc.value_at(i) else {
                b.append_null();
                continue;
            };
            let trimmed = s.trim();
            if matches!(
                trimmed.to_ascii_lowercase().as_str(),
                "t" | "true" | "y" | "yes" | "1"
            ) {
                b.append_value(true);
            } else if matches!(
                trimmed.to_ascii_lowercase().as_str(),
                "f" | "false" | "n" | "no" | "0"
            ) {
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
    let array = unwrap_encoded_array(col.to_array(eval_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(BooleanArray::new_null(eval_rows)),
        DataType::Boolean => Ok(array.as_boolean().clone()),
        other => exec_err!("`months_between` roundOff must be BOOLEAN, got {other}"),
    }
}

#[inline]
fn compute_months_between(
    utc_micros1: i128,
    offset_secs1: i32,
    utc_micros2: i128,
    offset_secs2: i32,
    round_off: bool,
    tz: &SparkTimeZone,
) -> Option<f64> {
    let local_info = |utc_micros: i128, offset_secs: i32| -> Option<(i64, u8, u8, bool, i128)> {
        let local_micros = utc_micros + i128::from(offset_secs) * 1_000_000;
        let local_days = local_micros.div_euclid(MICROS_PER_DAY_I128);
        let (year, month, day) = civil_from_days_i128(local_days)?;
        let is_last_day = Some(day) == days_in_month(year, month);
        let day_start_utc = if let Ok(d32) = i32::try_from(local_days)
            && let Some(utc_start) = tz.days_to_utc_micros(d32)
        {
            i128::from(utc_start)
        } else {
            local_days * MICROS_PER_DAY_I128 - i128::from(offset_secs) * 1_000_000
        };
        let seconds_in_day = (utc_micros - day_start_utc) / 1_000_000;
        Some((year, month, day, is_last_day, seconds_in_day))
    };

    let (y1, m1, d1, last1, sec1) = local_info(utc_micros1, offset_secs1)?;
    let (y2, m2, d2, last2, sec2) = local_info(utc_micros2, offset_secs2)?;

    let months1 = i128::from(y1) * 12 + i128::from(m1);
    let months2 = i128::from(y2) * 12 + i128::from(m2);
    let month_diff = (months1 - months2) as f64;

    if d1 == d2 || (last1 && last2) {
        return Some(month_diff);
    }

    let seconds_diff = (i128::from(d1) - i128::from(d2)) * 86_400 + (sec1 - sec2);
    let diff = month_diff + (seconds_diff as f64) / SECONDS_IN_31_DAY_MONTH;
    if round_off {
        let x = diff * 1e8;
        if x.abs() >= 4_503_599_627_370_496.0 {
            Some(x / 1e8)
        } else {
            let f = x.floor();
            Some((if x - f >= 0.5 { f + 1.0 } else { f }) / 1e8)
        }
    } else {
        Some(diff)
    }
}

/// Spark-compatible `months_between(ts1, ts2[, roundOff])` (`tag 138`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MonthsBetween {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl MonthsBetween {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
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

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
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
        let nullable = args.arg_fields.iter().any(|f| {
            f.is_nullable()
                || f.data_type().is_null()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_string()
        });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Float64,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;
        let (ts1_arg, ts2_arg, round_arg_opt) = match args.as_slice() {
            [a, b] => (a, b, None),
            [a, b, c] => (a, b, Some(c)),
            other => return Err(invalid_arg_count_exec_err(self.name(), (2, 3), other.len())),
        };

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if !all_scalars && number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(
                PrimitiveBuilder::<Float64Type>::with_capacity(0).finish(),
            )));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };

        if let Some(ColumnarValue::Scalar(sv)) = round_arg_opt
            && sv.is_null()
        {
            return finish_columnar(Arc::new(Float64Array::new_null(eval_rows)), all_scalars);
        }

        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let ansi_mode = session_ansi_mode(&config_options);

        let ts1 = DecodedTimestampColumn::from_columnar(ts1_arg, eval_rows, self.name())?;
        let ts2 = DecodedTimestampColumn::from_columnar(ts2_arg, eval_rows, self.name())?;
        let round_arr = match round_arg_opt {
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(_)))) | None => None,
            Some(col) => Some(extract_boolean_arg(col, ansi_mode, eval_rows)?),
        };
        let scalar_round = match round_arg_opt {
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(b)))) => Some(*b),
            None => Some(true),
            _ => None,
        };

        let mut builder = PrimitiveBuilder::<Float64Type>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            let round_val = if let Some(b) = scalar_round {
                Some(b)
            } else if let Some(ref arr) = round_arr {
                if arr.is_null(i) {
                    None
                } else {
                    Some(arr.value(i))
                }
            } else {
                None
            };
            let (Some((u1, off1)), Some((u2, off2)), Some(r_flag)) = (
                ts1.utc_and_offset_micros_at(i, &tz),
                ts2.utc_and_offset_micros_at(i, &tz),
                round_val,
            ) else {
                builder.append_null();
                continue;
            };
            let val = compute_months_between(u1, off1, u2, off2, r_flag, &tz).ok_or_else(|| {
                exec_datafusion_err!("[DATETIME_OVERFLOW] Overflow in `months_between`")
            })?;
            builder.append_value(val);
        }

        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

#[inline]
fn weekday_short_name(days: i64) -> &'static str {
    match iso_weekday_zero_monday(days) {
        0 => "Mon",
        1 => "Tue",
        2 => "Wed",
        3 => "Thu",
        4 => "Fri",
        5 => "Sat",
        _ => "Sun",
    }
}

#[inline]
fn month_short_name(month: u8) -> Result<&'static str> {
    match month {
        1 => Ok("Jan"),
        2 => Ok("Feb"),
        3 => Ok("Mar"),
        4 => Ok("Apr"),
        5 => Ok("May"),
        6 => Ok("Jun"),
        7 => Ok("Jul"),
        8 => Ok("Aug"),
        9 => Ok("Sep"),
        10 => Ok("Oct"),
        11 => Ok("Nov"),
        12 => Ok("Dec"),
        other => internal_err!("invalid calendar month {other}"),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DayName {
    signature: Signature,
}

impl Default for DayName {
    fn default() -> Self {
        Self::new()
    }
}

impl DayName {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DayName {
    fn name(&self) -> &str {
        "dayname"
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
        if args.arg_fields.len() != 1 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        }
        let nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        };
        let all_scalars = matches!(arg, ColumnarValue::Scalar(_));
        if !all_scalars && number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(StringArray::from(Vec::<
                Option<&str>,
            >::new(
            )))));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let days_vec = extract_epoch_days_vec(arg, eval_rows, self.name())?;
        let mut builder = StringBuilder::with_capacity(eval_rows, eval_rows * 3);
        for d_opt in days_vec {
            match d_opt {
                Some(d) => builder.append_value(weekday_short_name(d)),
                None => builder.append_null(),
            }
        }
        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MonthName {
    signature: Signature,
}

impl Default for MonthName {
    fn default() -> Self {
        Self::new()
    }
}

impl MonthName {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MonthName {
    fn name(&self) -> &str {
        "monthname"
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
        if args.arg_fields.len() != 1 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        }
        let nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        };
        let all_scalars = matches!(arg, ColumnarValue::Scalar(_));
        if !all_scalars && number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(StringArray::from(Vec::<
                Option<&str>,
            >::new(
            )))));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let days_vec = extract_epoch_days_vec(arg, eval_rows, self.name())?;
        let mut builder = StringBuilder::with_capacity(eval_rows, eval_rows * 3);
        for d_opt in days_vec {
            match d_opt {
                Some(d) => {
                    let (_, month, _) = civil_from_days_wide(d).ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] Date out of range in `monthname`")
                    })?;
                    builder.append_value(month_short_name(month)?);
                }
                None => builder.append_null(),
            }
        }
        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WeekOfYear {
    signature: Signature,
}

impl Default for WeekOfYear {
    fn default() -> Self {
        Self::new()
    }
}

impl WeekOfYear {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for WeekOfYear {
    fn name(&self) -> &str {
        "weekofyear"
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
        if args.arg_fields.len() != 1 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        }
        let nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        };
        let all_scalars = matches!(arg, ColumnarValue::Scalar(_));
        if !all_scalars && number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(
                PrimitiveBuilder::<Int32Type>::with_capacity(0).finish(),
            )));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let days_vec = extract_epoch_days_vec(arg, eval_rows, self.name())?;
        let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(eval_rows);
        for d_opt in days_vec {
            match d_opt {
                Some(d) => {
                    let (_, week) = iso_week_of_year(d).ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Date out of range in `weekofyear`"
                        )
                    })?;
                    builder.append_value(i32::from(week));
                }
                None => builder.append_null(),
            }
        }
        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct UnixDate {
    signature: Signature,
}

impl Default for UnixDate {
    fn default() -> Self {
        Self::new()
    }
}

impl UnixDate {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for UnixDate {
    fn name(&self) -> &str {
        "unix_date"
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
        if args.arg_fields.len() != 1 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        }
        let nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        };
        let all_scalars = matches!(arg, ColumnarValue::Scalar(_));
        if !all_scalars && number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(
                PrimitiveBuilder::<Int32Type>::with_capacity(0).finish(),
            )));
        }
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let array = unwrap_encoded_array(arg.to_array(eval_rows)?)?;
        let out: Int32Array = match array.data_type() {
            DataType::Null => Int32Array::new_null(eval_rows),
            DataType::Date32 => {
                let d32 = array.as_primitive::<Date32Type>();
                Int32Array::new(d32.values().clone(), d32.nulls().cloned())
            }
            DataType::Date64 => {
                let d64 = array.as_primitive::<Date64Type>();
                let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(eval_rows);
                for item in d64.iter() {
                    let Some(ms) = item else {
                        builder.append_null();
                        continue;
                    };
                    let days = i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).map_err(|_| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Datetime operation overflow in `unix_date`: int overflow."
                        )
                    })?;
                    builder.append_value(days);
                }
                builder.finish()
            }
            other => {
                return exec_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `unix_date` requires DATE type, got {other}"
                );
            }
        };
        finish_columnar(Arc::new(out), all_scalars)
    }
}
