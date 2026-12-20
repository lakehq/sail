// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, PrimitiveArray, PrimitiveBuilder, new_empty_array,
    new_null_array,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, Int64Type, IntervalDayTimeType, IntervalMonthDayNanoType,
    IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::IntervalDelta;
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, finish_timestamp_array, is_empty_or_any_all_null,
    is_valid_spark_timezone_const, scalar_str_ref, timestamp_ticks_and_nulls, to_primitive_array,
    unpack_array_if_encoded,
};

/// Spark's addition/subtraction of an interval (4-arg) or `timestampadd` unit+quantity (5-arg)
/// to/from `TIMESTAMP_LTZ` / `TIMESTAMP_NTZ` across all 4 Arrow `TimeUnit`s.
///
/// Captures view-pinned `ansi_mode` and pre-parsed `SparkTimeZone` at construction time.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampAddInterval {
    null_on_error: bool,
    ansi_mode: bool,
    timezone: Option<Arc<str>>,
    parsed_tz: Option<SparkTimeZone>,
    signature: Signature,
}

impl Default for TimestampAddInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl TimestampAddInterval {
    pub fn new() -> Self {
        Self::from_parts(false, true, None)
    }
    pub fn try_variant() -> Self {
        Self::from_parts(true, false, None)
    }
    pub fn from_parts(null_on_error: bool, ansi_mode: bool, timezone: Option<Arc<str>>) -> Self {
        let parsed_tz = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            null_on_error,
            ansi_mode,
            timezone,
            parsed_tz,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }
    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.parsed_tz = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        self.timezone = timezone;
        self
    }
    pub fn null_on_error(&self) -> bool {
        self.null_on_error
    }
    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }
    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    fn resolve_tz(&self, zone_col: &ColumnarValue, is_ltz: bool) -> Result<SparkTimeZone> {
        if !is_ltz {
            return Ok(SparkTimeZone::FixedOffset(0));
        }
        if let Some(tz) = self.parsed_tz {
            return Ok(tz);
        }
        if let Some(raw) = self.timezone.as_deref() {
            return is_valid_spark_timezone_const(raw);
        }
        match zone_col {
            ColumnarValue::Scalar(sv) => {
                is_valid_spark_timezone_const(scalar_str_ref(sv)?.ok_or_else(|| {
                    exec_datafusion_err!("null time zone for `spark_timestamp_add_interval`")
                })?)
            }
            other => exec_err!("invalid time zone for `spark_timestamp_add_interval`: {other:?}"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AddUnit {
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

impl AddUnit {
    fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let norm = trimmed
            .get(..8)
            .filter(|p| p.eq_ignore_ascii_case("SQL_TSI_"))
            .and_then(|_| trimmed.get(8..))
            .unwrap_or(trimmed);
        const UNITS: [(&str, AddUnit); 12] = [
            ("MICROSECOND", AddUnit::Microsecond),
            ("FRAC_SECOND", AddUnit::Microsecond),
            ("MILLISECOND", AddUnit::Millisecond),
            ("SECOND", AddUnit::Second),
            ("MINUTE", AddUnit::Minute),
            ("HOUR", AddUnit::Hour),
            ("DAY", AddUnit::Day),
            ("DAYOFYEAR", AddUnit::Day),
            ("WEEK", AddUnit::Week),
            ("MONTH", AddUnit::Month),
            ("QUARTER", AddUnit::Quarter),
            ("YEAR", AddUnit::Year),
        ];
        UNITS
            .iter()
            .find_map(|&(k, u)| norm.eq_ignore_ascii_case(k).then_some(u))
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `TIMESTAMPADD` is invalid: expects one of [MICROSECOND, MILLISECOND, SECOND, MINUTE, HOUR, DAY, DAYOFYEAR, WEEK, MONTH, QUARTER, YEAR], but got \"{raw}\"."
                )
            })
    }

    #[inline]
    fn is_physical(self) -> bool {
        matches!(
            self,
            Self::Microsecond | Self::Millisecond | Self::Second | Self::Minute | Self::Hour
        )
    }

    fn delta_for_qty(self, qty: i64, ts_unit: TimeUnit) -> Option<IntervalDelta> {
        let check_us = matches!(ts_unit, TimeUnit::Microsecond | TimeUnit::Nanosecond);
        let elapsed = |us_mul: i64| -> Option<IntervalDelta> {
            let ns = if check_us {
                i128::from(qty.checked_mul(us_mul)?) * 1_000
            } else {
                i128::from(qty).checked_mul(i128::from(us_mul) * 1_000)?
            };
            Some(IntervalDelta::new(0, 0, ns))
        };
        match self {
            Self::Microsecond => Some(IntervalDelta::new(0, 0, i128::from(qty) * 1_000)),
            Self::Millisecond => elapsed(1_000),
            Self::Second => elapsed(1_000_000),
            Self::Minute => elapsed(60_000_000),
            Self::Hour => elapsed(3_600_000_000),
            Self::Day => Some(IntervalDelta::new(
                0,
                i64::from(i32::try_from(qty).ok()?),
                0,
            )),
            Self::Week => Some(IntervalDelta::new(
                0,
                i64::from(i32::try_from(qty).ok()?.checked_mul(7)?),
                0,
            )),
            Self::Month => Some(IntervalDelta::new(
                i64::from(i32::try_from(qty).ok()?),
                0,
                0,
            )),
            Self::Quarter => Some(IntervalDelta::new(
                i64::from(i32::try_from(qty).ok()?.checked_mul(3)?),
                0,
                0,
            )),
            Self::Year => Some(IntervalDelta::new(
                i64::from(i32::try_from(qty).ok()?.checked_mul(12)?),
                0,
                0,
            )),
        }
    }
}

fn cast_arg_to_int64(col: &ColumnarValue, ansi_mode: bool, rows: usize) -> Result<Int64Array> {
    if unwrap_dictionary_and_ree(&col.data_type()).is_string() {
        let acc = StringArgAccessor::try_from_columnar(col, rows)?;
        let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(rows);
        for i in 0..rows {
            let Some(s) = acc.value_at(i) else {
                b.append_null();
                continue;
            };
            if ansi_mode {
                let v = s
                    .trim_matches(|c: char| c <= ' ' || c == '\x7f')
                    .parse::<i64>()
                    .map_err(|_| {
                        exec_datafusion_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"BIGINT\" because it is malformed."
                        )
                    })?;
                b.append_value(v);
            } else {
                b.append_option(parse_spark_legacy_string_to_i64(s));
            }
        }
        return Ok(b.finish());
    }
    let unpacked = unpack_array_if_encoded(&col.to_array(rows)?)?;
    if unpacked.data_type() == &DataType::Null {
        return Ok(Int64Array::new_null(rows));
    }
    if !unpacked.data_type().is_numeric() {
        return exec_err!(
            "Unsupported BIGINT parameter type: {}",
            unpacked.data_type()
        );
    }
    let casted = cast_with_options(
        unpacked.as_ref(),
        &DataType::Int64,
        &CastOptions {
            safe: !ansi_mode,
            ..Default::default()
        },
    )
    .map_err(|e| {
        if matches!(unpacked.data_type(), DataType::UInt64) {
            exec_datafusion_err!("[CAST_OVERFLOW] Cannot cast UINT64 to BIGINT: {e}")
        } else {
            exec_datafusion_err!(
                "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Cannot cast {} to BIGINT: {e}",
                unpacked.data_type()
            )
        }
    })?;
    to_primitive_array::<Int64Type>(&casted, "quantity", "spark_timestamp_add_interval")
}

fn canonical_ts_type(dt: &DataType) -> Result<(TimeUnit, Option<Arc<str>>)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Timestamp(unit, Some(_)) => Ok((*unit, Some(Arc::from("UTC")))),
        DataType::Timestamp(unit, None) => Ok((*unit, None)),
        other => exec_err!("`spark_timestamp_add_interval` expects a TIMESTAMP, got {other:?}"),
    }
}

enum IntervalCol<'a> {
    DurSec(&'a PrimitiveArray<DurationSecondType>),
    DurMs(&'a PrimitiveArray<DurationMillisecondType>),
    DurUs(&'a PrimitiveArray<DurationMicrosecondType>),
    DurNs(&'a PrimitiveArray<DurationNanosecondType>),
    YearMonth(&'a PrimitiveArray<IntervalYearMonthType>),
    DayTime(&'a PrimitiveArray<IntervalDayTimeType>),
    MonthDayNano(&'a PrimitiveArray<IntervalMonthDayNanoType>),
}

impl<'a> IntervalCol<'a> {
    fn from_array(array: &'a ArrayRef) -> Result<Self> {
        let err = || {
            exec_datafusion_err!(
                "unexpected interval array type {} in `spark_timestamp_add_interval`",
                array.data_type()
            )
        };
        match array.data_type() {
            DataType::Duration(TimeUnit::Second) => {
                array.as_primitive_opt().map(Self::DurSec).ok_or_else(err)
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                array.as_primitive_opt().map(Self::DurMs).ok_or_else(err)
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                array.as_primitive_opt().map(Self::DurUs).ok_or_else(err)
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                array.as_primitive_opt().map(Self::DurNs).ok_or_else(err)
            }
            DataType::Interval(IntervalUnit::YearMonth) => array
                .as_primitive_opt()
                .map(Self::YearMonth)
                .ok_or_else(err),
            DataType::Interval(IntervalUnit::DayTime) => {
                array.as_primitive_opt().map(Self::DayTime).ok_or_else(err)
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => array
                .as_primitive_opt()
                .map(Self::MonthDayNano)
                .ok_or_else(err),
            other => exec_err!("`spark_timestamp_add_interval` expects an interval, got {other}"),
        }
    }

    #[inline]
    fn delta_at(
        &self,
        idx: usize,
        keep_sub_us: bool,
        negate: bool,
    ) -> Option<Option<IntervalDelta>> {
        let sign: i128 = if negate { -1 } else { 1 };
        let norm = |d: IntervalDelta| {
            if keep_sub_us {
                d
            } else {
                IntervalDelta::new(d.months, d.days, (d.sub_day_nanos / 1_000) * 1_000)
            }
        };
        match self {
            Self::DurSec(a) => a.is_valid(idx).then(|| {
                IntervalDelta::from_duration(a.value(idx), TimeUnit::Second, sign).map(norm)
            }),
            Self::DurMs(a) => a.is_valid(idx).then(|| {
                IntervalDelta::from_duration(a.value(idx), TimeUnit::Millisecond, sign).map(norm)
            }),
            Self::DurUs(a) => a.is_valid(idx).then(|| {
                IntervalDelta::from_duration(a.value(idx), TimeUnit::Microsecond, sign).map(norm)
            }),
            Self::DurNs(a) => a.is_valid(idx).then(|| {
                IntervalDelta::from_duration(a.value(idx), TimeUnit::Nanosecond, sign).map(norm)
            }),
            Self::YearMonth(a) => a.is_valid(idx).then(|| {
                let m = if negate {
                    a.value(idx).checked_neg()?
                } else {
                    a.value(idx)
                };
                Some(IntervalDelta::new(i64::from(m), 0, 0))
            }),
            Self::DayTime(a) => a
                .is_valid(idx)
                .then(|| IntervalDelta::from_day_time(a.value(idx), sign).map(norm)),
            Self::MonthDayNano(a) => a.is_valid(idx).then(|| {
                let v = a.value(idx);
                let months = i64::from(if negate {
                    v.months.checked_neg()?
                } else {
                    v.months
                });
                let days = i64::from(v.days).checked_mul(if negate { -1 } else { 1 })?;
                let raw_ns = if keep_sub_us {
                    i128::from(v.nanoseconds)
                } else {
                    i128::from(v.nanoseconds / 1_000 + (v.nanoseconds % 1_000) / 500) * 1_000
                };
                Some(IntervalDelta::new(months, days, raw_ns.checked_mul(sign)?))
            }),
        }
    }
}

struct AddEvalCtx {
    unit: TimeUnit,
    out_tz: Option<Arc<str>>,
    tz: SparkTimeZone,
    negate: bool,
    null_on_error: bool,
    ansi_mode: bool,
    number_rows: usize,
}

impl AddEvalCtx {
    fn out_dt(&self) -> DataType {
        DataType::Timestamp(self.unit, self.out_tz.clone())
    }

    fn null_result(&self, all_scalars: bool, rows: usize) -> Result<ColumnarValue> {
        let dt = self.out_dt();
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(&dt)?))
        } else {
            Ok(ColumnarValue::Array(new_null_array(&dt, rows)))
        }
    }

    fn finish(
        &self,
        mut builder: PrimitiveBuilder<Int64Type>,
        all_scalars: bool,
    ) -> Result<ColumnarValue> {
        let (_, values, nulls) = builder.finish().into_parts();
        let arr = finish_timestamp_array(values, nulls, self.unit, self.out_tz.clone());
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(arr))
        }
    }

    fn short_circuit(
        &self,
        cols: &[&ColumnarValue],
        all_scalars: bool,
    ) -> Result<Option<ColumnarValue>> {
        if !all_scalars && self.number_rows == 0 {
            return Ok(Some(ColumnarValue::Array(new_empty_array(&self.out_dt()))));
        }
        let rows = if all_scalars { 1 } else { self.number_rows };
        if is_empty_or_any_all_null(rows, cols) {
            return Ok(Some(self.null_result(all_scalars, rows)?));
        }
        Ok(None)
    }

    fn eval_interval(
        &self,
        ts_col: &ColumnarValue,
        iv_col: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let (ts_scalar, iv_scalar) = (
            matches!(ts_col, ColumnarValue::Scalar(_)),
            matches!(iv_col, ColumnarValue::Scalar(_)),
        );
        let all_scalars = ts_scalar && iv_scalar;
        if let Some(short) = self.short_circuit(&[ts_col, iv_col], all_scalars)? {
            return Ok(short);
        }
        let rows = if all_scalars { 1 } else { self.number_rows };
        let keep_sub_us = self.unit == TimeUnit::Nanosecond;

        let ts_arr =
            unpack_array_if_encoded(&ts_col.to_array(if ts_scalar { 1 } else { rows })?)?;
        let iv_arr =
            unpack_array_if_encoded(&iv_col.to_array(if iv_scalar { 1 } else { rows })?)?;
        if !ts_scalar && !iv_scalar && ts_arr.len() != iv_arr.len() {
            return exec_err!(
                "`spark_timestamp_add_interval` array length mismatch: {} vs {}",
                ts_arr.len(),
                iv_arr.len()
            );
        }
        let (ts_vals, ts_nulls, _) = timestamp_ticks_and_nulls(&ts_arr)?;
        let iv_view = IntervalCol::from_array(&iv_arr)?;

        let scalar_delta = if iv_scalar {
            match iv_view.delta_at(0, keep_sub_us, self.negate) {
                None => return self.null_result(all_scalars, rows),
                Some(None) if self.null_on_error => return self.null_result(all_scalars, rows),
                Some(None) => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Overflow negating interval in TIMESTAMP arithmetic"
                    );
                }
                Some(Some(d)) => Some(d),
            }
        } else {
            None
        };

        let mut span: Option<UtcSpan> = None;
        let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(rows);
        for i in 0..rows {
            let t_idx = if ts_scalar { 0 } else { i };
            let Some(&ticks) = (!ts_nulls.is_some_and(|n| n.is_null(t_idx)))
                .then(|| ts_vals.get(t_idx))
                .flatten()
            else {
                b.append_null();
                continue;
            };
            let delta = match scalar_delta {
                Some(d) => d,
                None => match iv_view.delta_at(i, keep_sub_us, self.negate) {
                    None => {
                        b.append_null();
                        continue;
                    }
                    Some(None) if self.null_on_error => {
                        b.append_null();
                        continue;
                    }
                    Some(None) => {
                        return exec_err!(
                            "[DATETIME_OVERFLOW] Overflow negating interval in TIMESTAMP arithmetic"
                        );
                    }
                    Some(Some(d)) => d,
                },
            };
            match self.tz.add_interval_ticks_with_span(
                ticks,
                self.unit,
                delta.months,
                delta.days,
                delta.sub_day_nanos,
                &mut span,
            ) {
                Some(v) => b.append_value(v),
                None if self.null_on_error => b.append_null(),
                None => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Overflow in TIMESTAMP interval arithmetic"
                    );
                }
            }
        }
        self.finish(b, all_scalars)
    }

    fn eval_timestampadd(
        &self,
        ts_col: &ColumnarValue,
        unit_col: &ColumnarValue,
        qty_col: &ColumnarValue,
    ) -> Result<ColumnarValue> {
        let all_scalars = matches!(
            (ts_col, unit_col, qty_col),
            (
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_)
            )
        );
        if let Some(short) = self.short_circuit(&[ts_col, unit_col, qty_col], all_scalars)? {
            return Ok(short);
        }
        let rows = if all_scalars { 1 } else { self.number_rows };
        let (ts_scalar, qty_scalar) = (
            matches!(ts_col, ColumnarValue::Scalar(_)),
            matches!(qty_col, ColumnarValue::Scalar(_)),
        );
        let ts_arr =
            unpack_array_if_encoded(&ts_col.to_array(if ts_scalar { 1 } else { rows })?)?;
        let (ts_vals, ts_nulls, _) = timestamp_ticks_and_nulls(&ts_arr)?;
        let qty_arr =
            cast_arg_to_int64(qty_col, self.ansi_mode, if qty_scalar { 1 } else { rows })?;
        if qty_scalar && qty_arr.is_null(0) {
            return self.null_result(all_scalars, rows);
        }

        let scalar_unit = match unit_col {
            ColumnarValue::Scalar(sv) => match scalar_str_ref(sv)? {
                Some(s) => Some(AddUnit::parse(s)?),
                None => return self.null_result(all_scalars, rows),
            },
            ColumnarValue::Array(_) => None,
        };
        let unit_acc = if scalar_unit.is_none() {
            Some(StringArgAccessor::try_from_columnar(unit_col, rows)?)
        } else {
            None
        };

        let utc_tz = SparkTimeZone::FixedOffset(0);
        let mut span: Option<UtcSpan> = None;
        let mut memo = StrMemo::<AddUnit>::new();
        let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(rows);

        for i in 0..rows {
            let (t_idx, q_idx) = (
                if ts_scalar { 0 } else { i },
                if qty_scalar { 0 } else { i },
            );
            let Some(&ticks) = (!ts_nulls.is_some_and(|n| n.is_null(t_idx))
                && qty_arr.is_valid(q_idx))
            .then(|| ts_vals.get(t_idx))
            .flatten() else {
                b.append_null();
                continue;
            };
            let add_unit = match scalar_unit {
                Some(u) => u,
                None => {
                    let Some(s) = unit_acc.as_ref().and_then(|a| a.value_at(i)) else {
                        b.append_null();
                        continue;
                    };
                    *memo.get_or_try_insert(s, AddUnit::parse)?
                }
            };
            let qty = qty_arr.value(q_idx);
            let added = add_unit
                .delta_for_qty(qty, self.unit)
                .and_then(|d| if self.negate { d.negated() } else { Some(d) })
                .and_then(|d| {
                    if add_unit.is_physical() {
                        utc_tz.add_interval_ticks(
                            ticks,
                            self.unit,
                            d.months,
                            d.days,
                            d.sub_day_nanos,
                        )
                    } else {
                        self.tz.add_interval_ticks_with_span(
                            ticks,
                            self.unit,
                            d.months,
                            d.days,
                            d.sub_day_nanos,
                            &mut span,
                        )
                    }
                });
            match added {
                Some(v) => b.append_value(v),
                None if self.null_on_error => b.append_null(),
                None => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: add {qty} {add_unit:?} to timestamp; long overflow."
                    );
                }
            }
        }
        self.finish(b, all_scalars)
    }
}

impl ScalarUDFImpl for TimestampAddInterval {
    fn name(&self) -> &str {
        if self.null_on_error {
            "spark_try_timestamp_add_interval"
        } else {
            "spark_timestamp_add_interval"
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
        if !matches!(args.arg_fields.len(), 4 | 5) {
            return exec_err!(
                "`spark_timestamp_add_interval` requires 4 or 5 arguments, got {}",
                args.arg_fields.len()
            );
        }
        let Some(first) = args.arg_fields.first() else {
            return exec_err!("`spark_timestamp_add_interval` requires 4 or 5 arguments, got 0");
        };
        let (unit, out_tz) = canonical_ts_type(first.data_type())?;
        let qty_nullable = args.arg_fields.len() == 5
            && args.arg_fields.get(2).is_some_and(|f| {
                let leaf = unwrap_dictionary_and_ree(f.data_type());
                leaf.is_string()
                    || matches!(
                        leaf,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    )
            });
        let nullable = self.null_on_error
            || qty_nullable
            || args.arg_fields.iter().any(|f| {
                f.is_nullable()
                    || f.data_type().is_null()
                    || unpacked_values_nullable(f.data_type())
            });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(unit, out_tz),
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let parse_neg = |col: &ColumnarValue| match col {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(n))) => Ok(*n),
            other => exec_err!("invalid flag for `spark_timestamp_add_interval`: {other:?}"),
        };
        match args.args.as_slice() {
            [ts, iv, zone, neg] => {
                let (unit, out_tz) = canonical_ts_type(&ts.data_type())?;
                let ctx = AddEvalCtx {
                    unit,
                    tz: self.resolve_tz(zone, out_tz.is_some())?,
                    out_tz,
                    negate: parse_neg(neg)?,
                    null_on_error: self.null_on_error,
                    ansi_mode: self.ansi_mode,
                    number_rows: args.number_rows,
                };
                ctx.eval_interval(ts, iv)
            }
            [ts, add_unit, qty, zone, neg] => {
                let (unit, out_tz) = canonical_ts_type(&ts.data_type())?;
                let ctx = AddEvalCtx {
                    unit,
                    tz: self.resolve_tz(zone, out_tz.is_some())?,
                    out_tz,
                    negate: parse_neg(neg)?,
                    null_on_error: self.null_on_error,
                    ansi_mode: self.ansi_mode,
                    number_rows: args.number_rows,
                };
                ctx.eval_timestampadd(ts, add_unit, qty)
            }
            other => exec_err!(
                "`spark_timestamp_add_interval` requires 4 or 5 arguments, got {}",
                other.len()
            ),
        }
    }
}
