// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Date32Builder, Date64Array,
    PrimitiveArray, PrimitiveBuilder, new_empty_array, new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{CastOptions, cast_with_options, try_binary};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, Float64Type, Int32Type, Int64Type,
    IntervalDayTimeType, IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    IntervalDelta, MICROS_PER_DAY, MICROS_PER_SECOND, NANOS_PER_DAY, NANOS_PER_MICRO,
    NANOS_PER_MILLI, NANOS_PER_SECOND, civil_from_days, civil_from_days_i128, date32_add_days,
    date32_add_months, days_in_month,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::datetime::utils::common::{
    DateCol, PinnedTimeZone, StringArgAccessor, TimestampUnit, expand_binary_arrays,
    finish_timestamp_array, is_empty_or_any_all_null, parse_timestamp_unit, resolve_pinned_tz,
    scalar_str_ref, timestamp_ticks_and_nulls, to_primitive_array, unpack_array_if_encoded,
    unpack_columnar_to_array, wrap_columnar_output,
};
use crate::scalar::string::utils::memo::StrMemo;

const SECONDS_IN_31_DAY_MONTH: f64 = 31.0 * 86_400.0;

// ---------------------------------------------------------------------------
// Shared `IntervalCol` & `TimestampUnit` arithmetic helpers
// ---------------------------------------------------------------------------

enum IntervalCol<'a> {
    DurSec(&'a PrimitiveArray<DurationSecondType>),
    DurMs(&'a PrimitiveArray<DurationMillisecondType>),
    DurUs(&'a PrimitiveArray<DurationMicrosecondType>),
    DurNs(&'a PrimitiveArray<DurationNanosecondType>),
    YearMonth(&'a PrimitiveArray<IntervalYearMonthType>),
    DayTime(&'a PrimitiveArray<IntervalDayTimeType>),
    MonthDayNano(&'a PrimitiveArray<IntervalMonthDayNanoType>),
    DaysI32(&'a PrimitiveArray<Int32Type>),
    DaysI64(&'a PrimitiveArray<Int64Type>),
    Null,
}

impl<'a> IntervalCol<'a> {
    fn from_array(array: &'a ArrayRef, fn_name: &str) -> Result<Self> {
        let err = || {
            exec_datafusion_err!(
                "unexpected interval array type {} in `{fn_name}`",
                array.data_type()
            )
        };
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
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
            DataType::Int32 => array.as_primitive_opt().map(Self::DaysI32).ok_or_else(err),
            DataType::Int64 => array.as_primitive_opt().map(Self::DaysI64).ok_or_else(err),
            other => exec_err!("`{fn_name}` expects an interval or day offset, got {other}"),
        }
    }

    /// Returns `None` if the row is NULL, `Some(None)` if negating overflows, or
    /// `Some(Some(delta))` on success.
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
        let dur_delta = |ticks: i64, unit: TimeUnit| -> Option<IntervalDelta> {
            // Check `i64::MIN` negation overflow BEFORE widening to `i128` (Spark throws on
            // `-Duration(i64::MIN)`).
            let signed_ticks = if negate { ticks.checked_neg()? } else { ticks };
            IntervalDelta::from_duration(signed_ticks, unit, 1).map(norm)
        };
        match self {
            Self::Null => None,
            Self::DurSec(a) => a
                .is_valid(idx)
                .then(|| dur_delta(a.value(idx), TimeUnit::Second)),
            Self::DurMs(a) => a
                .is_valid(idx)
                .then(|| dur_delta(a.value(idx), TimeUnit::Millisecond)),
            Self::DurUs(a) => a
                .is_valid(idx)
                .then(|| dur_delta(a.value(idx), TimeUnit::Microsecond)),
            Self::DurNs(a) => a
                .is_valid(idx)
                .then(|| dur_delta(a.value(idx), TimeUnit::Nanosecond)),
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
                let days = i64::from(if negate {
                    v.days.checked_neg()?
                } else {
                    v.days
                });
                let nanos_i64 = if negate {
                    v.nanoseconds.checked_neg()?
                } else {
                    v.nanoseconds
                };
                let raw_ns = if keep_sub_us {
                    i128::from(nanos_i64)
                } else {
                    i128::from(nanos_i64 / 1_000 + (nanos_i64 % 1_000) / 500) * 1_000
                };
                Some(IntervalDelta::new(months, days, raw_ns))
            }),
            Self::DaysI32(a) => a.is_valid(idx).then(|| {
                let d = i64::from(a.value(idx));
                Some(IntervalDelta::new(0, if negate { -d } else { d }, 0))
            }),
            Self::DaysI64(a) => a.is_valid(idx).then(|| {
                let d = if negate {
                    a.value(idx).checked_neg()?
                } else {
                    a.value(idx)
                };
                Some(IntervalDelta::new(0, d, 0))
            }),
        }
    }
}

#[inline]
fn timestamp_unit_is_physical(unit: TimestampUnit) -> bool {
    matches!(
        unit,
        TimestampUnit::Microsecond
            | TimestampUnit::Millisecond
            | TimestampUnit::Second
            | TimestampUnit::Minute
            | TimestampUnit::Hour
    )
}

fn timestamp_unit_delta_for_qty(
    unit: TimestampUnit,
    qty: i64,
    ts_unit: TimeUnit,
) -> Option<IntervalDelta> {
    let check_us = matches!(ts_unit, TimeUnit::Microsecond | TimeUnit::Nanosecond);
    let elapsed = |us_mul: i64| -> Option<IntervalDelta> {
        let ns = if check_us {
            i128::from(qty.checked_mul(us_mul)?) * 1_000
        } else {
            i128::from(qty).checked_mul(i128::from(us_mul) * 1_000)?
        };
        Some(IntervalDelta::new(0, 0, ns))
    };
    match unit {
        TimestampUnit::Microsecond => Some(IntervalDelta::new(0, 0, i128::from(qty) * 1_000)),
        TimestampUnit::Millisecond => elapsed(1_000),
        TimestampUnit::Second => elapsed(1_000_000),
        TimestampUnit::Minute => elapsed(60_000_000),
        TimestampUnit::Hour => elapsed(3_600_000_000),
        TimestampUnit::Day => Some(IntervalDelta::new(
            0,
            i64::from(i32::try_from(qty).ok()?),
            0,
        )),
        TimestampUnit::Week => Some(IntervalDelta::new(
            0,
            i64::from(i32::try_from(qty).ok()?.checked_mul(7)?),
            0,
        )),
        TimestampUnit::Month => Some(IntervalDelta::new(
            i64::from(i32::try_from(qty).ok()?),
            0,
            0,
        )),
        TimestampUnit::Quarter => Some(IntervalDelta::new(
            i64::from(i32::try_from(qty).ok()?.checked_mul(3)?),
            0,
            0,
        )),
        TimestampUnit::Year => Some(IntervalDelta::new(
            i64::from(i32::try_from(qty).ok()?.checked_mul(12)?),
            0,
            0,
        )),
    }
}

// ---------------------------------------------------------------------------
// `TimestampAddInterval`: `TIMESTAMP / DATE64 +/- INTERVAL` & `timestampadd`
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum TemporalOutputKind {
    Timestamp(TimeUnit, Option<Arc<str>>),
    Date64,
}

impl TemporalOutputKind {
    fn from_data_type(dt: &DataType) -> Result<Self> {
        match unwrap_dictionary_and_ree(dt) {
            DataType::Timestamp(unit, tz) => Ok(Self::Timestamp(*unit, tz.clone())),
            DataType::Date64 => Ok(Self::Date64),
            other => {
                exec_err!(
                    "`spark_timestamp_add_interval` expects TIMESTAMP or DATE64, got {other:?}"
                )
            }
        }
    }

    #[inline]
    fn tick_unit(&self) -> TimeUnit {
        match self {
            Self::Timestamp(u, _) => *u,
            Self::Date64 => TimeUnit::Millisecond,
        }
    }

    #[inline]
    fn is_ltz(&self) -> bool {
        matches!(self, Self::Timestamp(_, Some(_)))
    }

    fn data_type(&self) -> DataType {
        match self {
            Self::Timestamp(u, tz) => DataType::Timestamp(*u, tz.clone()),
            Self::Date64 => DataType::Date64,
        }
    }
}

/// Spark's addition/subtraction of an interval (3-arg) or `timestampadd` unit+quantity (4-arg)
/// to/from `TIMESTAMP_LTZ`, `TIMESTAMP_NTZ` (all 4 Arrow `TimeUnit`s), or `Date64`.
///
/// Captures view-pinned `ansi_mode` and pre-parsed `SparkTimeZone` at construction time.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampAddInterval {
    null_on_error: bool,
    ansi_mode: bool,
    timezone: Option<PinnedTimeZone>,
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
        Self {
            null_on_error,
            ansi_mode,
            timezone: PinnedTimeZone::from_opt(timezone),
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.timezone = PinnedTimeZone::from_opt(timezone);
        self
    }

    pub fn null_on_error(&self) -> bool {
        self.null_on_error
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_ref().map(PinnedTimeZone::as_str)
    }

    fn resolve_tz(&self, is_ltz: bool, config: &ConfigOptions) -> Result<SparkTimeZone> {
        if !is_ltz {
            return Ok(SparkTimeZone::UTC);
        }
        resolve_pinned_tz(self.timezone.as_ref(), config)
    }
}

struct AddEvalCtx {
    out_kind: TemporalOutputKind,
    tz: SparkTimeZone,
    negate: bool,
    null_on_error: bool,
    ansi_mode: bool,
    number_rows: usize,
}

impl AddEvalCtx {
    fn unit(&self) -> TimeUnit {
        self.out_kind.tick_unit()
    }

    fn out_dt(&self) -> DataType {
        self.out_kind.data_type()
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
        let arr: ArrayRef = match &self.out_kind {
            TemporalOutputKind::Timestamp(unit, out_tz) => {
                finish_timestamp_array(values, nulls, *unit, out_tz.clone())
            }
            TemporalOutputKind::Date64 => Arc::new(Date64Array::new(values, nulls)),
        };
        wrap_columnar_output(arr, all_scalars)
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

    fn temporal_ticks_and_nulls<'a>(
        &self,
        arr: &'a ArrayRef,
    ) -> Result<(&'a [i64], Option<&'a NullBuffer>)> {
        match arr.data_type() {
            DataType::Date64 => {
                let d64 = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
                Ok((d64.values().as_ref(), d64.nulls()))
            }
            _ => {
                let (vals, nulls, _) = timestamp_ticks_and_nulls(arr)?;
                Ok((vals, nulls))
            }
        }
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
        let unit = self.unit();
        let keep_sub_us = unit == TimeUnit::Nanosecond;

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
        let (ts_vals, ts_nulls) = self.temporal_ticks_and_nulls(&ts_arr)?;
        let iv_view = IntervalCol::from_array(&iv_arr, "spark_timestamp_add_interval")?;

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

        let mut utc_span: Option<UtcSpan> = None;
        let mut local_span: Option<LocalSafeSpan> = None;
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
            match self.tz.add_interval_delta_with_spans(
                ticks,
                unit,
                delta,
                &mut utc_span,
                &mut local_span,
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
        let unit = self.unit();
        let (ts_scalar, qty_scalar) = (
            matches!(ts_col, ColumnarValue::Scalar(_)),
            matches!(qty_col, ColumnarValue::Scalar(_)),
        );
        let ts_arr =
            unpack_array_if_encoded(&ts_col.to_array(if ts_scalar { 1 } else { rows })?)?;
        let (ts_vals, ts_nulls) = self.temporal_ticks_and_nulls(&ts_arr)?;

        let qty_raw = unpack_columnar_to_array(qty_col, if qty_scalar { 1 } else { rows })?;
        let qty_arr = if *qty_raw.data_type() == DataType::Int64 {
            to_primitive_array::<Int64Type>(&qty_raw, "quantity", "timestampadd")?
        } else {
            let casted = cast_with_options(
                qty_raw.as_ref(),
                &DataType::Int64,
                &CastOptions {
                    safe: !self.ansi_mode,
                    ..Default::default()
                },
            )?;
            to_primitive_array::<Int64Type>(&casted, "quantity", "timestampadd")?
        };
        if qty_scalar && qty_arr.is_null(0) {
            return self.null_result(all_scalars, rows);
        }

        let scalar_unit = match unit_col {
            ColumnarValue::Scalar(sv) => match scalar_str_ref(sv)? {
                Some(s) => Some(parse_timestamp_unit(s, "TIMESTAMPADD", true)?),
                None => return self.null_result(all_scalars, rows),
            },
            ColumnarValue::Array(_) => None,
        };
        let unit_acc = if scalar_unit.is_none() {
            Some(StringArgAccessor::try_from_columnar(unit_col, rows)?)
        } else {
            None
        };

        let mut utc_span: Option<UtcSpan> = None;
        let mut local_span: Option<LocalSafeSpan> = None;
        let mut memo = StrMemo::<TimestampUnit>::new();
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
                    *memo.get_or_try_insert_ref(s, |raw| {
                        parse_timestamp_unit(raw, "TIMESTAMPADD", true)
                    })?
                }
            };
            let qty = qty_arr.value(q_idx);
            let added = timestamp_unit_delta_for_qty(add_unit, qty, unit)
                .and_then(|d| if self.negate { d.negated() } else { Some(d) })
                .and_then(|d| {
                    if timestamp_unit_is_physical(add_unit) {
                        SparkTimeZone::UTC.add_interval_ticks(
                            ticks,
                            unit,
                            d.months,
                            d.days,
                            d.sub_day_nanos,
                        )
                    } else {
                        self.tz.add_interval_delta_with_spans(
                            ticks,
                            unit,
                            d,
                            &mut utc_span,
                            &mut local_span,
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
        if !matches!(args.arg_fields.len(), 3 | 4) {
            return exec_err!(
                "`spark_timestamp_add_interval` requires 3 or 4 arguments, got {}",
                args.arg_fields.len()
            );
        }
        let Some(first) = args.arg_fields.first() else {
            return exec_err!("`spark_timestamp_add_interval` requires 3 or 4 arguments, got 0");
        };
        let out_kind = TemporalOutputKind::from_data_type(first.data_type())?;
        let nullable = self.null_on_error
            || args.arg_fields.iter().any(|f| {
                f.is_nullable()
                    || unwrap_dictionary_and_ree(f.data_type()).is_null()
                    || unpacked_values_nullable(f.data_type())
            });
        Ok(Arc::new(Field::new(
            self.name(),
            out_kind.data_type(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let parse_neg = |col: &ColumnarValue| match col {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(n))) => Ok(*n),
            other => exec_err!("invalid flag for `spark_timestamp_add_interval`: {other:?}"),
        };
        match args.args.as_slice() {
            [ts, iv, neg] => {
                let out_kind = TemporalOutputKind::from_data_type(&ts.data_type())?;
                let ctx = AddEvalCtx {
                    tz: self.resolve_tz(out_kind.is_ltz(), &args.config_options)?,
                    out_kind,
                    negate: parse_neg(neg)?,
                    null_on_error: self.null_on_error,
                    ansi_mode: self.ansi_mode,
                    number_rows: args.number_rows,
                };
                ctx.eval_interval(ts, iv)
            }
            [ts, add_unit, qty, neg] => {
                let out_kind = TemporalOutputKind::from_data_type(&ts.data_type())?;
                let ctx = AddEvalCtx {
                    tz: self.resolve_tz(out_kind.is_ltz(), &args.config_options)?,
                    out_kind,
                    negate: parse_neg(neg)?,
                    null_on_error: self.null_on_error,
                    ansi_mode: self.ansi_mode,
                    number_rows: args.number_rows,
                };
                ctx.eval_timestampadd(ts, add_unit, qty)
            }
            other => exec_err!(
                "`spark_timestamp_add_interval` requires 3 or 4 arguments, got {}",
                other.len()
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// `DateAddInterval`: `DATE +/- INTERVAL` (YearMonth / DayTime / MonthDayNano)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateAddInterval {
    session_timezone: PinnedTimeZone,
    negated: bool,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl DateAddInterval {
    pub fn new(session_timezone: Arc<str>, negated: bool, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            negated,
            ansi_mode,
            is_try,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }

    pub fn negated(&self) -> bool {
        self.negated
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
}

impl ScalarUDFImpl for DateAddInterval {
    fn name(&self) -> &str {
        match (self.negated, self.is_try) {
            (false, false) => "spark_date_add_interval",
            (true, false) => "spark_date_sub_interval",
            (false, true) => "spark_try_date_add_interval",
            (true, true) => "spark_try_date_sub_interval",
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
        let l = match unwrap_dictionary_and_ree(left) {
            DataType::Date32 | DataType::Date64 => left.clone(),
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
            DataType::Interval(_) | DataType::Duration(_) | DataType::Int32 | DataType::Int64 => {
                right.clone()
            }
            DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => {
                DataType::Int32
            }
            DataType::UInt32 => DataType::Int64,
            DataType::Null => DataType::Interval(IntervalUnit::MonthDayNano),
            _ => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "(DATE, INTERVAL | INT)",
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
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
                || unpacked_values_nullable(f.data_type())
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
        if !self.is_try
            && let ColumnarValue::Scalar(ScalarValue::Int32(Some(delta))) = right
        {
            let all_scalars = matches!(left, ColumnarValue::Scalar(_));
            if !all_scalars && args.number_rows == 0 {
                return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
            }
            let rows = if all_scalars { 1 } else { args.number_rows };
            let l_arr = unpack_columnar_to_array(left, rows)?;
            if let Some(d_arr) = l_arr.as_primitive_opt::<Date32Type>() {
                let signed = if self.negated {
                    -i64::from(*delta)
                } else {
                    i64::from(*delta)
                };
                let fn_name = self.name();
                let out = d_arr.try_unary::<_, Date32Type, _>(|d| {
                    date32_add_days(d, signed).ok_or_else(|| {
                        arrow::error::ArrowError::ComputeError(format!(
                            "[DATETIME_OVERFLOW] Date overflow in `{fn_name}`"
                        ))
                    })
                })?;
                return wrap_columnar_output(Arc::new(out), all_scalars);
            }
        }
        let (l_arr, r_arr, all_scalars) = expand_binary_arrays(left, right, args.number_rows)?;
        if l_arr.is_empty() {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
        }
        if !self.is_try
            && let (Some(d_arr), Some(i_arr)) = (
                l_arr.as_primitive_opt::<Date32Type>(),
                r_arr.as_primitive_opt::<Int32Type>(),
            )
        {
            let neg = self.negated;
            let fn_name = self.name();
            let out = try_binary::<_, _, _, Date32Type>(d_arr, i_arr, |d, delta| {
                let signed = if neg {
                    -i64::from(delta)
                } else {
                    i64::from(delta)
                };
                date32_add_days(d, signed).ok_or_else(|| {
                    arrow::error::ArrowError::ComputeError(format!(
                        "[DATETIME_OVERFLOW] Date overflow in `{fn_name}`"
                    ))
                })
            })?;
            return wrap_columnar_output(Arc::new(out), all_scalars);
        }
        let date_col = DateCol::from_array(&l_arr, self.name())?;
        let step_col = IntervalCol::from_array(&r_arr, self.name())?;
        let mut builder = Date32Builder::with_capacity(l_arr.len());
        let (mut tz_opt, mut utc_span, mut local_span) = (None, None, None);

        for i in 0..l_arr.len() {
            let Some(days_i64) = date_col.days_at(i) else {
                builder.append_null();
                continue;
            };
            let d = match step_col.delta_at(i, false, self.negated) {
                None => {
                    builder.append_null();
                    continue;
                }
                Some(None) if self.is_try => {
                    builder.append_null();
                    continue;
                }
                Some(None) => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Overflow negating interval in `{}`",
                        self.name()
                    );
                }
                Some(Some(delta)) => delta,
            };
            let Ok(days) = i32::try_from(days_i64) else {
                if self.is_try {
                    builder.append_null();
                    continue;
                }
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: add interval to date"
                );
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
                    None => *tz_opt.insert(self.session_timezone.resolve()?),
                };
                let res = tz
                    .days_to_utc_ticks_with_span(days, TimeUnit::Microsecond, &mut local_span)
                    .and_then(|ts| {
                        tz.add_interval_delta_with_spans(
                            ts,
                            TimeUnit::Microsecond,
                            d,
                            &mut utc_span,
                            &mut local_span,
                        )
                    })
                    .and_then(|ts| {
                        tz.utc_ticks_to_days_with_span(ts, TimeUnit::Microsecond, &mut utc_span)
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
        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// Shared `TsView` for `TimestampDiff` and `MonthsBetween`
// ---------------------------------------------------------------------------

enum TsTicks<'a> {
    Date32(&'a PrimitiveArray<Date32Type>),
    Date64(&'a PrimitiveArray<Date64Type>),
    Ts {
        values: &'a [i64],
        nulls: Option<&'a NullBuffer>,
        unit: TimeUnit,
    },
}

struct TsView<'a> {
    ticks: TsTicks<'a>,
    is_ltz: bool,
}

impl<'a> TsView<'a> {
    fn from_array(array: &'a ArrayRef, fn_name: &str) -> Result<Option<Self>> {
        match array.data_type() {
            DataType::Null => Ok(None),
            DataType::Date32 => {
                let a = array
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32 in `{fn_name}`"))?;
                Ok(Some(Self {
                    ticks: TsTicks::Date32(a),
                    is_ltz: false,
                }))
            }
            DataType::Date64 => {
                let a = array
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64 in `{fn_name}`"))?;
                Ok(Some(Self {
                    ticks: TsTicks::Date64(a),
                    is_ltz: false,
                }))
            }
            DataType::Timestamp(_, tz_opt) => {
                let (values, nulls, unit) = timestamp_ticks_and_nulls(array)?;
                Ok(Some(Self {
                    ticks: TsTicks::Ts {
                        values,
                        nulls,
                        unit,
                    },
                    is_ltz: tz_opt.is_some(),
                }))
            }
            other => exec_err!("`{fn_name}` expects DATE or TIMESTAMP, got {other}"),
        }
    }

    #[inline]
    fn local_nanos_at(
        &self,
        idx: usize,
        tz: &SparkTimeZone,
        span: &mut Option<UtcSpan>,
    ) -> Option<i128> {
        match &self.ticks {
            TsTicks::Date32(a) => (idx < a.len() && a.is_valid(idx))
                .then(|| i128::from(a.value(idx)) * i128::from(NANOS_PER_DAY)),
            TsTicks::Date64(a) => (idx < a.len() && a.is_valid(idx))
                .then(|| i128::from(a.value(idx)) * i128::from(NANOS_PER_MILLI)),
            TsTicks::Ts {
                values,
                nulls,
                unit,
            } => {
                let &v = (!nulls.is_some_and(|n| n.is_null(idx)))
                    .then(|| values.get(idx))
                    .flatten()?;
                let base_ns = match unit {
                    TimeUnit::Second => i128::from(v) * i128::from(NANOS_PER_SECOND),
                    TimeUnit::Millisecond => i128::from(v) * i128::from(NANOS_PER_MILLI),
                    TimeUnit::Microsecond => i128::from(v) * i128::from(NANOS_PER_MICRO),
                    TimeUnit::Nanosecond => i128::from(v),
                };
                if self.is_ltz {
                    let off = tz.offset_secs_at_utc_ticks_with_span(v, *unit, span);
                    Some(base_ns + i128::from(off) * i128::from(NANOS_PER_SECOND))
                } else {
                    Some(base_ns)
                }
            }
        }
    }

    #[inline]
    fn utc_and_off_us(
        &self,
        idx: usize,
        tz: &SparkTimeZone,
        span: &mut Option<UtcSpan>,
    ) -> Option<(i128, i32)> {
        match &self.ticks {
            TsTicks::Date32(a) => (idx < a.len() && a.is_valid(idx))
                .then(|| (i128::from(a.value(idx)) * i128::from(MICROS_PER_DAY), 0)),
            TsTicks::Date64(a) => {
                (idx < a.len() && a.is_valid(idx)).then(|| (i128::from(a.value(idx)) * 1_000, 0))
            }
            TsTicks::Ts {
                values,
                nulls,
                unit,
            } => {
                let &v = (!nulls.is_some_and(|n| n.is_null(idx)))
                    .then(|| values.get(idx))
                    .flatten()?;
                let us = match unit {
                    TimeUnit::Second => i128::from(v) * i128::from(MICROS_PER_SECOND),
                    TimeUnit::Millisecond => i128::from(v) * 1_000,
                    TimeUnit::Microsecond => i128::from(v),
                    TimeUnit::Nanosecond => i128::from(v.div_euclid(NANOS_PER_MICRO)),
                };
                let off = if self.is_ltz {
                    tz.offset_secs_at_utc_ticks_with_span(v, *unit, span)
                } else {
                    0
                };
                Some((us, off))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// `timestampdiff(unit, start, end)`
// ---------------------------------------------------------------------------

fn compute_timestamp_diff(unit: TimestampUnit, s_ns: i128, e_ns: i128) -> Result<i64> {
    let day_ns = i128::from(NANOS_PER_DAY);
    let q = match unit {
        TimestampUnit::Microsecond => (e_ns - s_ns) / 1_000,
        TimestampUnit::Millisecond => (e_ns - s_ns) / 1_000_000,
        TimestampUnit::Second => (e_ns - s_ns) / 1_000_000_000,
        TimestampUnit::Minute => (e_ns - s_ns) / 60_000_000_000,
        TimestampUnit::Hour => (e_ns - s_ns) / 3_600_000_000_000,
        TimestampUnit::Day => (e_ns - s_ns) / day_ns,
        TimestampUnit::Week => (e_ns - s_ns) / (7 * day_ns),
        TimestampUnit::Month | TimestampUnit::Quarter | TimestampUnit::Year => {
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
            match unit {
                TimestampUnit::Quarter => months / 3,
                TimestampUnit::Year => months / 12,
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

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampDiff {
    session_timezone: PinnedTimeZone,
    signature: Signature,
}

impl TimestampDiff {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }
}

fn eval_datediff_2arg(
    end_arg: &ColumnarValue,
    start_arg: &ColumnarValue,
    number_rows: usize,
) -> Result<ColumnarValue> {
    let (e_arr, s_arr, all_scalars) = expand_binary_arrays(end_arg, start_arg, number_rows)?;
    if !all_scalars && e_arr.is_empty() {
        return Ok(ColumnarValue::Array(new_empty_array(&DataType::Int32)));
    }
    if let (Some(e_d32), Some(s_d32)) = (
        e_arr.as_primitive_opt::<Date32Type>(),
        s_arr.as_primitive_opt::<Date32Type>(),
    ) {
        let out = try_binary::<_, _, _, Int32Type>(e_d32, s_d32, |e, s| {
            e.checked_sub(s).ok_or_else(|| {
                arrow::error::ArrowError::ComputeError(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: datediff; integer overflow."
                        .to_string(),
                )
            })
        })?;
        return wrap_columnar_output(Arc::new(out), all_scalars);
    }
    let e_col = DateCol::from_array(&e_arr, "datediff")?;
    let s_col = DateCol::from_array(&s_arr, "datediff")?;
    let mut b = PrimitiveBuilder::<Int32Type>::with_capacity(e_arr.len());
    for i in 0..e_arr.len() {
        let (Some(end_days), Some(start_days)) = (e_col.days_at(i), s_col.days_at(i)) else {
            b.append_null();
            continue;
        };
        let diff = i128::from(end_days) - i128::from(start_days);
        let d32 = i32::try_from(diff).map_err(|_| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: datediff; integer overflow."
            )
        })?;
        b.append_value(d32);
    }
    wrap_columnar_output(Arc::new(b.finish()), all_scalars)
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
        let out_dt = match args.arg_fields.len() {
            2 => DataType::Int32,
            3 => DataType::Int64,
            n => return Err(invalid_arg_count_exec_err(self.name(), (2, 3), n)),
        };
        let nullable = args.arg_fields.iter().any(|f| {
            f.is_nullable()
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
                || unpacked_values_nullable(f.data_type())
        });
        Ok(Arc::new(Field::new(self.name(), out_dt, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [end_arg, start_arg] = args.args.as_slice() {
            return eval_datediff_2arg(end_arg, start_arg, args.number_rows);
        }
        let [unit_arg, start_arg, end_arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 3),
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
        let tz = self.session_timezone.resolve()?;
        if matches!(unit_arg, ColumnarValue::Scalar(sv) if sv.is_null()) {
            return wrap_columnar_output(new_null_array(&DataType::Int64, rows), all_scalars);
        }
        let unit_acc = StringArgAccessor::try_from_columnar(unit_arg, rows)?;
        let s_arr = unpack_columnar_to_array(start_arg, rows)?;
        let e_arr = unpack_columnar_to_array(end_arg, rows)?;
        if s_arr.len() != e_arr.len() || s_arr.len() != unit_acc.len() {
            return exec_err!("`timestampdiff` input arrays must have equal length");
        }
        let (s_view, e_view) = (
            TsView::from_array(&s_arr, self.name())?,
            TsView::from_array(&e_arr, self.name())?,
        );
        let (mut s_span, mut e_span) = (None, None);
        let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(rows);

        if let Some(scalar_u) = unit_acc.as_scalar_str() {
            let Some(u_str) = scalar_u else {
                return wrap_columnar_output(new_null_array(&DataType::Int64, rows), all_scalars);
            };
            let u = parse_timestamp_unit(u_str, "TIMESTAMPDIFF", false)?;
            for i in 0..rows {
                let (Some(s_ns), Some(e_ns)) = (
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
                b.append_value(compute_timestamp_diff(u, s_ns, e_ns)?);
            }
            return wrap_columnar_output(Arc::new(b.finish()), all_scalars);
        }

        let mut memo = StrMemo::<TimestampUnit>::new();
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
            let u = *memo.get_or_try_insert_ref(u_str, |raw| {
                parse_timestamp_unit(raw, "TIMESTAMPDIFF", false)
            })?;
            b.append_value(compute_timestamp_diff(u, s_ns, e_ns)?);
        }
        wrap_columnar_output(Arc::new(b.finish()), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// `months_between(ts1, ts2[, roundOff])`
// ---------------------------------------------------------------------------

/// Parses Spark boolean string literals (trimming ASCII control chars `<= ' '` per Java `trim`).
fn parse_spark_bool_str(raw: &str) -> Option<bool> {
    let trimmed = raw.trim_matches(|c: char| c <= ' ');
    if trimmed.eq_ignore_ascii_case("true")
        || trimmed.eq_ignore_ascii_case("t")
        || trimmed.eq_ignore_ascii_case("yes")
        || trimmed.eq_ignore_ascii_case("y")
        || trimmed == "1"
    {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false")
        || trimmed.eq_ignore_ascii_case("f")
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("n")
        || trimmed == "0"
    {
        Some(false)
    } else {
        None
    }
}

fn extract_boolean_arg(col: &ColumnarValue, ansi_mode: bool, rows: usize) -> Result<BooleanArray> {
    let arr = unpack_columnar_to_array(col, rows)?;
    match arr.data_type() {
        DataType::Null => Ok(BooleanArray::new_null(rows)),
        DataType::Boolean => arr
            .as_boolean_opt()
            .cloned()
            .ok_or_else(|| exec_datafusion_err!("expected BooleanArray in `months_between`")),
        dt if dt.is_string() => {
            let acc = StringArgAccessor::try_from_array(&arr)?;
            let mut b = BooleanBuilder::with_capacity(acc.len());
            for i in 0..acc.len() {
                match acc.value_at(i) {
                    None => b.append_null(),
                    Some(s) => match parse_spark_bool_str(s) {
                        Some(v) => b.append_value(v),
                        None if !ansi_mode => b.append_null(),
                        None => {
                            return exec_err!(
                                "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"BOOLEAN\" because it is malformed."
                            );
                        }
                    },
                }
            }
            Ok(b.finish())
        }
        _ => {
            let casted = cast_with_options(
                arr.as_ref(),
                &DataType::Boolean,
                &CastOptions {
                    safe: !ansi_mode,
                    ..Default::default()
                },
            )?;
            casted
                .as_boolean_opt()
                .cloned()
                .ok_or_else(|| exec_datafusion_err!("expected BooleanArray in `months_between`"))
        }
    }
}

fn months_between_local_info_i128(
    tz: &SparkTimeZone,
    is_fixed_tz: bool,
    utc_us: i128,
    off: i32,
    is_ltz: bool,
    utc_span: Option<UtcSpan>,
    local_span: &mut Option<LocalSafeSpan>,
) -> Option<(i64, u8, u8, bool, i128)> {
    let day_us = i128::from(MICROS_PER_DAY);
    let off_us = i128::from(off) * i128::from(MICROS_PER_SECOND);
    let local_us = utc_us + off_us;
    let local_days = local_us.div_euclid(day_us);
    let (y, m, d) = civil_from_days_i128(local_days)?;
    let day_start = if is_ltz {
        let cand_start = local_days * day_us - off_us;
        let span_covers_day = is_fixed_tz
            || utc_span.is_some_and(|s| {
                cand_start >= i128::from(s.start_utc_micros)
                    && cand_start + (day_us - 1) <= i128::from(s.end_utc_micros_inclusive)
            });
        if span_covers_day {
            cand_start
        } else {
            i32::try_from(local_days)
                .ok()
                .and_then(|d32| {
                    tz.days_to_utc_ticks_with_span(d32, TimeUnit::Microsecond, local_span)
                })
                .map(i128::from)
                .unwrap_or(cand_start)
        }
    } else {
        local_days * day_us
    };
    Some((
        y,
        m,
        d,
        Some(d) == days_in_month(y, m),
        (utc_us - day_start) / i128::from(MICROS_PER_SECOND),
    ))
}

/// Computes `(year, month, day, is_last_day_of_month, seconds_in_day)` using an `i64` fast path
/// (eliminating ~18 software `i128` `__divti3` libcalls per row across 100% of `TimestampMicrosecond`).
fn months_between_local_info(
    tz: &SparkTimeZone,
    is_fixed_tz: bool,
    utc_us: i128,
    off: i32,
    is_ltz: bool,
    utc_span: Option<UtcSpan>,
    local_span: &mut Option<LocalSafeSpan>,
) -> Option<(i64, u8, u8, bool, i128)> {
    if let Ok(u64) = i64::try_from(utc_us)
        && let Some(off_us) = i64::from(off).checked_mul(MICROS_PER_SECOND)
        && let Some(local_us) = u64.checked_add(off_us)
    {
        let local_days = local_us.div_euclid(MICROS_PER_DAY);
        let (y, m, d) = civil_from_days(local_days);
        let day_start_opt = if is_ltz {
            local_days
                .checked_mul(MICROS_PER_DAY)
                .and_then(|ds| ds.checked_sub(off_us))
                .map(|cand_start| {
                    let span_covers_day = is_fixed_tz
                        || utc_span.is_some_and(|s| {
                            cand_start >= s.start_utc_micros
                                && cand_start
                                    .checked_add(MICROS_PER_DAY - 1)
                                    .is_some_and(|end| end <= s.end_utc_micros_inclusive)
                        });
                    if span_covers_day {
                        cand_start
                    } else {
                        i32::try_from(local_days)
                            .ok()
                            .and_then(|d32| {
                                tz.days_to_utc_ticks_with_span(
                                    d32,
                                    TimeUnit::Microsecond,
                                    local_span,
                                )
                            })
                            .unwrap_or(cand_start)
                    }
                })
        } else {
            local_days.checked_mul(MICROS_PER_DAY)
        };
        if let Some(day_start) = day_start_opt
            && let Some(diff_us) = u64.checked_sub(day_start)
        {
            return Some((
                y,
                m,
                d,
                Some(d) == days_in_month(y, m),
                i128::from(diff_us / MICROS_PER_SECOND),
            ));
        }
    }
    months_between_local_info_i128(tz, is_fixed_tz, utc_us, off, is_ltz, utc_span, local_span)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MonthsBetween {
    session_timezone: PinnedTimeZone,
    ansi_mode: bool,
    signature: Signature,
}

impl MonthsBetween {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            ansi_mode,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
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
        let nullable = args.arg_fields.iter().any(|f| {
            f.is_nullable()
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
                || unpacked_values_nullable(f.data_type())
        }) || (!self.ansi_mode
            && args
                .arg_fields
                .get(2)
                .is_some_and(|f| unwrap_dictionary_and_ree(f.data_type()).is_string()));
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
            other => {
                return Err(invalid_arg_count_exec_err(self.name(), (2, 3), other.len()));
            }
        };
        let all_scalars = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if !all_scalars && args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Float64)));
        }
        let rows = if all_scalars { 1 } else { args.number_rows };
        if is_empty_or_any_all_null(rows, &args.args) {
            return wrap_columnar_output(new_null_array(&DataType::Float64, rows), all_scalars);
        }
        let tz = self.session_timezone.resolve()?;
        let (a1, a2) = (
            unpack_columnar_to_array(ts1_arg, rows)?,
            unpack_columnar_to_array(ts2_arg, rows)?,
        );
        if a1.len() != a2.len() {
            return exec_err!(
                "`months_between` input array length mismatch: {} vs {}",
                a1.len(),
                a2.len()
            );
        }
        let (v1, v2) = (
            TsView::from_array(&a1, self.name())?,
            TsView::from_array(&a2, self.name())?,
        );
        let (scalar_r, arr_r) = match round_opt {
            None => (Some(true), None),
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(b)))) => (Some(*b), None),
            Some(col) => (None, Some(extract_boolean_arg(col, self.ansi_mode, rows)?)),
        };

        let ltz1 = v1.as_ref().is_some_and(|v| v.is_ltz);
        let ltz2 = v2.as_ref().is_some_and(|v| v.is_ltz);
        let is_fixed_tz = tz.fixed_offset_secs().is_some();
        let (mut s1, mut s2) = (None, None);
        let (mut ls1, mut ls2) = (None, None);
        let mut b = PrimitiveBuilder::<Float64Type>::with_capacity(rows);
        for i in 0..rows {
            let r_flag = scalar_r.or_else(|| {
                arr_r
                    .as_ref()
                    .and_then(|a| (i < a.len() && a.is_valid(i)).then(|| a.value(i)))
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
            let (y1, m1, d1, last1, sec1) =
                months_between_local_info(&tz, is_fixed_tz, u1, off1, ltz1, s1, &mut ls1)
                    .ok_or_else(ovf)?;
            let (y2, m2, d2, last2, sec2) =
                months_between_local_info(&tz, is_fixed_tz, u2, off2, ltz2, s2, &mut ls2)
                    .ok_or_else(ovf)?;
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
        wrap_columnar_output(Arc::new(b.finish()), all_scalars)
    }
}
