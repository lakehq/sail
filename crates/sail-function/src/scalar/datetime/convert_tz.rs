// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, NullBufferBuilder, PrimitiveArray, downcast_dictionary_array,
    new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef, Int16Type, Int32Type,
    Int64Type, RunEndIndexType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::expr::Cast;
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Volatility,
};
use datafusion_expr_common::signature::Signature;
use sail_common::datetime::calendar::{
    MICROS_PER_SECOND, MILLIS_PER_DAY, MILLIS_PER_SECOND, NANOS_PER_MICRO, NANOS_PER_SECOND,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null,
};

const CUT_NEIGHBORHOOD_MICROS: i64 = 36 * 3_600 * 1_000_000;

/// Returns `true` when `dt` is `Timestamp(_, None)` or recursively contains `Timestamp(_, None)`
/// across any of Arrow's 10 container/encoding types.
pub fn has_timestamp_ntz(dt: &DataType) -> bool {
    match dt {
        DataType::Timestamp(_, None) => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_timestamp_ntz(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => has_timestamp_ntz(f.data_type()),
        DataType::Dictionary(_, v) => has_timestamp_ntz(v),
        DataType::RunEndEncoded(_, f) => has_timestamp_ntz(f.data_type()),
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| has_timestamp_ntz(f.data_type())),
        _ => false,
    }
}

/// Returns `true` when `tz`'s UTC offset is constant across checked `[u_ticks - 36h, u_ticks + 36h]`.
pub fn is_offset_stable_36h(tz: &SparkTimeZone, u_ticks: i64, unit: TimeUnit) -> bool {
    if tz.is_fixed_offset() {
        return true;
    }
    let maybe_us = match unit {
        TimeUnit::Microsecond => Some(u_ticks),
        TimeUnit::Nanosecond => Some(u_ticks.div_euclid(NANOS_PER_MICRO)),
        TimeUnit::Millisecond => u_ticks.checked_mul(1_000),
        TimeUnit::Second => u_ticks.checked_mul(MICROS_PER_SECOND),
    };
    let Some(u_us) = maybe_us else {
        // Beyond ±292,000 years: pre-1800 LMT and non-recurring post-2099 zones are constant;
        // post-2099 recurring-DST zones cannot be proven constant without folding.
        if u_ticks < 0 {
            return true;
        }
        return false;
    };
    let (Some(u_lo), Some(u_hi)) = (
        u_us.checked_sub(CUT_NEIGHBORHOOD_MICROS),
        u_us.checked_add(CUT_NEIGHBORHOOD_MICROS),
    ) else {
        return false;
    };
    let span = tz.utc_span_at_micros(u_us);
    span.contains(u_lo) && span.contains(u_hi)
}

/// Checks the §1.4.2 Bijective-Monotone Cut invariant for unwrapping
/// `CAST(ntz AS TIMESTAMP_LTZ) <op> u_const` to `ntz <op> w_const`.
///
/// Returns `Some(w_const)` iff:
/// 1. `w_const = g_tz(u_const)` fits in `i64` (with `< i64::MAX` headroom for `Range` preimages)
///    and `f_tz(w_const) == u_const`;
/// 2. `u_const` lies strictly outside every fall-back overlap window `[u_1 - F, u_1 + F)` and
///    every post-spring-forward 2-to-1 window `[u_0, u_0 + G)`, with at most one monotone
///    transition within checked `±36h`.
pub fn bijective_monotone_local_ticks(
    tz: &SparkTimeZone,
    u_ticks: i64,
    unit: TimeUnit,
) -> Option<i64> {
    if !tz.is_fixed_offset() {
        let u_us = match unit {
            TimeUnit::Microsecond => u_ticks,
            TimeUnit::Nanosecond => u_ticks.div_euclid(NANOS_PER_MICRO),
            TimeUnit::Millisecond => u_ticks.checked_mul(1_000)?,
            TimeUnit::Second => u_ticks.checked_mul(MICROS_PER_SECOND)?,
        };
        let u_lo = u_us.checked_sub(CUT_NEIGHBORHOOD_MICROS)?;
        let u_hi = u_us.checked_add(CUT_NEIGHBORHOOD_MICROS)?;
        let span = tz.utc_span_at_micros(u_us);
        if !(span.contains(u_lo) && span.contains(u_hi)) {
            let has_prev = span.start_utc_micros > u_lo;
            let has_next = span.end_utc_micros_inclusive < u_hi;
            if has_prev && has_next {
                return None;
            }
            if has_prev {
                let prev_probe = span.start_utc_micros.checked_sub(1)?;
                let prev_span = tz.utc_span_at_micros(prev_probe);
                if !prev_span.contains(u_lo) {
                    return None;
                }
                let delta_secs = i64::from(span.offset_secs) - i64::from(prev_span.offset_secs);
                let window_us = delta_secs.unsigned_abs() as i64 * MICROS_PER_SECOND;
                // Excludes both spring-forward post-gap `[u_0, u_0 + G)` and fall-back `[u_1, u_1 + F)`.
                if u_us < span.start_utc_micros.saturating_add(window_us) {
                    return None;
                }
            }
            if has_next {
                let next_probe = span.end_utc_micros_inclusive.checked_add(1)?;
                let next_span = tz.utc_span_at_micros(next_probe);
                if !next_span.contains(u_hi) {
                    return None;
                }
                let delta_secs = i64::from(next_span.offset_secs) - i64::from(span.offset_secs);
                if delta_secs < 0 {
                    let fallback_us = (-delta_secs) * MICROS_PER_SECOND;
                    // Excludes fall-back first-occurrence `[u_1 - F, u_1)`.
                    if u_us >= next_probe.saturating_sub(fallback_us) {
                        return None;
                    }
                }
            }
        }
    }

    let w_ticks = tz.utc_to_local_ticks(u_ticks, unit)?;
    if tz.local_to_utc_ticks(w_ticks, unit) != Some(u_ticks) {
        return None;
    }
    let _ = w_ticks.checked_add(1)?;
    Some(w_ticks)
}

/// Computes checked UTC tick bounds `[S(days), S(days + 1))` in `unit` for local calendar `days`
/// in `tz`, requiring `S(days) < S(days + 1)` (rejecting skipped calendar days like
/// `Pacific/Apia 2011-12-30`) and `±36h` offset-stability at both endpoints.
pub fn date_utc_bounds_ticks(tz: &SparkTimeZone, days: i32, unit: TimeUnit) -> Option<(i64, i64)> {
    let next_days = days.checked_add(1)?;
    let lower = tz.days_to_utc_ticks(days, unit)?;
    let upper = tz.days_to_utc_ticks(next_days, unit)?;
    if lower >= upper {
        return None;
    }
    if !is_offset_stable_36h(tz, lower, unit) || !is_offset_stable_36h(tz, upper, unit) {
        return None;
    }
    Some((lower, upper))
}

/// How [`ConvertTz`] converts values between time zones or between `TIMESTAMP_NTZ` and `TIMESTAMP_LTZ`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ConvertTzMode {
    /// 3-argument `convert_timezone(src_tz, tgt_tz, ts)`, `from_utc_timestamp`, or `to_utc_timestamp`.
    #[default]
    Function,
    /// 1-argument (or 3-argument) strict `CAST`, raising `[DATETIME_OVERFLOW]` on `i64` overflow.
    Cast,
    /// 1-argument (or 3-argument) `TRY_CAST`, returning `NULL` on `i64` overflow.
    TryCast,
}

/// Vectorized timezone converter backed directly by [`SparkTimeZone`].
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConvertTz {
    mode: ConvertTzMode,
    output_ltz: bool,
    fixed_source_tz: Option<Arc<str>>,
    fixed_target_tz: Option<Arc<str>>,
    signature: Signature,
}

impl Default for ConvertTz {
    fn default() -> Self {
        Self::new()
    }
}

impl ConvertTz {
    pub fn new() -> Self {
        Self::from_parts(ConvertTzMode::Function, false, None, None)
    }

    pub fn new_with_ltz_output() -> Self {
        Self::from_parts(ConvertTzMode::Function, true, None, None)
    }

    pub fn cast(is_try: bool) -> Self {
        Self::from_parts(
            if is_try {
                ConvertTzMode::TryCast
            } else {
                ConvertTzMode::Cast
            },
            false,
            None,
            None,
        )
    }

    pub fn fixed_cast(
        is_try: bool,
        output_ltz: bool,
        fixed_source_tz: Option<Arc<str>>,
        fixed_target_tz: Option<Arc<str>>,
    ) -> Self {
        Self::from_parts(
            if is_try {
                ConvertTzMode::TryCast
            } else {
                ConvertTzMode::Cast
            },
            output_ltz,
            fixed_source_tz,
            fixed_target_tz,
        )
    }

    pub fn from_parts(
        mode: ConvertTzMode,
        output_ltz: bool,
        fixed_source_tz: Option<Arc<str>>,
        fixed_target_tz: Option<Arc<str>>,
    ) -> Self {
        Self {
            mode,
            output_ltz,
            fixed_source_tz,
            fixed_target_tz,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    /// 1-argument `TIMESTAMP_NTZ -> TIMESTAMP_LTZ` cast reading wall-clock in `timezone`.
    pub fn cast_ntz_to_ltz(timezone: Arc<str>, is_try: bool) -> Self {
        Self::from_parts(
            if is_try {
                ConvertTzMode::TryCast
            } else {
                ConvertTzMode::Cast
            },
            true,
            Some(timezone),
            Some(Arc::from("UTC")),
        )
    }

    /// 1-argument `TIMESTAMP_LTZ -> TIMESTAMP_NTZ` cast localizing UTC instant in `timezone`.
    pub fn cast_ltz_to_ntz(timezone: Arc<str>, is_try: bool) -> Self {
        Self::from_parts(
            if is_try {
                ConvertTzMode::TryCast
            } else {
                ConvertTzMode::Cast
            },
            false,
            Some(Arc::from("UTC")),
            Some(timezone),
        )
    }

    pub fn with_output_ltz(mut self, output_ltz: bool) -> Self {
        self.output_ltz = output_ltz;
        self
    }

    pub fn with_fixed_timezones(
        mut self,
        source: Option<Arc<str>>,
        target: Option<Arc<str>>,
    ) -> Self {
        self.fixed_source_tz = source;
        self.fixed_target_tz = target;
        self
    }

    pub fn with_fixed_zones(self, source: Option<Arc<str>>, target: Option<Arc<str>>) -> Self {
        self.with_fixed_timezones(source, target)
    }

    pub fn mode(&self) -> ConvertTzMode {
        self.mode
    }

    pub fn output_ltz(&self) -> bool {
        self.output_ltz
    }

    pub fn fixed_source_tz(&self) -> Option<&str> {
        self.fixed_source_tz.as_deref()
    }

    pub fn fixed_target_tz(&self) -> Option<&str> {
        self.fixed_target_tz.as_deref()
    }

    pub fn fixed_source_tz_arc(&self) -> Option<&Arc<str>> {
        self.fixed_source_tz.as_ref()
    }

    pub fn fixed_target_tz_arc(&self) -> Option<&Arc<str>> {
        self.fixed_target_tz.as_ref()
    }

    fn out_tz(&self) -> Option<Arc<str>> {
        self.output_ltz.then(|| Arc::from("UTC"))
    }

    fn output_data_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let ts = match arg_types {
            [ts] if self.mode != ConvertTzMode::Function => ts,
            [_, _, ts] => ts,
            _ => {
                return plan_err!(
                    "`convert_tz` expects 1 argument (cast mode) or 3 arguments (from, to, timestamp), got {}",
                    arg_types.len()
                );
            }
        };
        let out_tz = self.out_tz();
        match unwrap_dictionary_and_ree(ts) {
            DataType::Timestamp(unit, _) => Ok(DataType::Timestamp(*unit, out_tz)),
            DataType::Date32 | DataType::Date64 => {
                Ok(DataType::Timestamp(TimeUnit::Microsecond, out_tz))
            }
            DataType::Null => Ok(DataType::Timestamp(TimeUnit::Microsecond, out_tz)),
            other => plan_err!("`convert_tz` expects TIMESTAMP or DATE input, got {other:?}"),
        }
    }
}

impl ScalarUDFImpl for ConvertTz {
    fn name(&self) -> &str {
        "convert_tz"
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
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = self.output_data_type(&arg_types)?;
        let nullable = self.mode == ConvertTzMode::TryCast
            || args
                .arg_fields
                .iter()
                .any(|field| field.is_nullable() || unpacked_values_nullable(field.data_type()));
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    fn is_strict(&self) -> bool {
        self.mode != ConvertTzMode::Function
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let data_type = match input {
            [value] if value.data_type().is_null() => {
                DataType::Timestamp(TimeUnit::Microsecond, self.out_tz())
            }
            [_, _, value] if value.data_type().is_null() => {
                DataType::Timestamp(TimeUnit::Microsecond, self.out_tz())
            }
            _ => {
                let arg_types = input
                    .iter()
                    .map(|interval| interval.data_type())
                    .collect::<Vec<_>>();
                self.output_data_type(&arg_types)?
            }
        };
        Interval::make_unbounded(&data_type)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        if let ([input], Some(src_raw), Some(tgt_raw)) =
            (inputs, self.fixed_source_tz(), self.fixed_target_tz())
            && let (Ok(src_tz), Ok(tgt_tz)) =
                (SparkTimeZone::parse(src_raw), SparkTimeZone::parse(tgt_raw))
            && src_tz.is_fixed_offset()
            && tgt_tz.is_fixed_offset()
            && (self.mode == ConvertTzMode::Cast || src_tz == tgt_tz)
        {
            return Ok(input.sort_properties);
        }
        Ok(SortProperties::Unordered)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.as_slice() {
            [value] => self.invoke_cast_1arg(value, args.number_rows),
            [from_col, to_col, ts_col] => {
                self.invoke_3arg(from_col, to_col, ts_col, args.number_rows)
            }
            other => exec_err!("`convert_tz` expects 1 or 3 arguments, got {}", other.len()),
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        if self.mode == ConvertTzMode::Function {
            return Ok(PreimageResult::None);
        }
        let (src_tz, tgt_tz, value_expr) = match args {
            [value] => {
                let (Some(src), Some(tgt)) = (self.fixed_source_tz(), self.fixed_target_tz())
                else {
                    return Ok(PreimageResult::None);
                };
                let (Ok(src), Ok(tgt)) = (SparkTimeZone::parse(src), SparkTimeZone::parse(tgt))
                else {
                    return Ok(PreimageResult::None);
                };
                (src, tgt, value)
            }
            [from, to, value] => {
                let (Some(Ok(src)), Some(Ok(tgt))) = (
                    literal_string(from).map(SparkTimeZone::parse),
                    literal_string(to).map(SparkTimeZone::parse),
                ) else {
                    return Ok(PreimageResult::None);
                };
                (src, tgt, value)
            }
            _ => return Ok(PreimageResult::None),
        };

        // Guard #3: Never unwrap `TryCast` when non-zero or DST offset could map extreme non-null
        // `i64` inputs to `NULL`.
        if self.mode == ConvertTzMode::TryCast && !(src_tz == tgt_tz && src_tz.is_fixed_offset()) {
            return Ok(PreimageResult::None);
        }

        let value_dt = value_expr.get_type(info.schema())?;
        let DataType::Timestamp(unit, val_tz) = value_dt else {
            return Ok(PreimageResult::None);
        };
        let Some(lit_ticks) = literal_timestamp_ticks(lit_expr, unit) else {
            return Ok(PreimageResult::None);
        };

        let start_ticks = if src_tz == tgt_tz && src_tz.is_fixed_offset() {
            lit_ticks
        } else if tgt_tz.is_fixed_zero_offset() {
            // NTZ (in `src_tz`) -> LTZ (`UTC`): `lit_ticks` is `u_const`.
            let Some(w) = bijective_monotone_local_ticks(&src_tz, lit_ticks, unit) else {
                return Ok(PreimageResult::None);
            };
            w
        } else if src_tz.is_fixed_zero_offset() {
            // LTZ (`UTC`) -> NTZ (in `tgt_tz`): `lit_ticks` is `w_const`.
            // Only bijective when `tgt_tz` has a single inverse and is offset-stable within ±36h.
            let Some(u) = tgt_tz.local_to_utc_ticks(lit_ticks, unit) else {
                return Ok(PreimageResult::None);
            };
            if tgt_tz.utc_to_local_ticks(u, unit) != Some(lit_ticks)
                || !is_offset_stable_36h(&tgt_tz, u, unit)
            {
                return Ok(PreimageResult::None);
            }
            u
        } else {
            return Ok(PreimageResult::None);
        };

        let Some(end_ticks) = start_ticks.checked_add(1) else {
            return Ok(PreimageResult::None);
        };
        let lower = make_timestamp_scalar(start_ticks, unit, val_tz.clone());
        let upper = make_timestamp_scalar(end_ticks, unit, val_tz);
        Ok(PreimageResult::Range {
            expr: value_expr.clone(),
            interval: Box::new(Interval::try_new(lower, upper)?),
        })
    }
}

impl ConvertTz {
    fn invoke_cast_1arg(&self, value: &ColumnarValue, number_rows: usize) -> Result<ColumnarValue> {
        let out_dt = self.output_data_type(&[value.data_type()])?;
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        if is_empty_or_any_all_null(rows, &[value]) {
            if is_scalar {
                return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?));
            }
            return Ok(ColumnarValue::Array(new_null_array(&out_dt, rows)));
        }

        let src_raw = self
            .fixed_source_tz()
            .ok_or_else(|| exec_datafusion_err!("convert_tz 1-arg cast missing fixed_source_tz"))?;
        let tgt_raw = self
            .fixed_target_tz()
            .ok_or_else(|| exec_datafusion_err!("convert_tz 1-arg cast missing fixed_target_tz"))?;
        let src_tz = SparkTimeZone::parse(src_raw).map_err(|e| exec_datafusion_err!("{e}"))?;
        let tgt_tz = SparkTimeZone::parse(tgt_raw).map_err(|e| exec_datafusion_err!("{e}"))?;
        let null_on_overflow = self.mode == ConvertTzMode::TryCast;
        let out_tz = self.out_tz();

        let array = unpack_if_encoded(&value.to_array(rows)?)?;

        let out_array: ArrayRef = match array.data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => {
                convert_1arg_timestamp_array::<TimestampSecondType>(
                    &array,
                    &src_tz,
                    &tgt_tz,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                convert_1arg_timestamp_array::<TimestampMillisecondType>(
                    &array,
                    &src_tz,
                    &tgt_tz,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                convert_1arg_timestamp_array::<TimestampMicrosecondType>(
                    &array,
                    &src_tz,
                    &tgt_tz,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                convert_1arg_timestamp_array::<TimestampNanosecondType>(
                    &array,
                    &src_tz,
                    &tgt_tz,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Date32 => {
                convert_1arg_date32_array(&array, &src_tz, &tgt_tz, null_on_overflow, out_tz)?
            }
            DataType::Date64 => {
                convert_1arg_date64_array(&array, &src_tz, &tgt_tz, null_on_overflow, out_tz)?
            }
            DataType::Null => new_null_array(
                &DataType::Timestamp(TimeUnit::Microsecond, out_tz),
                array.len(),
            ),
            other => {
                return exec_err!("`convert_tz` unsupported 1-arg input type: {other:?}");
            }
        };

        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_array.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_array))
        }
    }

    fn invoke_3arg(
        &self,
        from_col: &ColumnarValue,
        to_col: &ColumnarValue,
        ts_col: &ColumnarValue,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let out_tz = self.out_tz();
        let out_dt =
            self.output_data_type(&[from_col.data_type(), to_col.data_type(), ts_col.data_type()])?;
        let all_scalar = matches!(
            (from_col, to_col, ts_col),
            (
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_)
            )
        );
        let rows = if all_scalar { 1 } else { number_rows };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        if is_empty_or_any_all_null(rows, &[from_col, to_col, ts_col]) {
            if all_scalar {
                return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?));
            }
            return Ok(ColumnarValue::Array(new_null_array(&out_dt, rows)));
        }

        let from_acc = StringColumnAccessor::try_from_columnar(from_col, rows)?;
        let to_acc = StringColumnAccessor::try_from_columnar(to_col, rows)?;
        let ts_arr = unpack_if_encoded(&ts_col.to_array(rows)?)?;
        let null_on_overflow = self.mode == ConvertTzMode::TryCast;

        // Fast path when both `from` and `to` are non-null scalar timezones AND `ts_arr` has at
        // least 1 non-null row (guaranteed above by `!is_empty_or_any_all_null`!).
        if let (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) = (from_col, to_col)
            && let (Some(src_raw), Some(tgt_raw)) = (from_acc.value_at(0), to_acc.value_at(0))
        {
            // Validate left-to-right: `src_raw` before `tgt_raw`!
            let src_tz = SparkTimeZone::parse(src_raw).map_err(|e| exec_datafusion_err!("{e}"))?;
            let tgt_tz = SparkTimeZone::parse(tgt_raw).map_err(|e| exec_datafusion_err!("{e}"))?;
            let out_array: ArrayRef = match ts_arr.data_type() {
                DataType::Timestamp(TimeUnit::Second, _) => {
                    convert_1arg_timestamp_array::<TimestampSecondType>(
                        &ts_arr,
                        &src_tz,
                        &tgt_tz,
                        null_on_overflow,
                        out_tz,
                    )?
                }
                DataType::Timestamp(TimeUnit::Millisecond, _) => {
                    convert_1arg_timestamp_array::<TimestampMillisecondType>(
                        &ts_arr,
                        &src_tz,
                        &tgt_tz,
                        null_on_overflow,
                        out_tz,
                    )?
                }
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    convert_1arg_timestamp_array::<TimestampMicrosecondType>(
                        &ts_arr,
                        &src_tz,
                        &tgt_tz,
                        null_on_overflow,
                        out_tz,
                    )?
                }
                DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                    convert_1arg_timestamp_array::<TimestampNanosecondType>(
                        &ts_arr,
                        &src_tz,
                        &tgt_tz,
                        null_on_overflow,
                        out_tz,
                    )?
                }
                DataType::Date32 => {
                    convert_1arg_date32_array(&ts_arr, &src_tz, &tgt_tz, null_on_overflow, out_tz)?
                }
                DataType::Date64 => {
                    convert_1arg_date64_array(&ts_arr, &src_tz, &tgt_tz, null_on_overflow, out_tz)?
                }
                other => return exec_err!("`convert_tz` unsupported timestamp type: {other:?}"),
            };
            return if all_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    out_array.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(out_array))
            };
        }

        let out_array: ArrayRef = match ts_arr.data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => {
                convert_dynamic_3arg_array::<TimestampSecondType>(
                    &from_acc,
                    &to_acc,
                    &ts_arr,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                convert_dynamic_3arg_array::<TimestampMillisecondType>(
                    &from_acc,
                    &to_acc,
                    &ts_arr,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                convert_dynamic_3arg_array::<TimestampMicrosecondType>(
                    &from_acc,
                    &to_acc,
                    &ts_arr,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                convert_dynamic_3arg_array::<TimestampNanosecondType>(
                    &from_acc,
                    &to_acc,
                    &ts_arr,
                    null_on_overflow,
                    out_tz,
                )?
            }
            DataType::Date32 => convert_dynamic_3arg_date32_array(
                &from_acc,
                &to_acc,
                &ts_arr,
                null_on_overflow,
                out_tz,
            )?,
            DataType::Date64 => convert_dynamic_3arg_date64_array(
                &from_acc,
                &to_acc,
                &ts_arr,
                null_on_overflow,
                out_tz,
            )?,
            DataType::Null => new_null_array(&out_dt, ts_arr.len()),
            other => return exec_err!("`convert_tz` unsupported timestamp type: {other:?}"),
        };

        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_array.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_array))
        }
    }
}

pub(crate) fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Dictionary(_, _) => downcast_dictionary_array!(
            array => {
                let unpacked = take(array.values().as_ref(), array.keys(), None)?;
                unpack_if_encoded(&unpacked)
            }
            other => exec_err!("unsupported dictionary array: {other}")
        ),
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => unpack_run_array::<Int16Type>(array),
            DataType::Int32 => unpack_run_array::<Int32Type>(array),
            DataType::Int64 => unpack_run_array::<Int64Type>(array),
            other => exec_err!("unsupported RunEndEncoded index type: {other}"),
        },
        _ => Ok(Arc::clone(array)),
    }
}

fn unpack_run_array<R: RunEndIndexType>(array: &ArrayRef) -> Result<ArrayRef>
where
    R::Native: Into<i64>,
{
    let run_array = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::RunArray<R>>()
        .ok_or_else(|| exec_datafusion_err!("failed to downcast RunArray"))?;
    let logical_len = run_array.len();
    if logical_len == 0 {
        return unpack_if_encoded(&new_empty_array(run_array.values().data_type()));
    }
    let active_values = unpack_if_encoded(&run_array.values_slice())?;
    let start_phys = run_array.get_start_physical_index();
    let end_phys = run_array.get_end_physical_index();
    let offset = run_array.offset();
    let run_ends = run_array.run_ends().values();
    let mut indices = Vec::with_capacity(logical_len);
    let mut prev = 0usize;
    for (rel_idx, phys_idx) in (start_phys..=end_phys).enumerate() {
        let Some(&raw_end) = run_ends.get(phys_idx) else {
            return internal_err!("RunArray physical index out of bounds");
        };
        let end = usize::try_from(raw_end.into())
            .unwrap_or(0)
            .saturating_sub(offset)
            .min(logical_len);
        let span = end.saturating_sub(prev);
        let rel_i32 = i32::try_from(rel_idx)
            .map_err(|_| exec_datafusion_err!("RunArray active runs exceed i32"))?;
        indices.extend(std::iter::repeat_n(rel_i32, span));
        prev = end;
    }
    let idx_arr = datafusion::arrow::array::Int32Array::from(indices);
    Ok(take(active_values.as_ref(), &idx_arr, None)?)
}

fn convert_1arg_timestamp_array<T: ArrowTimestampType>(
    array: &ArrayRef,
    src_tz: &SparkTimeZone,
    tgt_tz: &SparkTimeZone,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!(
            "expected timestamp primitive array, got {}",
            array.data_type()
        )
    })?;
    if src_tz == tgt_tz && src_tz.is_fixed_offset() {
        return Ok(Arc::new(prim.clone().with_timezone_opt(out_tz)));
    }
    if src_tz.is_fixed_zero_offset() {
        let local = tgt_tz
            .utc_to_local_ticks_array::<T>(prim, null_on_overflow)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        return Ok(Arc::new(local.with_timezone_opt(out_tz)));
    }
    if tgt_tz.is_fixed_zero_offset() {
        let utc = src_tz
            .local_to_utc_ticks_array::<T>(prim, null_on_overflow)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        return Ok(Arc::new(utc.with_timezone_opt(out_tz)));
    }
    if let (Some(src_fixed), Some(tgt_fixed)) =
        (src_tz.fixed_offset_secs(), tgt_tz.fixed_offset_secs())
    {
        let delta_secs = i64::from(tgt_fixed) - i64::from(src_fixed);
        let delta_ticks = match T::UNIT {
            TimeUnit::Second => delta_secs,
            TimeUnit::Millisecond => delta_secs * MILLIS_PER_SECOND,
            TimeUnit::Microsecond => delta_secs * MICROS_PER_SECOND,
            TimeUnit::Nanosecond => delta_secs * NANOS_PER_SECOND,
        };
        let mut values = Vec::with_capacity(prim.len());
        let mut nulls = NullBufferBuilder::new(prim.len());
        for (i, &v) in prim.values().iter().enumerate() {
            if prim.is_null(i) {
                values.push(0);
                nulls.append_null();
            } else if let Some(shifted) = v.checked_add(delta_ticks) {
                values.push(shifted);
                nulls.append_non_null();
            } else if null_on_overflow {
                values.push(0);
                nulls.append_null();
            } else {
                return exec_err!("[DATETIME_OVERFLOW] long overflow in timezone conversion");
            }
        }
        return Ok(Arc::new(
            PrimitiveArray::<T>::new(ScalarBuffer::from(values), nulls.finish())
                .with_timezone_opt(out_tz),
        ));
    }
    let utc = src_tz
        .local_to_utc_ticks_array::<T>(prim, null_on_overflow)
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    let local = tgt_tz
        .utc_to_local_ticks_array::<T>(&utc, null_on_overflow)
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    Ok(Arc::new(local.with_timezone_opt(out_tz)))
}

fn convert_1arg_date32_array(
    array: &ArrayRef,
    src_tz: &SparkTimeZone,
    tgt_tz: &SparkTimeZone,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = array
        .as_primitive_opt::<Date32Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Date32Array"))?;
    let mut values = Vec::with_capacity(prim.len());
    let mut nulls = NullBufferBuilder::new(prim.len());
    for (i, &days) in prim.values().iter().enumerate() {
        if prim.is_null(i) {
            values.push(0);
            nulls.append_null();
            continue;
        }
        let converted = src_tz
            .days_to_utc_micros(days)
            .and_then(|utc| tgt_tz.utc_to_local_micros(utc));
        if let Some(us) = converted {
            values.push(us);
            nulls.append_non_null();
        } else if null_on_overflow {
            values.push(0);
            nulls.append_null();
        } else {
            return exec_err!("[DATETIME_OVERFLOW] long overflow converting DATE to TIMESTAMP");
        }
    }
    Ok(Arc::new(
        PrimitiveArray::<TimestampMicrosecondType>::new(ScalarBuffer::from(values), nulls.finish())
            .with_timezone_opt(out_tz),
    ))
}

fn convert_1arg_date64_array(
    array: &ArrayRef,
    src_tz: &SparkTimeZone,
    tgt_tz: &SparkTimeZone,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = array
        .as_primitive_opt::<Date64Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
    let mut values = Vec::with_capacity(prim.len());
    let mut nulls = NullBufferBuilder::new(prim.len());
    for (i, &ms) in prim.values().iter().enumerate() {
        if prim.is_null(i) {
            values.push(0);
            nulls.append_null();
            continue;
        }
        let converted = i32::try_from(ms.div_euclid(MILLIS_PER_DAY))
            .ok()
            .and_then(|days| src_tz.days_to_utc_micros(days))
            .and_then(|utc| tgt_tz.utc_to_local_micros(utc));
        if let Some(us) = converted {
            values.push(us);
            nulls.append_non_null();
        } else if null_on_overflow {
            values.push(0);
            nulls.append_null();
        } else {
            return exec_err!("[DATETIME_OVERFLOW] long overflow converting Date64 to TIMESTAMP");
        }
    }
    Ok(Arc::new(
        PrimitiveArray::<TimestampMicrosecondType>::new(ScalarBuffer::from(values), nulls.finish())
            .with_timezone_opt(out_tz),
    ))
}

fn convert_dynamic_3arg_array<T: ArrowTimestampType>(
    from_acc: &StringColumnAccessor<'_>,
    to_acc: &StringColumnAccessor<'_>,
    ts_arr: &ArrayRef,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = ts_arr.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!(
            "expected timestamp primitive array, got {}",
            ts_arr.data_type()
        )
    })?;
    let rows = prim.len();
    let mut from_cache = StringMetadataCache::<SparkTimeZone>::new(from_acc);
    let mut to_cache = StringMetadataCache::<SparkTimeZone>::new(to_acc);
    let mut values = Vec::with_capacity(rows);
    let mut nulls = NullBufferBuilder::new(rows);

    for i in 0..rows {
        if prim.is_null(i) || from_acc.value_at(i).is_none() || to_acc.value_at(i).is_none() {
            values.push(0);
            nulls.append_null();
            continue;
        }
        // Strict left-to-right timezone validation when all 3 arguments on row `i` are non-NULL!
        let Some(&src_tz) = from_cache.get_or_try_parse(from_acc, i, |s| {
            SparkTimeZone::parse(s).map_err(|e| exec_datafusion_err!("{e}"))
        })?
        else {
            values.push(0);
            nulls.append_null();
            continue;
        };
        let Some(&tgt_tz) = to_cache.get_or_try_parse(to_acc, i, |s| {
            SparkTimeZone::parse(s).map_err(|e| exec_datafusion_err!("{e}"))
        })?
        else {
            values.push(0);
            nulls.append_null();
            continue;
        };

        let ticks = prim.value(i);
        let converted = if src_tz == tgt_tz && src_tz.is_fixed_offset() {
            Some(ticks)
        } else {
            src_tz
                .local_to_utc_ticks(ticks, T::UNIT)
                .and_then(|utc| tgt_tz.utc_to_local_ticks(utc, T::UNIT))
        };
        if let Some(v) = converted {
            values.push(v);
            nulls.append_non_null();
        } else if null_on_overflow {
            values.push(0);
            nulls.append_null();
        } else {
            return exec_err!(
                "[DATETIME_OVERFLOW] long overflow: timestamp {ticks} is out of range"
            );
        }
    }

    Ok(Arc::new(
        PrimitiveArray::<T>::new(ScalarBuffer::from(values), nulls.finish())
            .with_timezone_opt(out_tz),
    ))
}

fn convert_dynamic_3arg_date_impl(
    from_acc: &StringColumnAccessor<'_>,
    to_acc: &StringColumnAccessor<'_>,
    rows: usize,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
    mut day_at: impl FnMut(usize) -> Option<Option<i32>>,
) -> Result<ArrayRef> {
    let mut from_cache = StringMetadataCache::<SparkTimeZone>::new(from_acc);
    let mut to_cache = StringMetadataCache::<SparkTimeZone>::new(to_acc);
    let mut values = Vec::with_capacity(rows);
    let mut nulls = NullBufferBuilder::new(rows);

    for i in 0..rows {
        let Some(maybe_days) = day_at(i) else {
            values.push(0);
            nulls.append_null();
            continue;
        };
        if from_acc.value_at(i).is_none() || to_acc.value_at(i).is_none() {
            values.push(0);
            nulls.append_null();
            continue;
        }
        let Some(&src_tz) = from_cache.get_or_try_parse(from_acc, i, |s| {
            SparkTimeZone::parse(s).map_err(|e| exec_datafusion_err!("{e}"))
        })?
        else {
            values.push(0);
            nulls.append_null();
            continue;
        };
        let Some(&tgt_tz) = to_cache.get_or_try_parse(to_acc, i, |s| {
            SparkTimeZone::parse(s).map_err(|e| exec_datafusion_err!("{e}"))
        })?
        else {
            values.push(0);
            nulls.append_null();
            continue;
        };
        let converted = maybe_days
            .and_then(|days| src_tz.days_to_utc_micros(days))
            .and_then(|utc| tgt_tz.utc_to_local_micros(utc));
        if let Some(us) = converted {
            values.push(us);
            nulls.append_non_null();
        } else if null_on_overflow {
            values.push(0);
            nulls.append_null();
        } else {
            return exec_err!("[DATETIME_OVERFLOW] long overflow converting DATE to TIMESTAMP");
        }
    }

    Ok(Arc::new(
        PrimitiveArray::<TimestampMicrosecondType>::new(ScalarBuffer::from(values), nulls.finish())
            .with_timezone_opt(out_tz),
    ))
}

fn convert_dynamic_3arg_date32_array(
    from_acc: &StringColumnAccessor<'_>,
    to_acc: &StringColumnAccessor<'_>,
    ts_arr: &ArrayRef,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = ts_arr
        .as_primitive_opt::<Date32Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Date32Array"))?;
    convert_dynamic_3arg_date_impl(
        from_acc,
        to_acc,
        prim.len(),
        null_on_overflow,
        out_tz,
        |i| (!prim.is_null(i)).then(|| Some(prim.value(i))),
    )
}

fn convert_dynamic_3arg_date64_array(
    from_acc: &StringColumnAccessor<'_>,
    to_acc: &StringColumnAccessor<'_>,
    ts_arr: &ArrayRef,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = ts_arr
        .as_primitive_opt::<Date64Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
    convert_dynamic_3arg_date_impl(
        from_acc,
        to_acc,
        prim.len(),
        null_on_overflow,
        out_tz,
        |i| {
            (!prim.is_null(i)).then(|| i32::try_from(prim.value(i).div_euclid(MILLIS_PER_DAY)).ok())
        },
    )
}

fn literal_string(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(value, _) => value.try_as_str().flatten(),
        _ => None,
    }
}

fn literal_timestamp_ticks(expr: &Expr, expected_unit: TimeUnit) -> Option<i64> {
    let value = match expr {
        Expr::Literal(value, _) => value.clone(),
        Expr::Cast(Cast { expr, field }) => match expr.as_ref() {
            Expr::Literal(value, _) => value.cast_to(field.data_type()).ok()?,
            _ => return None,
        },
        _ => return None,
    };
    match (value, expected_unit) {
        (ScalarValue::TimestampSecond(Some(v), _), TimeUnit::Second)
        | (ScalarValue::TimestampMillisecond(Some(v), _), TimeUnit::Millisecond)
        | (ScalarValue::TimestampMicrosecond(Some(v), _), TimeUnit::Microsecond)
        | (ScalarValue::TimestampNanosecond(Some(v), _), TimeUnit::Nanosecond) => Some(v),
        _ => None,
    }
}

pub(crate) fn make_timestamp_scalar(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<Arc<str>>,
) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(ticks), tz),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(ticks), tz),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(ticks), tz),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(ticks), tz),
    }
}
