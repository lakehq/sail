// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, NullBufferBuilder, PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{ArrowTimestampType, DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::expr::Cast;
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, ValueOrLambda, Volatility,
};
use datafusion_expr_common::signature::Signature;
use sail_common::datetime::calendar::{MICROS_PER_SECOND, NANOS_PER_MICRO, ticks_per_second};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::array::transform::{
    TimestampShiftDirection, relabel_array, shift_timestamp_array_ticks,
};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

pub(crate) use crate::scalar::datetime::utils::common::make_timestamp_scalar;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, is_empty_or_any_all_null, is_valid_spark_timezone_const,
    parse_spark_tz_cached, scalar_str_ref, unpack_array_if_encoded, with_timestamp_array,
    wrap_columnar_output,
};
use crate::scalar::utils::lambda::{evaluate_lambdas_until_null, scatter_active_rows};

const CUT_NEIGHBORHOOD_MICROS: i64 = 36 * 3_600 * MICROS_PER_SECOND;

#[inline]
fn ticks_to_micros(ticks: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Microsecond => Some(ticks),
        TimeUnit::Nanosecond => Some(ticks.div_euclid(NANOS_PER_MICRO)),
        TimeUnit::Millisecond => ticks.checked_mul(1_000),
        TimeUnit::Second => ticks.checked_mul(MICROS_PER_SECOND),
    }
}

/// Returns `true` when `tz`'s UTC offset is constant across checked `[u_ticks - 36h, u_ticks + 36h]`.
pub fn is_offset_stable_36h(tz: &SparkTimeZone, u_ticks: i64, unit: TimeUnit) -> bool {
    if tz.fixed_offset_secs().is_some() {
        return true;
    }
    let Some(u_us) = ticks_to_micros(u_ticks, unit) else {
        return u_ticks < 0;
    };
    u_us.checked_sub(CUT_NEIGHBORHOOD_MICROS).is_some()
        && u_us.checked_add(CUT_NEIGHBORHOOD_MICROS).is_some()
        && tz.is_offset_stable_36h(u_us)
}

/// Bijective-monotone cut check for unwrapping `CAST(ntz AS TIMESTAMP_LTZ) <op> u_const` to
/// `ntz <op> w_const`, excluding fall-back overlaps and spring-forward 2-to-1 post-gap windows.
pub fn bijective_monotone_local_ticks(
    tz: &SparkTimeZone,
    u_ticks: i64,
    unit: TimeUnit,
) -> Option<i64> {
    if tz.fixed_offset_secs().is_none() {
        let u_us = ticks_to_micros(u_ticks, unit)?;
        let (u_lo, u_hi) = (
            u_us.checked_sub(CUT_NEIGHBORHOOD_MICROS)?,
            u_us.checked_add(CUT_NEIGHBORHOOD_MICROS)?,
        );
        let span = tz.utc_span_at_micros(u_us);
        if !(span.contains(u_lo) && span.contains(u_hi)) {
            let (has_prev, has_next) = (
                span.start_utc_micros > u_lo,
                span.end_utc_micros_inclusive < u_hi,
            );
            if has_prev && has_next {
                return None;
            }
            if has_prev {
                let prev = tz.utc_span_at_micros(span.start_utc_micros.checked_sub(1)?);
                let delta = (i64::from(span.offset_secs) - i64::from(prev.offset_secs))
                    .unsigned_abs() as i64
                    * MICROS_PER_SECOND;
                if !prev.contains(u_lo) || u_us < span.start_utc_micros.saturating_add(delta) {
                    return None;
                }
            }
            if has_next {
                let next_start = span.end_utc_micros_inclusive.checked_add(1)?;
                let next = tz.utc_span_at_micros(next_start);
                let delta = i64::from(next.offset_secs) - i64::from(span.offset_secs);
                if !next.contains(u_hi)
                    || (delta < 0
                        && u_us >= next_start.saturating_sub((-delta) * MICROS_PER_SECOND))
                {
                    return None;
                }
            }
        }
    }
    let w_ticks = tz.utc_to_local_ticks(u_ticks, unit)?;
    (tz.local_to_utc_ticks(w_ticks, unit) == Some(u_ticks) && w_ticks.checked_add(1).is_some())
        .then_some(w_ticks)
}

/// Computes checked UTC tick bounds `[S(days), S(days + 1))` in `unit` for local calendar `days`
/// in `tz`, requiring `S(days) < S(days + 1)` and `±36h` offset-stability at both endpoints.
pub fn date_utc_bounds_ticks(tz: &SparkTimeZone, days: i32, unit: TimeUnit) -> Option<(i64, i64)> {
    let (lower, upper) = tz.date_utc_bounds_ticks(days, unit)?;
    (lower < upper
        && is_offset_stable_36h(tz, lower, unit)
        && is_offset_stable_36h(tz, upper, unit))
    .then_some((lower, upper))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ConvertTzMode {
    #[default]
    Function,
    Cast,
    TryCast,
}

/// Vectorized timezone converter backed by pre-parsed [`SparkTimeZone`].
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConvertTz {
    mode: ConvertTzMode,
    output_ltz: bool,
    fixed_source_tz: Option<Arc<str>>,
    fixed_target_tz: Option<Arc<str>>,
    parsed_source_tz: Option<SparkTimeZone>,
    parsed_target_tz: Option<SparkTimeZone>,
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

    pub fn from_parts(
        mode: ConvertTzMode,
        output_ltz: bool,
        fixed_source_tz: Option<Arc<str>>,
        fixed_target_tz: Option<Arc<str>>,
    ) -> Self {
        let parsed_source_tz = fixed_source_tz
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        let parsed_target_tz = fixed_target_tz
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            mode,
            output_ltz,
            fixed_source_tz,
            fixed_target_tz,
            parsed_source_tz,
            parsed_target_tz,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn cast_ntz_to_ltz(timezone: Arc<str>, is_try: bool) -> Self {
        let mode = if is_try {
            ConvertTzMode::TryCast
        } else {
            ConvertTzMode::Cast
        };
        Self::from_parts(mode, true, Some(timezone), Some(Arc::from("UTC")))
    }

    pub fn cast_ltz_to_ntz(timezone: Arc<str>, is_try: bool) -> Self {
        let mode = if is_try {
            ConvertTzMode::TryCast
        } else {
            ConvertTzMode::Cast
        };
        Self::from_parts(mode, false, Some(Arc::from("UTC")), Some(timezone))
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
    fn out_tz(&self) -> Option<Arc<str>> {
        self.output_ltz.then(|| Arc::from("UTC"))
    }

    fn resolve_fixed_pair(&self) -> Result<(SparkTimeZone, SparkTimeZone)> {
        let parse = |parsed: Option<SparkTimeZone>, raw: Option<&str>, label: &str| match parsed {
            Some(tz) => Ok(tz),
            None => is_valid_spark_timezone_const(
                raw.ok_or_else(|| exec_datafusion_err!("convert_tz 1-arg cast missing {label}"))?,
            ),
        };
        Ok((
            parse(
                self.parsed_source_tz,
                self.fixed_source_tz(),
                "fixed_source_tz",
            )?,
            parse(
                self.parsed_target_tz,
                self.fixed_target_tz(),
                "fixed_target_tz",
            )?,
        ))
    }

    fn output_data_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let ts = match arg_types {
            [ts] if self.mode != ConvertTzMode::Function => ts,
            [_, _, ts] => ts,
            _ => {
                return plan_err!(
                    "`convert_tz` expects 1 argument (cast mode) or 3 arguments, got {}",
                    arg_types.len()
                );
            }
        };
        let out_tz = self.out_tz();
        match unwrap_dictionary_and_ree(ts) {
            DataType::Timestamp(unit, _) => Ok(DataType::Timestamp(*unit, out_tz)),
            DataType::Null => Ok(DataType::Timestamp(TimeUnit::Microsecond, out_tz)),
            other => plan_err!("`convert_tz` expects TIMESTAMP input, got {other:?}"),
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
        let arg_types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let data_type = self.output_data_type(&arg_types)?;
        let try_can_overflow = self.mode == ConvertTzMode::TryCast
            && !(self.parsed_source_tz.is_some()
                && self.parsed_source_tz == self.parsed_target_tz
                && self
                    .parsed_source_tz
                    .is_some_and(|tz| tz.fixed_offset_secs().is_some()));
        let nullable = try_can_overflow
            || args
                .arg_fields
                .iter()
                .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    fn is_strict(&self) -> bool {
        self.mode != ConvertTzMode::Function
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let dt = match input {
            [v] | [_, _, v] if v.data_type().is_null() => {
                DataType::Timestamp(TimeUnit::Microsecond, self.out_tz())
            }
            _ => self.output_data_type(&input.iter().map(|i| i.data_type()).collect::<Vec<_>>())?,
        };
        Interval::make_unbounded(&dt)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        if let ([input], Some(src_tz), Some(tgt_tz)) =
            (inputs, self.parsed_source_tz, self.parsed_target_tz)
            && src_tz.fixed_offset_secs().is_some()
            && tgt_tz.fixed_offset_secs().is_some()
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
        let ([value_expr], Some(src_tz), Some(tgt_tz)) =
            (args, self.parsed_source_tz, self.parsed_target_tz)
        else {
            return Ok(PreimageResult::None);
        };
        if self.mode == ConvertTzMode::TryCast
            && !(src_tz == tgt_tz && src_tz.fixed_offset_secs().is_some())
        {
            return Ok(PreimageResult::None);
        }
        let DataType::Timestamp(unit, val_tz) = info.get_data_type(value_expr)? else {
            return Ok(PreimageResult::None);
        };
        let Some(lit_ticks) = literal_timestamp_ticks(lit_expr, unit) else {
            return Ok(PreimageResult::None);
        };
        let start_ticks = if src_tz == tgt_tz && src_tz.fixed_offset_secs().is_some() {
            lit_ticks
        } else if tgt_tz.is_fixed_zero_offset() {
            let Some(w) = bijective_monotone_local_ticks(&src_tz, lit_ticks, unit) else {
                return Ok(PreimageResult::None);
            };
            w
        } else if src_tz.is_fixed_zero_offset() {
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
        Ok(PreimageResult::Range {
            expr: value_expr.clone(),
            interval: Box::new(Interval::try_new(
                make_timestamp_scalar(start_ticks, unit, val_tz.clone()),
                make_timestamp_scalar(end_ticks, unit, val_tz),
            )?),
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
            return wrap_null_output(&out_dt, rows, is_scalar);
        }
        let (src_tz, tgt_tz) = self.resolve_fixed_pair()?;
        let array = unpack_array_if_encoded(&value.to_array(rows)?)?;
        let out = convert_static_pair(
            &array,
            src_tz,
            tgt_tz,
            self.mode == ConvertTzMode::TryCast,
            self.out_tz(),
        )?;
        wrap_columnar_output(out, is_scalar)
    }

    fn invoke_3arg(
        &self,
        from_col: &ColumnarValue,
        to_col: &ColumnarValue,
        ts_col: &ColumnarValue,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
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

        // Spark `NullPropagation`: any literal NULL short-circuits without parsing timezones.
        if [from_col, to_col, ts_col]
            .iter()
            .any(|c| matches!(c, ColumnarValue::Scalar(s) if s.is_null()))
        {
            return if rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&out_dt)))
            } else {
                wrap_null_output(&out_dt, rows, all_scalar)
            };
        }

        let const_from = match from_col {
            ColumnarValue::Scalar(s) => scalar_str_ref(s)?,
            ColumnarValue::Array(_) => None,
        };
        let const_to = match to_col {
            ColumnarValue::Scalar(s) => scalar_str_ref(s)?,
            ColumnarValue::Array(_) => None,
        };

        // Spark `UTCTimestamp.doGenCode` (`from_utc_timestamp` / `to_utc_timestamp`, where
        // `output_ltz == true`): eagerly validates constant non-null zones even on runtime NULLs.
        let mut parsed_from = None;
        let mut parsed_to = None;
        if self.output_ltz && self.mode == ConvertTzMode::Function {
            parsed_from = const_from.map(is_valid_spark_timezone_const).transpose()?;
            parsed_to = const_to.map(is_valid_spark_timezone_const).transpose()?;
        }

        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        if is_empty_or_any_all_null(rows, &[from_col, to_col, ts_col]) {
            return wrap_null_output(&out_dt, rows, all_scalar);
        }

        let ts_arr = unpack_array_if_encoded(&ts_col.to_array(rows)?)?;
        let null_on_overflow = self.mode == ConvertTzMode::TryCast;
        let out_tz = self.out_tz();

        if let (Some(src_raw), Some(tgt_raw)) = (const_from, const_to) {
            let src_tz = parsed_from.map_or_else(|| is_valid_spark_timezone_const(src_raw), Ok)?;
            let tgt_tz = parsed_to.map_or_else(|| is_valid_spark_timezone_const(tgt_raw), Ok)?;
            let out = convert_static_pair(&ts_arr, src_tz, tgt_tz, null_on_overflow, out_tz)?;
            return wrap_columnar_output(out, all_scalar);
        }

        let from_acc = StringArgAccessor::try_from_columnar(from_col, rows)?;
        let to_acc = StringArgAccessor::try_from_columnar(to_col, rows)?;
        let out = convert_dynamic_3arg(&from_acc, &to_acc, &ts_arr, null_on_overflow, out_tz)?;
        wrap_columnar_output(out, all_scalar)
    }
}

/// Evaluates `convert_timezone` arguments left-to-right and stops at the first `NULL` per row,
/// matching Spark `ConvertTimezone.nullIntolerant = true` (`datetimeExpressions.scala:4884`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConvertTzLazy {
    signature: HigherOrderSignature,
    convert_tz: ConvertTz,
}

impl ConvertTzLazy {
    pub fn new(convert_tz: ConvertTz) -> Self {
        Self {
            signature: HigherOrderSignature::variadic_any(Volatility::Immutable),
            convert_tz,
        }
    }

    pub fn inner(&self) -> &ConvertTz {
        &self.convert_tz
    }
    pub fn mode(&self) -> ConvertTzMode {
        self.convert_tz.mode()
    }
    pub fn output_ltz(&self) -> bool {
        self.convert_tz.output_ltz()
    }
}

fn extract_lazy_lambdas<V, L>(args: &[ValueOrLambda<V, L>]) -> Result<Vec<&L>> {
    if args.len() != 3 {
        return plan_err!(
            "`convert_tz_lazy` takes 3 lambda arguments, got {}",
            args.len()
        );
    }
    args.iter()
        .map(|arg| match arg {
            ValueOrLambda::Lambda(lambda) => Ok(lambda),
            ValueOrLambda::Value(_) => exec_err!("convert_timezone expected lambda arguments"),
        })
        .collect()
}

impl HigherOrderUDFImpl for ConvertTzLazy {
    fn name(&self) -> &str {
        "convert_tz_lazy"
    }
    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }
    fn short_circuits(&self) -> bool {
        true
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let _ = extract_lazy_lambdas(fields)?;
        let dummy = Arc::new(Field::new("", DataType::Null, true));
        Ok(LambdaParametersProgress::Complete(
            fields.iter().map(|_| vec![Arc::clone(&dummy)]).collect(),
        ))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let fields: Vec<FieldRef> = extract_lazy_lambdas(args.arg_fields)?
            .into_iter()
            .cloned()
            .collect();
        ScalarUDFImpl::return_field_from_args(
            &self.convert_tz,
            ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: args.scalar_arguments,
            },
        )
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let lambdas = extract_lazy_lambdas(&args.args)?;
        let arg_fields: Vec<FieldRef> = extract_lazy_lambdas(&args.arg_fields)?
            .into_iter()
            .cloned()
            .collect();
        let (values, active_rows) = evaluate_lambdas_until_null(&lambdas, args.number_rows)?;
        if active_rows.is_empty() {
            return Ok(ColumnarValue::Array(new_null_array(
                args.return_type(),
                args.number_rows,
            )));
        }
        let value = ScalarUDFImpl::invoke_with_args(
            &self.convert_tz,
            ScalarFunctionArgs {
                args: values.into_iter().map(ColumnarValue::Array).collect(),
                arg_fields,
                number_rows: active_rows.len(),
                return_field: Arc::clone(&args.return_field),
                config_options: Arc::clone(&args.config_options),
            },
        )?
        .into_array(active_rows.len())?;
        Ok(ColumnarValue::Array(scatter_active_rows(
            value,
            &active_rows,
            args.number_rows,
        )?))
    }
}

fn wrap_null_output(out_dt: &DataType, rows: usize, is_scalar: bool) -> Result<ColumnarValue> {
    if is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(out_dt)?))
    } else {
        Ok(ColumnarValue::Array(new_null_array(out_dt, rows)))
    }
}

fn convert_static_pair(
    array: &ArrayRef,
    src_tz: SparkTimeZone,
    tgt_tz: SparkTimeZone,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let DataType::Timestamp(unit, _) = array.data_type() else {
        if array.data_type().is_null() {
            return Ok(new_null_array(
                &DataType::Timestamp(TimeUnit::Microsecond, out_tz),
                array.len(),
            ));
        }
        return exec_err!(
            "`convert_tz` expects TIMESTAMP input, got {}",
            array.data_type()
        );
    };
    if src_tz == tgt_tz && src_tz.fixed_offset_secs().is_some() {
        return relabel_array(array, &DataType::Timestamp(*unit, out_tz));
    }
    if src_tz.is_fixed_zero_offset() {
        return shift_timestamp_array_ticks(
            array,
            tgt_tz,
            TimestampShiftDirection::UtcToLocal,
            out_tz,
            null_on_overflow,
        );
    }
    if tgt_tz.is_fixed_zero_offset() {
        return shift_timestamp_array_ticks(
            array,
            src_tz,
            TimestampShiftDirection::LocalToUtc,
            out_tz,
            null_on_overflow,
        );
    }
    if src_tz == tgt_tz {
        // Same non-fixed (DST) zone must still push nonexistent local gap times forward.
        let utc = shift_timestamp_array_ticks(
            array,
            src_tz,
            TimestampShiftDirection::LocalToUtc,
            Some(Arc::from("UTC")),
            null_on_overflow,
        )?;
        return shift_timestamp_array_ticks(
            &utc,
            tgt_tz,
            TimestampShiftDirection::UtcToLocal,
            out_tz,
            null_on_overflow,
        );
    }
    let fixed_delta = src_tz
        .fixed_offset_secs()
        .zip(tgt_tz.fixed_offset_secs())
        .map(|(s, t)| (i64::from(t) - i64::from(s)) * ticks_per_second(*unit));
    with_timestamp_array!(array, |T, prim| {
        let map_tick = |v: i64| match fixed_delta {
            Some(delta) => v.checked_add(delta),
            None => src_tz.convert_between_ticks(&tgt_tz, v, T::UNIT),
        };
        let out = if null_on_overflow {
            prim.unary_opt::<_, T>(map_tick)
        } else {
            prim.try_unary::<_, T, _>(|v| {
                map_tick(v).ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] long overflow in timezone conversion")
                })
            })?
        };
        Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
    })
}

fn convert_dynamic_3arg(
    from_acc: &StringArgAccessor,
    to_acc: &StringArgAccessor,
    ts_arr: &ArrayRef,
    null_on_overflow: bool,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    if ts_arr.data_type().is_null() {
        return Ok(new_null_array(
            &DataType::Timestamp(TimeUnit::Microsecond, out_tz),
            ts_arr.len(),
        ));
    }
    with_timestamp_array!(ts_arr, |T, prim| {
        let mut from_memo = StrMemo::<SparkTimeZone>::new();
        let mut to_memo = StrMemo::<SparkTimeZone>::new();
        let mut values = Vec::with_capacity(prim.len());
        let mut nulls = NullBufferBuilder::new(prim.len());
        for (i, &ticks) in prim.values().iter().enumerate() {
            let (Some(src_raw), Some(tgt_raw)) = (from_acc.value_at(i), to_acc.value_at(i)) else {
                values.push(0);
                nulls.append_null();
                continue;
            };
            if prim.is_null(i) {
                values.push(0);
                nulls.append_null();
                continue;
            }
            let src_tz = parse_spark_tz_cached(&mut from_memo, src_raw)?;
            let tgt_tz = parse_spark_tz_cached(&mut to_memo, tgt_raw)?;
            let converted = if src_tz == tgt_tz && src_tz.fixed_offset_secs().is_some() {
                Some(ticks)
            } else if src_tz != tgt_tz {
                src_tz.convert_between_ticks(&tgt_tz, ticks, T::UNIT)
            } else {
                src_tz
                    .local_to_utc_ticks(ticks, T::UNIT)
                    .and_then(|utc| tgt_tz.utc_to_local_ticks(utc, T::UNIT))
            };
            match converted {
                Some(v) => {
                    values.push(v);
                    nulls.append_non_null();
                }
                None if null_on_overflow => {
                    values.push(0);
                    nulls.append_null();
                }
                None => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] long overflow: timestamp {ticks} is out of range"
                    );
                }
            }
        }
        Ok(Arc::new(
            PrimitiveArray::<T>::new(ScalarBuffer::from(values), nulls.finish())
                .with_timezone_opt(out_tz),
        ) as ArrayRef)
    })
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
