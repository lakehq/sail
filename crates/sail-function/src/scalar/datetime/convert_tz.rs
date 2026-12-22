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
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, ValueOrLambda, Volatility,
};
use datafusion_expr_common::signature::Signature;
use sail_common::datetime::calendar::ticks_per_second;
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common_datafusion::array::record_batch::{
    TimestampShiftDirection, relabel_array, shift_timestamp_array_ticks,
};

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_empty_or_any_all_null, is_valid_spark_timezone_const,
    parse_spark_tz_cached, scalar_str_ref, unpack_columnar_to_array, with_timestamp_array,
    wrap_columnar_output,
};
use crate::scalar::string::utils::memo::StrMemo;
use crate::scalar::utils::lambda::{evaluate_lambdas_until_null, scatter_active_rows};

/// Strictly 3-argument Spark timezone converter (`convert_timezone`, `from_utc_timestamp`,
/// `to_utc_timestamp`). All 1-argument `TIMESTAMP <-> TIMESTAMP_NTZ` casts live in `SparkCast`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConvertTz {
    output_ltz: bool,
    signature: Signature,
}

impl Default for ConvertTz {
    fn default() -> Self {
        Self::new()
    }
}

impl ConvertTz {
    pub fn new() -> Self {
        Self::with_output_ltz(false)
    }

    pub fn new_with_ltz_output() -> Self {
        Self::with_output_ltz(true)
    }

    pub fn with_output_ltz(output_ltz: bool) -> Self {
        Self {
            output_ltz,
            signature: Signature::any(3, Volatility::Immutable),
        }
    }

    pub fn output_ltz(&self) -> bool {
        self.output_ltz
    }

    fn out_tz(&self) -> Option<Arc<str>> {
        self.output_ltz.then(|| Arc::from("UTC"))
    }

    fn output_data_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [_, _, ts] = arg_types else {
            return plan_err!("`convert_tz` expects 3 arguments, got {}", arg_types.len());
        };
        let out_tz = self.out_tz();
        match ts {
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
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    fn is_strict(&self) -> bool {
        false
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let dt = match input {
            [_, _, v] if v.data_type().is_null() => {
                DataType::Timestamp(TimeUnit::Microsecond, self.out_tz())
            }
            _ => self.output_data_type(&input.iter().map(|i| i.data_type()).collect::<Vec<_>>())?,
        };
        Interval::make_unbounded(&dt)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [from_col, to_col, ts_col] = args.args.as_slice() else {
            return exec_err!("`convert_tz` expects 3 arguments, got {}", args.args.len());
        };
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
        let rows = if all_scalar { 1 } else { args.number_rows };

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
        if self.output_ltz {
            parsed_from = const_from.map(is_valid_spark_timezone_const).transpose()?;
            parsed_to = const_to.map(is_valid_spark_timezone_const).transpose()?;
        }

        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        if is_empty_or_any_all_null(rows, &[from_col, to_col, ts_col]) {
            return wrap_null_output(&out_dt, rows, all_scalar);
        }

        let ts_arr = unpack_columnar_to_array(ts_col, rows)?;
        let out_tz = self.out_tz();

        if let (Some(src_raw), Some(tgt_raw)) = (const_from, const_to) {
            let src_tz = parsed_from.map_or_else(|| is_valid_spark_timezone_const(src_raw), Ok)?;
            let tgt_tz = parsed_to.map_or_else(|| is_valid_spark_timezone_const(tgt_raw), Ok)?;
            let out = convert_static_pair(&ts_arr, src_tz, tgt_tz, out_tz)?;
            return wrap_columnar_output(out, all_scalar);
        }

        let from_acc = StringArgAccessor::try_from_columnar(from_col, rows)?;
        let to_acc = StringArgAccessor::try_from_columnar(to_col, rows)?;
        let out = convert_dynamic_3arg(&from_acc, &to_acc, &ts_arr, out_tz)?;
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

#[inline]
fn convert_one_tick_with_spans(
    src_tz: SparkTimeZone,
    tgt_tz: SparkTimeZone,
    ticks: i64,
    unit: TimeUnit,
    tps: i64,
    local_span: &mut Option<LocalSafeSpan>,
    utc_span: &mut Option<UtcSpan>,
) -> Option<i64> {
    if src_tz == tgt_tz && src_tz.fixed_offset_secs().is_some() {
        return Some(ticks);
    }
    if let Some(utc) = src_tz.local_to_utc_ticks_with_span(ticks, unit, local_span) {
        let tgt_off = tgt_tz.offset_secs_at_utc_ticks_with_span(utc, unit, utc_span);
        if let Some(shifted) = utc.checked_add(i64::from(tgt_off) * tps) {
            return Some(shifted);
        }
    }
    // Fallback to wide `i128` arithmetic on extreme ticks near `i64::MIN`/`i64::MAX` where
    // the intermediate UTC value would overflow `i64` even though `src -> tgt` fits (Bug C1).
    src_tz.convert_between_ticks(&tgt_tz, ticks, unit)
}

/// Dual-span (`LocalSafeSpan` + `UtcSpan`) vectorized converter between any two `SparkTimeZone`s
/// (including same non-fixed DST zone for gap push-forward without intermediate `i64` overflow).
fn convert_between_ticks_array<T: ArrowTimestampType>(
    prim: &PrimitiveArray<T>,
    src_tz: SparkTimeZone,
    tgt_tz: SparkTimeZone,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let unit = T::UNIT;
    let tps = ticks_per_second(unit);
    let local_span = std::cell::Cell::new(None::<LocalSafeSpan>);
    let utc_span = std::cell::Cell::new(None::<UtcSpan>);
    let out = prim.try_unary::<_, T, _>(|v| {
        let mut ls = local_span.get();
        let mut us = utc_span.get();
        let res = convert_one_tick_with_spans(src_tz, tgt_tz, v, unit, tps, &mut ls, &mut us);
        local_span.set(ls);
        utc_span.set(us);
        res.ok_or_else(|| {
            exec_datafusion_err!("[DATETIME_OVERFLOW] long overflow in timezone conversion")
        })
    })?;
    Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
}

fn convert_static_pair(
    array: &ArrayRef,
    src_tz: SparkTimeZone,
    tgt_tz: SparkTimeZone,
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
            false,
        );
    }
    if tgt_tz.is_fixed_zero_offset() {
        return shift_timestamp_array_ticks(
            array,
            src_tz,
            TimestampShiftDirection::LocalToUtc,
            out_tz,
            false,
        );
    }
    if let (Some(s), Some(t)) = (src_tz.fixed_offset_secs(), tgt_tz.fixed_offset_secs()) {
        let delta = (i64::from(t) - i64::from(s)) * ticks_per_second(*unit);
        return with_timestamp_array!(array, |T, prim| {
            let out = prim.try_unary::<_, T, _>(|v| {
                v.checked_add(delta).ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] long overflow in timezone conversion")
                })
            })?;
            Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
        });
    }
    with_timestamp_array!(array, |T, prim| {
        convert_between_ticks_array(prim, src_tz, tgt_tz, out_tz)
    })
}

fn convert_dynamic_3arg(
    from_acc: &StringArgAccessor,
    to_acc: &StringArgAccessor,
    ts_arr: &ArrayRef,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    if ts_arr.data_type().is_null() {
        return Ok(new_null_array(
            &DataType::Timestamp(TimeUnit::Microsecond, out_tz),
            ts_arr.len(),
        ));
    }
    with_timestamp_array!(ts_arr, |T, prim| {
        let unit = T::UNIT;
        let tps = ticks_per_second(unit);
        let mut from_memo = StrMemo::<SparkTimeZone>::new();
        let mut to_memo = StrMemo::<SparkTimeZone>::new();
        // 1-slot dual-span cache for per-row timezone pairs (avoids per-row TZDB lookups when
        // dynamic TZ columns repeat or when called from `ConvertTzLazy`).
        type DynamicSpanSlot = (
            (SparkTimeZone, SparkTimeZone),
            Option<LocalSafeSpan>,
            Option<UtcSpan>,
        );
        let mut span_slot: Option<DynamicSpanSlot> = None;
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
            let pair = (src_tz, tgt_tz);
            let (_, local_span, utc_span) = match span_slot.as_mut() {
                Some(entry) if entry.0 == pair => entry,
                _ => span_slot.insert((pair, None, None)),
            };
            match convert_one_tick_with_spans(
                src_tz, tgt_tz, ticks, unit, tps, local_span, utc_span,
            ) {
                Some(v) => {
                    values.push(v);
                    nulls.append_non_null();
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
