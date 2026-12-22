// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Decimal128Array, Float64Array, Int64Array,
    PrimitiveArray, PrimitiveBuilder, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    downcast_integer_array, new_empty_array, new_null_array,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    ArrowNativeTypeOp, ArrowTimestampType, DataType, Decimal32Type, Decimal64Type, Decimal128Type,
    Decimal256Type, DecimalType, Field, FieldRef, Float16Type, Float32Type, Float64Type, Int64Type,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, i256,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{NANOS_PER_DAY, ticks_per_second};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    time_tick_i64, to_primitive_array, unpack_columnar_to_array, with_time_array,
    with_timestamp_array, wrap_columnar_output,
};

const TS_DEC_OVF: &str =
    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds.";
const TS_DEC_RND: &str = "[NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION] Cannot represent decimal seconds as exact microseconds without rounding.";
const TIME_OOB: &str = "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Time value out of valid range [00:00:00, 24:00:00).";
const TIME_OVF: &str =
    "[DATETIME_OVERFLOW] Datetime operation overflow converting decimal seconds to TIME.";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum NumericTimestampMode {
    #[default]
    Ansi,
    Legacy,
    TryCast,
}

fn unit_scale(unit: TimeUnit) -> (i128, f64, i32) {
    match unit {
        TimeUnit::Second => (1, 1.0, 0),
        TimeUnit::Millisecond => (1_000, 1_000.0, 3),
        TimeUnit::Microsecond => (1_000_000, 1_000_000.0, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 1_000_000_000.0, 9),
    }
}

// [CREDIT]: https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala
pub(crate) fn timestamp_from_seconds(
    seconds: &ArrayRef,
    target_unit: TimeUnit,
    is_ltz: bool,
    mode: NumericTimestampMode,
) -> Result<ArrayRef> {
    let leaf_dt = unwrap_dictionary_and_ree(seconds.data_type()).clone();
    let unpacked = if &leaf_dt != seconds.data_type() {
        arrow::compute::cast(seconds.as_ref(), &leaf_dt)?
    } else {
        Arc::clone(seconds)
    };
    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    match target_unit {
        TimeUnit::Second => {
            let arr: TimestampSecondArray =
                timestamp_ticks::<TimestampSecondType>(&unpacked, target_unit, mode)?;
            Ok(Arc::new(arr.with_timezone_opt(tz)))
        }
        TimeUnit::Millisecond => {
            let arr: TimestampMillisecondArray =
                timestamp_ticks::<TimestampMillisecondType>(&unpacked, target_unit, mode)?;
            Ok(Arc::new(arr.with_timezone_opt(tz)))
        }
        TimeUnit::Microsecond => {
            let arr: TimestampMicrosecondArray =
                timestamp_ticks::<TimestampMicrosecondType>(&unpacked, target_unit, mode)?;
            Ok(Arc::new(arr.with_timezone_opt(tz)))
        }
        TimeUnit::Nanosecond => {
            let arr: TimestampNanosecondArray =
                timestamp_ticks::<TimestampNanosecondType>(&unpacked, target_unit, mode)?;
            Ok(Arc::new(arr.with_timezone_opt(tz)))
        }
    }
}

fn timestamp_ticks<Out>(
    seconds: &ArrayRef,
    target_unit: TimeUnit,
    mode: NumericTimestampMode,
) -> Result<PrimitiveArray<Out>>
where
    Out: ArrowPrimitiveType<Native = i64>,
{
    let (ticks_per_sec, ticks_per_sec_f64, target_decimals) = unit_scale(target_unit);
    match seconds.data_type() {
        DataType::Float16 => {
            let arr = seconds
                .as_primitive_opt::<Float16Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float16 array"))?;
            float_ticks(arr, ticks_per_sec_f64, mode)
        }
        DataType::Float32 => {
            let arr = seconds
                .as_primitive_opt::<Float32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float32 array"))?;
            float_ticks(arr, ticks_per_sec_f64, mode)
        }
        DataType::Float64 => {
            let arr = seconds
                .as_primitive_opt::<Float64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float64 array"))?;
            float_ticks(arr, ticks_per_sec_f64, mode)
        }
        DataType::Decimal32(..) => {
            let arr = seconds
                .as_primitive_opt::<Decimal32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Decimal32 array"))?;
            Ok(decimal_ticks_i128(arr, target_decimals, i128::from))
        }
        DataType::Decimal64(..) => {
            let arr = seconds
                .as_primitive_opt::<Decimal64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Decimal64 array"))?;
            Ok(decimal_ticks_i128(arr, target_decimals, i128::from))
        }
        DataType::Decimal128(..) => {
            let arr = seconds
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Decimal128 array"))?;
            Ok(decimal_ticks_i128(arr, target_decimals, |x| x))
        }
        DataType::Decimal256(..) => {
            let arr = seconds
                .as_primitive_opt::<Decimal256Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Decimal256 array"))?;
            Ok(decimal_ticks_i256(arr, target_decimals))
        }
        _ => downcast_integer_array!(seconds => {
            Ok(seconds.unary(|value| {
                let ticks = i128::from(value).saturating_mul(ticks_per_sec);
                ticks.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
            }))
        }
        dt => exec_err!("expected numeric timestamp seconds, got {dt}")),
    }
}

fn float_ticks<T, Out>(
    values: &PrimitiveArray<T>,
    ticks_per_sec_f64: f64,
    mode: NumericTimestampMode,
) -> Result<PrimitiveArray<Out>>
where
    T: ArrowPrimitiveType,
    T::Native: Into<f64>,
    Out: ArrowPrimitiveType<Native = i64>,
{
    const UPPER_EXCLUSIVE_F64: f64 = 9_223_372_036_854_775_808.0_f64;
    match mode {
        NumericTimestampMode::Legacy => Ok(values.unary_opt(|value| {
            let seconds = value.into();
            seconds
                .is_finite()
                .then_some((seconds * ticks_per_sec_f64) as i64)
        })),
        NumericTimestampMode::TryCast => Ok(values.unary_opt(|value| {
            let seconds = value.into();
            if !seconds.is_finite() {
                return None;
            }
            let ticks = seconds * ticks_per_sec_f64;
            if ticks >= (i64::MIN as f64) && ticks < UPPER_EXCLUSIVE_F64 {
                Some(ticks as i64)
            } else {
                None
            }
        })),
        NumericTimestampMode::Ansi => values.try_unary(|value| {
            let seconds = value.into();
            if !seconds.is_finite() {
                return exec_err!(
                    "[CAST_INVALID_INPUT] The value {seconds} cannot be cast to \"TIMESTAMP\" because it is malformed"
                );
            }
            let ticks = seconds * ticks_per_sec_f64;
            if !(ticks >= (i64::MIN as f64) && ticks < UPPER_EXCLUSIVE_F64) {
                return exec_err!(
                    "[CAST_OVERFLOW] The value {ticks} cannot be cast to \"BIGINT\" due to an overflow"
                );
            }
            Ok(ticks as i64)
        }),
    }
}

// BigDecimal.longValue truncates towards zero and takes the low 64 bits.
fn decimal_ticks_i128<D, Out>(
    values: &PrimitiveArray<D>,
    target_decimals: i32,
    to_i128: impl Fn(D::Native) -> i128,
) -> PrimitiveArray<Out>
where
    D: DecimalType,
    Out: ArrowPrimitiveType<Native = i64>,
{
    let shift = target_decimals - i32::from(values.scale());
    if shift >= 0 {
        let exp = shift as u32;
        if exp >= 64 {
            values.unary(|_| 0_i64)
        } else {
            let factor = 10_u64.wrapping_pow(exp);
            values.unary(|x| (to_i128(x) as u64).wrapping_mul(factor) as i64)
        }
    } else {
        let Some(divisor) = 10_i128.checked_pow(shift.unsigned_abs()) else {
            return values.unary(|_| 0_i64);
        };
        values.unary(|x| (to_i128(x) / divisor) as i64)
    }
}

fn checked_pow10_i256(exp: u32) -> Option<i256> {
    let ten = i256::from_i128(10);
    let mut acc = i256::from_i128(1);
    for _ in 0..exp {
        acc = acc.checked_mul(ten)?;
    }
    Some(acc)
}

fn decimal_ticks_i256<Out>(
    values: &PrimitiveArray<Decimal256Type>,
    target_decimals: i32,
) -> PrimitiveArray<Out>
where
    Out: ArrowPrimitiveType<Native = i64>,
{
    let shift = target_decimals - i32::from(values.scale());
    if shift >= 0 {
        let exp = shift as u32;
        if exp >= 64 {
            values.unary(|_| 0_i64)
        } else {
            let factor = 10_u64.wrapping_pow(exp);
            values.unary(|x| (x.as_i128() as u64).wrapping_mul(factor) as i64)
        }
    } else {
        let Some(divisor) = checked_pow10_i256(shift.unsigned_abs()) else {
            return values.unary(|_| 0_i64);
        };
        values.unary(|x| x.wrapping_div(divisor).as_i128() as i64)
    }
}

/// Converts a `Timestamp(LTZ)` or `Time32`/`Time64` array to an integer, floating-point, or
/// decimal array using Spark's exact temporal-to-numeric semantics (called by `SparkCast`).
pub(crate) fn eval_temporal_to_numeric_array(
    array: &ArrayRef,
    target_type: &DataType,
    null_on_error: bool,
    is_time: bool,
) -> Result<ArrayRef> {
    if array.data_type() == &DataType::Null {
        return Ok(new_null_array(target_type, array.len()));
    }
    let (ticks, unit): (Int64Array, TimeUnit) = if is_time {
        with_time_array!(array, |_T, arr, unit| {
            Ok((arr.unary::<_, Int64Type>(i64::from), unit))
        })?
    } else {
        match array.data_type() {
            DataType::Timestamp(_, None) => {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIMESTAMP_NTZ to {target_type}"
                );
            }
            DataType::Timestamp(_, Some(_)) => with_timestamp_array!(array, |T, arr| {
                Ok((
                    Int64Array::new(arr.values().clone(), arr.nulls().cloned()),
                    <T as ArrowTimestampType>::UNIT,
                ))
            })?,
            other => {
                return Err(unsupported_data_type_exec_err(
                    "spark_cast",
                    "TIMESTAMP_LTZ",
                    other,
                ));
            }
        }
    };

    let factor = ticks_per_second(unit);
    let src_scale: i8 = match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    };
    let opts = CastOptions {
        safe: null_on_error,
        ..Default::default()
    };

    match target_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let secs = if factor == 1 {
                ticks
            } else {
                ticks.unary::<_, Int64Type>(|t| t.div_euclid(factor))
            };
            if target_type == &DataType::Int64 {
                Ok(Arc::new(secs))
            } else {
                cast_with_options(&secs, target_type, &opts).map_err(|e| {
                    exec_datafusion_err!(
                        "[CAST_OVERFLOW] Cannot cast temporal value to \"{target_type}\": {e}"
                    )
                })
            }
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            if is_time {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIME to {target_type}"
                );
            }
            let f64_arr: Float64Array =
                ticks.unary::<_, Float64Type>(|t| (t as f64) / (factor as f64));
            if target_type == &DataType::Float64 {
                Ok(Arc::new(f64_arr))
            } else {
                Ok(cast_with_options(&f64_arr, target_type, &opts)?)
            }
        }
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => {
            let dec128: Decimal128Array = ticks
                .unary::<_, Decimal128Type>(i128::from)
                .with_precision_and_scale(20, src_scale)?;
            cast_with_options(&dec128, target_type, &opts).map_err(|e| {
                exec_datafusion_err!(
                    "[NUMERIC_VALUE_OUT_OF_RANGE] Cannot represent temporal value as {target_type}: {e}"
                )
            })
        }
        other => exec_err!("unsupported temporal-to-numeric target type: {other}"),
    }
}

// ---------------------------------------------------------------------------
// Unified `EpochConvert` UDF covering all 12 Spark epoch / time conversion functions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EpochConvertKind {
    TimestampSeconds,
    TimestampMillis,
    TimestampMicros,
    UnixSeconds,
    UnixMillis,
    UnixMicros,
    TimeToSeconds,
    TimeToMillis,
    TimeToMicros,
    TimeFromSeconds,
    TimeFromMillis,
    TimeFromMicros,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EpochConvert {
    kind: EpochConvertKind,
    signature: Signature,
}

impl EpochConvert {
    pub fn new(kind: EpochConvertKind) -> Self {
        Self {
            kind,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        let kind = match name {
            "spark_timestamp_seconds" | "timestamp_seconds" => EpochConvertKind::TimestampSeconds,
            "spark_timestamp_millis" | "timestamp_millis" => EpochConvertKind::TimestampMillis,
            "spark_timestamp_micros" | "timestamp_micros" => EpochConvertKind::TimestampMicros,
            "spark_unix_seconds" | "unix_seconds" => EpochConvertKind::UnixSeconds,
            "spark_unix_millis" | "unix_millis" => EpochConvertKind::UnixMillis,
            "spark_unix_micros" | "unix_micros" => EpochConvertKind::UnixMicros,
            "spark_time_to_seconds" | "time_to_seconds" => EpochConvertKind::TimeToSeconds,
            "spark_time_to_millis" | "time_to_millis" => EpochConvertKind::TimeToMillis,
            "spark_time_to_micros" | "time_to_micros" => EpochConvertKind::TimeToMicros,
            "spark_time_from_seconds" | "time_from_seconds" => EpochConvertKind::TimeFromSeconds,
            "spark_time_from_millis" | "time_from_millis" => EpochConvertKind::TimeFromMillis,
            "spark_time_from_micros" | "time_from_micros" => EpochConvertKind::TimeFromMicros,
            _ => return None,
        };
        Some(Self::new(kind))
    }

    pub fn kind(&self) -> EpochConvertKind {
        self.kind
    }

    fn output_data_type(&self) -> DataType {
        match self.kind {
            EpochConvertKind::TimestampSeconds
            | EpochConvertKind::TimestampMillis
            | EpochConvertKind::TimestampMicros => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
            }
            EpochConvertKind::UnixSeconds
            | EpochConvertKind::UnixMillis
            | EpochConvertKind::UnixMicros
            | EpochConvertKind::TimeToMillis
            | EpochConvertKind::TimeToMicros => DataType::Int64,
            EpochConvertKind::TimeToSeconds => DataType::Decimal128(14, 6),
            EpochConvertKind::TimeFromSeconds
            | EpochConvertKind::TimeFromMillis
            | EpochConvertKind::TimeFromMicros => DataType::Time64(TimeUnit::Microsecond),
        }
    }
}

impl ScalarUDFImpl for EpochConvert {
    fn name(&self) -> &str {
        match self.kind {
            EpochConvertKind::TimestampSeconds => "spark_timestamp_seconds",
            EpochConvertKind::TimestampMillis => "spark_timestamp_millis",
            EpochConvertKind::TimestampMicros => "spark_timestamp_micros",
            EpochConvertKind::UnixSeconds => "spark_unix_seconds",
            EpochConvertKind::UnixMillis => "spark_unix_millis",
            EpochConvertKind::UnixMicros => "spark_unix_micros",
            EpochConvertKind::TimeToSeconds => "spark_time_to_seconds",
            EpochConvertKind::TimeToMillis => "spark_time_to_millis",
            EpochConvertKind::TimeToMicros => "spark_time_to_micros",
            EpochConvertKind::TimeFromSeconds => "spark_time_from_seconds",
            EpochConvertKind::TimeFromMillis => "spark_time_from_millis",
            EpochConvertKind::TimeFromMicros => "spark_time_from_micros",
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
        let arg_null = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || f.data_type().is_null());
        let nullable = match self.kind {
            EpochConvertKind::TimestampSeconds => {
                arg_null
                    || args
                        .arg_fields
                        .first()
                        .is_some_and(|f| f.data_type().is_floating())
            }
            EpochConvertKind::TimestampMillis
            | EpochConvertKind::TimestampMicros
            | EpochConvertKind::UnixSeconds
            | EpochConvertKind::UnixMillis
            | EpochConvertKind::UnixMicros => arg_null,
            EpochConvertKind::TimeToSeconds
            | EpochConvertKind::TimeToMillis
            | EpochConvertKind::TimeToMicros
            | EpochConvertKind::TimeFromSeconds
            | EpochConvertKind::TimeFromMillis
            | EpochConvertKind::TimeFromMicros => true,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_data_type(),
            nullable,
        )))
    }

    fn is_strict(&self) -> bool {
        !matches!(self.kind, EpochConvertKind::TimestampSeconds)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        if let [input] = inputs
            && !matches!(
                self.kind,
                EpochConvertKind::TimestampSeconds | EpochConvertKind::TimeFromSeconds
            )
        {
            return Ok(input.sort_properties);
        }
        Ok(SortProperties::Unordered)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let fn_name = self.name();
        match self.kind {
            EpochConvertKind::TimestampSeconds => eval_timestamp_seconds(fn_name, args),
            EpochConvertKind::TimestampMillis => {
                eval_integral_to_ts(fn_name, "milliseconds", 1_000, args)
            }
            EpochConvertKind::TimestampMicros => {
                eval_integral_to_ts(fn_name, "microseconds", 1, args)
            }
            EpochConvertKind::UnixSeconds => eval_ts_to_unix(fn_name, TimeUnit::Second, args),
            EpochConvertKind::UnixMillis => eval_ts_to_unix(fn_name, TimeUnit::Millisecond, args),
            EpochConvertKind::UnixMicros => eval_ts_to_unix(fn_name, TimeUnit::Microsecond, args),
            EpochConvertKind::TimeToSeconds => eval_time_to_seconds(fn_name, args),
            EpochConvertKind::TimeToMillis => eval_time_to_int(fn_name, true, args),
            EpochConvertKind::TimeToMicros => eval_time_to_int(fn_name, false, args),
            EpochConvertKind::TimeFromSeconds => eval_time_from_seconds(fn_name, args),
            EpochConvertKind::TimeFromMillis => {
                eval_integral_to_time(fn_name, 86_400_000, 1_000, args)
            }
            EpochConvertKind::TimeFromMicros => {
                eval_integral_to_time(fn_name, 86_400_000_000, 1, args)
            }
        }
    }
}

trait ExactDecInt: ArrowNativeTypeOp + Copy + Ord {
    fn from_i128(v: i128) -> Self;
    fn into_i64(self) -> Option<i64>;
}

impl ExactDecInt for i128 {
    #[inline]
    fn from_i128(v: i128) -> Self {
        v
    }
    #[inline]
    fn into_i64(self) -> Option<i64> {
        i64::try_from(self).ok()
    }
}

impl ExactDecInt for i256 {
    #[inline]
    fn from_i128(v: i128) -> Self {
        i256::from_i128(v)
    }
    #[inline]
    fn into_i64(self) -> Option<i64> {
        self.to_i128().and_then(|v| i64::try_from(v).ok())
    }
}

struct ExactScaleSpec {
    target_exp: i32,
    min_incl: i128,
    max_incl: i128,
    post_div: i64,
    overflow_msg: &'static str,
    rounding_msg: &'static str,
}

fn prep_unary(
    fn_name: &str,
    out_dt: &DataType,
    args: &ScalarFunctionArgs,
) -> Result<std::result::Result<(ArrayRef, bool), ColumnarValue>> {
    let [arg] = args.args.as_slice() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.args.len()));
    };
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    if !is_scalar && args.number_rows == 0 {
        return Ok(Err(ColumnarValue::Array(new_empty_array(out_dt))));
    }
    let rows = if is_scalar { 1 } else { args.number_rows };
    let unpacked = unpack_columnar_to_array(arg, rows)?;
    if unpacked.data_type() == &DataType::Null || unpacked.null_count() == unpacked.len() {
        return Ok(Err(if is_scalar {
            ColumnarValue::Scalar(ScalarValue::try_new_null(out_dt)?)
        } else {
            ColumnarValue::Array(new_null_array(out_dt, unpacked.len()))
        }));
    }
    Ok(Ok((unpacked, is_scalar)))
}

fn scale_exact_decimal<D: DecimalType, W: ExactDecInt, Out: ArrowPrimitiveType<Native = i64>>(
    values: &PrimitiveArray<D>,
    spec: &ExactScaleSpec,
    to_wide: impl Fn(D::Native) -> W,
) -> Result<PrimitiveArray<Out>> {
    let shift = spec.target_exp - i32::from(values.scale());
    let (zero, ten) = (W::ZERO, W::from_i128(10));
    let (min_w, max_w) = (W::from_i128(spec.min_incl), W::from_i128(spec.max_incl));
    if shift >= 0 {
        let factor = ten.pow_checked(shift as u32).ok();
        values.try_unary::<_, Out, _>(|raw| {
            let v = to_wide(raw);
            if v == zero {
                return Ok(0);
            }
            let Some(scaled) = (v >= zero || spec.min_incl < 0)
                .then(|| factor.and_then(|f| v.mul_checked(f).ok()))
                .flatten()
                .filter(|&s| s >= min_w && s <= max_w)
                .and_then(W::into_i64)
            else {
                return exec_err!("{}", spec.overflow_msg);
            };
            Ok(scaled / spec.post_div)
        })
    } else {
        let divisor_opt = ten.pow_checked(shift.unsigned_abs()).ok();
        values.try_unary::<_, Out, _>(|raw| {
            let v = to_wide(raw);
            if v == zero {
                return Ok(0);
            }
            let Some(divisor) = divisor_opt else {
                return exec_err!("{}", spec.rounding_msg);
            };
            let Ok((q, r)) = v.div_rem_checked(divisor) else {
                return exec_err!("{}", spec.overflow_msg);
            };
            if q > max_w || q < min_w || (q == max_w && r > zero) || (q == min_w && r < zero) {
                return exec_err!("{}", spec.overflow_msg);
            }
            if r != zero {
                return exec_err!("{}", spec.rounding_msg);
            }
            let Some(out) = q.into_i64() else {
                return exec_err!("{}", spec.overflow_msg);
            };
            Ok(out / spec.post_div)
        })
    }
}

fn eval_numeric_seconds<Out: ArrowPrimitiveType<Native = i64>>(
    fn_name: &str,
    unpacked: &ArrayRef,
    spec: &ExactScaleSpec,
    eval_f64: impl Fn(f64) -> Result<Option<i64>>,
    eval_i128: impl Fn(i128) -> Result<i64>,
) -> Result<PrimitiveArray<Out>> {
    fn map_float<T, Out>(
        arr: &PrimitiveArray<T>,
        f: &impl Fn(f64) -> Result<Option<i64>>,
    ) -> Result<PrimitiveArray<Out>>
    where
        T: ArrowPrimitiveType,
        T::Native: Into<f64>,
        Out: ArrowPrimitiveType<Native = i64>,
    {
        let mut b = PrimitiveBuilder::<Out>::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                b.append_null();
            } else {
                b.append_option(f(arr.value(i).into())?);
            }
        }
        Ok(b.finish())
    }
    match unpacked.data_type() {
        DataType::Float16 => map_float(
            &to_primitive_array::<Float16Type>(unpacked, "arg", fn_name)?,
            &eval_f64,
        ),
        DataType::Float32 => map_float(
            &to_primitive_array::<Float32Type>(unpacked, "arg", fn_name)?,
            &eval_f64,
        ),
        DataType::Float64 => map_float(
            &to_primitive_array::<Float64Type>(unpacked, "arg", fn_name)?,
            &eval_f64,
        ),
        DataType::Decimal32(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal32Type>(unpacked, "arg", fn_name)?,
            spec,
            i128::from,
        ),
        DataType::Decimal64(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal64Type>(unpacked, "arg", fn_name)?,
            spec,
            i128::from,
        ),
        DataType::Decimal128(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal128Type>(unpacked, "arg", fn_name)?,
            spec,
            |x| x,
        ),
        DataType::Decimal256(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal256Type>(unpacked, "arg", fn_name)?,
            spec,
            |x| x,
        ),
        _ => {
            let arr_ref = unpacked.as_ref();
            downcast_integer_array!(arr_ref => {
                arr_ref.try_unary::<_, Out, _>(|v| eval_i128(i128::from(v)))
            }
            other => Err(unsupported_data_type_exec_err(fn_name, "NUMERIC", other)))
        }
    }
}

fn eval_timestamp_seconds(fn_name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    let out_dt = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let (unpacked, is_scalar) = match prep_unary(fn_name, &out_dt, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let spec = ExactScaleSpec {
        target_exp: 6,
        min_incl: i128::from(i64::MIN),
        max_incl: i128::from(i64::MAX),
        post_div: 1,
        overflow_msg: TS_DEC_OVF,
        rounding_msg: TS_DEC_RND,
    };
    let ts: TimestampMicrosecondArray = eval_numeric_seconds(
        fn_name,
        &unpacked,
        &spec,
        |d| Ok(d.is_finite().then_some((d * 1_000_000.0) as i64)),
        |wide| {
            wide.checked_mul(1_000_000)
                .and_then(|m| i64::try_from(m).ok())
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from {wide} seconds since the epoch."
                    )
                })
        },
    )?;
    wrap_columnar_output(Arc::new(ts.with_timezone("UTC")), is_scalar)
}

fn eval_time_from_seconds(fn_name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    let out_dt = DataType::Time64(TimeUnit::Microsecond);
    let (unpacked, is_scalar) = match prep_unary(fn_name, &out_dt, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let spec = ExactScaleSpec {
        target_exp: 9,
        min_incl: 0,
        max_incl: i128::from(NANOS_PER_DAY - 1),
        post_div: 1_000,
        overflow_msg: TIME_OOB,
        rounding_msg: TIME_OVF,
    };
    let arr: Time64MicrosecondArray = eval_numeric_seconds(
        fn_name,
        &unpacked,
        &spec,
        |d| {
            if !d.is_finite() {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Cannot convert NaN or Infinite value to TIME."
                );
            }
            let nanos = (d * 1_000_000_000.0) as i64;
            if d < 0.0 || !(0..NANOS_PER_DAY).contains(&nanos) {
                return exec_err!("{TIME_OOB}");
            }
            Ok(Some(nanos / 1_000))
        },
        |wide| {
            if !(0..86_400_i128).contains(&wide) {
                return exec_err!("{TIME_OOB}");
            }
            Ok((wide as i64) * 1_000_000)
        },
    )?;
    wrap_columnar_output(Arc::new(arr), is_scalar)
}

fn eval_integral_to_ts(
    fn_name: &str,
    label: &str,
    scale: i128,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let out_dt = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let (unpacked, is_scalar) = match prep_unary(fn_name, &out_dt, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let arr_ref = unpacked.as_ref();
    let ts: TimestampMicrosecondArray = downcast_integer_array!(arr_ref => {
        arr_ref.try_unary::<_, TimestampMicrosecondType, _>(|v| {
            let wide = i128::from(v);
            wide.checked_mul(scale).and_then(|m| i64::try_from(m).ok()).ok_or_else(|| {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from {wide} {label} since the epoch."
                )
            })
        })?
    }
    other => return Err(unsupported_data_type_exec_err(fn_name, "INTEGRAL", other)));
    wrap_columnar_output(Arc::new(ts.with_timezone("UTC")), is_scalar)
}

fn eval_integral_to_time(
    fn_name: &str,
    upper_excl: i128,
    us_mul: i64,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) =
        match prep_unary(fn_name, &DataType::Time64(TimeUnit::Microsecond), &args)? {
            Ok(v) => v,
            Err(short) => return Ok(short),
        };
    let arr_ref = unpacked.as_ref();
    let out: Time64MicrosecondArray = downcast_integer_array!(arr_ref => {
        arr_ref.try_unary::<_, Time64MicrosecondType, _>(|v| {
            let wide = i128::from(v);
            if !(0..upper_excl).contains(&wide) {
                return exec_err!("{TIME_OOB}");
            }
            Ok((wide as i64) * us_mul)
        })?
    }
    other => return Err(unsupported_data_type_exec_err(fn_name, "INTEGRAL", other)));
    wrap_columnar_output(Arc::new(out), is_scalar)
}

fn eval_ts_to_unix(
    fn_name: &str,
    target: TimeUnit,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) = match prep_unary(fn_name, &DataType::Int64, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    if !matches!(unpacked.data_type(), DataType::Timestamp(_, _)) {
        return exec_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" type, however got \"{}\".",
            unpacked.data_type()
        );
    }
    let dst = ticks_per_second(target);
    let out: Int64Array = with_timestamp_array!(&unpacked, |T, arr| {
        let src = ticks_per_second(<T as ArrowTimestampType>::UNIT);
        if src == dst {
            Ok(Int64Array::new(arr.values().clone(), arr.nulls().cloned()))
        } else if src > dst {
            let div = src / dst;
            Ok(arr.unary::<_, Int64Type>(|v| v.div_euclid(div)))
        } else {
            let mul = dst / src;
            arr.try_unary::<_, Int64Type, _>(|v| {
                v.checked_mul(mul).ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow converting {v} to epoch integer."
                    )
                })
            })
        }
    })?;
    wrap_columnar_output(Arc::new(out), is_scalar)
}

fn eval_time_to_seconds(fn_name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) = match prep_unary(fn_name, &DataType::Decimal128(14, 6), &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let dec: Decimal128Array = with_time_array!(&unpacked, |_T, arr, unit| {
        Ok(match unit {
            TimeUnit::Second => arr.unary::<_, Decimal128Type>(|s| i128::from(s) * 1_000_000),
            TimeUnit::Millisecond => arr.unary::<_, Decimal128Type>(|ms| i128::from(ms) * 1_000),
            TimeUnit::Microsecond => arr.unary::<_, Decimal128Type>(i128::from),
            TimeUnit::Nanosecond => arr.unary::<_, Decimal128Type>(|ns| {
                let n = i128::from(ns);
                let (q, r) = (n / 1_000, (n % 1_000).abs());
                if r >= 500 {
                    if n >= 0 { q + 1 } else { q - 1 }
                } else {
                    q
                }
            }),
        })
    })?
    .with_precision_and_scale(14, 6)?;
    wrap_columnar_output(Arc::new(dec), is_scalar)
}

fn eval_time_to_int(
    fn_name: &str,
    millis: bool,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) = match prep_unary(fn_name, &DataType::Int64, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    if !millis
        && unpacked.data_type() == &DataType::Time64(TimeUnit::Microsecond)
        && let Some(arr) = unpacked.as_primitive_opt::<Time64MicrosecondType>()
    {
        return wrap_columnar_output(
            Arc::new(Int64Array::new(arr.values().clone(), arr.nulls().cloned())),
            is_scalar,
        );
    }
    let dst = if millis { 1_000 } else { 1_000_000 };
    let out: Int64Array = with_time_array!(&unpacked, |_T, arr, unit| {
        let src = ticks_per_second(unit);
        Ok(if src == dst {
            arr.unary::<_, Int64Type>(time_tick_i64)
        } else if src > dst {
            let div = src / dst;
            arr.unary::<_, Int64Type>(|v| time_tick_i64(v).div_euclid(div))
        } else {
            let mul = dst / src;
            arr.unary::<_, Int64Type>(|v| time_tick_i64(v) * mul)
        })
    })?;
    wrap_columnar_output(Arc::new(out), is_scalar)
}
