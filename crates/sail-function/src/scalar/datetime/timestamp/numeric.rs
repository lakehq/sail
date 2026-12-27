// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, Decimal128Array, Int64Array,
    PrimitiveArray, PrimitiveBuilder, Time64MicrosecondArray, TimestampMicrosecondArray,
    downcast_integer_array, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DecimalType, Field, FieldRef, Float16Type, Float32Type, Float64Type, Int64Type,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, i256,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MICROS_PER_SECOND, NANOS_PER_DAY, ticks_per_second};
use sail_common_datafusion::array::encoding::invoke_lifted_columnar;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    short_circuit_empty_or_null, time_tick_i64, to_primitive_array, with_time_array,
    with_timestamp_array,
};

// [CREDIT]: https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala
pub(super) fn timestamp_from_seconds(
    seconds: &ArrayRef,
    zone: &Arc<str>,
    safe: bool,
) -> Result<ArrayRef> {
    let micros: TimestampMicrosecondArray = match seconds.data_type() {
        DataType::Float16 => float_micros(
            &to_primitive_array::<Float16Type>(seconds, "seconds", "timestamp")?,
            safe,
        )?,
        DataType::Float32 => float_micros(
            &to_primitive_array::<Float32Type>(seconds, "seconds", "timestamp")?,
            safe,
        )?,
        DataType::Float64 => float_micros(
            &to_primitive_array::<Float64Type>(seconds, "seconds", "timestamp")?,
            safe,
        )?,
        DataType::Decimal32(..) => decimal_micros(
            &to_primitive_array::<Decimal32Type>(seconds, "seconds", "timestamp")?,
            i64::from,
        ),
        DataType::Decimal64(..) => decimal_micros(
            &to_primitive_array::<Decimal64Type>(seconds, "seconds", "timestamp")?,
            |x| x,
        ),
        DataType::Decimal128(..) => decimal_micros(
            &to_primitive_array::<Decimal128Type>(seconds, "seconds", "timestamp")?,
            |x| x as i64,
        ),
        DataType::Decimal256(..) => decimal_micros(
            &to_primitive_array::<Decimal256Type>(seconds, "seconds", "timestamp")?,
            |x| x.as_i128() as i64,
        ),
        _ => downcast_integer_array!(seconds => {
            seconds.unary(|value| {
                let micros = i128::from(value) * i128::from(MICROS_PER_SECOND);
                micros.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
            })
        }
        dt => return exec_err!("expected numeric timestamp seconds, got {dt}")),
    };
    Ok(Arc::new(micros.with_timezone(Arc::clone(zone))))
}

fn float_micros<T: ArrowPrimitiveType>(
    values: &PrimitiveArray<T>,
    safe: bool,
) -> Result<TimestampMicrosecondArray>
where
    T::Native: Into<f64>,
{
    if safe {
        return Ok(values.unary_opt(|value| {
            let seconds = value.into();
            seconds
                .is_finite()
                .then_some((seconds * MICROS_PER_SECOND as f64) as i64)
        }));
    }
    values.try_unary(|value| {
        let seconds = value.into();
        if !seconds.is_finite() {
            return exec_err!(
                "[CAST_INVALID_INPUT] The value {seconds} cannot be cast to \"TIMESTAMP\" because it is malformed"
            );
        }
        let micros = seconds * MICROS_PER_SECOND as f64;
        if !(i64::MIN as f64..=i64::MAX as f64).contains(&micros) {
            return exec_err!(
                "[CAST_OVERFLOW] The value {micros} cannot be cast to \"BIGINT\" due to an overflow"
            );
        }
        Ok(micros as i64)
    })
}

// BigDecimal.longValue truncates towards zero and takes the low 64 bits.
fn decimal_micros<T: DecimalType>(
    values: &PrimitiveArray<T>,
    low_bits: impl Fn(T::Native) -> i64,
) -> TimestampMicrosecondArray
where
    T::Native: From<i32> + ArrowNativeTypeOp,
{
    let shift = 6 - i32::from(values.scale());
    if shift >= 0 {
        let factor = 10_i64.wrapping_pow(shift as u32);
        values.unary(|x| low_bits(x).wrapping_mul(factor))
    } else {
        let divisor = T::Native::from(10).pow_wrapping(shift.unsigned_abs());
        values.unary(|x| low_bits(x.div_wrapping(divisor)))
    }
}

// ---------------------------------------------------------------------------
// Unified `EpochConvert` UDF covering all 12 Spark epoch / time conversion functions
// ---------------------------------------------------------------------------

const TS_DEC_OVF: &str =
    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds.";
const TS_DEC_RND: &str = "ArithmeticException: Rounding necessary";
const TIME_OOB: &str = "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Time value out of valid range [00:00:00, 24:00:00).";
const TIME_OVF: &str =
    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion.";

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
        let arg_null = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable()
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
                || unpacked_values_nullable(f.data_type())
        });
        let nullable = match self.kind {
            EpochConvertKind::TimestampSeconds => {
                arg_null
                    || args
                        .arg_fields
                        .first()
                        .is_some_and(|f| unwrap_dictionary_and_ree(f.data_type()).is_floating())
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
        let [arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.args.len()));
        };
        let out_dt = self.output_data_type();
        if let Some(short) = short_circuit_empty_or_null(&args.args, args.number_rows, &out_dt)? {
            return Ok(short);
        }
        let kind = self.kind;
        // K3: Lift unary epoch/time conversions over `Dictionary` and `RunEndEncoded` columns in O(K).
        invoke_lifted_columnar(arg, args.number_rows, |unpacked| {
            if unpacked.is_empty() {
                return Ok(new_empty_array(&out_dt));
            }
            if unpacked.data_type() == &DataType::Null || unpacked.null_count() == unpacked.len() {
                return Ok(new_null_array(&out_dt, unpacked.len()));
            }
            match kind {
                EpochConvertKind::TimestampSeconds => eval_timestamp_seconds(fn_name, unpacked),
                EpochConvertKind::TimestampMillis => {
                    eval_integral_to_ts(fn_name, "milliseconds", 1_000, unpacked)
                }
                EpochConvertKind::TimestampMicros => {
                    eval_integral_to_ts(fn_name, "microseconds", 1, unpacked)
                }
                EpochConvertKind::UnixSeconds => {
                    eval_ts_to_unix(fn_name, TimeUnit::Second, unpacked)
                }
                EpochConvertKind::UnixMillis => {
                    eval_ts_to_unix(fn_name, TimeUnit::Millisecond, unpacked)
                }
                EpochConvertKind::UnixMicros => {
                    eval_ts_to_unix(fn_name, TimeUnit::Microsecond, unpacked)
                }
                EpochConvertKind::TimeToSeconds => eval_time_to_seconds(unpacked),
                EpochConvertKind::TimeToMillis => eval_time_to_int(true, unpacked),
                EpochConvertKind::TimeToMicros => eval_time_to_int(false, unpacked),
                EpochConvertKind::TimeFromSeconds => eval_time_from_seconds(fn_name, unpacked),
                EpochConvertKind::TimeFromMillis => {
                    eval_integral_to_time(fn_name, 86_400_000, 1_000, unpacked)
                }
                EpochConvertKind::TimeFromMicros => {
                    eval_integral_to_time(fn_name, 86_400_000_000, 1, unpacked)
                }
            }
        })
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
    macro_rules! arg_prim {
        ($T:ty) => {
            &to_primitive_array::<$T>(unpacked, "arg", fn_name)?
        };
    }
    match unpacked.data_type() {
        DataType::Float16 => map_float(arg_prim!(Float16Type), &eval_f64),
        DataType::Float32 => map_float(arg_prim!(Float32Type), &eval_f64),
        DataType::Float64 => map_float(arg_prim!(Float64Type), &eval_f64),
        DataType::Decimal32(..) => scale_exact_decimal(arg_prim!(Decimal32Type), spec, i128::from),
        DataType::Decimal64(..) => scale_exact_decimal(arg_prim!(Decimal64Type), spec, i128::from),
        DataType::Decimal128(..) => scale_exact_decimal(arg_prim!(Decimal128Type), spec, |x| x),
        DataType::Decimal256(..) => scale_exact_decimal(arg_prim!(Decimal256Type), spec, |x| x),
        _ => {
            let arr_ref = unpacked.as_ref();
            downcast_integer_array!(arr_ref => {
                arr_ref.try_unary::<_, Out, _>(|v| eval_i128(i128::from(v)))
            }
            other => Err(unsupported_data_type_exec_err(fn_name, "NUMERIC", other)))
        }
    }
}

fn eval_timestamp_seconds(fn_name: &str, unpacked: &ArrayRef) -> Result<ArrayRef> {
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
        unpacked,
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
    Ok(Arc::new(ts.with_timezone("UTC")))
}

fn eval_time_from_seconds(fn_name: &str, unpacked: &ArrayRef) -> Result<ArrayRef> {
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
        unpacked,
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
    Ok(Arc::new(arr))
}

fn eval_integral_to_ts(
    fn_name: &str,
    label: &str,
    scale: i128,
    unpacked: &ArrayRef,
) -> Result<ArrayRef> {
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
    Ok(Arc::new(ts.with_timezone("UTC")))
}

fn eval_integral_to_time(
    fn_name: &str,
    upper_excl: i128,
    us_mul: i64,
    unpacked: &ArrayRef,
) -> Result<ArrayRef> {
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
    Ok(Arc::new(out))
}

fn eval_ts_to_unix(fn_name: &str, target: TimeUnit, unpacked: &ArrayRef) -> Result<ArrayRef> {
    if !matches!(unpacked.data_type(), DataType::Timestamp(_, _)) {
        return exec_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" type, however got \"{}\".",
            unpacked.data_type()
        );
    }
    let dst = ticks_per_second(target);
    let out: Int64Array = with_timestamp_array!(unpacked, |T, arr| {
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
    Ok(Arc::new(out))
}

fn eval_time_to_seconds(unpacked: &ArrayRef) -> Result<ArrayRef> {
    let dec: Decimal128Array = with_time_array!(unpacked, |_T, arr, unit| {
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
    Ok(Arc::new(dec))
}

fn eval_time_to_int(millis: bool, unpacked: &ArrayRef) -> Result<ArrayRef> {
    if !millis
        && unpacked.data_type() == &DataType::Time64(TimeUnit::Microsecond)
        && let Some(arr) = unpacked.as_primitive_opt::<Time64MicrosecondType>()
    {
        return Ok(Arc::new(Int64Array::new(
            arr.values().clone(),
            arr.nulls().cloned(),
        )));
    }
    let dst = if millis { 1_000 } else { 1_000_000 };
    let out: Int64Array = with_time_array!(unpacked, |_T, arr, unit| {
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
    Ok(Arc::new(out))
}
