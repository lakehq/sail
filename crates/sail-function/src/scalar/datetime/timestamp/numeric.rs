// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    downcast_integer_array,
};
use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
    Float16Type, Float32Type, Float64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, i256,
};
use datafusion_common::{Result, exec_err};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use super::NumericTimestampMode;

fn unit_scale(unit: TimeUnit) -> (i128, f64, i32) {
    match unit {
        TimeUnit::Second => (1, 1.0, 0),
        TimeUnit::Millisecond => (1_000, 1_000.0, 3),
        TimeUnit::Microsecond => (1_000_000, 1_000_000.0, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 1_000_000_000.0, 9),
    }
}

// [CREDIT]: https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala
pub(super) fn timestamp_from_seconds(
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
                .ok_or_else(|| datafusion_common::exec_datafusion_err!("expected Float16 array"))?;
            float_ticks(arr, ticks_per_sec_f64, mode)
        }
        DataType::Float32 => {
            let arr = seconds
                .as_primitive_opt::<Float32Type>()
                .ok_or_else(|| datafusion_common::exec_datafusion_err!("expected Float32 array"))?;
            float_ticks(arr, ticks_per_sec_f64, mode)
        }
        DataType::Float64 => {
            let arr = seconds
                .as_primitive_opt::<Float64Type>()
                .ok_or_else(|| datafusion_common::exec_datafusion_err!("expected Float64 array"))?;
            float_ticks(arr, ticks_per_sec_f64, mode)
        }
        DataType::Decimal32(..) => {
            let arr = seconds.as_primitive_opt::<Decimal32Type>().ok_or_else(|| {
                datafusion_common::exec_datafusion_err!("expected Decimal32 array")
            })?;
            Ok(decimal_ticks_i128(arr, target_decimals, i128::from))
        }
        DataType::Decimal64(..) => {
            let arr = seconds.as_primitive_opt::<Decimal64Type>().ok_or_else(|| {
                datafusion_common::exec_datafusion_err!("expected Decimal64 array")
            })?;
            Ok(decimal_ticks_i128(arr, target_decimals, i128::from))
        }
        DataType::Decimal128(..) => {
            let arr = seconds
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| {
                    datafusion_common::exec_datafusion_err!("expected Decimal128 array")
                })?;
            Ok(decimal_ticks_i128(arr, target_decimals, |x| x))
        }
        DataType::Decimal256(..) => {
            let arr = seconds
                .as_primitive_opt::<Decimal256Type>()
                .ok_or_else(|| {
                    datafusion_common::exec_datafusion_err!("expected Decimal256 array")
                })?;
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
            // `10^exp` is divisible by `2^64`, so the low 64 bits are always zero.
            values.unary(|_| 0_i64)
        } else {
            let factor = 10_u64.wrapping_pow(exp);
            values.unary(|x| (to_i128(x) as u64).wrapping_mul(factor) as i64)
        }
    } else {
        let Some(divisor) = 10_i128.checked_pow(shift.unsigned_abs()) else {
            // When `10^(scale - target_decimals)` exceeds `i128::MAX` (e.g. `scale > precision`),
            // every representable `Decimal32/64/128` value has magnitude `< divisor` and truncates to `0`.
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
