// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::calendar::{offset_ticks_i64, unit_rank};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};

use crate::array::container_walk::{
    cast_timestamp_relaxed_tz_euclid, cast_with_options_euclid, mask_inactive_slots,
    restore_inactive_nulls_after_mask, restore_nulls_after_mask,
};
use crate::array::relabel::relabel_array;

/// Direction for [`shift_timestamp_array_ticks`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TimestampShiftDirection {
    UtcToLocal,
    LocalToUtc,
}

fn map_timestamp_array<T: ArrowTimestampType>(
    array: &PrimitiveArray<T>,
    null_on_overflow: bool,
    err_detail: &str,
    f: impl Fn(i64) -> Option<i64>,
) -> Result<PrimitiveArray<T>> {
    if array.is_empty() || array.null_count() == array.len() {
        return Ok(PrimitiveArray::<T>::new(
            array.values().clone(),
            array.nulls().cloned(),
        ));
    }
    if null_on_overflow {
        return Ok(array.unary_opt::<_, T>(f));
    }
    array
        .try_unary::<_, T, _>(|v| {
            f(v).ok_or_else(|| {
                ArrowError::ArithmeticOverflow(format!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: {err_detail}; long overflow."
                ))
            })
        })
        .map_err(|_| {
            DataFusionError::Execution(format!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: {err_detail}; long overflow."
            ))
        })
}

/// Converts a UTC timestamp array's ticks to local wall-clock ticks in `tz` using a `UtcSpan` cache.
fn utc_to_local_ticks_array<T: ArrowTimestampType>(
    tz: SparkTimeZone,
    array: &PrimitiveArray<T>,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<T>> {
    if let Some(fixed_secs) = tz.fixed_offset_secs() {
        if fixed_secs == 0 {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        let off = offset_ticks_i64(fixed_secs, T::UNIT);
        return map_timestamp_array(array, null_on_overflow, "timestamp local conversion", |v| {
            v.checked_add(off)
        });
    }
    let cache = Cell::new(None::<UtcSpan>);
    map_timestamp_array(array, null_on_overflow, "timestamp local conversion", |v| {
        let prev = cache.get();
        let mut span = prev;
        let off = tz.offset_secs_at_utc_ticks_with_span(v, T::UNIT, &mut span);
        if span != prev {
            cache.set(span);
        }
        v.checked_add(offset_ticks_i64(off, T::UNIT))
    })
}

/// Converts a local wall-clock timestamp array's ticks to UTC ticks in `tz` using a `LocalSafeSpan` cache.
fn local_to_utc_ticks_array<T: ArrowTimestampType>(
    tz: SparkTimeZone,
    array: &PrimitiveArray<T>,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<T>> {
    if let Some(fixed_secs) = tz.fixed_offset_secs() {
        if fixed_secs == 0 {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        let off = offset_ticks_i64(fixed_secs, T::UNIT);
        return map_timestamp_array(array, null_on_overflow, "timestamp UTC conversion", |v| {
            v.checked_sub(off)
        });
    }
    let cache = Cell::new(None::<LocalSafeSpan>);
    map_timestamp_array(array, null_on_overflow, "timestamp UTC conversion", |v| {
        let prev = cache.get();
        let mut span = prev;
        let out = tz.local_to_utc_ticks_with_span(v, T::UNIT, &mut span);
        if span.map(|s| s.start_local_micros) != prev.map(|s| s.start_local_micros) {
            cache.set(span);
        }
        out
    })
}

fn shift_typed_timestamps<T: ArrowTimestampType>(
    array: &ArrayRef,
    tz: SparkTimeZone,
    direction: TimestampShiftDirection,
    target_tz: Option<Arc<str>>,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Failed to downcast timestamp {}",
            array.data_type()
        ))
    })?;
    let masked_storage;
    let (effective, applied_mask) = if let Some(mask) = active_mask.filter(|m| m.null_count() > 0) {
        if mask.len() != prim.len() {
            return Err(DataFusionError::Internal(format!(
                "Active mask length {} != array length {}",
                mask.len(),
                prim.len()
            )));
        }
        masked_storage = PrimitiveArray::<T>::new(
            prim.values().clone(),
            NullBuffer::union(Some(mask), prim.nulls()),
        );
        (&masked_storage, Some(mask))
    } else {
        (prim, None)
    };
    let shifted = match direction {
        TimestampShiftDirection::UtcToLocal => {
            utc_to_local_ticks_array(tz, effective, null_on_overflow)?
        }
        TimestampShiftDirection::LocalToUtc => {
            local_to_utc_ticks_array(tz, effective, null_on_overflow)?
        }
    };
    let restored = match applied_mask {
        Some(mask) => PrimitiveArray::<T>::new(
            shifted.values().clone(),
            restore_nulls_after_mask(prim.nulls(), shifted.nulls(), mask, prim.len()),
        ),
        None => shifted,
    };
    Ok(Arc::new(restored.with_timezone_opt(target_tz)))
}

/// Shifts a `DataType::Timestamp` array's ticks between UTC and wall-clock time in `tz`.
pub fn shift_timestamp_array_ticks(
    array: &ArrayRef,
    tz: SparkTimeZone,
    direction: TimestampShiftDirection,
    target_tz: Option<Arc<str>>,
    null_on_overflow: bool,
) -> Result<ArrayRef> {
    shift_timestamp_array_ticks_masked(array, tz, direction, target_tz, null_on_overflow, None)
}

/// Shifts a `DataType::Timestamp` array's ticks between UTC and wall-clock time in `tz`, skipping
/// inactive container child slots masked by `active_mask` without mutating the child's own null
/// bitmap on inactive rows.
pub fn shift_timestamp_array_ticks_masked(
    array: &ArrayRef,
    tz: SparkTimeZone,
    direction: TimestampShiftDirection,
    target_tz: Option<Arc<str>>,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let DataType::Timestamp(unit, _) = array.data_type() else {
        return Err(DataFusionError::Internal(format!(
            "Expected Timestamp array for tick shift, got {}",
            array.data_type()
        )));
    };
    if tz.is_fixed_zero_offset() {
        return relabel_array(array, &DataType::Timestamp(*unit, target_tz));
    }
    match unit {
        TimeUnit::Second => shift_typed_timestamps::<TimestampSecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
        TimeUnit::Millisecond => shift_typed_timestamps::<TimestampMillisecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
        TimeUnit::Microsecond => shift_typed_timestamps::<TimestampMicrosecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
        TimeUnit::Nanosecond => shift_typed_timestamps::<TimestampNanosecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
    }
}

/// Converts a `DataType::Timestamp` array across `TIMESTAMP_NTZ <-> TIMESTAMP_LTZ`
/// (using `spark_timezone`) and/or across `TimeUnit`s.
pub fn cast_timestamp_array_tz_and_unit_masked(
    source: &ArrayRef,
    target_type: &DataType,
    spark_timezone: SparkTimeZone,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let (DataType::Timestamp(from_unit, from_tz), DataType::Timestamp(to_unit, to_tz)) =
        (source.data_type(), target_type)
    else {
        return Err(DataFusionError::Internal(format!(
            "Expected Timestamp source and target, got {} -> {}",
            source.data_type(),
            target_type
        )));
    };
    let cast_options = CastOptions {
        safe: null_on_overflow,
        ..Default::default()
    };
    if from_tz.is_some() == to_tz.is_some() {
        if from_unit == to_unit {
            return relabel_array(source, target_type);
        }
        if unit_rank(*from_unit) < unit_rank(*to_unit)
            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
        {
            let masked = mask_inactive_slots(source, active)?;
            let out = cast_timestamp_relaxed_tz_euclid(&masked, target_type, &cast_options)?;
            return restore_inactive_nulls_after_mask(source, out, active);
        }
        return cast_timestamp_relaxed_tz_euclid(source, target_type, &cast_options);
    }

    let direction = if to_tz.is_some() {
        TimestampShiftDirection::LocalToUtc
    } else {
        TimestampShiftDirection::UtcToLocal
    };
    if unit_rank(*from_unit) > unit_rank(*to_unit) {
        let downscaled = cast_with_options_euclid(
            source,
            &DataType::Timestamp(*to_unit, from_tz.clone()),
            &cast_options,
        )?;
        shift_timestamp_array_ticks_masked(
            &downscaled,
            spark_timezone,
            direction,
            to_tz.clone(),
            null_on_overflow,
            active_mask,
        )
    } else {
        let shifted = shift_timestamp_array_ticks_masked(
            source,
            spark_timezone,
            direction,
            to_tz.clone(),
            null_on_overflow,
            active_mask,
        )?;
        if from_unit == to_unit {
            return Ok(shifted);
        }
        if let Some(active) = active_mask.filter(|n| n.null_count() > 0) {
            let masked = mask_inactive_slots(&shifted, active)?;
            let out = cast_with_options_euclid(&masked, target_type, &cast_options)?;
            restore_inactive_nulls_after_mask(&shifted, out, active)
        } else {
            cast_with_options_euclid(&shifted, target_type, &cast_options)
        }
    }
}
