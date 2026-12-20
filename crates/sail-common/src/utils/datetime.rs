// SPDX-License-Identifier: Apache-2.0

//! Transitional re-exports of [`crate::datetime`] kept for downstream crates until Phases 3–4
//! migrate imports directly to `sail_common::datetime`.

pub use crate::datetime::calendar::{
    MAX_TIME_ZONE_OFFSET_MICROS, MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MINUTE,
    MICROS_PER_SECOND, time_unit_to_multiplier,
};
pub use crate::datetime::{get_system_timezone, is_fixed_zero_offset_timezone};

/// Transitional wrapper preserving `(i64, u32, u32)` return type for existing callers.
#[inline]
pub const fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let (year, month, day) = crate::datetime::calendar::civil_from_days(days);
    (year, month as u32, day as u32)
}
