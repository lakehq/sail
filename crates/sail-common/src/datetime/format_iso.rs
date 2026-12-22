// SPDX-License-Identifier: Apache-2.0

//! Thin Wave 1 compatibility pass-through re-exporting ISO formatters from [`crate::datetime::calendar`].
//! Deleted in Wave 4 once all Wave 2–3 callers migrate directly to `calendar`.

use std::fmt::{self, Write};

use arrow::datatypes::TimeUnit;

use crate::datetime::calendar::{
    MILLIS_PER_DAY, civil_from_days, write_iso_fraction as calendar_write_iso_fraction,
    write_iso_timestamp_utc, write_iso_wall_time as calendar_write_iso_wall_time,
};
pub use crate::datetime::calendar::{
    format_iso_date32_infallible, format_iso_time, format_iso_timestamp, write_iso_civil_datetime,
    write_iso_date, write_iso_offset, write_iso_time, write_iso_timestamp,
};
use crate::datetime::timezone::SparkTimeZone;
use crate::error::{CommonError, CommonResult};

#[inline]
pub fn write_iso_fraction(w: &mut (impl Write + ?Sized), nanos: u32) -> fmt::Result {
    calendar_write_iso_fraction(w, nanos)
}

#[inline]
pub fn write_iso_wall_time(
    w: &mut (impl Write + ?Sized),
    hour: u8,
    minute: u8,
    second: u8,
    nanosecond: u32,
) -> fmt::Result {
    calendar_write_iso_wall_time(w, hour, minute, second, nanosecond)
}

#[inline]
pub fn format_iso_date64_infallible(millis: i64) -> String {
    let mut out = String::with_capacity(12);
    let (y, m, d) = civil_from_days(millis.div_euclid(MILLIS_PER_DAY));
    let _ = write_iso_date(&mut out, y, m, d);
    out
}

#[inline]
pub fn write_iso_timestamp_wide(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
    sep: char,
) -> CommonResult<()> {
    match tz {
        Some(zone) => {
            let civil = zone.utc_to_local_civil(ticks, unit)?;
            write_iso_civil_datetime(w, &civil, sep)
                .map_err(|e| CommonError::internal(e.to_string()))
        }
        None => write_iso_timestamp_utc(w, ticks, unit, sep),
    }
}
