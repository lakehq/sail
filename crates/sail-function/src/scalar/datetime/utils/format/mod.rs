// SPDX-License-Identifier: Apache-2.0

mod formatting;
mod locale;
mod parser;
mod parsing;
mod pattern;
mod zone_names;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use datafusion_common::Result;
pub use formatting::{
    DateTimeFormatInput, TimePrecision, TimeZoneDisplay, TimestampKind, WideDateTimeFormatInput,
    WideTimeZoneDisplay,
};
pub use parsing::{ParsedDateTime, WideParsedDateTime};
pub use pattern::{DateTimeFormat, LocaleSpec};
use sail_common::datetime::calendar::civil_to_micros_i64;
pub use zone_names::{ZoneRule, resolve_zone_rule};

const FORMAT_CACHE_CAPACITY: usize = 128;

struct FormatCache {
    iso_date: OnceLock<Arc<DateTimeFormat>>,
    iso_ts: OnceLock<Arc<DateTimeFormat>>,
    write_ltz: OnceLock<Arc<DateTimeFormat>>,
    write_ntz: OnceLock<Arc<DateTimeFormat>>,
    iso_time: OnceLock<Arc<DateTimeFormat>>,
    iso_time_us: OnceLock<Arc<DateTimeFormat>>,
    custom: OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>>,
}

impl FormatCache {
    const fn new() -> Self {
        Self {
            iso_date: OnceLock::new(),
            iso_ts: OnceLock::new(),
            write_ltz: OnceLock::new(),
            write_ntz: OnceLock::new(),
            iso_time: OnceLock::new(),
            iso_time_us: OnceLock::new(),
            custom: OnceLock::new(),
        }
    }

    fn get_or_compile(
        &self,
        compile: fn(&str) -> Result<DateTimeFormat>,
        pattern: &str,
    ) -> Result<Arc<DateTimeFormat>> {
        let slot = match pattern {
            "yyyy-MM-dd" => Some(&self.iso_date),
            "yyyy-MM-dd HH:mm:ss" => Some(&self.iso_ts),
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]" => Some(&self.write_ltz),
            "yyyy-MM-dd'T'HH:mm:ss[.SSS]" => Some(&self.write_ntz),
            "HH:mm:ss" => Some(&self.iso_time),
            "HH:mm:ss[.SSSSSS]" => Some(&self.iso_time_us),
            _ => None,
        };
        if let Some(cell) = slot {
            if let Some(cached) = cell.get() {
                return Ok(Arc::clone(cached));
            }
            let compiled = Arc::new(compile(pattern)?);
            let _ = cell.set(Arc::clone(&compiled));
            return Ok(compiled);
        }

        let lock = self.custom.get_or_init(|| Mutex::new(HashMap::new()));
        if let Ok(guard) = lock.lock()
            && let Some(cached) = guard.get(pattern)
        {
            return Ok(Arc::clone(cached));
        }
        let compiled = Arc::new(compile(pattern)?);
        if let Ok(mut guard) = lock.lock() {
            if guard.len() >= FORMAT_CACHE_CAPACITY {
                guard.clear();
            }
            guard.insert(pattern.into(), Arc::clone(&compiled));
        }
        Ok(compiled)
    }
}

impl DateTimeFormat {
    /// Returns a cached compiled formatting pattern (lock-free for common Spark ISO defaults;
    /// bounded 128-entry cache for custom patterns, matching Spark `DateTimeFormatterHelper`).
    pub fn for_formatting_cached(pattern: &str) -> Result<Arc<Self>> {
        static CACHE: FormatCache = FormatCache::new();
        CACHE.get_or_compile(Self::for_formatting, pattern)
    }

    /// Returns a cached compiled parsing pattern (lock-free for common Spark ISO defaults;
    /// bounded 128-entry cache for custom patterns).
    pub fn for_parsing_cached(pattern: &str) -> Result<Arc<Self>> {
        static CACHE: FormatCache = FormatCache::new();
        CACHE.get_or_compile(Self::for_parsing, pattern)
    }
}

/// 19-byte ASCII fast-path parser for common `yyyy-MM-dd HH:mm:ss` / `yyyy/MM/dd HH:mm:ss`
/// patterns shared across `unix_timestamp` and `to_timestamp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FixedDateTimePattern {
    /// `yyyy/MM/dd HH:mm:ss` or `yyyy-MM-dd HH:mm:ss`
    YmdHms { date_sep: u8 },
}

impl FixedDateTimePattern {
    #[inline]
    pub fn from_format(format: &str) -> Option<Self> {
        match format {
            "yyyy/MM/dd HH:mm:ss" => Some(Self::YmdHms { date_sep: b'/' }),
            "yyyy-MM-dd HH:mm:ss" => Some(Self::YmdHms { date_sep: b'-' }),
            _ => None,
        }
    }

    #[inline]
    pub fn parse_local_micros(self, value: &str) -> Option<i64> {
        match self {
            Self::YmdHms { date_sep } => {
                let Ok(
                    [
                        y0,
                        y1,
                        y2,
                        y3,
                        s0,
                        m0,
                        m1,
                        s1,
                        d0,
                        d1,
                        sp,
                        h0,
                        h1,
                        c0,
                        mi0,
                        mi1,
                        c1,
                        sc0,
                        sc1,
                    ],
                ) = <[u8; 19]>::try_from(value.as_bytes())
                else {
                    return None;
                };
                if s0 != date_sep || s1 != date_sep || sp != b' ' || c0 != b':' || c1 != b':' {
                    return None;
                }
                let y_hi = parse_2_digits(y0, y1)?;
                let y_lo = parse_2_digits(y2, y3)?;
                let year = i64::from(y_hi) * 100 + i64::from(y_lo);
                if year == 0 {
                    return None;
                }
                let month = parse_2_digits(m0, m1)?;
                let day = parse_2_digits(d0, d1)?;
                let hour = parse_2_digits(h0, h1)?;
                let minute = parse_2_digits(mi0, mi1)?;
                let second = parse_2_digits(sc0, sc1)?;
                civil_to_micros_i64(year, month, day, hour, minute, second, 0)
            }
        }
    }
}

#[inline]
fn parse_2_digits(b0: u8, b1: u8) -> Option<u8> {
    let d0 = b0.wrapping_sub(b'0');
    let d1 = b1.wrapping_sub(b'0');
    (d0 <= 9 && d1 <= 9).then_some(d0 * 10 + d1)
}
