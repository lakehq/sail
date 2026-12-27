// SPDX-License-Identifier: Apache-2.0

pub mod calendar;
pub mod parse;
pub mod timezone;

use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Offset;
use iana_time_zone::get_timezone;
pub use timezone::{LocalSafeSpan, MAX_ZONE_OFFSET_SECS, SparkTimeZone, UtcSpan};

use crate::error::CommonResult;

const TIME_ZONE_ENV_VAR: &str = "TZ";

/// Returns the current system wall-clock time as UTC microseconds since `1970-01-01T00:00:00Z`.
#[inline]
pub fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let us = i64::try_from(e.duration().as_micros()).unwrap_or(i64::MAX);
            us.saturating_neg()
        }
    }
}

/// Returns whether `timezone` is a fixed zero-offset zone name (`UTC`, `Z`, `+00:00`, `Etc/GMT`, etc.).
#[inline]
pub fn is_fixed_zero_offset_timezone(timezone: &str) -> bool {
    SparkTimeZone::parse(timezone).is_ok_and(|tz| tz.is_fixed_zero_offset())
}

// Normalizes an OS zone name (such as `/usr/share/zoneinfo/ROC` or `posix/...`) to a valid
// Spark/OpenJDK time zone ID, or returns `None` when the string is not a recognized zone name.
fn normalize_os_timezone(value: &str) -> Option<&str> {
    let candidate = value
        .strip_prefix("posix/")
        .or_else(|| value.strip_prefix("right/"))
        .unwrap_or(value);
    if candidate == "ROC" {
        // OpenJDK excludes `ROC` from `ZoneId` and resolves `TZ=ROC` (`Asia/Taipei`, UTC+8) to
        // `GMT+08:00` via `TimeZone.getDefault()`.
        return Some("GMT+08:00");
    }
    SparkTimeZone::parse(candidate).is_ok().then_some(candidate)
}

// The zone named by `TZ`, or `None` when `TZ` does not name a valid Spark/IANA zone.
//
// `iana_time_zone` ignores `TZ` on Linux and reads `/etc/localtime` instead, while the JVM, and
// therefore Spark, prefers `TZ` and only falls back to the system configuration. A `TZ` holding a
// POSIX rule such as `MSK-3` rather than a zone name is ignored here, as the JVM falls back when
// `TZ` is not a recognized zone entry.
fn timezone_from_env_var(value: &str) -> Option<&str> {
    // The JVM and the C library both skip a single leading colon in `TZ`.
    let value = value.trim_prefix(':');
    if value == "ROC" {
        return Some("GMT+08:00");
    }
    SparkTimeZone::parse(value).is_ok().then_some(value)
}

fn fallback_local_offset_timezone() -> String {
    let secs = chrono::Local::now().offset().fix().local_minus_utc();
    if secs == 0 || secs.unsigned_abs() > MAX_ZONE_OFFSET_SECS as u32 {
        return "UTC".to_string();
    }
    let sign = if secs < 0 { '-' } else { '+' };
    let mag = secs.unsigned_abs();
    let (hh, mm, ss) = (mag / 3_600, (mag % 3_600) / 60, mag % 60);
    let candidate = if ss == 0 {
        format!("GMT{sign}{hh:02}:{mm:02}")
    } else {
        format!("GMT{sign}{hh:02}:{mm:02}:{ss:02}")
    };
    if SparkTimeZone::parse(&candidate).is_ok() {
        candidate
    } else {
        "UTC".to_string()
    }
}

/// Resolves the host system time zone, preferring a valid `TZ` environment variable over
/// `iana_time_zone::get_timezone()` to match JVM/Spark behavior, and guaranteeing that the
/// returned identifier is always accepted by [`SparkTimeZone::parse`].
pub fn get_system_timezone() -> CommonResult<String> {
    if let Ok(value) = std::env::var(TIME_ZONE_ENV_VAR)
        && let Some(timezone) = timezone_from_env_var(&value)
    {
        return Ok(timezone.to_string());
    }
    if let Ok(os_tz) = get_timezone()
        && let Some(valid) = normalize_os_timezone(os_tz.trim_prefix(':'))
    {
        return Ok(valid.to_string());
    }
    Ok(fallback_local_offset_timezone())
}

#[cfg(test)]
mod tests {
    use super::{SparkTimeZone, normalize_os_timezone, timezone_from_env_var};

    #[test]
    fn timezone_from_env_var_accepts_zone_names_and_rejects_posix_rules() {
        for (value, expected) in [
            ("UTC", Some("UTC")),
            ("Etc/UTC", Some("Etc/UTC")),
            ("Z", Some("Z")),
            ("GMT+0", Some("GMT+0")),
            ("GMT-0", Some("GMT-0")),
            ("ROC", Some("GMT+08:00")),
            (":ROC", Some("GMT+08:00")),
            ("SystemV/EST5EDT", Some("SystemV/EST5EDT")),
            ("America/New_York", Some("America/New_York")),
            ("EST5EDT", Some("EST5EDT")),
            ("+05:30", Some("+05:30")),
            (":UTC", Some("UTC")),
            (":Europe/Moscow", Some("Europe/Moscow")),
            ("", None),
            (":", None),
            ("MSK-3", None),
            ("Nonsense/Zone", None),
            ("/usr/share/zoneinfo/UTC", None),
        ] {
            let resolved = timezone_from_env_var(value);
            assert_eq!(resolved, expected, "unexpected time zone for TZ={value:?}");
            if let Some(id) = resolved {
                assert!(SparkTimeZone::parse(id).is_ok(), "invalid resolved id {id}");
            }
        }
    }

    #[test]
    fn normalize_os_timezone_validates_and_maps_legacy_os_zones() {
        assert_eq!(normalize_os_timezone("ROC"), Some("GMT+08:00"));
        assert_eq!(normalize_os_timezone("posix/ROC"), Some("GMT+08:00"));
        assert_eq!(
            normalize_os_timezone("posix/America/New_York"),
            Some("America/New_York")
        );
        assert_eq!(normalize_os_timezone("Invalid/Garbage"), None);
        assert_eq!(normalize_os_timezone("Factory"), None);
    }
}
