// SPDX-License-Identifier: Apache-2.0

pub mod calendar;
pub mod format_iso;
pub mod parse;
pub mod timezone;

use std::time::{SystemTime, UNIX_EPOCH};

use iana_time_zone::get_timezone;
pub use timezone::{SparkTimeZone, UtcSpan};

use crate::error::{CommonError, CommonResult};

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
pub fn is_fixed_zero_offset_timezone(timezone: &str) -> bool {
    matches!(
        timezone,
        "Z" | "UT" | "+00" | "-00" | "+0000" | "-0000" | "+00:00" | "-00:00"
    ) || matches!(
        timezone.strip_prefix("Etc/").unwrap_or(timezone),
        "GMT" | "GMT+0" | "GMT-0" | "GMT0" | "Greenwich" | "UCT" | "UTC" | "Universal" | "Zulu"
    )
}

// The zone named by `TZ`, or `None` when `TZ` does not name a valid Spark/IANA zone.
//
// `iana_time_zone` ignores `TZ` on Linux and reads `/etc/localtime` instead, while the JVM, and
// therefore Spark, prefers `TZ` and only falls back to the system configuration. A `TZ` holding a
// POSIX rule such as `MSK-3` rather than a zone name is ignored, as the JVM does.
fn timezone_from_env_var(value: &str) -> Option<&str> {
    let value = value.strip_prefix(':').unwrap_or(value);
    (is_fixed_zero_offset_timezone(value) || SparkTimeZone::parse(value).is_ok()).then_some(value)
}

/// Resolves the host system time zone, preferring a valid `TZ` environment variable over
/// `iana_time_zone::get_timezone()` to match JVM/Spark behavior.
pub fn get_system_timezone() -> CommonResult<String> {
    if let Ok(value) = std::env::var(TIME_ZONE_ENV_VAR)
        && let Some(timezone) = timezone_from_env_var(&value)
    {
        return Ok(timezone.to_string());
    }
    // TODO: This does not work in some Amazon Linux environments.
    get_timezone().map_err(|e| {
        CommonError::invalid(format!(
            "failed to get system time zone: {e}; \
             set the `{TIME_ZONE_ENV_VAR}` environment variable to a time zone name such as `UTC`"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::timezone_from_env_var;

    #[test]
    fn timezone_from_env_var_accepts_zone_names_and_rejects_posix_rules() {
        for (value, expected) in [
            ("UTC", Some("UTC")),
            ("Etc/UTC", Some("Etc/UTC")),
            ("Z", Some("Z")),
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
            assert_eq!(
                timezone_from_env_var(value),
                expected,
                "unexpected time zone for TZ={value:?}"
            );
        }
    }
}
