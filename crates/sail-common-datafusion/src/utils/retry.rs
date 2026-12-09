// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use chrono::{DateTime, Utc};
use rand::RngExt;

/// Parses an HTTP `Retry-After` header value as either delta-seconds or an RFC 2822
/// HTTP-date. Past HTTP-dates clamp to [`Duration::ZERO`].
pub fn parse_retry_after(value: &str) -> Option<Duration> {
    parse_retry_after_at(value, Utc::now())
}

fn parse_retry_after_at(value: &str, now: DateTime<Utc>) -> Option<Duration> {
    let trimmed = value.trim();
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let target = DateTime::parse_from_rfc2822(trimmed).ok()?;
    let delta_ms = target.signed_duration_since(now).num_milliseconds().max(0);
    let ms = u64::try_from(delta_ms).unwrap_or(u64::MAX);
    Some(Duration::from_millis(ms))
}

/// Computes saturating exponential backoff `base * 2^attempt`, capped at `max_delay`.
pub fn exponential_backoff(base: Duration, attempt: u32, max_delay: Duration) -> Duration {
    let multiplier = 1u32.checked_shl(attempt).unwrap_or(u32::MAX);
    base.saturating_mul(multiplier).min(max_delay)
}

/// Computes an exponential backoff duration with `[0.75, 1.0]` jitter relative to
/// `min(base * 2^attempt, max_delay)` so concurrent callers do not synchronize retries.
pub fn jittered_backoff(base: Duration, attempt: u32, max_delay: Duration) -> Duration {
    let nominal = exponential_backoff(base, attempt, max_delay);
    let factor_thousandths = u128::from(rand::rng().random_range(750u64..=1000));
    scale_duration_thousandths(nominal, factor_thousandths).min(max_delay)
}

/// Computes a retry delay that honors an optional server `Retry-After` duration as a floor
/// (at least the nominal exponential backoff) with `[0, 25%]` additive jitter capped at
/// `max_delay`, or falls back to [`jittered_backoff`] when `retry_after` is `None`.
pub fn jittered_retry_delay(
    base: Duration,
    attempt: u32,
    retry_after: Option<Duration>,
    max_delay: Duration,
) -> Duration {
    let Some(retry_after) = retry_after else {
        return jittered_backoff(base, attempt, max_delay);
    };
    let nominal = exponential_backoff(base, attempt, max_delay);
    let floor = retry_after.max(nominal).min(max_delay);
    let factor_thousandths = u128::from(rand::rng().random_range(1000u64..=1250));
    scale_duration_thousandths(floor, factor_thousandths).min(max_delay)
}

fn scale_duration_thousandths(duration: Duration, factor_thousandths: u128) -> Duration {
    let millis = duration.as_millis();
    if millis == 0 && !duration.is_zero() {
        let scaled_ns = duration.as_nanos().saturating_mul(factor_thousandths) / 1000;
        let ns = u64::try_from(scaled_ns).unwrap_or(u64::MAX);
        return Duration::from_nanos(ns);
    }
    let scaled_ms = millis.saturating_mul(factor_thousandths) / 1000;
    let ms = u64::try_from(scaled_ms).unwrap_or(u64::MAX);
    Duration::from_millis(ms)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use chrono::TimeDelta;

    use super::*;

    #[test]
    fn parse_retry_after_handles_delta_seconds_and_http_dates() {
        assert_eq!(parse_retry_after("0"), Some(Duration::ZERO));
        assert_eq!(parse_retry_after(" 5 "), Some(Duration::from_secs(5)));
        assert_eq!(parse_retry_after("-1"), None);
        assert_eq!(parse_retry_after("invalid"), None);
        assert_eq!(
            parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(Duration::ZERO)
        );

        let now = Utc::now();
        let future = (now + TimeDelta::seconds(3)).to_rfc2822();
        let parsed = parse_retry_after_at(&future, now).unwrap();
        assert!(
            parsed >= Duration::from_secs(2) && parsed <= Duration::from_secs(4),
            "{parsed:?}"
        );
    }

    #[test]
    fn jittered_backoff_stays_within_bounds_and_caps() {
        let base = Duration::from_millis(200);
        let max_delay = Duration::from_secs(10);
        for (attempt, nominal_ms) in [(0u32, 200u64), (1, 400), (2, 800)] {
            let min = Duration::from_millis(nominal_ms * 3 / 4);
            let max = Duration::from_millis(nominal_ms);
            for _ in 0..32 {
                let delay = jittered_backoff(base, attempt, max_delay);
                assert!(
                    delay >= min && delay <= max,
                    "attempt={attempt}: delay {delay:?} outside [{min:?}, {max:?}]"
                );
            }
        }
        let capped = jittered_backoff(base, 64, max_delay);
        assert!(capped >= Duration::from_millis(7500) && capped <= max_delay);
    }

    #[test]
    fn jittered_retry_delay_honors_retry_after_and_caps() {
        let base = Duration::from_millis(200);
        let max_delay = Duration::from_secs(30);
        for _ in 0..32 {
            let no_ra = jittered_retry_delay(base, 0, None, max_delay);
            assert!(
                no_ra >= Duration::from_millis(150) && no_ra <= base,
                "{no_ra:?}"
            );
            let with_ra = jittered_retry_delay(base, 0, Some(Duration::from_secs(2)), max_delay);
            assert!(
                with_ra >= Duration::from_secs(2) && with_ra <= Duration::from_millis(2500),
                "{with_ra:?}"
            );
            let capped = jittered_retry_delay(base, 0, Some(max_delay), max_delay);
            assert_eq!(capped, max_delay);
        }
    }
}
