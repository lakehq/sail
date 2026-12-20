// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/openjdk/jdk17u/blob/jdk-17.0.13-ga/src/java.base/share/data/tzdata/jdk11_backward
// [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkDateTimeUtils.scala#L45-L56

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt::{self, Display, Formatter};
use std::sync::OnceLock;

use arrow::array::{Array, NullBufferBuilder, PrimitiveArray};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{ArrowTimestampType, TimeUnit};
use chrono::{
    DateTime, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone,
};
use chrono_tz::GapInfo;

use crate::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_MILLI, MICROS_PER_SECOND, MILLIS_PER_DAY, MILLIS_PER_SECOND,
    NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_SECOND, SECONDS_PER_DAY, WideCivilDateTime,
    add_months_civil, civil_from_days_i128, civil_to_micros_i128, days_from_civil,
    days_from_civil_i128, last_sunday_of_month, split_ticks_i128_to_civil,
};
use crate::error::{CommonError, CommonResult};
use crate::utils::datetime::is_fixed_zero_offset_timezone;

/// Maximum magnitude of a `java.time.ZoneOffset` (`±18:00:00`).
pub const MAX_ZONE_OFFSET_SECS: i32 = 18 * 3_600;

const UTC_1800_01_01_SECS: i64 = -5_364_662_400;
const UTC_1800_01_01_MICROS: i64 = UTC_1800_01_01_SECS * MICROS_PER_SECOND;

const UTC_2100_01_01_SECS: i64 = 4_102_444_800;
const UTC_2100_01_01_MICROS: i64 = UTC_2100_01_01_SECS * MICROS_PER_SECOND;

/// Maximum probe stride (`6 days = 518,400 s`), strictly less than the global minimum
/// timespan (`597,600 s = 6.917 days`) across all 597 `chrono-tz 0.10.4` variants.
const PROBE_STRIDE_SECS: i64 = 6 * SECONDS_PER_DAY;
const MAX_FORWARD_PROBES: i64 = 6;

/// Representative post-2099 calendar years in `2090..=2098` indexed by
/// `days_from_civil(year, 3, 1).rem_euclid(7) as usize`.
const REP_YEAR_BY_MAR1_WEEKDAY: [i32; 7] = [2096, 2097, 2098, 2093, 2094, 2095, 2090];

/// Twelve UTC monthly probe instants across `2099-01-01 ..= 2099-12-01`.
const PROBE_2099_MONTH_SECS: [i64; 12] = [
    4_070_908_800, // 2099-01-01T00:00:00Z
    4_073_587_200, // 2099-02-01T00:00:00Z
    4_076_006_400, // 2099-03-01T00:00:00Z
    4_078_684_800, // 2099-04-01T00:00:00Z
    4_081_276_800, // 2099-05-01T00:00:00Z
    4_083_955_200, // 2099-06-01T00:00:00Z
    4_086_547_200, // 2099-07-01T00:00:00Z
    4_089_225_600, // 2099-08-01T00:00:00Z
    4_091_904_000, // 2099-09-01T00:00:00Z
    4_094_496_000, // 2099-10-01T00:00:00Z
    4_097_174_400, // 2099-11-01T00:00:00Z
    4_099_766_400, // 2099-12-01T00:00:00Z
];

#[derive(Clone, Copy, Debug)]
struct ZoneProfile {
    lmt_offset_secs: i32,
    final_offset_secs: i32,
    has_recurring_dst_after_2099: bool,
}

const NUM_TZ_VARIANTS: usize = chrono_tz::TZ_VARIANTS.len();
static ZONE_PROFILES: [OnceLock<ZoneProfile>; NUM_TZ_VARIANTS] =
    [const { OnceLock::new() }; NUM_TZ_VARIANTS];

/// Closed `[start_utc_micros, end_utc_micros_inclusive]` UTC microsecond span sharing a constant
/// `offset_secs` (`local_micros = utc_micros + offset_secs * 1_000_000`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtcSpan {
    pub start_utc_micros: i64,
    pub end_utc_micros_inclusive: i64,
    pub offset_secs: i32,
}

impl UtcSpan {
    #[inline]
    pub const fn contains(self, utc_micros: i64) -> bool {
        self.start_utc_micros <= utc_micros && utc_micros <= self.end_utc_micros_inclusive
    }
}

/// Unambiguous interior `[start_local_micros, end_local_micros_inclusive]` local microsecond span
/// strictly outside every spring-forward gap and fall-back overlap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalSpan {
    pub start_local_micros: i64,
    pub end_local_micros_inclusive: i64,
    pub offset_secs: i32,
}

impl LocalSpan {
    #[inline]
    pub const fn contains(self, local_micros: i64) -> bool {
        self.start_local_micros <= local_micros && local_micros <= self.end_local_micros_inclusive
    }
}

/// Pre-parsed 8-byte `Copy` Spark time zone matching `SparkDateTimeUtils.getZoneId` (`OpenJDK 17`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SparkTimeZone {
    /// Fixed UTC offset in seconds within `[-64_800, +64_800]` (`±18:00:00`).
    FixedOffset(i32),
    /// Prebuilt IANA TZDB zone (`chrono-tz 0.10.4`, excluding `"ROC"`).
    Iana(chrono_tz::Tz),
    /// Historical DST-observing OpenJDK `SystemV/*DT` zone identified by its standard offset
    /// in seconds (`{-4..-9} * 3_600`).
    SystemV(i32),
}

const _: () = assert!(std::mem::size_of::<SparkTimeZone>() <= 8);

impl SparkTimeZone {
    #[inline]
    fn sort_key(self) -> (u8, isize) {
        match self {
            Self::FixedOffset(secs) => (0, secs as isize),
            Self::Iana(tz) => (1, tz as usize as isize),
            Self::SystemV(std_secs) => (2, std_secs as isize),
        }
    }
}

impl PartialOrd for SparkTimeZone {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SparkTimeZone {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.sort_key().cmp(&other.sort_key())
    }
}

#[inline]
fn invalid_timezone_err(id: &str) -> CommonError {
    CommonError::invalid(format!(
        "[INVALID_TIMEZONE] The timezone '{id}' is invalid, or must be a valid TZ database name or zone offset in the range '-18:00' to '+18:00'."
    ))
}

#[inline]
fn datetime_overflow_err(detail: &str) -> CommonError {
    CommonError::invalid(format!(
        "[DATETIME_OVERFLOW] Datetime operation overflow: {detail}; long overflow."
    ))
}

/// Parses a signed offset suffix (`±h`, `±hh`, `±hhmm`, `±hhmmss`, `±h:m`, `±h:mm`, `±hh:m`,
/// `±hh:mm`, `±h:mm:ss`, `±hh:mm:ss`) within `[-18:00:00, +18:00:00]`.
fn parse_zone_offset_secs(offset: &str) -> Option<i32> {
    let (sign, body) = if let Some(b) = offset.strip_prefix('+') {
        (1i32, b)
    } else {
        let b = offset.strip_prefix('-')?;
        (-1i32, b)
    };
    if body.is_empty() || !body.is_ascii() {
        return None;
    }
    let digits_only = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let parse_u32 = |s: &str| s.parse::<u32>().ok();

    let (hours, minutes, seconds) = if body.contains(':') {
        let mut iter = body.split(':');
        let h = iter.next()?;
        let m = iter.next()?;
        match (iter.next(), iter.next()) {
            (None, None) => {
                if !digits_only(h) || !digits_only(m) || h.len() > 2 || m.len() > 2 {
                    return None;
                }
                (parse_u32(h)?, parse_u32(m)?, 0u32)
            }
            (Some(s), None) => {
                if !digits_only(h)
                    || !digits_only(m)
                    || !digits_only(s)
                    || h.len() > 2
                    || m.len() != 2
                    || s.len() != 2
                {
                    return None;
                }
                (parse_u32(h)?, parse_u32(m)?, parse_u32(s)?)
            }
            _ => return None,
        }
    } else {
        if !digits_only(body) {
            return None;
        }
        match body.len() {
            1 | 2 => (parse_u32(body)?, 0, 0),
            4 => (parse_u32(body.get(..2)?)?, parse_u32(body.get(2..4)?)?, 0),
            6 => (
                parse_u32(body.get(..2)?)?,
                parse_u32(body.get(2..4)?)?,
                parse_u32(body.get(4..6)?)?,
            ),
            _ => return None,
        }
    };

    if minutes > 59 || seconds > 59 {
        return None;
    }
    let total = i32::try_from(hours * 3_600 + minutes * 60 + seconds).ok()?;
    if total > MAX_ZONE_OFFSET_SECS {
        return None;
    }
    Some(sign * total)
}

fn short_id_timezone(id: &str) -> Option<SparkTimeZone> {
    use chrono_tz::Tz;
    match id {
        "EST" => Some(SparkTimeZone::FixedOffset(-5 * 3_600)),
        "MST" => Some(SparkTimeZone::FixedOffset(-7 * 3_600)),
        "HST" => Some(SparkTimeZone::FixedOffset(-10 * 3_600)),
        "ACT" => Some(SparkTimeZone::Iana(Tz::Australia__Darwin)),
        "AET" => Some(SparkTimeZone::Iana(Tz::Australia__Sydney)),
        "AGT" => Some(SparkTimeZone::Iana(Tz::America__Argentina__Buenos_Aires)),
        "ART" => Some(SparkTimeZone::Iana(Tz::Africa__Cairo)),
        "AST" => Some(SparkTimeZone::Iana(Tz::America__Anchorage)),
        "BET" => Some(SparkTimeZone::Iana(Tz::America__Sao_Paulo)),
        "BST" => Some(SparkTimeZone::Iana(Tz::Asia__Dhaka)),
        "CAT" => Some(SparkTimeZone::Iana(Tz::Africa__Harare)),
        "CNT" => Some(SparkTimeZone::Iana(Tz::America__St_Johns)),
        "CST" => Some(SparkTimeZone::Iana(Tz::America__Chicago)),
        "CTT" => Some(SparkTimeZone::Iana(Tz::Asia__Shanghai)),
        "EAT" => Some(SparkTimeZone::Iana(Tz::Africa__Addis_Ababa)),
        "ECT" => Some(SparkTimeZone::Iana(Tz::Europe__Paris)),
        "IET" => Some(SparkTimeZone::Iana(Tz::America__Indiana__Indianapolis)),
        "IST" => Some(SparkTimeZone::Iana(Tz::Asia__Kolkata)),
        "JST" => Some(SparkTimeZone::Iana(Tz::Asia__Tokyo)),
        "MIT" => Some(SparkTimeZone::Iana(Tz::Pacific__Apia)),
        "NET" => Some(SparkTimeZone::Iana(Tz::Asia__Yerevan)),
        "NST" => Some(SparkTimeZone::Iana(Tz::Pacific__Auckland)),
        "PLT" => Some(SparkTimeZone::Iana(Tz::Asia__Karachi)),
        "PNT" => Some(SparkTimeZone::Iana(Tz::America__Phoenix)),
        "PRT" => Some(SparkTimeZone::Iana(Tz::America__Puerto_Rico)),
        "PST" => Some(SparkTimeZone::Iana(Tz::America__Los_Angeles)),
        "SST" => Some(SparkTimeZone::Iana(Tz::Pacific__Guadalcanal)),
        "VST" => Some(SparkTimeZone::Iana(Tz::Asia__Ho_Chi_Minh)),
        _ => None,
    }
}

fn systemv_timezone(id: &str) -> Option<SparkTimeZone> {
    match id {
        "SystemV/AST4" => Some(SparkTimeZone::FixedOffset(-4 * 3_600)),
        "SystemV/EST5" => Some(SparkTimeZone::FixedOffset(-5 * 3_600)),
        "SystemV/CST6" => Some(SparkTimeZone::FixedOffset(-6 * 3_600)),
        "SystemV/MST7" => Some(SparkTimeZone::FixedOffset(-7 * 3_600)),
        "SystemV/PST8" => Some(SparkTimeZone::FixedOffset(-8 * 3_600)),
        "SystemV/YST9" => Some(SparkTimeZone::FixedOffset(-9 * 3_600)),
        "SystemV/HST10" => Some(SparkTimeZone::FixedOffset(-10 * 3_600)),
        "SystemV/AST4ADT" => Some(SparkTimeZone::SystemV(-4 * 3_600)),
        "SystemV/EST5EDT" => Some(SparkTimeZone::SystemV(-5 * 3_600)),
        "SystemV/CST6CDT" => Some(SparkTimeZone::SystemV(-6 * 3_600)),
        "SystemV/MST7MDT" => Some(SparkTimeZone::SystemV(-7 * 3_600)),
        "SystemV/PST8PDT" => Some(SparkTimeZone::SystemV(-8 * 3_600)),
        "SystemV/YST9YDT" => Some(SparkTimeZone::SystemV(-9 * 3_600)),
        _ => None,
    }
}

#[inline]
fn tz_offset_at_utc_secs(tz: chrono_tz::Tz, utc_secs: i64) -> chrono_tz::TzOffset {
    let dt = DateTime::from_timestamp(utc_secs, 0)
        .unwrap_or(DateTime::UNIX_EPOCH)
        .naive_utc();
    tz.offset_from_utc_datetime(&dt)
}

#[inline]
fn zone_profile(tz: chrono_tz::Tz) -> ZoneProfile {
    let compute = || {
        let lmt_offset_secs = tz_offset_at_utc_secs(tz, UTC_1800_01_01_SECS)
            .fix()
            .local_minus_utc();
        let mut probe_iter = PROBE_2099_MONTH_SECS.iter().copied();
        let first_2099 = probe_iter.next().map(|s| tz_offset_at_utc_secs(tz, s));
        let has_recurring_dst_after_2099 = first_2099
            .is_some_and(|first| probe_iter.any(|s| tz_offset_at_utc_secs(tz, s) != first));
        let final_offset_secs = tz_offset_at_utc_secs(tz, UTC_2100_01_01_SECS)
            .fix()
            .local_minus_utc();
        ZoneProfile {
            lmt_offset_secs,
            final_offset_secs,
            has_recurring_dst_after_2099,
        }
    };
    match ZONE_PROFILES.get(tz as usize) {
        Some(slot) => *slot.get_or_init(compute),
        None => compute(),
    }
}

/// Finds a constant-offset UTC second bracket `[begin_secs, end_secs)` containing `utc_secs`
/// inside `[UTC_1800_01_01_SECS, UTC_2100_01_01_SECS)` using a strict `<= 6-day` probe stride.
fn discover_iana_utc_sec_span(tz: chrono_tz::Tz, utc_secs: i64) -> (i64, i64, i32) {
    let cur = tz_offset_at_utc_secs(tz, utc_secs);
    let offset_secs = cur.fix().local_minus_utc();

    // Backward probe (single <= 6-day bracket).
    let back_probe = utc_secs
        .saturating_sub(PROBE_STRIDE_SECS)
        .max(UTC_1800_01_01_SECS);
    let begin_secs = if back_probe < utc_secs && tz_offset_at_utc_secs(tz, back_probe) != cur {
        let mut lo = back_probe;
        let mut hi = utc_secs;
        while lo + 1 < hi {
            let mid = lo + (hi - lo) / 2;
            if tz_offset_at_utc_secs(tz, mid) == cur {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        hi
    } else {
        back_probe
    };

    // Forward probes in strict <= 6-day increments up to +36 days.
    let mut prev_hi = utc_secs;
    let mut end_secs = prev_hi;
    let mut step = 1i64;
    while step <= MAX_FORWARD_PROBES {
        let next_hi = utc_secs
            .saturating_add(step * PROBE_STRIDE_SECS)
            .min(UTC_2100_01_01_SECS);
        if next_hi <= prev_hi {
            end_secs = UTC_2100_01_01_SECS;
            break;
        }
        if tz_offset_at_utc_secs(tz, next_hi) != cur {
            let mut lo = prev_hi;
            let mut hi = next_hi;
            while lo + 1 < hi {
                let mid = lo + (hi - lo) / 2;
                if tz_offset_at_utc_secs(tz, mid) == cur {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            end_secs = hi;
            break;
        }
        prev_hi = next_hi;
        end_secs = next_hi;
        if next_hi == UTC_2100_01_01_SECS {
            break;
        }
        step += 1;
    }

    (begin_secs, end_secs, offset_secs)
}

#[inline]
fn rep_year_and_day_delta_for_year(year: i64) -> Option<(i32, i128)> {
    let mar1 = days_from_civil_i128(year, 3, 1)?;
    let idx = mar1.rem_euclid(7) as usize;
    let &rep_y = REP_YEAR_BY_MAR1_WEEKDAY.get(idx)?;
    let rep_mar1 = days_from_civil_i128(i64::from(rep_y), 3, 1)?;
    Some((rep_y, mar1 - rep_mar1))
}

#[inline]
fn start_of_utc_year_micros_i128(year: i64) -> Option<i128> {
    days_from_civil_i128(year, 1, 1)?.checked_mul(i128::from(MICROS_PER_DAY))
}

#[inline]
fn systemv_spring_and_fall_days(year: i64) -> Option<(i64, i64)> {
    if year < 1900 {
        return None;
    }
    let spring_day = match year {
        1974 => days_from_civil(1974, 1, 6)?,
        1975 => days_from_civil(1975, 2, 23)?,
        _ => last_sunday_of_month(year, 4)?,
    };
    let fall_day = match year {
        1974 => days_from_civil(1974, 11, 24)?,
        _ => last_sunday_of_month(year, 10)?,
    };
    Some((spring_day, fall_day))
}

#[inline]
fn systemv_spring_and_fall_utc_secs(year: i64, std_secs: i32) -> Option<(i128, i128)> {
    let (spring_day, fall_day) = systemv_spring_and_fall_days(year)?;
    let dst_secs = std_secs + 3_600;
    let spring_utc = i128::from(spring_day) * 86_400 + 7_200 - i128::from(std_secs);
    let fall_utc = i128::from(fall_day) * 86_400 + 7_200 - i128::from(dst_secs);
    Some((spring_utc, fall_utc))
}

fn systemv_offset_and_utc_sec_bounds(std_secs: i32, utc_secs: i128) -> (i32, i128, i128) {
    let dst_secs = std_secs + 3_600;
    let utc_day = utc_secs.div_euclid(86_400);
    let Some((year, _, _)) = civil_from_days_i128(utc_day) else {
        return (std_secs, i128::MIN, i128::MAX);
    };
    let Some((spring_1900, _)) = systemv_spring_and_fall_utc_secs(1900, std_secs) else {
        return (std_secs, i128::MIN, i128::MAX);
    };
    if year < 1900 {
        return (std_secs, i128::MIN, spring_1900);
    }
    let Some((spring_y, fall_y)) = systemv_spring_and_fall_utc_secs(year, std_secs) else {
        return (std_secs, i128::MIN, i128::MAX);
    };
    if utc_secs < spring_y {
        let prev_end = if year == 1900 {
            i128::MIN
        } else {
            systemv_spring_and_fall_utc_secs(year - 1, std_secs)
                .map_or(i128::MIN, |(_, prev_fall)| prev_fall)
        };
        (std_secs, prev_end, spring_y)
    } else if utc_secs < fall_y {
        (dst_secs, spring_y, fall_y)
    } else {
        let next_spring = year
            .checked_add(1)
            .and_then(|ny| systemv_spring_and_fall_utc_secs(ny, std_secs))
            .map_or(i128::MAX, |(ns, _)| ns);
        (std_secs, fall_y, next_spring)
    }
}

fn systemv_local_offset_secs(
    std_secs: i32,
    local_secs: i128,
    preferred_offset: Option<i32>,
) -> i32 {
    let dst_secs = std_secs + 3_600;
    let local_day = local_secs.div_euclid(86_400);
    let sod = local_secs.rem_euclid(86_400);
    let Some((year, _, _)) = civil_from_days_i128(local_day) else {
        return std_secs;
    };
    if year < 1900 {
        return std_secs;
    }
    let Some((spring_day, fall_day)) = systemv_spring_and_fall_days(year) else {
        return std_secs;
    };
    let s_day = i128::from(spring_day);
    let f_day = i128::from(fall_day);

    if local_day < s_day || (local_day == s_day && sod < 7_200) {
        std_secs
    } else if local_day == s_day && sod < 10_800 {
        // Spring-forward gap [02:00, 03:00): `(local + 1h) - dst_secs == local - std_secs`.
        std_secs
    } else if local_day < f_day || (local_day == f_day && sod < 3_600) {
        dst_secs
    } else if local_day == f_day && sod < 7_200 {
        // Fall-back overlap [01:00, 02:00): preserve `preferred_offset` if valid, else `dst_secs` (earliest).
        if preferred_offset == Some(std_secs) {
            std_secs
        } else {
            dst_secs
        }
    } else {
        std_secs
    }
}

/// Resolves a local `NaiveDateTime` inside `chrono_tz::Tz` (`1800..=2099` frame) to UTC microseconds.
fn resolve_iana_naive_to_utc_micros(
    tz: chrono_tz::Tz,
    local_secs_in_frame: i64,
    sub_sec_micros: u32,
    preferred_offset: Option<i32>,
    at_start_of_day: bool,
) -> Option<i64> {
    let dt = DateTime::from_timestamp(local_secs_in_frame, sub_sec_micros * 1_000)?.naive_utc();
    match tz.from_local_datetime(&dt) {
        LocalResult::Single(zdt) => Some(zdt.to_utc().timestamp_micros()),
        LocalResult::Ambiguous(earliest, latest) => {
            if preferred_offset == Some(latest.offset().fix().local_minus_utc()) {
                Some(latest.to_utc().timestamp_micros())
            } else {
                Some(earliest.to_utc().timestamp_micros())
            }
        }
        LocalResult::None => {
            let gap = GapInfo::new(&dt, &tz)?;
            if at_start_of_day && let Some(end_dt) = gap.end {
                return Some(end_dt.to_utc().timestamp_micros());
            }
            let (_, pre_gap_offset) = gap.begin?;
            let pre_secs = i64::from(pre_gap_offset.fix().local_minus_utc());
            local_secs_in_frame
                .checked_sub(pre_secs)?
                .checked_mul(MICROS_PER_SECOND)?
                .checked_add(i64::from(sub_sec_micros))
        }
    }
}

impl SparkTimeZone {
    /// Parses a Spark time zone identifier using exact `SparkDateTimeUtils.getZoneId` rules
    /// (case-sensitive, no whitespace trimming, rejecting `"ROC"`, supporting `SHORT_IDS` and
    /// all 13 OpenJDK `SystemV/*` zones).
    pub fn parse(id: &str) -> CommonResult<Self> {
        if id.is_empty() || id == "ROC" {
            return Err(invalid_timezone_err(id));
        }
        if id == "Z" {
            return Ok(Self::FixedOffset(0));
        }
        if let Some(tz) = short_id_timezone(id) {
            return Ok(tz);
        }
        if let Some(tz) = systemv_timezone(id) {
            return Ok(tz);
        }
        if id.starts_with(['+', '-']) {
            return parse_zone_offset_secs(id)
                .map(Self::FixedOffset)
                .ok_or_else(|| invalid_timezone_err(id));
        }
        for prefix in ["UTC", "GMT", "UT"] {
            if let Some(rest) = id.strip_prefix(prefix) {
                if rest.is_empty() {
                    return Ok(Self::FixedOffset(0));
                }
                if rest.starts_with(['+', '-']) {
                    return parse_zone_offset_secs(rest)
                        .map(Self::FixedOffset)
                        .ok_or_else(|| invalid_timezone_err(id));
                }
            }
        }
        id.parse::<chrono_tz::Tz>()
            .map(Self::Iana)
            .map_err(|_| invalid_timezone_err(id))
    }

    /// Parses a timezone suffix embedded inside a timestamp string, trimming ASCII control/space
    /// characters (`<= '\u{0020}'`) per `SparkDateTimeUtils.parseTimestampString`.
    pub fn parse_embedded(id: &str) -> CommonResult<Self> {
        let trimmed = id.trim_matches(|c: char| c <= '\u{0020}');
        Self::parse(trimmed)
    }

    #[inline]
    pub const fn is_fixed_offset(&self) -> bool {
        matches!(self, Self::FixedOffset(_))
    }

    #[inline]
    pub fn is_fixed_zero_offset(&self) -> bool {
        match self {
            Self::FixedOffset(0) => true,
            Self::Iana(tz) => is_fixed_zero_offset_timezone(tz.name()),
            _ => false,
        }
    }

    #[inline]
    pub fn fixed_offset_secs(&self) -> Option<i32> {
        match self {
            Self::FixedOffset(secs) => Some(*secs),
            Self::Iana(tz) if is_fixed_zero_offset_timezone(tz.name()) => Some(0),
            _ => None,
        }
    }

    /// Returns the Arrow / PyArrow-compatible timezone label for `self` given `raw_id`,
    /// or `None` for sub-minute fixed offsets (`SS != 00`) and the 6 DST `SystemV/*DT` zones.
    pub fn pyarrow_tz_label<'a>(&self, raw_id: &'a str) -> Option<Cow<'a, str>> {
        match self {
            Self::Iana(tz) => Some(Cow::Borrowed(tz.name())),
            Self::SystemV(_) => None,
            Self::FixedOffset(secs) => {
                if secs % 60 != 0 {
                    return None;
                }
                if *secs == 0 && matches!(raw_id, "UTC" | "UT" | "GMT") {
                    return Some(Cow::Borrowed("UTC"));
                }
                if *secs == 0 {
                    return Some(Cow::Borrowed("+00:00"));
                }
                let sign = if *secs < 0 { '-' } else { '+' };
                let mag_mins = secs.unsigned_abs() / 60;
                let hh = mag_mins / 60;
                let mm = mag_mins % 60;
                Some(Cow::Owned(format!("{sign}{hh:02}:{mm:02}")))
            }
        }
    }

    #[inline]
    fn iana_utc_span_with_profile(
        tz: chrono_tz::Tz,
        profile: &ZoneProfile,
        utc_micros: i64,
    ) -> UtcSpan {
        if utc_micros < UTC_1800_01_01_MICROS {
            return UtcSpan {
                start_utc_micros: i64::MIN,
                end_utc_micros_inclusive: UTC_1800_01_01_MICROS - 1,
                offset_secs: profile.lmt_offset_secs,
            };
        }
        if utc_micros >= UTC_2100_01_01_MICROS {
            if !profile.has_recurring_dst_after_2099 {
                return UtcSpan {
                    start_utc_micros: UTC_2100_01_01_MICROS,
                    end_utc_micros_inclusive: i64::MAX,
                    offset_secs: profile.final_offset_secs,
                };
            }
            let utc_days = utc_micros.div_euclid(MICROS_PER_DAY);
            let Some((year, _, _)) = civil_from_days_i128(i128::from(utc_days)) else {
                return UtcSpan {
                    start_utc_micros: utc_micros,
                    end_utc_micros_inclusive: utc_micros,
                    offset_secs: profile.final_offset_secs,
                };
            };
            let Some((_, delta_days)) = rep_year_and_day_delta_for_year(year) else {
                return UtcSpan {
                    start_utc_micros: utc_micros,
                    end_utc_micros_inclusive: utc_micros,
                    offset_secs: profile.final_offset_secs,
                };
            };
            let delta_micros = delta_days * i128::from(MICROS_PER_DAY);
            let Ok(folded_micros) = i64::try_from(i128::from(utc_micros) - delta_micros) else {
                return UtcSpan {
                    start_utc_micros: utc_micros,
                    end_utc_micros_inclusive: utc_micros,
                    offset_secs: profile.final_offset_secs,
                };
            };
            let folded_secs = folded_micros.div_euclid(MICROS_PER_SECOND);
            let (rep_begin_secs, rep_end_secs, offset_secs) =
                discover_iana_utc_sec_span(tz, folded_secs);

            let unfolded_lo =
                i128::from(rep_begin_secs) * i128::from(MICROS_PER_SECOND) + delta_micros;
            let unfolded_hi_excl =
                i128::from(rep_end_secs) * i128::from(MICROS_PER_SECOND) + delta_micros;
            let year_lo = start_of_utc_year_micros_i128(year).unwrap_or(i128::from(i64::MIN));
            let year_hi_excl =
                start_of_utc_year_micros_i128(year + 1).unwrap_or(i128::from(i64::MAX) + 1);

            let lo = unfolded_lo
                .max(year_lo)
                .max(i128::from(UTC_2100_01_01_MICROS))
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX));
            let hi_incl = (unfolded_hi_excl.min(year_hi_excl) - 1)
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX));
            let lo_i64 = (lo as i64).min(utc_micros);
            let hi_i64 = (hi_incl as i64).max(utc_micros);
            return UtcSpan {
                start_utc_micros: lo_i64,
                end_utc_micros_inclusive: hi_i64,
                offset_secs,
            };
        }

        let utc_secs = utc_micros.div_euclid(MICROS_PER_SECOND);
        let (begin_secs, end_secs, offset_secs) = discover_iana_utc_sec_span(tz, utc_secs);
        UtcSpan {
            start_utc_micros: begin_secs * MICROS_PER_SECOND,
            end_utc_micros_inclusive: end_secs * MICROS_PER_SECOND - 1,
            offset_secs,
        }
    }

    #[inline]
    fn systemv_utc_span(std_secs: i32, utc_micros: i64) -> UtcSpan {
        let utc_secs = i128::from(utc_micros.div_euclid(MICROS_PER_SECOND));
        let (offset_secs, begin_secs, end_secs_excl) =
            systemv_offset_and_utc_sec_bounds(std_secs, utc_secs);
        let lo = if begin_secs <= i128::from(i64::MIN) / i128::from(MICROS_PER_SECOND) {
            i64::MIN
        } else {
            (begin_secs * i128::from(MICROS_PER_SECOND))
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        };
        let hi_incl = if end_secs_excl > i128::from(i64::MAX) / i128::from(MICROS_PER_SECOND) {
            i64::MAX
        } else {
            (end_secs_excl * i128::from(MICROS_PER_SECOND) - 1)
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        };
        UtcSpan {
            start_utc_micros: lo.min(utc_micros),
            end_utc_micros_inclusive: hi_incl.max(utc_micros),
            offset_secs,
        }
    }

    /// Returns the constant-offset `UtcSpan` containing `utc_micros`.
    #[inline]
    pub fn utc_span_at_micros(&self, utc_micros: i64) -> UtcSpan {
        match *self {
            Self::FixedOffset(secs) => UtcSpan {
                start_utc_micros: i64::MIN,
                end_utc_micros_inclusive: i64::MAX,
                offset_secs: secs,
            },
            Self::Iana(tz) => {
                let profile = zone_profile(tz);
                Self::iana_utc_span_with_profile(tz, &profile, utc_micros)
            }
            Self::SystemV(std_secs) => Self::systemv_utc_span(std_secs, utc_micros),
        }
    }

    /// Returns the UTC offset in seconds at `utc_micros` using a single TZDB lookup (without
    /// probing neighbor bracket boundaries). Callers amortizing across batches should use
    /// [`Self::utc_span_at_micros`] with a cached [`UtcSpan`].
    #[inline]
    pub fn offset_secs_at_utc_micros(&self, utc_micros: i64) -> i32 {
        match *self {
            Self::FixedOffset(secs) => secs,
            Self::Iana(tz)
                if (UTC_1800_01_01_MICROS..UTC_2100_01_01_MICROS).contains(&utc_micros) =>
            {
                tz_offset_at_utc_secs(tz, utc_micros.div_euclid(MICROS_PER_SECOND))
                    .fix()
                    .local_minus_utc()
            }
            _ => self.offset_secs_at_utc_secs_i128(
                i128::from(utc_micros.div_euclid(MICROS_PER_SECOND)),
                None,
            ),
        }
    }

    /// Resolves the `chrono_tz::TzOffset` for an IANA timezone at `utc_ticks` in `unit`,
    /// clamping pre-1800 LMT and folding post-2099 recurring-DST years through the verified
    /// representative calendar year table.
    pub fn iana_tz_offset_at_utc_ticks(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
    ) -> Option<chrono_tz::TzOffset> {
        let Self::Iana(tz) = *self else {
            return None;
        };
        let utc_secs = match unit {
            TimeUnit::Second => i128::from(utc_ticks),
            TimeUnit::Millisecond => i128::from(utc_ticks.div_euclid(MILLIS_PER_SECOND)),
            TimeUnit::Microsecond => i128::from(utc_ticks.div_euclid(MICROS_PER_SECOND)),
            TimeUnit::Nanosecond => i128::from(utc_ticks.div_euclid(NANOS_PER_SECOND)),
        };
        if utc_secs < i128::from(UTC_1800_01_01_SECS) {
            return Some(tz_offset_at_utc_secs(tz, UTC_1800_01_01_SECS));
        }
        if utc_secs >= i128::from(UTC_2100_01_01_SECS) {
            let profile = zone_profile(tz);
            if !profile.has_recurring_dst_after_2099 {
                return Some(tz_offset_at_utc_secs(tz, UTC_2100_01_01_SECS));
            }
            let utc_days = utc_secs.div_euclid(86_400);
            if let Some((year, _, _)) = civil_from_days_i128(utc_days)
                && let Some((_, delta_days)) = rep_year_and_day_delta_for_year(year)
                && let Ok(folded_secs) = i64::try_from(utc_secs - delta_days * 86_400)
            {
                return Some(tz_offset_at_utc_secs(tz, folded_secs));
            }
            return Some(tz_offset_at_utc_secs(tz, UTC_2100_01_01_SECS));
        }
        Some(tz_offset_at_utc_secs(tz, utc_secs as i64))
    }

    /// Resolves `offset_secs` for arbitrary `i128` UTC seconds (including wide `Timestamp(Second | Millisecond)`
    /// values beyond `±294,247` years where `ticks * 1_000_000` overflows `i64`).
    fn offset_secs_at_utc_secs_i128(
        &self,
        utc_secs: i128,
        profile_opt: Option<&ZoneProfile>,
    ) -> i32 {
        match *self {
            Self::FixedOffset(secs) => secs,
            Self::SystemV(std_secs) => systemv_offset_and_utc_sec_bounds(std_secs, utc_secs).0,
            Self::Iana(tz) => {
                let owned_profile;
                let profile = match profile_opt {
                    Some(p) => p,
                    None => {
                        owned_profile = zone_profile(tz);
                        &owned_profile
                    }
                };
                if utc_secs < i128::from(UTC_1800_01_01_SECS) {
                    return profile.lmt_offset_secs;
                }
                if utc_secs >= i128::from(UTC_2100_01_01_SECS) {
                    if !profile.has_recurring_dst_after_2099 {
                        return profile.final_offset_secs;
                    }
                    let utc_days = utc_secs.div_euclid(86_400);
                    let Some((year, _, _)) = civil_from_days_i128(utc_days) else {
                        return profile.final_offset_secs;
                    };
                    let Some((_, delta_days)) = rep_year_and_day_delta_for_year(year) else {
                        return profile.final_offset_secs;
                    };
                    let Ok(folded_secs) = i64::try_from(utc_secs - delta_days * 86_400) else {
                        return profile.final_offset_secs;
                    };
                    return tz_offset_at_utc_secs(tz, folded_secs)
                        .fix()
                        .local_minus_utc();
                }
                tz_offset_at_utc_secs(tz, utc_secs as i64)
                    .fix()
                    .local_minus_utc()
            }
        }
    }

    /// Returns the UTC offset in seconds at `utc_ticks` for any `TimeUnit`.
    #[inline]
    pub fn offset_secs_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> i32 {
        match unit {
            TimeUnit::Microsecond => self.offset_secs_at_utc_micros(utc_ticks),
            TimeUnit::Nanosecond => {
                self.offset_secs_at_utc_micros(utc_ticks.div_euclid(NANOS_PER_MICRO))
            }
            TimeUnit::Millisecond => match utc_ticks.checked_mul(MICROS_PER_MILLI) {
                Some(us) => self.offset_secs_at_utc_micros(us),
                None => self.offset_secs_at_utc_secs_i128(
                    i128::from(utc_ticks.div_euclid(MILLIS_PER_SECOND)),
                    None,
                ),
            },
            TimeUnit::Second => match utc_ticks.checked_mul(MICROS_PER_SECOND) {
                Some(us) => self.offset_secs_at_utc_micros(us),
                None => self.offset_secs_at_utc_secs_i128(i128::from(utc_ticks), None),
            },
        }
    }

    /// Returns the UTC offset in seconds at `utc_ticks` in `unit`, consulting and updating
    /// `cached_span` whenever `utc_ticks` fits in `i64` UTC microseconds.
    #[inline]
    pub fn offset_secs_at_utc_ticks_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        cached_span: &mut Option<UtcSpan>,
    ) -> i32 {
        let maybe_us = match unit {
            TimeUnit::Microsecond => Some(utc_ticks),
            TimeUnit::Nanosecond => Some(utc_ticks.div_euclid(NANOS_PER_MICRO)),
            TimeUnit::Millisecond => utc_ticks.checked_mul(MICROS_PER_MILLI),
            TimeUnit::Second => utc_ticks.checked_mul(MICROS_PER_SECOND),
        };
        if let Some(us) = maybe_us {
            if let Some(span) = *cached_span
                && span.contains(us)
            {
                return span.offset_secs;
            }
            let span = self.utc_span_at_micros(us);
            *cached_span = Some(span);
            span.offset_secs
        } else {
            let utc_secs = match unit {
                TimeUnit::Second => i128::from(utc_ticks),
                TimeUnit::Millisecond => i128::from(utc_ticks.div_euclid(MILLIS_PER_SECOND)),
                TimeUnit::Microsecond | TimeUnit::Nanosecond => 0,
            };
            self.offset_secs_at_utc_secs_i128(utc_secs, None)
        }
    }

    /// Converts UTC `ticks` in `unit` to `(WideCivilDateTime, offset_secs)` in `i128` without
    /// ever overflowing `i64` near `i64::MIN` / `i64::MAX`.
    #[inline]
    pub fn utc_to_local_civil_and_offset(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
    ) -> CommonResult<(WideCivilDateTime, i32)> {
        let offset_secs = self.offset_secs_at_utc_ticks(utc_ticks, unit);
        Self::local_civil_from_utc_ticks_and_offset(utc_ticks, unit, offset_secs)
    }

    /// Batch-amortized variant of [`Self::utc_to_local_civil_and_offset`] reusing `cached_span`.
    #[inline]
    pub fn utc_to_local_civil_and_offset_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        cached_span: &mut Option<UtcSpan>,
    ) -> CommonResult<(WideCivilDateTime, i32)> {
        let offset_secs = self.offset_secs_at_utc_ticks_with_span(utc_ticks, unit, cached_span);
        Self::local_civil_from_utc_ticks_and_offset(utc_ticks, unit, offset_secs)
    }

    #[inline]
    fn local_civil_from_utc_ticks_and_offset(
        utc_ticks: i64,
        unit: TimeUnit,
        offset_secs: i32,
    ) -> CommonResult<(WideCivilDateTime, i32)> {
        let offset_ticks = match unit {
            TimeUnit::Second => i128::from(offset_secs),
            TimeUnit::Millisecond => i128::from(offset_secs) * i128::from(MILLIS_PER_SECOND),
            TimeUnit::Microsecond => i128::from(offset_secs) * i128::from(MICROS_PER_SECOND),
            TimeUnit::Nanosecond => i128::from(offset_secs) * i128::from(NANOS_PER_SECOND),
        };
        let local_ticks = i128::from(utc_ticks) + offset_ticks;
        let civil = split_ticks_i128_to_civil(local_ticks, unit).ok_or_else(|| {
            CommonError::invalid(format!(
                "Failed to convert {utc_ticks} ({unit:?}) to local datetime"
            ))
        })?;
        Ok((civil, offset_secs))
    }

    /// Converts UTC `ticks` in `unit` to local `WideCivilDateTime` across the full `i64` range.
    #[inline]
    pub fn utc_to_local_civil(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
    ) -> CommonResult<WideCivilDateTime> {
        self.utc_to_local_civil_and_offset(utc_ticks, unit)
            .map(|(civil, _)| civil)
    }

    /// Converts UTC microseconds to local wall-clock microseconds (`None` on `i64` overflow).
    #[inline]
    pub fn utc_to_local_micros(&self, utc_micros: i64) -> Option<i64> {
        let offset_secs = self.offset_secs_at_utc_micros(utc_micros);
        utc_micros.checked_add(i64::from(offset_secs) * MICROS_PER_SECOND)
    }

    /// Converts UTC `ticks` in `unit` to local wall-clock `ticks` (`None` on `i64` overflow).
    #[inline]
    pub fn utc_to_local_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> Option<i64> {
        let offset_secs = self.offset_secs_at_utc_ticks(utc_ticks, unit);
        let offset_ticks = match unit {
            TimeUnit::Second => i64::from(offset_secs),
            TimeUnit::Millisecond => i64::from(offset_secs) * MILLIS_PER_SECOND,
            TimeUnit::Microsecond => i64::from(offset_secs) * MICROS_PER_SECOND,
            TimeUnit::Nanosecond => i64::from(offset_secs) * NANOS_PER_SECOND,
        };
        utc_ticks.checked_add(offset_ticks)
    }

    /// Converts `i128` local microseconds across the full wide Arrow `Timestamp(Second)` domain
    /// (`±292B` years) to `i128` UTC microseconds without narrowing to `i64`, resolving
    /// spring-forward gaps via `GapInfo::new` and fall-back overlaps via `preferred_offset`
    /// (or `Ambiguous::earliest` when `None`).
    pub fn local_to_utc_micros_wide_i128(
        &self,
        local_micros: i128,
        preferred_offset: Option<i32>,
        at_start_of_day: bool,
    ) -> Option<i128> {
        match *self {
            Self::FixedOffset(secs) => {
                local_micros.checked_sub(i128::from(secs) * i128::from(MICROS_PER_SECOND))
            }
            Self::SystemV(std_secs) => {
                let local_secs = local_micros.div_euclid(i128::from(MICROS_PER_SECOND));
                let offset_secs = systemv_local_offset_secs(std_secs, local_secs, preferred_offset);
                local_micros.checked_sub(i128::from(offset_secs) * i128::from(MICROS_PER_SECOND))
            }
            Self::Iana(tz) => {
                let profile = zone_profile(tz);
                Self::iana_local_to_utc_micros_wide_i128(
                    tz,
                    &profile,
                    local_micros,
                    preferred_offset,
                    at_start_of_day,
                )
            }
        }
    }

    /// Converts `i128` local microseconds to UTC `i64` microseconds (`None` on `i64` overflow),
    /// resolving spring-forward gaps via `GapInfo::new` and fall-back overlaps via
    /// `preferred_offset` (or `Ambiguous::earliest` when `None`).
    #[inline]
    pub fn local_to_utc_micros_i128_with_options(
        &self,
        local_micros: i128,
        preferred_offset: Option<i32>,
        at_start_of_day: bool,
    ) -> Option<i64> {
        let utc =
            self.local_to_utc_micros_wide_i128(local_micros, preferred_offset, at_start_of_day)?;
        i64::try_from(utc).ok()
    }

    fn iana_local_to_utc_micros_wide_i128(
        tz: chrono_tz::Tz,
        profile: &ZoneProfile,
        local_micros: i128,
        preferred_offset: Option<i32>,
        at_start_of_day: bool,
    ) -> Option<i128> {
        let local_secs = local_micros.div_euclid(i128::from(MICROS_PER_SECOND));
        let sub_sec_micros = local_micros.rem_euclid(i128::from(MICROS_PER_SECOND)) as u32;
        let local_day = local_secs.div_euclid(86_400);
        let (year, _, _) = civil_from_days_i128(local_day)?;

        if year < 1800 {
            return local_micros
                .checked_sub(i128::from(profile.lmt_offset_secs) * i128::from(MICROS_PER_SECOND));
        }
        if year >= 2100 {
            if !profile.has_recurring_dst_after_2099 {
                return local_micros.checked_sub(
                    i128::from(profile.final_offset_secs) * i128::from(MICROS_PER_SECOND),
                );
            }
            let (_, delta_days) = rep_year_and_day_delta_for_year(year)?;
            let folded_secs = i64::try_from(local_secs - delta_days * 86_400).ok()?;
            let folded_utc_micros = resolve_iana_naive_to_utc_micros(
                tz,
                folded_secs,
                sub_sec_micros,
                preferred_offset,
                at_start_of_day,
            )?;
            return delta_days
                .checked_mul(i128::from(MICROS_PER_DAY))?
                .checked_add(i128::from(folded_utc_micros));
        }

        let local_secs_i64 = i64::try_from(local_secs).ok()?;
        resolve_iana_naive_to_utc_micros(
            tz,
            local_secs_i64,
            sub_sec_micros,
            preferred_offset,
            at_start_of_day,
        )
        .map(i128::from)
    }

    /// Converts `i128` local microseconds to UTC `i64` microseconds (`ZonedDateTime.of` rules).
    #[inline]
    pub fn local_to_utc_micros_i128(&self, local_micros: i128) -> Option<i64> {
        self.local_to_utc_micros_i128_with_options(local_micros, None, false)
    }

    /// Converts `i64` local microseconds to UTC `i64` microseconds (`ZonedDateTime.of` rules).
    #[inline]
    pub fn local_to_utc_micros(&self, local_micros: i64) -> Option<i64> {
        self.local_to_utc_micros_i128(i128::from(local_micros))
    }

    /// Converts local wall-clock `ticks` in `unit` to UTC `ticks` (`None` on `i64` overflow).
    #[inline]
    pub fn local_to_utc_ticks(&self, local_ticks: i64, unit: TimeUnit) -> Option<i64> {
        match unit {
            TimeUnit::Microsecond => self.local_to_utc_micros(local_ticks),
            TimeUnit::Nanosecond => {
                let local_us = local_ticks.div_euclid(NANOS_PER_MICRO);
                let sub_ns = local_ticks.rem_euclid(NANOS_PER_MICRO);
                let utc_us = self.local_to_utc_micros(local_us)?;
                utc_us.checked_mul(NANOS_PER_MICRO)?.checked_add(sub_ns)
            }
            TimeUnit::Millisecond => {
                let local_us_i128 = i128::from(local_ticks) * i128::from(MICROS_PER_MILLI);
                match i64::try_from(local_us_i128) {
                    Ok(local_us) => self
                        .local_to_utc_micros(local_us)
                        .map(|u| u.div_euclid(MICROS_PER_MILLI))
                        .or_else(|| {
                            self.wide_local_to_utc_ticks_slow(local_ticks, TimeUnit::Millisecond)
                        }),
                    Err(_) => self.wide_local_to_utc_ticks_slow(local_ticks, TimeUnit::Millisecond),
                }
            }
            TimeUnit::Second => {
                let local_us_i128 = i128::from(local_ticks) * i128::from(MICROS_PER_SECOND);
                match i64::try_from(local_us_i128) {
                    Ok(local_us) => self
                        .local_to_utc_micros(local_us)
                        .map(|u| u.div_euclid(MICROS_PER_SECOND))
                        .or_else(|| {
                            self.wide_local_to_utc_ticks_slow(local_ticks, TimeUnit::Second)
                        }),
                    Err(_) => self.wide_local_to_utc_ticks_slow(local_ticks, TimeUnit::Second),
                }
            }
        }
    }

    /// Wide `Timestamp(Second | Millisecond)` (`|year| > 294,247`) `i128` local-to-UTC fallback.
    fn wide_local_to_utc_ticks_slow(&self, local_ticks: i64, unit: TimeUnit) -> Option<i64> {
        match unit {
            TimeUnit::Second => {
                let local_us =
                    i128::from(local_ticks).checked_mul(i128::from(MICROS_PER_SECOND))?;
                let utc_us = self.local_to_utc_micros_wide_i128(local_us, None, false)?;
                i64::try_from(utc_us.div_euclid(i128::from(MICROS_PER_SECOND))).ok()
            }
            TimeUnit::Millisecond => {
                let local_us = i128::from(local_ticks).checked_mul(i128::from(MICROS_PER_MILLI))?;
                let utc_us = self.local_to_utc_micros_wide_i128(local_us, None, false)?;
                i64::try_from(utc_us.div_euclid(i128::from(MICROS_PER_MILLI))).ok()
            }
            TimeUnit::Microsecond | TimeUnit::Nanosecond => None,
        }
    }

    /// Computes a safe interior `LocalSpan` around `local_micros` where `local_to_utc_micros`
    /// is unambiguous (`local_micros - offset_secs * 1_000_000`) and overflow-free.
    #[inline]
    pub fn local_span_at_micros(&self, local_micros: i64) -> Option<LocalSpan> {
        match *self {
            Self::FixedOffset(secs) => {
                let offset_us = i64::from(secs) * MICROS_PER_SECOND;
                let lo = if offset_us < 0 {
                    i64::MIN
                } else {
                    i64::MIN.saturating_add(offset_us)
                };
                let hi = if offset_us > 0 {
                    i64::MAX
                } else {
                    i64::MAX.saturating_add(offset_us)
                };
                let span = LocalSpan {
                    start_local_micros: lo,
                    end_local_micros_inclusive: hi,
                    offset_secs: secs,
                };
                span.contains(local_micros).then_some(span)
            }
            Self::Iana(_) | Self::SystemV(_) => {
                let utc_micros = self.local_to_utc_micros(local_micros)?;
                let utc_span = self.utc_span_at_micros(utc_micros);
                let offset = utc_span.offset_secs;
                let prev_offset = utc_span
                    .start_utc_micros
                    .checked_sub(1)
                    .map_or(offset, |u| self.offset_secs_at_utc_micros(u));
                let next_offset = utc_span
                    .end_utc_micros_inclusive
                    .checked_add(1)
                    .map_or(offset, |u| self.offset_secs_at_utc_micros(u));

                let max_prev = i64::from(prev_offset.max(offset)) * MICROS_PER_SECOND;
                let min_next = i64::from(offset.min(next_offset)) * MICROS_PER_SECOND;
                let offset_us = i64::from(offset) * MICROS_PER_SECOND;

                let safe_start =
                    utc_span
                        .start_utc_micros
                        .saturating_add(max_prev)
                        .max(if offset_us > 0 {
                            i64::MIN.saturating_add(offset_us)
                        } else {
                            i64::MIN
                        });
                let safe_end = utc_span
                    .end_utc_micros_inclusive
                    .saturating_add(min_next)
                    .min(if offset_us < 0 {
                        i64::MAX.saturating_add(offset_us)
                    } else {
                        i64::MAX
                    });

                if safe_start <= safe_end {
                    let span = LocalSpan {
                        start_local_micros: safe_start,
                        end_local_micros_inclusive: safe_end,
                        offset_secs: offset,
                    };
                    span.contains(local_micros).then_some(span)
                } else {
                    None
                }
            }
        }
    }

    /// Converts Arrow `Date32` (`days` since `1970-01-01`) to UTC microseconds at the start of
    /// that local day (`LocalDate.ofEpochDay(days).atStartOfDay(zoneId)`).
    #[inline]
    pub fn days_to_utc_micros(&self, days: i32) -> Option<i64> {
        if self.is_fixed_zero_offset() {
            return i64::from(days).checked_mul(MICROS_PER_DAY);
        }
        let local_midnight = i128::from(days) * i128::from(MICROS_PER_DAY);
        self.local_to_utc_micros_i128_with_options(local_midnight, None, true)
    }

    /// Converts Arrow `Date32` (`days` since `1970-01-01`) to UTC `ticks` in `unit` at start of day.
    #[inline]
    pub fn days_to_utc_ticks(&self, days: i32, unit: TimeUnit) -> Option<i64> {
        match unit {
            TimeUnit::Microsecond => self.days_to_utc_micros(days),
            TimeUnit::Nanosecond => self.days_to_utc_micros(days)?.checked_mul(NANOS_PER_MICRO),
            TimeUnit::Millisecond => match self.days_to_utc_micros(days) {
                Some(us) => Some(us.div_euclid(MICROS_PER_MILLI)),
                None => self.wide_local_to_utc_ticks_slow(
                    i64::from(days) * MILLIS_PER_DAY,
                    TimeUnit::Millisecond,
                ),
            },
            TimeUnit::Second => match self.days_to_utc_micros(days) {
                Some(us) => Some(us.div_euclid(MICROS_PER_SECOND)),
                None => self.wide_local_to_utc_ticks_slow(
                    i64::from(days) * SECONDS_PER_DAY,
                    TimeUnit::Second,
                ),
            },
        }
    }

    /// Converts UTC `ticks` in `unit` to local Arrow `Date32` epoch days (`SparkDateTimeUtils.microsToDays`).
    #[inline]
    pub fn utc_ticks_to_days(&self, utc_ticks: i64, unit: TimeUnit) -> Option<i32> {
        let offset_secs = self.offset_secs_at_utc_ticks(utc_ticks, unit);
        Self::local_days_from_utc_ticks_and_offset(utc_ticks, unit, offset_secs)
    }

    /// Batch-amortized variant of [`Self::utc_ticks_to_days`] reusing `cached_span`.
    #[inline]
    pub fn utc_ticks_to_days_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        cached_span: &mut Option<UtcSpan>,
    ) -> Option<i32> {
        let offset_secs = self.offset_secs_at_utc_ticks_with_span(utc_ticks, unit, cached_span);
        Self::local_days_from_utc_ticks_and_offset(utc_ticks, unit, offset_secs)
    }

    #[inline]
    fn local_days_from_utc_ticks_and_offset(
        utc_ticks: i64,
        unit: TimeUnit,
        offset_secs: i32,
    ) -> Option<i32> {
        let local_days_i128 = match unit {
            TimeUnit::Second => (i128::from(utc_ticks) + i128::from(offset_secs))
                .div_euclid(i128::from(SECONDS_PER_DAY)),
            TimeUnit::Millisecond => (i128::from(utc_ticks)
                + i128::from(offset_secs) * i128::from(MILLIS_PER_SECOND))
            .div_euclid(i128::from(MILLIS_PER_DAY)),
            TimeUnit::Microsecond => (i128::from(utc_ticks)
                + i128::from(offset_secs) * i128::from(MICROS_PER_SECOND))
            .div_euclid(i128::from(MICROS_PER_DAY)),
            TimeUnit::Nanosecond => (i128::from(utc_ticks)
                + i128::from(offset_secs) * i128::from(NANOS_PER_SECOND))
            .div_euclid(i128::from(NANOS_PER_DAY)),
        };
        i32::try_from(local_days_i128).ok()
    }

    /// Returns the local `Date32` epoch day of `now_utc_micros` in `self`.
    #[inline]
    pub fn current_date_days(&self, now_utc_micros: i64) -> Option<i32> {
        self.utc_ticks_to_days(now_utc_micros, TimeUnit::Microsecond)
    }

    /// Adds `(months, days, sub_day_nanos)` to `utc_ticks` in `unit` following Spark 4.3.0
    /// `timestampAddMonths` / `timestampAddDayTime` / `timestampNanosAdd*` semantics:
    /// calendar `months` (end-of-month clamped) then calendar `days` in `self`'s local wall-clock
    /// (preserving `preferred_offset` across overlap-to-overlap moves), followed by physical
    /// elapsed `sub_day_nanos`.
    #[inline]
    pub fn add_interval_ticks(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        months: i32,
        days: i64,
        sub_day_nanos: i128,
    ) -> Option<i64> {
        let mut no_cache = None;
        self.add_interval_ticks_with_span(
            utc_ticks,
            unit,
            months,
            days,
            sub_day_nanos,
            &mut no_cache,
        )
    }

    /// Batch-amortized variant of [`Self::add_interval_ticks`] reusing `cached_span` (including an
    /// $O(1)$ same-[`UtcSpan`] fast path when `months == 0` and both `u_us` and `u_us + days * 86_400_000_000`
    /// belong to the same constant-offset span).
    pub fn add_interval_ticks_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        months: i32,
        days: i64,
        sub_day_nanos: i128,
        cached_span: &mut Option<UtcSpan>,
    ) -> Option<i64> {
        let base_utc_nanos_or_ticks = if months == 0 && days == 0 {
            match unit {
                TimeUnit::Second => i128::from(utc_ticks) * i128::from(NANOS_PER_SECOND),
                TimeUnit::Millisecond => {
                    i128::from(utc_ticks) * i128::from(NANOS_PER_SECOND / MILLIS_PER_SECOND)
                }
                TimeUnit::Microsecond => i128::from(utc_ticks) * i128::from(NANOS_PER_MICRO),
                TimeUnit::Nanosecond => i128::from(utc_ticks),
            }
        } else if let Some(fast_nanos) = (months == 0).then_some(()).and_then(|()| {
            let (u_us, sub_micro_ns) = match unit {
                TimeUnit::Microsecond => (utc_ticks, 0_i128),
                TimeUnit::Nanosecond => (
                    utc_ticks.div_euclid(NANOS_PER_MICRO),
                    i128::from(utc_ticks.rem_euclid(NANOS_PER_MICRO)),
                ),
                TimeUnit::Millisecond => (utc_ticks.checked_mul(MICROS_PER_MILLI)?, 0_i128),
                TimeUnit::Second => (utc_ticks.checked_mul(MICROS_PER_SECOND)?, 0_i128),
            };
            let span = match *cached_span {
                Some(s) if s.contains(u_us) => s,
                _ => {
                    let s = self.utc_span_at_micros(u_us);
                    *cached_span = Some(s);
                    s
                }
            };
            let cand_us = i64::try_from(
                i128::from(u_us).checked_add(i128::from(days) * i128::from(MICROS_PER_DAY))?,
            )
            .ok()?;
            span.contains(cand_us)
                .then(|| i128::from(cand_us) * i128::from(NANOS_PER_MICRO) + sub_micro_ns)
        }) {
            fast_nanos
        } else {
            let (mut civil, mut prev_offset_secs) = self
                .utc_to_local_civil_and_offset_with_span(utc_ticks, unit, cached_span)
                .ok()?;
            if months != 0 {
                let (my, mm, md) =
                    add_months_civil(civil.year, civil.month, civil.day, i64::from(months))?;
                if days != 0 {
                    let mid_micros_of_sec = civil.nanosecond / 1_000;
                    let mid_sub_micro_ns = civil.nanosecond % 1_000;
                    if let Some(mid_local_micros) = civil_to_micros_i128(
                        my,
                        mm,
                        md,
                        civil.hour,
                        civil.minute,
                        civil.second,
                        mid_micros_of_sec,
                    ) && let Some(mid_utc_micros) = self.local_to_utc_micros_wide_i128(
                        mid_local_micros,
                        Some(prev_offset_secs),
                        false,
                    ) && let Ok(mid_utc_i64) = i64::try_from(mid_utc_micros)
                        && let Ok((mut mid_civil, mid_offset_secs)) = self
                            .utc_to_local_civil_and_offset_with_span(
                                mid_utc_i64,
                                TimeUnit::Microsecond,
                                cached_span,
                            )
                    {
                        mid_civil.nanosecond = mid_civil.nanosecond
                            - (mid_civil.nanosecond % 1_000)
                            + mid_sub_micro_ns;
                        civil = mid_civil;
                        prev_offset_secs = mid_offset_secs;
                    } else {
                        civil.year = my;
                        civil.month = mm;
                        civil.day = md;
                    }
                } else {
                    civil.year = my;
                    civil.month = mm;
                    civil.day = md;
                }
            }
            let (ny, nm, nd) = if days != 0 {
                let base_days = days_from_civil_i128(civil.year, civil.month, civil.day)?
                    .checked_add(i128::from(days))?;
                civil_from_days_i128(base_days)?
            } else {
                (civil.year, civil.month, civil.day)
            };
            let micros_of_sec = civil.nanosecond / 1_000;
            let sub_micro_ns = i128::from(civil.nanosecond % 1_000);
            let new_local_micros = civil_to_micros_i128(
                ny,
                nm,
                nd,
                civil.hour,
                civil.minute,
                civil.second,
                micros_of_sec,
            )?;

            let new_utc_micros = if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) {
                self.local_to_utc_micros_wide_i128(new_local_micros, Some(prev_offset_secs), false)?
            } else {
                i128::from(self.local_to_utc_micros_i128_with_options(
                    new_local_micros,
                    Some(prev_offset_secs),
                    false,
                )?)
            };
            new_utc_micros
                .checked_mul(i128::from(NANOS_PER_MICRO))?
                .checked_add(sub_micro_ns)?
        };

        let total_utc_nanos = base_utc_nanos_or_ticks.checked_add(sub_day_nanos)?;
        match unit {
            TimeUnit::Second => {
                i64::try_from(total_utc_nanos.div_euclid(i128::from(NANOS_PER_SECOND))).ok()
            }
            TimeUnit::Millisecond => i64::try_from(total_utc_nanos.div_euclid(1_000_000)).ok(),
            TimeUnit::Microsecond => {
                i64::try_from(total_utc_nanos.div_euclid(i128::from(NANOS_PER_MICRO))).ok()
            }
            TimeUnit::Nanosecond => i64::try_from(total_utc_nanos).ok(),
        }
    }

    /// Vectorized validity-checked batch kernel converting UTC ticks -> local wall-clock ticks.
    pub fn utc_to_local_ticks_array<T: ArrowTimestampType>(
        &self,
        array: &PrimitiveArray<T>,
        null_on_overflow: bool,
    ) -> CommonResult<PrimitiveArray<T>> {
        if array.is_empty() || array.null_count() == array.len() {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        if let Some(fixed_secs) = self.fixed_offset_secs() {
            if fixed_secs == 0 {
                return Ok(PrimitiveArray::<T>::new(
                    array.values().clone(),
                    array.nulls().cloned(),
                ));
            }
            let offset_ticks = match T::UNIT {
                TimeUnit::Second => i64::from(fixed_secs),
                TimeUnit::Millisecond => i64::from(fixed_secs) * MILLIS_PER_SECOND,
                TimeUnit::Microsecond => i64::from(fixed_secs) * MICROS_PER_SECOND,
                TimeUnit::Nanosecond => i64::from(fixed_secs) * NANOS_PER_SECOND,
            };
            let values = array.values();
            let mut out = Vec::with_capacity(values.len());
            if array.null_count() == 0 && !null_on_overflow {
                for &v in values.iter() {
                    let shifted = v
                        .checked_add(offset_ticks)
                        .ok_or_else(|| datetime_overflow_err("timestamp local conversion"))?;
                    out.push(shifted);
                }
                return Ok(PrimitiveArray::<T>::new(ScalarBuffer::from(out), None));
            }
            let mut nulls = NullBufferBuilder::new(values.len());
            for (i, &v) in values.iter().enumerate() {
                if array.is_null(i) {
                    out.push(0);
                    nulls.append_null();
                } else if let Some(shifted) = v.checked_add(offset_ticks) {
                    out.push(shifted);
                    nulls.append_non_null();
                } else if null_on_overflow {
                    out.push(0);
                    nulls.append_null();
                } else {
                    return Err(datetime_overflow_err("timestamp local conversion"));
                }
            }
            return Ok(PrimitiveArray::<T>::new(
                ScalarBuffer::from(out),
                nulls.finish(),
            ));
        }

        let profile_opt = match *self {
            Self::Iana(tz) => Some((tz, zone_profile(tz))),
            _ => None,
        };
        let values = array.values();
        let mut out = Vec::with_capacity(values.len());
        let mut nulls = NullBufferBuilder::new(values.len());
        let mut cached_span: Option<UtcSpan> = None;

        for (i, &v) in values.iter().enumerate() {
            if array.is_null(i) {
                out.push(0);
                nulls.append_null();
                continue;
            }
            let maybe_us = match T::UNIT {
                TimeUnit::Microsecond => Some(v),
                TimeUnit::Nanosecond => Some(v.div_euclid(NANOS_PER_MICRO)),
                TimeUnit::Millisecond => v.checked_mul(MICROS_PER_MILLI),
                TimeUnit::Second => v.checked_mul(MICROS_PER_SECOND),
            };
            let offset_secs = if let Some(us) = maybe_us {
                let span = match cached_span {
                    Some(s) if s.contains(us) => s,
                    _ => {
                        let s = match (self, &profile_opt) {
                            (_, Some((tz, prof))) => {
                                Self::iana_utc_span_with_profile(*tz, prof, us)
                            }
                            (Self::SystemV(std_secs), _) => Self::systemv_utc_span(*std_secs, us),
                            (Self::FixedOffset(secs), _) => UtcSpan {
                                start_utc_micros: i64::MIN,
                                end_utc_micros_inclusive: i64::MAX,
                                offset_secs: *secs,
                            },
                            (Self::Iana(tz), None) => {
                                let prof = zone_profile(*tz);
                                Self::iana_utc_span_with_profile(*tz, &prof, us)
                            }
                        };
                        cached_span = Some(s);
                        s
                    }
                };
                span.offset_secs
            } else {
                // Wide Timestamp(Second | Millisecond) i128 slow path.
                let utc_secs = match T::UNIT {
                    TimeUnit::Second => i128::from(v),
                    TimeUnit::Millisecond => i128::from(v.div_euclid(MILLIS_PER_SECOND)),
                    TimeUnit::Microsecond | TimeUnit::Nanosecond => 0,
                };
                self.offset_secs_at_utc_secs_i128(utc_secs, profile_opt.as_ref().map(|(_, p)| p))
            };

            let offset_ticks = match T::UNIT {
                TimeUnit::Second => i64::from(offset_secs),
                TimeUnit::Millisecond => i64::from(offset_secs) * MILLIS_PER_SECOND,
                TimeUnit::Microsecond => i64::from(offset_secs) * MICROS_PER_SECOND,
                TimeUnit::Nanosecond => i64::from(offset_secs) * NANOS_PER_SECOND,
            };
            if let Some(shifted) = v.checked_add(offset_ticks) {
                out.push(shifted);
                nulls.append_non_null();
            } else if null_on_overflow {
                out.push(0);
                nulls.append_null();
            } else {
                return Err(datetime_overflow_err("timestamp local conversion"));
            }
        }

        Ok(PrimitiveArray::<T>::new(
            ScalarBuffer::from(out),
            nulls.finish(),
        ))
    }

    /// Vectorized validity-checked batch kernel converting local wall-clock ticks -> UTC ticks.
    pub fn local_to_utc_ticks_array<T: ArrowTimestampType>(
        &self,
        array: &PrimitiveArray<T>,
        null_on_overflow: bool,
    ) -> CommonResult<PrimitiveArray<T>> {
        if array.is_empty() || array.null_count() == array.len() {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        if let Some(fixed_secs) = self.fixed_offset_secs() {
            if fixed_secs == 0 {
                return Ok(PrimitiveArray::<T>::new(
                    array.values().clone(),
                    array.nulls().cloned(),
                ));
            }
            let offset_ticks = match T::UNIT {
                TimeUnit::Second => i64::from(fixed_secs),
                TimeUnit::Millisecond => i64::from(fixed_secs) * MILLIS_PER_SECOND,
                TimeUnit::Microsecond => i64::from(fixed_secs) * MICROS_PER_SECOND,
                TimeUnit::Nanosecond => i64::from(fixed_secs) * NANOS_PER_SECOND,
            };
            let values = array.values();
            let mut out = Vec::with_capacity(values.len());
            if array.null_count() == 0 && !null_on_overflow {
                for &v in values.iter() {
                    let shifted = v
                        .checked_sub(offset_ticks)
                        .ok_or_else(|| datetime_overflow_err("timestamp UTC conversion"))?;
                    out.push(shifted);
                }
                return Ok(PrimitiveArray::<T>::new(ScalarBuffer::from(out), None));
            }
            let mut nulls = NullBufferBuilder::new(values.len());
            for (i, &v) in values.iter().enumerate() {
                if array.is_null(i) {
                    out.push(0);
                    nulls.append_null();
                } else if let Some(shifted) = v.checked_sub(offset_ticks) {
                    out.push(shifted);
                    nulls.append_non_null();
                } else if null_on_overflow {
                    out.push(0);
                    nulls.append_null();
                } else {
                    return Err(datetime_overflow_err("timestamp UTC conversion"));
                }
            }
            return Ok(PrimitiveArray::<T>::new(
                ScalarBuffer::from(out),
                nulls.finish(),
            ));
        }

        let values = array.values();
        let mut out = Vec::with_capacity(values.len());
        let mut nulls = NullBufferBuilder::new(values.len());
        let mut cached_local_span: Option<LocalSpan> = None;

        for (i, &v) in values.iter().enumerate() {
            if array.is_null(i) {
                out.push(0);
                nulls.append_null();
                continue;
            }
            let maybe_us = match T::UNIT {
                TimeUnit::Microsecond => Some(v),
                TimeUnit::Nanosecond => Some(v.div_euclid(NANOS_PER_MICRO)),
                TimeUnit::Millisecond => v.checked_mul(MICROS_PER_MILLI),
                TimeUnit::Second => v.checked_mul(MICROS_PER_SECOND),
            };
            let converted = if let Some(us) = maybe_us
                && let Some(span) = cached_local_span.filter(|s| s.contains(us))
            {
                let offset_ticks = match T::UNIT {
                    TimeUnit::Second => i64::from(span.offset_secs),
                    TimeUnit::Millisecond => i64::from(span.offset_secs) * MILLIS_PER_SECOND,
                    TimeUnit::Microsecond => i64::from(span.offset_secs) * MICROS_PER_SECOND,
                    TimeUnit::Nanosecond => i64::from(span.offset_secs) * NANOS_PER_SECOND,
                };
                v.checked_sub(offset_ticks)
            } else {
                if let Some(us) = maybe_us
                    && let Some(span) = self.local_span_at_micros(us)
                {
                    cached_local_span = Some(span);
                }
                self.local_to_utc_ticks(v, T::UNIT)
            };

            if let Some(utc) = converted {
                out.push(utc);
                nulls.append_non_null();
            } else if null_on_overflow {
                out.push(0);
                nulls.append_null();
            } else {
                return Err(datetime_overflow_err("timestamp UTC conversion"));
            }
        }

        Ok(PrimitiveArray::<T>::new(
            ScalarBuffer::from(out),
            nulls.finish(),
        ))
    }
}

/// [`chrono::Offset`] wrapper for [`SparkTimeZone`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SparkTzOffset {
    tz: SparkTimeZone,
    offset: FixedOffset,
}

impl Display for SparkTzOffset {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.offset, f)
    }
}

impl Offset for SparkTzOffset {
    fn fix(&self) -> FixedOffset {
        self.offset
    }
}

impl TimeZone for SparkTimeZone {
    type Offset = SparkTzOffset;

    fn from_offset(offset: &Self::Offset) -> Self {
        offset.tz
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<Self::Offset> {
        self.offset_from_local_datetime(&local.and_time(NaiveTime::MIN))
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<Self::Offset> {
        let make_off = |secs: i32| {
            FixedOffset::east_opt(secs).map(|offset| SparkTzOffset { tz: *self, offset })
        };
        match *self {
            Self::FixedOffset(secs) => match make_off(secs) {
                Some(off) => LocalResult::Single(off),
                None => LocalResult::None,
            },
            Self::Iana(tz) => {
                let profile = zone_profile(tz);
                let local_secs = i128::from(local.and_utc().timestamp());
                let local_day = local_secs.div_euclid(86_400);
                if let Some((year, _, _)) = civil_from_days_i128(local_day) {
                    if year < 1800 {
                        return match make_off(profile.lmt_offset_secs) {
                            Some(off) => LocalResult::Single(off),
                            None => LocalResult::None,
                        };
                    }
                    if year >= 2100 {
                        if !profile.has_recurring_dst_after_2099 {
                            return match make_off(profile.final_offset_secs) {
                                Some(off) => LocalResult::Single(off),
                                None => LocalResult::None,
                            };
                        }
                        if let Some((_, delta_days)) = rep_year_and_day_delta_for_year(year)
                            && let Ok(folded_secs) = i64::try_from(local_secs - delta_days * 86_400)
                            && let Some(folded_dt) = DateTime::from_timestamp(
                                folded_secs,
                                local.and_utc().timestamp_subsec_nanos(),
                            )
                        {
                            return tz.offset_from_local_datetime(&folded_dt.naive_utc()).map(
                                |o| SparkTzOffset {
                                    tz: *self,
                                    offset: o.fix(),
                                },
                            );
                        }
                    }
                }
                tz.offset_from_local_datetime(local).map(|o| SparkTzOffset {
                    tz: *self,
                    offset: o.fix(),
                })
            }
            Self::SystemV(std_secs) => {
                let dst_secs = std_secs + 3_600;
                let local_secs = i128::from(local.and_utc().timestamp());
                let local_day = local_secs.div_euclid(86_400);
                let sod = local_secs.rem_euclid(86_400);
                let Some((year, _, _)) = civil_from_days_i128(local_day) else {
                    return LocalResult::None;
                };
                if year < 1900 {
                    return match make_off(std_secs) {
                        Some(off) => LocalResult::Single(off),
                        None => LocalResult::None,
                    };
                }
                let Some((spring_day, fall_day)) = systemv_spring_and_fall_days(year) else {
                    return LocalResult::None;
                };
                let s_day = i128::from(spring_day);
                let f_day = i128::from(fall_day);
                if local_day == s_day && (7_200..10_800).contains(&sod) {
                    LocalResult::None
                } else if local_day == f_day && (3_600..7_200).contains(&sod) {
                    match (make_off(dst_secs), make_off(std_secs)) {
                        (Some(a), Some(b)) => LocalResult::Ambiguous(a, b),
                        _ => LocalResult::None,
                    }
                } else {
                    let secs = systemv_local_offset_secs(std_secs, local_secs, None);
                    match make_off(secs) {
                        Some(off) => LocalResult::Single(off),
                        None => LocalResult::None,
                    }
                }
            }
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> Self::Offset {
        self.offset_from_utc_datetime(&utc.and_time(NaiveTime::MIN))
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> Self::Offset {
        let secs = self.offset_secs_at_utc_ticks(utc.and_utc().timestamp(), TimeUnit::Second);
        let offset = FixedOffset::east_opt(secs).unwrap_or_else(|| {
            // Validated `SparkTimeZone` offsets are always within `±64_800` seconds.
            FixedOffset::east_opt(0).unwrap_or_else(|| utc.and_utc().fixed_offset().offset().fix())
        });
        SparkTzOffset { tz: *self, offset }
    }
}
