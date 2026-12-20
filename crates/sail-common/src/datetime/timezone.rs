// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/openjdk/jdk17u/blob/jdk-17.0.13-ga/src/java.base/share/data/tzdata/jdk11_backward
// [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkDateTimeUtils.scala#L45-L56

use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::sync::OnceLock;

use arrow::array::{Array, PrimitiveArray};
use arrow::datatypes::{ArrowTimestampType, TimeUnit};
use chrono::{DateTime, LocalResult, Offset, TimeZone};
use chrono_tz::{GapInfo, OffsetComponents, OffsetName};

use crate::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_MILLI, MICROS_PER_SECOND, MILLIS_PER_DAY, NANOS_PER_MICRO,
    NANOS_PER_SECOND, SECONDS_PER_DAY, WideCivilDateTime, add_months_civil, civil_from_days_i128,
    civil_to_micros_i128, days_from_civil, days_from_civil_i128, is_leap_year,
    iso_weekday_zero_monday, last_sunday_of_month, split_ticks_i128_to_civil, ticks_per_day,
    ticks_per_second,
};
use crate::datetime::is_fixed_zero_offset_timezone;
use crate::error::{CommonError, CommonResult};

/// Maximum magnitude of a `java.time.ZoneOffset` (`±18:00:00`).
pub const MAX_ZONE_OFFSET_SECS: i32 = 18 * 3_600;

const UTC_1800_01_01_SECS: i64 = -5_364_662_400;
const UTC_1800_01_01_MICROS: i64 = UTC_1800_01_01_SECS * MICROS_PER_SECOND;
const UTC_2099_01_01_SECS: i64 = 4_070_908_800;
const UTC_2100_01_01_SECS: i64 = 4_102_444_800;
const UTC_2100_01_01_MICROS: i64 = UTC_2100_01_01_SECS * MICROS_PER_SECOND;
const EIRE_NEGATIVE_DST_START_SECS: i64 = -37_242_000;
const MOROCCO_NEGATIVE_DST_START_SECS: i64 = 1_540_692_000;
const NAMIBIA_NEGATIVE_DST_START_SECS: i64 = 637_970_400;
const PROBE_STRIDE_SECS: i64 = 6 * SECONDS_PER_DAY;

// Exact 14 Gregorian calendar representative years in 2072..=2099 indexed by Jan-1 weekday (Mon=0..Sun=6).
const REP_NON_LEAP_YEAR: [i64; 7] = [2091, 2097, 2098, 2099, 2094, 2095, 2090];
const REP_LEAP_YEAR: [i64; 7] = [2080, 2092, 2076, 2088, 2072, 2084, 2096];

struct IanaSpans {
    transitions: Box<[(i64, i32)]>,
    has_recurring_dst_after_2099: bool,
}

impl IanaSpans {
    #[inline]
    fn lmt_offset_secs(&self) -> i32 {
        self.transitions.first().map_or(0, |&(_, off)| off)
    }

    #[inline]
    fn final_offset_secs(&self) -> i32 {
        self.transitions.last().map_or(0, |&(_, off)| off)
    }
}

static IANA_SPANS: [OnceLock<IanaSpans>; chrono_tz::TZ_VARIANTS.len()] =
    [const { OnceLock::new() }; chrono_tz::TZ_VARIANTS.len()];

/// Closed `[start_utc_micros, end_utc_micros_inclusive]` UTC microsecond span with constant `offset_secs`.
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

#[derive(Clone, Copy)]
struct LocalSafeSpan {
    start_local_micros: i64,
    end_local_micros_inclusive: i64,
    offset_secs: i32,
}

/// Pre-parsed 8-byte `Copy` Spark time zone matching `SparkDateTimeUtils.getZoneId` (`OpenJDK 17`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SparkTimeZone {
    FixedOffset(i32),
    Iana(chrono_tz::Tz),
    SystemV(i32),
}

const _: () = assert!(std::mem::size_of::<SparkTimeZone>() <= 8);

impl PartialOrd for SparkTimeZone {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SparkTimeZone {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        let key = |tz: SparkTimeZone| match tz {
            SparkTimeZone::FixedOffset(s) => (0u8, s as isize),
            SparkTimeZone::Iana(z) => (1u8, z as usize as isize),
            SparkTimeZone::SystemV(s) => (2u8, s as isize),
        };
        key(*self).cmp(&key(*other))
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

#[inline]
const fn offset_ticks_i64(offset_secs: i32, unit: TimeUnit) -> i64 {
    (offset_secs as i64) * ticks_per_second(unit)
}

#[inline]
const fn offset_ticks_i128(offset_secs: i32, unit: TimeUnit) -> i128 {
    (offset_secs as i128) * (ticks_per_second(unit) as i128)
}

#[inline]
fn ticks_to_micros_i64(ticks: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Microsecond => Some(ticks),
        TimeUnit::Nanosecond => Some(ticks.div_euclid(NANOS_PER_MICRO)),
        TimeUnit::Millisecond => ticks.checked_mul(MICROS_PER_MILLI),
        TimeUnit::Second => ticks.checked_mul(MICROS_PER_SECOND),
    }
}

#[inline]
fn ticks_to_secs_i128(ticks: i64, unit: TimeUnit) -> i128 {
    let tps = ticks_per_second(unit);
    if tps == 1 {
        i128::from(ticks)
    } else {
        i128::from(ticks.div_euclid(tps))
    }
}

/// Parses a signed offset suffix (`±h`, `±hh`, `±hhmm`, `±hhmmss`, `±h:m`, `±hh:mm`, `±hh:mm:ss`) within `±18:00:00`.
pub fn parse_zone_offset_secs(offset: &str) -> Option<i32> {
    let (sign, body) = offset
        .strip_prefix('+')
        .map(|b| (1i32, b))
        .or_else(|| offset.strip_prefix('-').map(|b| (-1i32, b)))?;
    if body.is_empty() || !body.is_ascii() {
        return None;
    }
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let (h, m, s) = if body.contains(':') {
        let mut p = body.split(':');
        let (hp, mp) = (p.next()?, p.next()?);
        match (p.next(), p.next()) {
            (None, None) if digits(hp) && digits(mp) && hp.len() <= 2 && mp.len() <= 2 => {
                (hp.parse::<u32>().ok()?, mp.parse::<u32>().ok()?, 0u32)
            }
            (Some(sp), None)
                if digits(hp)
                    && digits(mp)
                    && digits(sp)
                    && hp.len() <= 2
                    && mp.len() == 2
                    && sp.len() == 2 =>
            {
                (
                    hp.parse::<u32>().ok()?,
                    mp.parse::<u32>().ok()?,
                    sp.parse::<u32>().ok()?,
                )
            }
            _ => return None,
        }
    } else if digits(body) {
        match body.len() {
            1 | 2 => (body.parse::<u32>().ok()?, 0, 0),
            4 => (
                body.get(..2)?.parse::<u32>().ok()?,
                body.get(2..4)?.parse::<u32>().ok()?,
                0,
            ),
            6 => (
                body.get(..2)?.parse::<u32>().ok()?,
                body.get(2..4)?.parse::<u32>().ok()?,
                body.get(4..6)?.parse::<u32>().ok()?,
            ),
            _ => return None,
        }
    } else {
        return None;
    };
    let total = (m <= 59 && s <= 59)
        .then(|| i32::try_from(h * 3_600 + m * 60 + s).ok())
        .flatten()?;
    (total <= MAX_ZONE_OFFSET_SECS).then_some(sign * total)
}

fn short_or_systemv_timezone(id: &str) -> Option<SparkTimeZone> {
    use SparkTimeZone::{FixedOffset as Fixed, Iana, SystemV};
    use chrono_tz::Tz;
    match id {
        "EST" | "SystemV/EST5" => Some(Fixed(-5 * 3_600)),
        "MST" | "SystemV/MST7" => Some(Fixed(-7 * 3_600)),
        "HST" | "SystemV/HST10" => Some(Fixed(-10 * 3_600)),
        "SystemV/AST4" => Some(Fixed(-4 * 3_600)),
        "SystemV/CST6" => Some(Fixed(-6 * 3_600)),
        "SystemV/PST8" => Some(Fixed(-8 * 3_600)),
        "SystemV/YST9" => Some(Fixed(-9 * 3_600)),
        "SystemV/AST4ADT" => Some(SystemV(-4 * 3_600)),
        "SystemV/EST5EDT" => Some(SystemV(-5 * 3_600)),
        "SystemV/CST6CDT" => Some(SystemV(-6 * 3_600)),
        "SystemV/MST7MDT" => Some(SystemV(-7 * 3_600)),
        "SystemV/PST8PDT" => Some(SystemV(-8 * 3_600)),
        "SystemV/YST9YDT" => Some(SystemV(-9 * 3_600)),
        "ACT" => Some(Iana(Tz::Australia__Darwin)),
        "AET" => Some(Iana(Tz::Australia__Sydney)),
        "AGT" => Some(Iana(Tz::America__Argentina__Buenos_Aires)),
        "ART" => Some(Iana(Tz::Africa__Cairo)),
        "AST" => Some(Iana(Tz::America__Anchorage)),
        "BET" => Some(Iana(Tz::America__Sao_Paulo)),
        "BST" => Some(Iana(Tz::Asia__Dhaka)),
        "CAT" => Some(Iana(Tz::Africa__Harare)),
        "CNT" => Some(Iana(Tz::America__St_Johns)),
        "CST" => Some(Iana(Tz::America__Chicago)),
        "CTT" => Some(Iana(Tz::Asia__Shanghai)),
        "EAT" => Some(Iana(Tz::Africa__Addis_Ababa)),
        "ECT" => Some(Iana(Tz::Europe__Paris)),
        "IET" => Some(Iana(Tz::America__Indiana__Indianapolis)),
        "IST" => Some(Iana(Tz::Asia__Kolkata)),
        "JST" => Some(Iana(Tz::Asia__Tokyo)),
        "MIT" => Some(Iana(Tz::Pacific__Apia)),
        "NET" => Some(Iana(Tz::Asia__Yerevan)),
        "NST" => Some(Iana(Tz::Pacific__Auckland)),
        "PLT" => Some(Iana(Tz::Asia__Karachi)),
        "PNT" => Some(Iana(Tz::America__Phoenix)),
        "PRT" => Some(Iana(Tz::America__Puerto_Rico)),
        "PST" => Some(Iana(Tz::America__Los_Angeles)),
        "SST" => Some(Iana(Tz::Pacific__Guadalcanal)),
        "VST" => Some(Iana(Tz::Asia__Ho_Chi_Minh)),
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
fn offset_secs_in_frame(tz: chrono_tz::Tz, utc_secs: i64) -> i32 {
    tz_offset_at_utc_secs(tz, utc_secs).fix().local_minus_utc()
}

fn build_iana_spans(tz: chrono_tz::Tz) -> IanaSpans {
    let mut cur = offset_secs_in_frame(tz, UTC_1800_01_01_SECS);
    let mut transitions = vec![(i64::MIN, cur)];
    let limit = UTC_2100_01_01_SECS - 1;
    let mut prev = UTC_1800_01_01_SECS;
    while prev < limit {
        let next = prev.saturating_add(PROBE_STRIDE_SECS).min(limit);
        if offset_secs_in_frame(tz, next) != cur {
            let (mut lo, mut hi) = (prev, next);
            while lo + 1 < hi {
                let mid = lo + (hi - lo) / 2;
                if offset_secs_in_frame(tz, mid) == cur {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            cur = offset_secs_in_frame(tz, hi);
            transitions.push((hi, cur));
            prev = hi;
        } else {
            prev = next;
        }
    }
    let has_recurring_dst_after_2099 = transitions
        .last()
        .is_some_and(|&(t, _)| t >= UTC_2099_01_01_SECS);
    IanaSpans {
        transitions: transitions.into_boxed_slice(),
        has_recurring_dst_after_2099,
    }
}

#[inline]
fn iana_spans(tz: chrono_tz::Tz) -> &'static IanaSpans {
    match IANA_SPANS.get(tz as usize) {
        Some(slot) => slot.get_or_init(|| build_iana_spans(tz)),
        None => {
            static FALLBACK: OnceLock<IanaSpans> = OnceLock::new();
            FALLBACK.get_or_init(|| build_iana_spans(chrono_tz::Tz::UTC))
        }
    }
}

#[inline]
fn fold_post_2099_secs(secs: i128) -> Option<(i64, i128, i64)> {
    let (year, _, _) = civil_from_days_i128(secs.div_euclid(86_400))?;
    let jan1 = days_from_civil_i128(year, 1, 1)?;
    let wd = usize::from(iso_weekday_zero_monday(jan1.rem_euclid(7) as i64));
    let &rep_year = (if is_leap_year(year) {
        &REP_LEAP_YEAR
    } else {
        &REP_NON_LEAP_YEAR
    })
    .get(wd)?;
    let delta_days = jan1 - days_from_civil_i128(rep_year, 1, 1)?;
    Some((
        i64::try_from(secs - delta_days * 86_400).ok()?,
        delta_days,
        year,
    ))
}

#[inline]
fn iana_frame_secs(tz: chrono_tz::Tz, utc_secs: i128) -> i64 {
    if utc_secs < i128::from(UTC_1800_01_01_SECS) {
        UTC_1800_01_01_SECS
    } else if utc_secs >= i128::from(UTC_2100_01_01_SECS) {
        if iana_spans(tz).has_recurring_dst_after_2099
            && let Some((folded, _, _)) = fold_post_2099_secs(utc_secs)
        {
            folded
        } else {
            UTC_2100_01_01_SECS
        }
    } else {
        utc_secs as i64
    }
}

#[inline]
fn lookup_iana_span_in_frame(spans: &IanaSpans, utc_secs: i64) -> (usize, i64, Option<i64>, i32) {
    let idx = spans
        .transitions
        .partition_point(|&(t, _)| t <= utc_secs)
        .saturating_sub(1);
    let (begin, off) = spans.transitions.get(idx).copied().unwrap_or((i64::MIN, 0));
    let end = match spans.transitions.get(idx + 1) {
        Some(&(t, _)) => Some(t),
        None if spans.has_recurring_dst_after_2099 => Some(UTC_2100_01_01_SECS),
        None => None,
    };
    (idx, begin, end, off)
}

#[inline]
fn systemv_dst_days(year: i64) -> Option<(i64, i64)> {
    if year < 1900 {
        return None;
    }
    let spring = match year {
        1974 => days_from_civil(1974, 1, 6)?,
        1975 => days_from_civil(1975, 2, 23)?,
        _ => last_sunday_of_month(year, 4)?,
    };
    let fall = if year == 1974 {
        days_from_civil(1974, 11, 24)?
    } else {
        last_sunday_of_month(year, 10)?
    };
    Some((spring, fall))
}

#[inline]
fn systemv_utc_bounds(year: i64, std_secs: i32) -> Option<(i128, i128)> {
    let (s, f) = systemv_dst_days(year)?;
    Some((
        i128::from(s) * 86_400 + 7_200 - i128::from(std_secs),
        i128::from(f) * 86_400 + 7_200 - i128::from(std_secs + 3_600),
    ))
}

fn systemv_offset_and_bounds(std_secs: i32, utc_secs: i128) -> (i32, i128, i128) {
    let Some((year, _, _)) = civil_from_days_i128(utc_secs.div_euclid(86_400)) else {
        return (std_secs, i128::MIN, i128::MAX);
    };
    if year < 1900 {
        return (
            std_secs,
            i128::MIN,
            systemv_utc_bounds(1900, std_secs).map_or(i128::MAX, |(s, _)| s),
        );
    }
    let Some((spring_y, fall_y)) = systemv_utc_bounds(year, std_secs) else {
        return (std_secs, i128::MIN, i128::MAX);
    };
    if utc_secs < spring_y {
        let prev = (year > 1900)
            .then(|| systemv_utc_bounds(year - 1, std_secs).map(|(_, f)| f))
            .flatten()
            .unwrap_or(i128::MIN);
        (std_secs, prev, spring_y)
    } else if utc_secs < fall_y {
        (std_secs + 3_600, spring_y, fall_y)
    } else {
        let next = year
            .checked_add(1)
            .and_then(|ny| systemv_utc_bounds(ny, std_secs))
            .map_or(i128::MAX, |(s, _)| s);
        (std_secs, fall_y, next)
    }
}

fn systemv_local_offset_secs(std_secs: i32, local_secs: i128, preferred: Option<i32>) -> i32 {
    let local_day = local_secs.div_euclid(86_400);
    let sod = local_secs.rem_euclid(86_400);
    let Some((s_day, f_day)) =
        civil_from_days_i128(local_day).and_then(|(y, _, _)| systemv_dst_days(y))
    else {
        return std_secs;
    };
    let (s_day, f_day) = (i128::from(s_day), i128::from(f_day));
    if local_day < s_day || (local_day == s_day && sod < 10_800) {
        std_secs
    } else if local_day < f_day || (local_day == f_day && sod < 3_600) {
        std_secs + 3_600
    } else if local_day == f_day && sod < 7_200 {
        if preferred == Some(std_secs) {
            std_secs
        } else {
            std_secs + 3_600
        }
    } else {
        std_secs
    }
}

fn resolve_iana_naive_to_utc_micros(
    tz: chrono_tz::Tz,
    local_secs: i64,
    sub_us: u32,
    preferred: Option<i32>,
    at_start_of_day: bool,
) -> Option<i64> {
    let dt = DateTime::from_timestamp(local_secs, sub_us * 1_000)?.naive_utc();
    match tz.from_local_datetime(&dt) {
        LocalResult::Single(zdt) => Some(zdt.to_utc().timestamp_micros()),
        LocalResult::Ambiguous(earliest, latest) => Some(
            if preferred == Some(latest.offset().fix().local_minus_utc()) {
                latest
            } else {
                earliest
            }
            .to_utc()
            .timestamp_micros(),
        ),
        LocalResult::None => {
            let gap = GapInfo::new(&dt, &tz)?;
            if at_start_of_day && let Some(end_dt) = gap.end {
                return Some(end_dt.to_utc().timestamp_micros());
            }
            let pre_secs = i64::from(gap.begin?.1.fix().local_minus_utc());
            local_secs
                .checked_sub(pre_secs)?
                .checked_mul(MICROS_PER_SECOND)?
                .checked_add(i64::from(sub_us))
        }
    }
}

#[inline]
fn clamp_i128_to_i64(v: i128) -> i64 {
    v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

impl SparkTimeZone {
    /// Parses a Spark time zone identifier using exact `SparkDateTimeUtils.getZoneId` rules.
    pub fn parse(id: &str) -> CommonResult<Self> {
        if id.is_empty() || id == "ROC" {
            return Err(invalid_timezone_err(id));
        }
        if id == "Z" {
            return Ok(Self::FixedOffset(0));
        }
        if let Some(tz) = short_or_systemv_timezone(id) {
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

    pub fn parse_embedded(id: &str) -> CommonResult<Self> {
        Self::parse(id.trim_matches(|c: char| c <= '\u{0020}'))
    }

    #[inline]
    pub const fn is_fixed_offset(&self) -> bool {
        matches!(self, Self::FixedOffset(_))
    }

    #[inline]
    pub fn is_fixed_zero_offset(&self) -> bool {
        self.fixed_offset_secs() == Some(0)
    }

    #[inline]
    pub fn fixed_offset_secs(&self) -> Option<i32> {
        match *self {
            Self::FixedOffset(secs) => Some(secs),
            Self::Iana(tz) if is_fixed_zero_offset_timezone(tz.name()) => Some(0),
            _ => None,
        }
    }

    pub fn pyarrow_tz_label<'a>(&self, raw_id: &'a str) -> Option<Cow<'a, str>> {
        match *self {
            Self::Iana(tz) => Some(Cow::Borrowed(tz.name())),
            Self::SystemV(_) => None,
            Self::FixedOffset(secs) if secs % 60 != 0 => None,
            Self::FixedOffset(0) => {
                Some(Cow::Borrowed(if matches!(raw_id, "UTC" | "UT" | "GMT") {
                    "UTC"
                } else {
                    "+00:00"
                }))
            }
            Self::FixedOffset(secs) => {
                let sign = if secs < 0 { '-' } else { '+' };
                let mins = secs.unsigned_abs() / 60;
                Some(Cow::Owned(format!(
                    "{sign}{:02}:{:02}",
                    mins / 60,
                    mins % 60
                )))
            }
        }
    }

    /// Returns the exact constant-offset `UtcSpan` containing `utc_micros` in $O(\log T)$.
    #[inline]
    pub fn utc_span_at_micros(&self, utc_micros: i64) -> UtcSpan {
        match *self {
            Self::FixedOffset(secs) => UtcSpan {
                start_utc_micros: i64::MIN,
                end_utc_micros_inclusive: i64::MAX,
                offset_secs: secs,
            },
            Self::SystemV(std_secs) => {
                let (off, lo_s, hi_s) = systemv_offset_and_bounds(
                    std_secs,
                    i128::from(utc_micros.div_euclid(MICROS_PER_SECOND)),
                );
                let lo = clamp_i128_to_i64(lo_s.saturating_mul(i128::from(MICROS_PER_SECOND)));
                let hi = clamp_i128_to_i64(
                    hi_s.saturating_mul(i128::from(MICROS_PER_SECOND))
                        .saturating_sub(1),
                );
                UtcSpan {
                    start_utc_micros: lo.min(utc_micros),
                    end_utc_micros_inclusive: hi.max(utc_micros),
                    offset_secs: off,
                }
            }
            Self::Iana(tz) => {
                let spans = iana_spans(tz);
                if utc_micros >= UTC_2100_01_01_MICROS && spans.has_recurring_dst_after_2099 {
                    let utc_secs = i128::from(utc_micros.div_euclid(MICROS_PER_SECOND));
                    if let Some((folded_secs, delta_days, year)) = fold_post_2099_secs(utc_secs) {
                        let (_, rep_begin, rep_end, off) =
                            lookup_iana_span_in_frame(spans, folded_secs);
                        let delta_us = delta_days * i128::from(MICROS_PER_DAY);
                        let y_lo = days_from_civil_i128(year, 1, 1)
                            .and_then(|d| d.checked_mul(i128::from(MICROS_PER_DAY)))
                            .unwrap_or(i128::from(i64::MIN));
                        let y_hi = days_from_civil_i128(year + 1, 1, 1)
                            .and_then(|d| d.checked_mul(i128::from(MICROS_PER_DAY)))
                            .unwrap_or(i128::from(i64::MAX) + 1);
                        let lo_u = if rep_begin == i64::MIN {
                            y_lo
                        } else {
                            i128::from(rep_begin) * i128::from(MICROS_PER_SECOND) + delta_us
                        };
                        let hi_u = rep_end.map_or(y_hi, |e| {
                            i128::from(e) * i128::from(MICROS_PER_SECOND) + delta_us
                        });
                        return UtcSpan {
                            start_utc_micros: clamp_i128_to_i64(
                                lo_u.max(y_lo).max(i128::from(UTC_2100_01_01_MICROS)),
                            )
                            .min(utc_micros),
                            end_utc_micros_inclusive: clamp_i128_to_i64(hi_u.min(y_hi) - 1)
                                .max(utc_micros),
                            offset_secs: off,
                        };
                    }
                    return UtcSpan {
                        start_utc_micros: utc_micros,
                        end_utc_micros_inclusive: utc_micros,
                        offset_secs: spans.final_offset_secs(),
                    };
                }
                let (_, begin, end, off) =
                    lookup_iana_span_in_frame(spans, utc_micros.div_euclid(MICROS_PER_SECOND));
                UtcSpan {
                    start_utc_micros: if begin == i64::MIN {
                        i64::MIN
                    } else {
                        begin.saturating_mul(MICROS_PER_SECOND)
                    },
                    end_utc_micros_inclusive: end.map_or(i64::MAX, |e| {
                        e.saturating_mul(MICROS_PER_SECOND).saturating_sub(1)
                    }),
                    offset_secs: off,
                }
            }
        }
    }

    #[inline]
    pub fn offset_secs_at_utc_micros(&self, utc_micros: i64) -> i32 {
        match *self {
            Self::FixedOffset(secs) => secs,
            Self::Iana(tz)
                if (UTC_1800_01_01_MICROS..UTC_2100_01_01_MICROS).contains(&utc_micros) =>
            {
                offset_secs_in_frame(tz, utc_micros.div_euclid(MICROS_PER_SECOND))
            }
            _ => self
                .offset_secs_at_utc_secs_i128(i128::from(utc_micros.div_euclid(MICROS_PER_SECOND))),
        }
    }

    #[inline]
    pub fn abbreviation_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> Option<String> {
        let Self::Iana(tz) = *self else {
            return None;
        };
        let frame_secs = iana_frame_secs(tz, ticks_to_secs_i128(utc_ticks, unit));
        tz_offset_at_utc_secs(tz, frame_secs)
            .abbreviation()
            .map(str::to_string)
    }

    /// Evaluates whether OpenJDK 17 (`ZoneRules.isDaylightSavings`) considers this time zone to
    /// be in daylight saving time at `utc_secs`.
    ///
    /// `chrono-tz` compiles vanguard tzdata where 3 rules (`Eire`, `Morocco`, `Namibia`) encode
    /// negative DST (`SAVE = -1:00`), whereas OpenJDK 17 uses rearguard positive DST.
    #[inline]
    pub fn is_daylight_savings_at_utc_secs(&self, utc_secs: i64) -> bool {
        match *self {
            Self::FixedOffset(_) => false,
            Self::SystemV(std_secs) => {
                systemv_offset_and_bounds(std_secs, i128::from(utc_secs)).0 != std_secs
            }
            Self::Iana(tz) => {
                if utc_secs < UTC_1800_01_01_SECS {
                    return false;
                }
                let frame_secs = iana_frame_secs(tz, i128::from(utc_secs));
                let dst_secs = tz_offset_at_utc_secs(tz, frame_secs)
                    .dst_offset()
                    .num_seconds();
                if dst_secs > 0 {
                    return true;
                }
                if dst_secs < 0 {
                    return false;
                }
                match tz.name() {
                    "Europe/Dublin" | "Eire" => frame_secs >= EIRE_NEGATIVE_DST_START_SECS,
                    "Africa/Casablanca" | "Africa/El_Aaiun" => {
                        frame_secs >= MOROCCO_NEGATIVE_DST_START_SECS
                    }
                    "Africa/Windhoek" => frame_secs >= NAMIBIA_NEGATIVE_DST_START_SECS,
                    _ => false,
                }
            }
        }
    }

    /// Evaluates whether OpenJDK 17 (`ZoneRules.isDaylightSavings`) considers this time zone to
    /// be in daylight saving time at `(utc_ticks, unit)`.
    #[inline]
    pub fn is_daylight_savings_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> bool {
        self.is_daylight_savings_at_utc_secs(utc_ticks.div_euclid(ticks_per_second(unit)))
    }

    fn offset_secs_at_utc_secs_i128(&self, utc_secs: i128) -> i32 {
        match *self {
            Self::FixedOffset(secs) => secs,
            Self::SystemV(std_secs) => systemv_offset_and_bounds(std_secs, utc_secs).0,
            Self::Iana(tz) if utc_secs < i128::from(UTC_1800_01_01_SECS) => {
                iana_spans(tz).lmt_offset_secs()
            }
            Self::Iana(tz) if utc_secs >= i128::from(UTC_2100_01_01_SECS) => {
                let spans = iana_spans(tz);
                if spans.has_recurring_dst_after_2099
                    && let Some((folded, _, _)) = fold_post_2099_secs(utc_secs)
                {
                    offset_secs_in_frame(tz, folded)
                } else {
                    spans.final_offset_secs()
                }
            }
            Self::Iana(tz) => offset_secs_in_frame(tz, utc_secs as i64),
        }
    }

    #[inline]
    pub fn offset_secs_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> i32 {
        match ticks_to_micros_i64(utc_ticks, unit) {
            Some(us) => self.offset_secs_at_utc_micros(us),
            None => self.offset_secs_at_utc_secs_i128(ticks_to_secs_i128(utc_ticks, unit)),
        }
    }

    #[inline]
    pub fn offset_secs_at_utc_ticks_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        cached_span: &mut Option<UtcSpan>,
    ) -> i32 {
        if let Some(us) = ticks_to_micros_i64(utc_ticks, unit) {
            if let Some(span) = *cached_span
                && span.contains(us)
            {
                return span.offset_secs;
            }
            let span = self.utc_span_at_micros(us);
            *cached_span = Some(span);
            span.offset_secs
        } else {
            self.offset_secs_at_utc_secs_i128(ticks_to_secs_i128(utc_ticks, unit))
        }
    }

    #[inline]
    fn local_civil_from_offset(
        utc_ticks: i64,
        unit: TimeUnit,
        offset_secs: i32,
    ) -> CommonResult<(WideCivilDateTime, i32)> {
        let local = i128::from(utc_ticks) + offset_ticks_i128(offset_secs, unit);
        let civil = split_ticks_i128_to_civil(local, unit).ok_or_else(|| {
            CommonError::invalid(format!(
                "Failed to convert {utc_ticks} ({unit:?}) to local datetime"
            ))
        })?;
        Ok((civil, offset_secs))
    }

    #[inline]
    pub fn utc_to_local_civil_and_offset(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
    ) -> CommonResult<(WideCivilDateTime, i32)> {
        Self::local_civil_from_offset(
            utc_ticks,
            unit,
            self.offset_secs_at_utc_ticks(utc_ticks, unit),
        )
    }

    #[inline]
    pub fn utc_to_local_civil_and_offset_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        cached_span: &mut Option<UtcSpan>,
    ) -> CommonResult<(WideCivilDateTime, i32)> {
        Self::local_civil_from_offset(
            utc_ticks,
            unit,
            self.offset_secs_at_utc_ticks_with_span(utc_ticks, unit, cached_span),
        )
    }

    #[inline]
    pub fn utc_to_local_civil(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
    ) -> CommonResult<WideCivilDateTime> {
        self.utc_to_local_civil_and_offset(utc_ticks, unit)
            .map(|(c, _)| c)
    }

    #[inline]
    pub fn utc_to_local_micros(&self, utc_micros: i64) -> Option<i64> {
        self.utc_to_local_ticks(utc_micros, TimeUnit::Microsecond)
    }

    #[inline]
    pub fn utc_to_local_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> Option<i64> {
        utc_ticks.checked_add(offset_ticks_i64(
            self.offset_secs_at_utc_ticks(utc_ticks, unit),
            unit,
        ))
    }

    pub fn local_to_utc_micros_wide_i128(
        &self,
        local_micros: i128,
        preferred: Option<i32>,
        at_start_of_day: bool,
    ) -> Option<i128> {
        match *self {
            Self::FixedOffset(secs) => {
                local_micros.checked_sub(i128::from(secs) * i128::from(MICROS_PER_SECOND))
            }
            Self::SystemV(std_secs) => {
                let off = systemv_local_offset_secs(
                    std_secs,
                    local_micros.div_euclid(i128::from(MICROS_PER_SECOND)),
                    preferred,
                );
                local_micros.checked_sub(i128::from(off) * i128::from(MICROS_PER_SECOND))
            }
            Self::Iana(tz) => {
                let local_secs = local_micros.div_euclid(i128::from(MICROS_PER_SECOND));
                let sub_us = local_micros.rem_euclid(i128::from(MICROS_PER_SECOND)) as u32;
                let (year, _, _) = civil_from_days_i128(local_secs.div_euclid(86_400))?;
                if year < 1800 {
                    return local_micros.checked_sub(
                        i128::from(iana_spans(tz).lmt_offset_secs())
                            * i128::from(MICROS_PER_SECOND),
                    );
                }
                if year >= 2100 {
                    let spans = iana_spans(tz);
                    if !spans.has_recurring_dst_after_2099 {
                        return local_micros.checked_sub(
                            i128::from(spans.final_offset_secs()) * i128::from(MICROS_PER_SECOND),
                        );
                    }
                    let (folded, delta_days, _) = fold_post_2099_secs(local_secs)?;
                    let folded_utc = resolve_iana_naive_to_utc_micros(
                        tz,
                        folded,
                        sub_us,
                        preferred,
                        at_start_of_day,
                    )?;
                    return delta_days
                        .checked_mul(i128::from(MICROS_PER_DAY))?
                        .checked_add(i128::from(folded_utc));
                }
                resolve_iana_naive_to_utc_micros(
                    tz,
                    i64::try_from(local_secs).ok()?,
                    sub_us,
                    preferred,
                    at_start_of_day,
                )
                .map(i128::from)
            }
        }
    }

    #[inline]
    pub fn local_to_utc_micros_i128_with_options(
        &self,
        local_micros: i128,
        preferred: Option<i32>,
        at_start_of_day: bool,
    ) -> Option<i64> {
        i64::try_from(self.local_to_utc_micros_wide_i128(
            local_micros,
            preferred,
            at_start_of_day,
        )?)
        .ok()
    }

    #[inline]
    pub fn local_to_utc_micros_i128(&self, local_micros: i128) -> Option<i64> {
        self.local_to_utc_micros_i128_with_options(local_micros, None, false)
    }

    #[inline]
    pub fn local_to_utc_micros(&self, local_micros: i64) -> Option<i64> {
        self.local_to_utc_micros_i128(i128::from(local_micros))
    }

    #[inline]
    pub fn local_to_utc_ticks(&self, local_ticks: i64, unit: TimeUnit) -> Option<i64> {
        self.local_to_utc_ticks_inner(local_ticks, unit, false)
    }

    fn local_to_utc_ticks_inner(
        &self,
        local_ticks: i64,
        unit: TimeUnit,
        at_start_of_day: bool,
    ) -> Option<i64> {
        if let Some(fixed) = self.fixed_offset_secs() {
            return local_ticks.checked_sub(offset_ticks_i64(fixed, unit));
        }
        match unit {
            TimeUnit::Microsecond => self.local_to_utc_micros_i128_with_options(
                i128::from(local_ticks),
                None,
                at_start_of_day,
            ),
            TimeUnit::Nanosecond => {
                let utc_us = self.local_to_utc_micros_i128_with_options(
                    i128::from(local_ticks.div_euclid(NANOS_PER_MICRO)),
                    None,
                    at_start_of_day,
                )?;
                utc_us
                    .checked_mul(NANOS_PER_MICRO)?
                    .checked_add(local_ticks.rem_euclid(NANOS_PER_MICRO))
            }
            TimeUnit::Millisecond | TimeUnit::Second => {
                let scale = i128::from(MICROS_PER_SECOND / ticks_per_second(unit));
                let utc_us = self.local_to_utc_micros_wide_i128(
                    i128::from(local_ticks).checked_mul(scale)?,
                    None,
                    at_start_of_day,
                )?;
                i64::try_from(utc_us.div_euclid(scale)).ok()
            }
        }
    }

    pub fn convert_between_ticks(&self, target: &Self, ticks: i64, unit: TimeUnit) -> Option<i64> {
        if self == target && self.fixed_offset_secs().is_some() {
            return Some(ticks);
        }
        let (local_us, sub_ns) = match unit {
            TimeUnit::Nanosecond => (
                i128::from(ticks.div_euclid(NANOS_PER_MICRO)),
                i128::from(ticks.rem_euclid(NANOS_PER_MICRO)),
            ),
            _ => (
                i128::from(ticks) * i128::from(MICROS_PER_SECOND / ticks_per_second(unit)),
                0i128,
            ),
        };
        let utc_us = self.local_to_utc_micros_wide_i128(local_us, None, false)?;
        let target_off =
            target.offset_secs_at_utc_secs_i128(utc_us.div_euclid(i128::from(MICROS_PER_SECOND)));
        let target_us =
            utc_us.checked_add(i128::from(target_off) * i128::from(MICROS_PER_SECOND))?;
        let out = match unit {
            TimeUnit::Second => target_us.div_euclid(i128::from(MICROS_PER_SECOND)),
            TimeUnit::Millisecond => target_us.div_euclid(i128::from(MICROS_PER_MILLI)),
            TimeUnit::Microsecond => target_us,
            TimeUnit::Nanosecond => target_us
                .checked_mul(i128::from(NANOS_PER_MICRO))?
                .checked_add(sub_ns)?,
        };
        i64::try_from(out).ok()
    }

    #[inline]
    pub fn is_offset_stable_36h(&self, utc_micros: i64) -> bool {
        if self.is_fixed_offset() {
            return true;
        }
        let pad = 36 * 3_600 * MICROS_PER_SECOND;
        let span = self.utc_span_at_micros(utc_micros);
        span.contains(utc_micros.saturating_sub(pad))
            && span.contains(utc_micros.saturating_add(pad))
    }

    #[inline]
    pub fn days_to_utc_micros(&self, days: i32) -> Option<i64> {
        if self.is_fixed_zero_offset() {
            return i64::from(days).checked_mul(MICROS_PER_DAY);
        }
        self.local_to_utc_micros_i128_with_options(
            i128::from(days) * i128::from(MICROS_PER_DAY),
            None,
            true,
        )
    }

    #[inline]
    pub fn days_to_utc_ticks(&self, days: i32, unit: TimeUnit) -> Option<i64> {
        match unit {
            TimeUnit::Microsecond => self.days_to_utc_micros(days),
            TimeUnit::Nanosecond => self.days_to_utc_micros(days)?.checked_mul(NANOS_PER_MICRO),
            TimeUnit::Millisecond => self.local_to_utc_ticks_inner(
                i64::from(days).checked_mul(MILLIS_PER_DAY)?,
                unit,
                true,
            ),
            TimeUnit::Second => self.local_to_utc_ticks_inner(
                i64::from(days).checked_mul(SECONDS_PER_DAY)?,
                unit,
                true,
            ),
        }
    }

    #[inline]
    pub fn date_utc_bounds_ticks(&self, days: i32, unit: TimeUnit) -> Option<(i64, i64)> {
        Some((
            self.days_to_utc_ticks(days, unit)?,
            self.days_to_utc_ticks(days.checked_add(1)?, unit)?,
        ))
    }

    #[inline]
    fn local_days_from_offset(utc_ticks: i64, unit: TimeUnit, offset_secs: i32) -> Option<i32> {
        i32::try_from(
            (i128::from(utc_ticks) + offset_ticks_i128(offset_secs, unit))
                .div_euclid(i128::from(ticks_per_day(unit))),
        )
        .ok()
    }

    #[inline]
    pub fn utc_ticks_to_days(&self, utc_ticks: i64, unit: TimeUnit) -> Option<i32> {
        Self::local_days_from_offset(
            utc_ticks,
            unit,
            self.offset_secs_at_utc_ticks(utc_ticks, unit),
        )
    }

    #[inline]
    pub fn utc_ticks_to_days_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        cached_span: &mut Option<UtcSpan>,
    ) -> Option<i32> {
        Self::local_days_from_offset(
            utc_ticks,
            unit,
            self.offset_secs_at_utc_ticks_with_span(utc_ticks, unit, cached_span),
        )
    }

    #[inline]
    pub fn current_date_days(&self, now_utc_micros: i64) -> Option<i32> {
        self.utc_ticks_to_days(now_utc_micros, TimeUnit::Microsecond)
    }

    #[inline]
    pub fn add_interval_ticks(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        months: impl Into<i64>,
        days: i64,
        sub_day_nanos: i128,
    ) -> Option<i64> {
        let mut no_cache = None;
        self.add_interval_ticks_with_span(
            utc_ticks,
            unit,
            months.into(),
            days,
            sub_day_nanos,
            &mut no_cache,
        )
    }

    pub fn add_interval_ticks_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        months: impl Into<i64>,
        days: i64,
        sub_day_nanos: i128,
        cached_span: &mut Option<UtcSpan>,
    ) -> Option<i64> {
        let months = months.into();
        let ns_per_tick = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
        let base_utc_nanos = if months == 0 && days == 0 {
            i128::from(utc_ticks) * ns_per_tick
        } else if let Some(fast) = (months == 0).then_some(()).and_then(|()| {
            let u_us = ticks_to_micros_i64(utc_ticks, unit)?;
            let sub_ns = if unit == TimeUnit::Nanosecond {
                i128::from(utc_ticks.rem_euclid(NANOS_PER_MICRO))
            } else {
                0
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
                i128::from(u_us)
                    .checked_add(i128::from(days).checked_mul(i128::from(MICROS_PER_DAY))?)?,
            )
            .ok()?;
            span.contains(cand_us)
                .then(|| i128::from(cand_us) * i128::from(NANOS_PER_MICRO) + sub_ns)
        }) {
            fast
        } else {
            let (mut civil, mut prev_off) = self
                .utc_to_local_civil_and_offset_with_span(utc_ticks, unit, cached_span)
                .ok()?;
            if months != 0 {
                let (my, mm, md) = add_months_civil(civil.year, civil.month, civil.day, months)?;
                let mut applied_mid = false;
                if days != 0 {
                    let mid_sub_ns = civil.nanosecond % 1_000;
                    if let Some(mid_local) = civil_to_micros_i128(
                        my,
                        mm,
                        md,
                        civil.hour,
                        civil.minute,
                        civil.second,
                        civil.nanosecond / 1_000,
                    ) && let Some(mid_utc) =
                        self.local_to_utc_micros_wide_i128(mid_local, Some(prev_off), false)
                        && let Ok(mid_i64) = i64::try_from(mid_utc)
                        && let Ok((mut mid_civil, mid_off)) = self
                            .utc_to_local_civil_and_offset_with_span(
                                mid_i64,
                                TimeUnit::Microsecond,
                                cached_span,
                            )
                    {
                        mid_civil.nanosecond =
                            mid_civil.nanosecond - (mid_civil.nanosecond % 1_000) + mid_sub_ns;
                        (civil, prev_off, applied_mid) = (mid_civil, mid_off, true);
                    }
                }
                if !applied_mid {
                    (civil.year, civil.month, civil.day) = (my, mm, md);
                }
            }
            let (ny, nm, nd) = if days != 0 {
                civil_from_days_i128(
                    days_from_civil_i128(civil.year, civil.month, civil.day)?
                        .checked_add(i128::from(days))?,
                )?
            } else {
                (civil.year, civil.month, civil.day)
            };
            let new_local = civil_to_micros_i128(
                ny,
                nm,
                nd,
                civil.hour,
                civil.minute,
                civil.second,
                civil.nanosecond / 1_000,
            )?;
            let new_utc = match unit {
                TimeUnit::Second | TimeUnit::Millisecond => {
                    self.local_to_utc_micros_wide_i128(new_local, Some(prev_off), false)?
                }
                TimeUnit::Microsecond | TimeUnit::Nanosecond => i128::from(
                    self.local_to_utc_micros_i128_with_options(new_local, Some(prev_off), false)?,
                ),
            };
            new_utc
                .checked_mul(i128::from(NANOS_PER_MICRO))?
                .checked_add(i128::from(civil.nanosecond % 1_000))?
        };
        i64::try_from(
            base_utc_nanos
                .checked_add(sub_day_nanos)?
                .div_euclid(ns_per_tick),
        )
        .ok()
    }

    fn local_safe_span_around(&self, utc_micros: i64, local_micros: i64) -> Option<LocalSafeSpan> {
        let utc_span = self.utc_span_at_micros(utc_micros);
        let off = utc_span.offset_secs;
        let (prev_off, next_off) = match *self {
            Self::FixedOffset(s) => (s, s),
            Self::Iana(tz)
                if utc_micros < UTC_2100_01_01_MICROS
                    || !iana_spans(tz).has_recurring_dst_after_2099 =>
            {
                let spans = iana_spans(tz);
                let (idx, _, _, _) =
                    lookup_iana_span_in_frame(spans, utc_micros.div_euclid(MICROS_PER_SECOND));
                let prev = idx
                    .checked_sub(1)
                    .and_then(|i| spans.transitions.get(i))
                    .map_or(off, |&(_, o)| o);
                let next = spans.transitions.get(idx + 1).map_or(off, |&(_, o)| o);
                (prev, next)
            }
            _ => (
                utc_span
                    .start_utc_micros
                    .checked_sub(1)
                    .map_or(off, |u| self.offset_secs_at_utc_micros(u)),
                utc_span
                    .end_utc_micros_inclusive
                    .checked_add(1)
                    .map_or(off, |u| self.offset_secs_at_utc_micros(u)),
            ),
        };
        let off_us = i64::from(off) * MICROS_PER_SECOND;
        let safe_start = utc_span
            .start_utc_micros
            .saturating_add(i64::from(prev_off.max(off)) * MICROS_PER_SECOND)
            .max(if off_us > 0 {
                i64::MIN.saturating_add(off_us)
            } else {
                i64::MIN
            });
        let safe_end = utc_span
            .end_utc_micros_inclusive
            .saturating_add(i64::from(off.min(next_off)) * MICROS_PER_SECOND)
            .min(if off_us < 0 {
                i64::MAX.saturating_add(off_us)
            } else {
                i64::MAX
            });
        (safe_start <= safe_end && safe_start <= local_micros && local_micros <= safe_end)
            .then_some(LocalSafeSpan {
                start_local_micros: safe_start,
                end_local_micros_inclusive: safe_end,
                offset_secs: off,
            })
    }

    fn map_timestamp_array<T: ArrowTimestampType>(
        array: &PrimitiveArray<T>,
        null_on_overflow: bool,
        err_detail: &str,
        f: impl Fn(i64) -> Option<i64>,
    ) -> CommonResult<PrimitiveArray<T>> {
        if array.is_empty() || array.null_count() == array.len() {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        if null_on_overflow {
            Ok(array.unary_opt::<_, T>(f))
        } else {
            array.try_unary::<_, T, _>(|v| f(v).ok_or_else(|| datetime_overflow_err(err_detail)))
        }
    }

    pub fn utc_to_local_ticks_array<T: ArrowTimestampType>(
        &self,
        array: &PrimitiveArray<T>,
        null_on_overflow: bool,
    ) -> CommonResult<PrimitiveArray<T>> {
        if let Some(fixed_secs) = self.fixed_offset_secs() {
            if fixed_secs == 0 {
                return Ok(PrimitiveArray::<T>::new(
                    array.values().clone(),
                    array.nulls().cloned(),
                ));
            }
            let off = offset_ticks_i64(fixed_secs, T::UNIT);
            return Self::map_timestamp_array(
                array,
                null_on_overflow,
                "timestamp local conversion",
                |v| v.checked_add(off),
            );
        }
        let cache = Cell::new(None::<UtcSpan>);
        Self::map_timestamp_array(array, null_on_overflow, "timestamp local conversion", |v| {
            let mut span = cache.get();
            let off = self.offset_secs_at_utc_ticks_with_span(v, T::UNIT, &mut span);
            cache.set(span);
            v.checked_add(offset_ticks_i64(off, T::UNIT))
        })
    }

    pub fn local_to_utc_ticks_array<T: ArrowTimestampType>(
        &self,
        array: &PrimitiveArray<T>,
        null_on_overflow: bool,
    ) -> CommonResult<PrimitiveArray<T>> {
        if let Some(fixed_secs) = self.fixed_offset_secs() {
            if fixed_secs == 0 {
                return Ok(PrimitiveArray::<T>::new(
                    array.values().clone(),
                    array.nulls().cloned(),
                ));
            }
            let off = offset_ticks_i64(fixed_secs, T::UNIT);
            return Self::map_timestamp_array(
                array,
                null_on_overflow,
                "timestamp UTC conversion",
                |v| v.checked_sub(off),
            );
        }
        let cache = Cell::new(None::<LocalSafeSpan>);
        Self::map_timestamp_array(array, null_on_overflow, "timestamp UTC conversion", |v| {
            if let Some(us) = ticks_to_micros_i64(v, T::UNIT) {
                if let Some(span) = cache.get()
                    && span.start_local_micros <= us
                    && us <= span.end_local_micros_inclusive
                {
                    return v.checked_sub(offset_ticks_i64(span.offset_secs, T::UNIT));
                }
                let utc = self.local_to_utc_ticks(v, T::UNIT)?;
                if let Some(utc_us) = ticks_to_micros_i64(utc, T::UNIT)
                    && let Some(span) = self.local_safe_span_around(utc_us, us)
                {
                    cache.set(Some(span));
                }
                Some(utc)
            } else {
                self.local_to_utc_ticks(v, T::UNIT)
            }
        })
    }
}
