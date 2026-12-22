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
    IntervalDelta, MICROS_PER_DAY, MICROS_PER_MILLI, MICROS_PER_SECOND, MILLIS_PER_DAY,
    NANOS_PER_MICRO, NANOS_PER_SECOND, SECONDS_PER_DAY, WideCivilDateTime, add_months_civil,
    civil_from_days, civil_from_days_i128, civil_to_micros_i64, civil_to_micros_i128,
    days_from_civil, days_from_civil_i128, is_leap_year, iso_weekday_zero_monday,
    last_sunday_of_month, split_ticks_i128_to_civil, split_ticks_to_civil, ticks_per_day,
    ticks_per_second,
};
use crate::error::{CommonError, CommonResult};

/// Maximum magnitude of a `java.time.ZoneOffset` (`±18:00:00`).
pub const MAX_ZONE_OFFSET_SECS: i32 = 18 * 3_600;

/// IANA backward aliases present in `chrono-tz` that OpenJDK 17 excludes from
/// `ZoneId.getAvailableZoneIds()` (rejected by `'VV'`).
pub const EXCLUDED_IANA_REGION_IDS: [&str; 6] = ["EST", "MST", "HST", "ROC", "GMT+0", "GMT-0"];

/// All 13 `SystemV/*` zones supported by OpenJDK 17 (`make/data/tzdata/systemv`).
pub const SYSTEMV_ZONES: [(&str, SparkTimeZone); 13] = [
    ("SystemV/AST4", SparkTimeZone::FixedOffset(-4 * 3_600)),
    ("SystemV/EST5", SparkTimeZone::FixedOffset(-5 * 3_600)),
    ("SystemV/CST6", SparkTimeZone::FixedOffset(-6 * 3_600)),
    ("SystemV/MST7", SparkTimeZone::FixedOffset(-7 * 3_600)),
    ("SystemV/PST8", SparkTimeZone::FixedOffset(-8 * 3_600)),
    ("SystemV/YST9", SparkTimeZone::FixedOffset(-9 * 3_600)),
    ("SystemV/HST10", SparkTimeZone::FixedOffset(-10 * 3_600)),
    ("SystemV/AST4ADT", SparkTimeZone::SystemV(-4 * 3_600)),
    ("SystemV/EST5EDT", SparkTimeZone::SystemV(-5 * 3_600)),
    ("SystemV/CST6CDT", SparkTimeZone::SystemV(-6 * 3_600)),
    ("SystemV/MST7MDT", SparkTimeZone::SystemV(-7 * 3_600)),
    ("SystemV/PST8PDT", SparkTimeZone::SystemV(-8 * 3_600)),
    ("SystemV/YST9YDT", SparkTimeZone::SystemV(-9 * 3_600)),
];

const UTC_1800_01_01_SECS: i64 = -5_364_662_400;
const UTC_1800_01_01_MICROS: i64 = UTC_1800_01_01_SECS * MICROS_PER_SECOND;
const UTC_2099_01_01_SECS: i64 = 4_070_908_800;
const UTC_2100_01_01_SECS: i64 = 4_102_444_800;
const UTC_2100_01_01_MICROS: i64 = UTC_2100_01_01_SECS * MICROS_PER_SECOND;
const EIRE_NEGATIVE_DST_START_SECS: i64 = -37_242_000;
const MOROCCO_NEGATIVE_DST_START_SECS: i64 = 1_540_692_000;
const NAMIBIA_NEGATIVE_DST_START_SECS: i64 = 637_970_400;
/// Provably exact probe stride across all 597 `chrono-tz 0.10.4` zones (minimum transition gap
/// including `dst_offset`-only transitions is 6.917 days in `America/Cambridge_Bay`).
const PROBE_STRIDE_SECS: i64 = 6 * SECONDS_PER_DAY;
const CUT_NEIGHBORHOOD_MICROS: i64 = 36 * 3_600 * MICROS_PER_SECOND;

/// Exact UTC epoch seconds for Jan 1 of each decade from `1800` through `2100` (30 ten-year chunks).
const CHUNK_COUNT: usize = 30;
const CHUNK_BOUNDS_SECS: [i64; CHUNK_COUNT + 1] = [
    -5_364_662_400, // 1800
    -5_049_129_600, // 1810
    -4_733_596_800, // 1820
    -4_417_977_600, // 1830
    -4_102_444_800, // 1840
    -3_786_825_600, // 1850
    -3_471_292_800, // 1860
    -3_155_673_600, // 1870
    -2_840_140_800, // 1880
    -2_524_521_600, // 1890
    -2_208_988_800, // 1900
    -1_893_456_000, // 1910
    -1_577_923_200, // 1920
    -1_262_304_000, // 1930
    -946_771_200,   // 1940
    -631_152_000,   // 1950
    -315_619_200,   // 1960
    0,              // 1970
    315_532_800,    // 1980
    631_152_000,    // 1990
    946_684_800,    // 2000
    1_262_304_000,  // 2010
    1_577_836_800,  // 2020
    1_893_456_000,  // 2030
    2_208_988_800,  // 2040
    2_524_608_000,  // 2050
    2_840_140_800,  // 2060
    3_155_760_000,  // 2070
    3_471_292_800,  // 2080
    3_786_912_000,  // 2090
    4_102_444_800,  // 2100
];

// Exact 14 Gregorian calendar representative years in 2072..=2099 indexed by Jan-1 weekday (Mon=0..Sun=6).
const REP_NON_LEAP_YEAR: [i64; 7] = [2091, 2097, 2098, 2099, 2094, 2095, 2090];
const REP_LEAP_YEAR: [i64; 7] = [2080, 2092, 2076, 2088, 2072, 2084, 2096];

type TransitionPoint = (i64, i32, bool);

struct IanaSpans {
    /// Lazily scanned 10-year chunks (`[CHUNK_BOUNDS_SECS[c], CHUNK_BOUNDS_SECS[c + 1])`).
    /// Each entry is `(utc_start_secs, offset_secs, is_dst)` starting at `CHUNK_BOUNDS_SECS[c]`.
    chunks: [OnceLock<Box<[TransitionPoint]>>; CHUNK_COUNT],
    lmt_offset_secs: OnceLock<i32>,
    final_state: OnceLock<(i32, bool)>,
    has_recurring_dst_after_2099: OnceLock<bool>,
}

impl IanaSpans {
    const fn new() -> Self {
        Self {
            chunks: [const { OnceLock::new() }; CHUNK_COUNT],
            lmt_offset_secs: OnceLock::new(),
            final_state: OnceLock::new(),
            has_recurring_dst_after_2099: OnceLock::new(),
        }
    }

    #[inline]
    fn lmt_offset_secs(&self, tz: chrono_tz::Tz) -> i32 {
        *self
            .lmt_offset_secs
            .get_or_init(|| offset_and_dst_in_frame(tz, UTC_1800_01_01_SECS).0)
    }

    #[inline]
    fn final_state(&self, tz: chrono_tz::Tz) -> (i32, bool) {
        *self
            .final_state
            .get_or_init(|| offset_and_dst_in_frame(tz, UTC_2100_01_01_SECS))
    }

    #[inline]
    fn chunk(&self, tz: chrono_tz::Tz, chunk_idx: usize) -> &[(i64, i32, bool)] {
        match (
            self.chunks.get(chunk_idx),
            CHUNK_BOUNDS_SECS.get(chunk_idx),
            CHUNK_BOUNDS_SECS.get(chunk_idx + 1),
        ) {
            (Some(slot), Some(&lo), Some(&hi)) => {
                slot.get_or_init(|| scan_chunk(tz, lo, hi)).as_ref()
            }
            _ => &[],
        }
    }

    fn has_recurring_dst_after_2099(&self, tz: chrono_tz::Tz) -> bool {
        *self.has_recurring_dst_after_2099.get_or_init(|| {
            if let Some(entries) = self.chunks.get(CHUNK_COUNT - 1).and_then(OnceLock::get) {
                return entries.windows(2).any(|w| match (w.first(), w.get(1)) {
                    (Some(&(_, o0, _)), Some(&(t1, o1, _))) => {
                        t1 >= UTC_2099_01_01_SECS && o1 != o0
                    }
                    _ => false,
                });
            }
            let base = offset_secs_in_frame(tz, UTC_2099_01_01_SECS - 1);
            let limit = UTC_2100_01_01_SECS - 1;
            let mut t = UTC_2099_01_01_SECS;
            loop {
                if offset_secs_in_frame(tz, t) != base {
                    return true;
                }
                if t >= limit {
                    return false;
                }
                t = t.saturating_add(PROBE_STRIDE_SECS).min(limit);
            }
        })
    }
}

static IANA_SPANS: [IanaSpans; chrono_tz::TZ_VARIANTS.len()] =
    [const { IanaSpans::new() }; chrono_tz::TZ_VARIANTS.len()];

/// Closed `[start_utc_micros, end_utc_micros_inclusive]` UTC microsecond span with constant
/// `(offset_secs, is_dst)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtcSpan {
    pub start_utc_micros: i64,
    pub end_utc_micros_inclusive: i64,
    pub offset_secs: i32,
    pub is_dst: bool,
}

const _: () = assert!(std::mem::size_of::<UtcSpan>() == 24);

impl UtcSpan {
    #[inline]
    pub const fn contains(self, utc_micros: i64) -> bool {
        self.start_utc_micros <= utc_micros && utc_micros <= self.end_utc_micros_inclusive
    }
}

/// Closed `[start_local_micros, end_local_micros_inclusive]` local microsecond span where
/// `local -> utc` is bijective and constant (`utc = local - offset_secs * 1_000_000`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalSafeSpan {
    pub start_local_micros: i64,
    pub end_local_micros_inclusive: i64,
    pub offset_secs: i32,
}

impl LocalSafeSpan {
    #[inline]
    pub const fn contains(self, local_micros: i64) -> bool {
        self.start_local_micros <= local_micros && local_micros <= self.end_local_micros_inclusive
    }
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

/// Iterates all `(iana_name, SparkTimeZone)` pairs from `chrono-tz`.
#[inline]
pub fn iana_zone_names() -> impl ExactSizeIterator<Item = (&'static str, SparkTimeZone)> {
    chrono_tz::TZ_VARIANTS
        .iter()
        .copied()
        .map(|tz| (tz.name(), SparkTimeZone::Iana(tz)))
}

/// Parses an IANA region ID excluding OpenJDK 17's [`EXCLUDED_IANA_REGION_IDS`].
#[inline]
pub fn parse_iana_region(id: &str) -> Option<SparkTimeZone> {
    if EXCLUDED_IANA_REGION_IDS.contains(&id) {
        return None;
    }
    id.parse::<chrono_tz::Tz>().ok().map(SparkTimeZone::Iana)
}

/// Returns the IANA zone name when `tz` is an [`SparkTimeZone::Iana`] variant.
#[inline]
pub fn iana_name(tz: &SparkTimeZone) -> Option<&'static str> {
    match *tz {
        SparkTimeZone::Iana(z) => Some(z.name()),
        _ => None,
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
    use SparkTimeZone::{FixedOffset as Fixed, Iana};
    use chrono_tz::Tz;
    if id.starts_with("SystemV/") {
        return SYSTEMV_ZONES
            .iter()
            .find(|&&(name, _)| name == id)
            .map(|&(_, tz)| tz);
    }
    match id {
        "EST" => Some(Fixed(-5 * 3_600)),
        "MST" => Some(Fixed(-7 * 3_600)),
        "HST" => Some(Fixed(-10 * 3_600)),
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
fn tz_offset_at_frame_secs(tz: chrono_tz::Tz, frame_secs: i64) -> Option<chrono_tz::TzOffset> {
    let clamped = frame_secs.clamp(UTC_1800_01_01_SECS, UTC_2100_01_01_SECS);
    let dt = DateTime::from_timestamp(clamped, 0)?.naive_utc();
    Some(tz.offset_from_utc_datetime(&dt))
}

/// Evaluates total UTC offset and OpenJDK-17 rearguard `is_dst` at `frame_secs` inside `[1800, 2100]`.
///
/// `chrono-tz` compiles vanguard tzdata where 3 rules (`Eire`, `Morocco`, `Namibia`) encode
/// negative DST (`SAVE = -1:00`), whereas OpenJDK 17 uses rearguard positive DST.
#[inline]
fn offset_and_dst_in_frame(tz: chrono_tz::Tz, frame_secs: i64) -> (i32, bool) {
    let Some(off) = tz_offset_at_frame_secs(tz, frame_secs) else {
        return (0, false);
    };
    let total = off.fix().local_minus_utc();
    let dst_secs = off.dst_offset().num_seconds();
    let is_dst = if dst_secs > 0 {
        true
    } else if dst_secs < 0 {
        false
    } else {
        match tz {
            chrono_tz::Tz::Europe__Dublin | chrono_tz::Tz::Eire => {
                frame_secs >= EIRE_NEGATIVE_DST_START_SECS
            }
            chrono_tz::Tz::Africa__Casablanca | chrono_tz::Tz::Africa__El_Aaiun => {
                frame_secs >= MOROCCO_NEGATIVE_DST_START_SECS
            }
            chrono_tz::Tz::Africa__Windhoek => frame_secs >= NAMIBIA_NEGATIVE_DST_START_SECS,
            _ => false,
        }
    };
    (total, is_dst)
}

#[inline]
fn offset_secs_in_frame(tz: chrono_tz::Tz, frame_secs: i64) -> i32 {
    tz_offset_at_frame_secs(tz, frame_secs).map_or(0, |off| off.fix().local_minus_utc())
}

fn scan_chunk(tz: chrono_tz::Tz, chunk_lo: i64, chunk_hi: i64) -> Box<[(i64, i32, bool)]> {
    let mut cur = offset_and_dst_in_frame(tz, chunk_lo);
    let mut transitions = vec![(chunk_lo, cur.0, cur.1)];
    let limit = chunk_hi - 1;
    let mut prev = chunk_lo;
    while prev < limit {
        let next = prev.saturating_add(PROBE_STRIDE_SECS).min(limit);
        if offset_and_dst_in_frame(tz, next) != cur {
            let (mut lo, mut hi) = (prev, next);
            while lo + 1 < hi {
                let mid = lo + (hi - lo) / 2;
                if offset_and_dst_in_frame(tz, mid) == cur {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            cur = offset_and_dst_in_frame(tz, hi);
            transitions.push((hi, cur.0, cur.1));
            prev = hi;
        } else {
            prev = next;
        }
    }
    transitions.into_boxed_slice()
}

#[inline]
fn iana_spans(tz: chrono_tz::Tz) -> &'static IanaSpans {
    match IANA_SPANS.get(tz as usize) {
        Some(slot) => slot,
        None => {
            static FALLBACK: IanaSpans = IanaSpans::new();
            &FALLBACK
        }
    }
}

#[inline]
fn chunk_index_for_frame_secs(utc_secs: i64) -> usize {
    CHUNK_BOUNDS_SECS
        .partition_point(|&b| b <= utc_secs)
        .saturating_sub(1)
        .min(CHUNK_COUNT - 1)
}

/// Looks up `utc_secs` inside `[1800, 2100)`, returning
/// `(begin_secs, end_secs_exclusive, offset_secs, is_dst, prev_offset_in_chunk, next_offset_in_chunk)`.
#[inline]
fn lookup_iana_chunk_span(
    tz: chrono_tz::Tz,
    spans: &IanaSpans,
    utc_secs: i64,
) -> (i64, i64, i32, bool, Option<i32>, Option<i32>) {
    let c = chunk_index_for_frame_secs(utc_secs);
    let entries = spans.chunk(tz, c);
    let chunk_lo = CHUNK_BOUNDS_SECS
        .get(c)
        .copied()
        .unwrap_or(UTC_1800_01_01_SECS);
    let chunk_hi = CHUNK_BOUNDS_SECS
        .get(c + 1)
        .copied()
        .unwrap_or(UTC_2100_01_01_SECS);
    let idx = entries
        .partition_point(|&(t, _, _)| t <= utc_secs)
        .saturating_sub(1);
    let (begin, off, is_dst) = entries.get(idx).copied().unwrap_or((chunk_lo, 0, false));
    let prev_off = idx
        .checked_sub(1)
        .and_then(|i| entries.get(i))
        .map(|&(_, o, _)| o);
    let (end, next_off) = match entries.get(idx + 1) {
        Some(&(t, o, _)) => (t, Some(o)),
        None => (chunk_hi, None),
    };
    (begin, end, off, is_dst, prev_off, next_off)
}

#[inline]
fn fold_post_2099_secs(tz: chrono_tz::Tz, secs: i128) -> Option<(i64, i128, i64)> {
    let (year, _, _) = civil_from_days_i128(secs.div_euclid(86_400))?;
    let jan1 = days_from_civil_i128(year, 1, 1)?;
    let wd = usize::from(iso_weekday_zero_monday(jan1.rem_euclid(7) as i64));
    let delta_days = if is_leap_year(year) {
        if matches!(tz, chrono_tz::Tz::Asia__Gaza | chrono_tz::Tz::Asia__Hebron) {
            // `Asia/Gaza` and `Asia/Hebron` still have 4 Ramadan transitions/year in 2072..=2086.
            // From 2087 onward both transitions are Gregorian (`Sat >= Mar 24` / `Sat >= Oct 24`,
            // strictly after Feb 29), so aligning Mar 1..Dec 31 with `REP_NON_LEAP_YEAR[(wd + 1) % 7]`
            // (all in 2090..=2099) maps the entire leap year `[Jan 1, Dec 31]` onto
            // `[rep_year - 1 Dec 31, rep_year Dec 31]` with exact DST rules forever.
            let &rep_year = REP_NON_LEAP_YEAR.get((wd + 1) % 7)?;
            days_from_civil_i128(year, 3, 1)? - days_from_civil_i128(rep_year, 3, 1)?
        } else {
            let &rep_year = REP_LEAP_YEAR.get(wd)?;
            jan1 - days_from_civil_i128(rep_year, 1, 1)?
        }
    } else {
        let &rep_year = REP_NON_LEAP_YEAR.get(wd)?;
        jan1 - days_from_civil_i128(rep_year, 1, 1)?
    };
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
        if iana_spans(tz).has_recurring_dst_after_2099(tz)
            && let Some((folded, _, _)) = fold_post_2099_secs(tz, utc_secs)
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

#[derive(Clone, Copy)]
enum ResolvedTz {
    Fixed(i32),
    SystemV(i32),
    Iana(chrono_tz::Tz),
}

impl SparkTimeZone {
    #[inline]
    const fn resolve(self) -> ResolvedTz {
        if let Some(secs) = self.fixed_offset_secs() {
            ResolvedTz::Fixed(secs)
        } else {
            match self {
                Self::FixedOffset(secs) => ResolvedTz::Fixed(secs),
                Self::SystemV(std_secs) => ResolvedTz::SystemV(std_secs),
                Self::Iana(tz) => ResolvedTz::Iana(tz),
            }
        }
    }

    pub const UTC: Self = Self::FixedOffset(0);
    pub const EXCLUDED_IANA_REGION_IDS: [&'static str; 6] = EXCLUDED_IANA_REGION_IDS;
    pub const SYSTEMV_ZONES: [(&'static str, SparkTimeZone); 13] = SYSTEMV_ZONES;

    #[inline]
    pub fn iana_zone_names() -> impl ExactSizeIterator<Item = (&'static str, SparkTimeZone)> {
        iana_zone_names()
    }

    #[inline]
    pub fn parse_iana_region(id: &str) -> Option<SparkTimeZone> {
        parse_iana_region(id)
    }

    #[inline]
    pub fn iana_name(&self) -> Option<&'static str> {
        iana_name(self)
    }

    /// Parses a Spark time zone identifier using exact `SparkDateTimeUtils.getZoneId` rules.
    pub fn parse(id: &str) -> CommonResult<Self> {
        if id.is_empty() || id == "ROC" {
            return Err(invalid_timezone_err(id));
        }
        if id == "Z" {
            return Ok(Self::UTC);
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
                    return Ok(Self::UTC);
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
        self.fixed_offset_secs().is_some()
    }

    #[inline]
    pub const fn is_fixed_zero_offset(&self) -> bool {
        matches!(self.fixed_offset_secs(), Some(0))
    }

    /// O(1) constant UTC offset covering `FixedOffset` and all 44 zero-transition `Etc/*` +
    /// UTC/GMT aliases in `chrono-tz` (POSIX `Etc/GMT+N` has offset `-N * 3600`).
    #[inline]
    pub const fn fixed_offset_secs(&self) -> Option<i32> {
        use chrono_tz::Tz;
        match *self {
            Self::FixedOffset(secs) => Some(secs),
            Self::Iana(tz) => match tz {
                Tz::UTC
                | Tz::UCT
                | Tz::Universal
                | Tz::Zulu
                | Tz::GMT
                | Tz::GMT0
                | Tz::GMTPlus0
                | Tz::GMTMinus0
                | Tz::Greenwich
                | Tz::Etc__UTC
                | Tz::Etc__UCT
                | Tz::Etc__Universal
                | Tz::Etc__Zulu
                | Tz::Etc__GMT
                | Tz::Etc__GMT0
                | Tz::Etc__GMTPlus0
                | Tz::Etc__GMTMinus0
                | Tz::Etc__Greenwich => Some(0),
                Tz::Etc__GMTPlus1 => Some(-3_600),
                Tz::Etc__GMTPlus2 => Some(-2 * 3_600),
                Tz::Etc__GMTPlus3 => Some(-3 * 3_600),
                Tz::Etc__GMTPlus4 => Some(-4 * 3_600),
                Tz::Etc__GMTPlus5 => Some(-5 * 3_600),
                Tz::Etc__GMTPlus6 => Some(-6 * 3_600),
                Tz::Etc__GMTPlus7 => Some(-7 * 3_600),
                Tz::Etc__GMTPlus8 => Some(-8 * 3_600),
                Tz::Etc__GMTPlus9 => Some(-9 * 3_600),
                Tz::Etc__GMTPlus10 => Some(-10 * 3_600),
                Tz::Etc__GMTPlus11 => Some(-11 * 3_600),
                Tz::Etc__GMTPlus12 => Some(-12 * 3_600),
                Tz::Etc__GMTMinus1 => Some(3_600),
                Tz::Etc__GMTMinus2 => Some(2 * 3_600),
                Tz::Etc__GMTMinus3 => Some(3 * 3_600),
                Tz::Etc__GMTMinus4 => Some(4 * 3_600),
                Tz::Etc__GMTMinus5 => Some(5 * 3_600),
                Tz::Etc__GMTMinus6 => Some(6 * 3_600),
                Tz::Etc__GMTMinus7 => Some(7 * 3_600),
                Tz::Etc__GMTMinus8 => Some(8 * 3_600),
                Tz::Etc__GMTMinus9 => Some(9 * 3_600),
                Tz::Etc__GMTMinus10 => Some(10 * 3_600),
                Tz::Etc__GMTMinus11 => Some(11 * 3_600),
                Tz::Etc__GMTMinus12 => Some(12 * 3_600),
                Tz::Etc__GMTMinus13 => Some(13 * 3_600),
                Tz::Etc__GMTMinus14 => Some(14 * 3_600),
                _ => None,
            },
            Self::SystemV(_) => None,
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

    /// Returns a constant-`(offset_secs, is_dst)` [`UtcSpan`] containing `utc_micros`.
    #[inline]
    pub fn utc_span_at_micros(&self, utc_micros: i64) -> UtcSpan {
        match self.resolve() {
            ResolvedTz::Fixed(secs) => UtcSpan {
                start_utc_micros: i64::MIN,
                end_utc_micros_inclusive: i64::MAX,
                offset_secs: secs,
                is_dst: false,
            },
            ResolvedTz::SystemV(std_secs) => {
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
                    is_dst: off != std_secs,
                }
            }
            ResolvedTz::Iana(tz) => {
                let spans = iana_spans(tz);
                if utc_micros < UTC_1800_01_01_MICROS {
                    return UtcSpan {
                        start_utc_micros: i64::MIN,
                        end_utc_micros_inclusive: UTC_1800_01_01_MICROS - 1,
                        offset_secs: spans.lmt_offset_secs(tz),
                        is_dst: false,
                    };
                }
                if utc_micros >= UTC_2100_01_01_MICROS {
                    if !spans.has_recurring_dst_after_2099(tz) {
                        let (off, is_dst) = spans.final_state(tz);
                        return UtcSpan {
                            start_utc_micros: UTC_2100_01_01_MICROS,
                            end_utc_micros_inclusive: i64::MAX,
                            offset_secs: off,
                            is_dst,
                        };
                    }
                    let utc_secs = i128::from(utc_micros.div_euclid(MICROS_PER_SECOND));
                    if let Some((folded_secs, delta_days, year)) = fold_post_2099_secs(tz, utc_secs)
                    {
                        let (rep_begin, rep_end, off, is_dst, _, _) =
                            lookup_iana_chunk_span(tz, spans, folded_secs);
                        let delta_us = delta_days * i128::from(MICROS_PER_DAY);
                        let y_lo = days_from_civil_i128(year, 1, 1)
                            .and_then(|d| d.checked_mul(i128::from(MICROS_PER_DAY)))
                            .unwrap_or(i128::from(i64::MIN));
                        let y_hi = days_from_civil_i128(year + 1, 1, 1)
                            .and_then(|d| d.checked_mul(i128::from(MICROS_PER_DAY)))
                            .unwrap_or(i128::from(i64::MAX) + 1);
                        let lo_u = i128::from(rep_begin) * i128::from(MICROS_PER_SECOND) + delta_us;
                        let hi_u = i128::from(rep_end) * i128::from(MICROS_PER_SECOND) + delta_us;
                        return UtcSpan {
                            start_utc_micros: clamp_i128_to_i64(
                                lo_u.max(y_lo).max(i128::from(UTC_2100_01_01_MICROS)),
                            )
                            .min(utc_micros),
                            end_utc_micros_inclusive: clamp_i128_to_i64(hi_u.min(y_hi) - 1)
                                .max(utc_micros),
                            offset_secs: off,
                            is_dst,
                        };
                    }
                    let (off, is_dst) = spans.final_state(tz);
                    return UtcSpan {
                        start_utc_micros: utc_micros,
                        end_utc_micros_inclusive: utc_micros,
                        offset_secs: off,
                        is_dst,
                    };
                }
                let (begin, end, off, is_dst, _, _) =
                    lookup_iana_chunk_span(tz, spans, utc_micros.div_euclid(MICROS_PER_SECOND));
                UtcSpan {
                    start_utc_micros: begin.saturating_mul(MICROS_PER_SECOND),
                    end_utc_micros_inclusive: end
                        .saturating_mul(MICROS_PER_SECOND)
                        .saturating_sub(1),
                    offset_secs: off,
                    is_dst,
                }
            }
        }
    }

    #[inline]
    pub fn offset_secs_at_utc_micros(&self, utc_micros: i64) -> i32 {
        match self.resolve() {
            ResolvedTz::Fixed(secs) => secs,
            ResolvedTz::Iana(tz)
                if (UTC_1800_01_01_MICROS..UTC_2100_01_01_MICROS).contains(&utc_micros) =>
            {
                offset_secs_in_frame(tz, utc_micros.div_euclid(MICROS_PER_SECOND))
            }
            _ => self
                .offset_secs_at_utc_secs_i128(i128::from(utc_micros.div_euclid(MICROS_PER_SECOND))),
        }
    }

    /// Returns the IANA offset abbreviation at `(utc_ticks, unit)`.
    ///
    /// Note: `chrono-tz 0.10.4`'s `OffsetName::abbreviation(&self) -> Option<&str>` ties its
    /// return lifetime to `&self`, so an owned `String` is returned on this cold fallback path.
    #[inline]
    pub fn abbreviation_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> Option<String> {
        let Self::Iana(tz) = *self else {
            return None;
        };
        let frame_secs = iana_frame_secs(tz, ticks_to_secs_i128(utc_ticks, unit));
        tz_offset_at_frame_secs(tz, frame_secs)?
            .abbreviation()
            .map(str::to_string)
    }

    /// Evaluates whether OpenJDK 17 (`ZoneRules.isDaylightSavings`) considers this time zone to
    /// be in daylight saving time at `(utc_ticks, unit)`.
    #[inline]
    pub fn is_daylight_savings_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> bool {
        let utc_secs = utc_ticks.div_euclid(ticks_per_second(unit));
        match self.resolve() {
            ResolvedTz::Fixed(_) => false,
            ResolvedTz::SystemV(std_secs) => {
                systemv_offset_and_bounds(std_secs, i128::from(utc_secs)).0 != std_secs
            }
            ResolvedTz::Iana(tz) => {
                if utc_secs < UTC_1800_01_01_SECS {
                    return false;
                }
                let frame_secs = iana_frame_secs(tz, i128::from(utc_secs));
                offset_and_dst_in_frame(tz, frame_secs).1
            }
        }
    }

    fn offset_secs_at_utc_secs_i128(&self, utc_secs: i128) -> i32 {
        match self.resolve() {
            ResolvedTz::Fixed(secs) => secs,
            ResolvedTz::SystemV(std_secs) => systemv_offset_and_bounds(std_secs, utc_secs).0,
            ResolvedTz::Iana(tz) if utc_secs < i128::from(UTC_1800_01_01_SECS) => {
                iana_spans(tz).lmt_offset_secs(tz)
            }
            ResolvedTz::Iana(tz) if utc_secs >= i128::from(UTC_2100_01_01_SECS) => {
                let spans = iana_spans(tz);
                if spans.has_recurring_dst_after_2099(tz)
                    && let Some((folded, _, _)) = fold_post_2099_secs(tz, utc_secs)
                {
                    offset_secs_in_frame(tz, folded)
                } else {
                    spans.final_state(tz).0
                }
            }
            ResolvedTz::Iana(tz) => offset_secs_in_frame(tz, utc_secs as i64),
        }
    }

    #[inline]
    pub fn offset_secs_at_utc_ticks(&self, utc_ticks: i64, unit: TimeUnit) -> i32 {
        if let Some(secs) = self.fixed_offset_secs() {
            return secs;
        }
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
        if let Some(secs) = self.fixed_offset_secs() {
            return secs;
        }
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
        let civil = match utc_ticks.checked_add(offset_ticks_i64(offset_secs, unit)) {
            Some(local_i64) => split_ticks_to_civil(local_i64, unit),
            None => split_ticks_i128_to_civil(
                i128::from(utc_ticks) + offset_ticks_i128(offset_secs, unit),
                unit,
            ),
        }
        .ok_or_else(|| {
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
        match self.resolve() {
            ResolvedTz::Fixed(secs) => {
                local_micros.checked_sub(i128::from(secs) * i128::from(MICROS_PER_SECOND))
            }
            ResolvedTz::SystemV(std_secs) => {
                let off = systemv_local_offset_secs(
                    std_secs,
                    local_micros.div_euclid(i128::from(MICROS_PER_SECOND)),
                    preferred,
                );
                local_micros.checked_sub(i128::from(off) * i128::from(MICROS_PER_SECOND))
            }
            ResolvedTz::Iana(tz) => {
                let local_secs = local_micros.div_euclid(i128::from(MICROS_PER_SECOND));
                let sub_us = local_micros.rem_euclid(i128::from(MICROS_PER_SECOND)) as u32;
                let (year, _, _) = civil_from_days_i128(local_secs.div_euclid(86_400))?;
                if year < 1800 {
                    return local_micros.checked_sub(
                        i128::from(iana_spans(tz).lmt_offset_secs(tz))
                            * i128::from(MICROS_PER_SECOND),
                    );
                }
                if year >= 2100 {
                    let spans = iana_spans(tz);
                    if !spans.has_recurring_dst_after_2099(tz) {
                        return local_micros.checked_sub(
                            i128::from(spans.final_state(tz).0) * i128::from(MICROS_PER_SECOND),
                        );
                    }
                    let (folded, delta_days, _) = fold_post_2099_secs(tz, local_secs)?;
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

    /// Converts local ticks to UTC ticks using a per-batch [`LocalSafeSpan`] cache.
    #[inline]
    pub fn local_to_utc_ticks_with_span(
        &self,
        local_ticks: i64,
        unit: TimeUnit,
        cache: &mut Option<LocalSafeSpan>,
    ) -> Option<i64> {
        if let Some(fixed) = self.fixed_offset_secs() {
            return local_ticks.checked_sub(offset_ticks_i64(fixed, unit));
        }
        if let Some(local_us) = ticks_to_micros_i64(local_ticks, unit) {
            if let Some(span) = *cache
                && span.contains(local_us)
            {
                return local_ticks.checked_sub(offset_ticks_i64(span.offset_secs, unit));
            }
            let utc = self.local_to_utc_ticks(local_ticks, unit)?;
            if let Some(utc_us) = ticks_to_micros_i64(utc, unit)
                && let Some(span) = self.local_safe_span_around(utc_us, local_us)
            {
                *cache = Some(span);
            }
            Some(utc)
        } else {
            self.local_to_utc_ticks(local_ticks, unit)
        }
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

    /// Extends the `UtcSpan` containing `u_us` across adjacent chunk or `is_dst`-only boundaries
    /// as long as `offset_secs` stays constant, stopping once `[target_lo, target_hi]` is covered.
    fn offset_constant_bounds_around(
        &self,
        u_us: i64,
        target_lo: i64,
        target_hi: i64,
    ) -> (i64, i64, i32) {
        let span = self.utc_span_at_micros(u_us);
        let off = span.offset_secs;
        let mut lo = span.start_utc_micros;
        let mut hi = span.end_utc_micros_inclusive;
        for _ in 0..4 {
            if lo <= target_lo {
                break;
            }
            let Some(prev_t) = lo.checked_sub(1) else {
                break;
            };
            let prev = self.utc_span_at_micros(prev_t);
            if prev.offset_secs != off {
                break;
            }
            lo = prev.start_utc_micros;
        }
        for _ in 0..4 {
            if hi >= target_hi {
                break;
            }
            let Some(next_t) = hi.checked_add(1) else {
                break;
            };
            let next = self.utc_span_at_micros(next_t);
            if next.offset_secs != off {
                break;
            }
            hi = next.end_utc_micros_inclusive;
        }
        (lo, hi, off)
    }

    /// Returns `true` when `self`'s UTC offset is constant across checked `[utc_ticks - 36h, utc_ticks + 36h]`.
    pub fn is_offset_stable_36h(&self, utc_ticks: i64, unit: TimeUnit) -> bool {
        if self.fixed_offset_secs().is_some() {
            return true;
        }
        let Some(u_us) = ticks_to_micros_i64(utc_ticks, unit) else {
            return utc_ticks < 0;
        };
        let (Some(u_lo), Some(u_hi)) = (
            u_us.checked_sub(CUT_NEIGHBORHOOD_MICROS),
            u_us.checked_add(CUT_NEIGHBORHOOD_MICROS),
        ) else {
            return false;
        };
        let (lo, hi, _) = self.offset_constant_bounds_around(u_us, u_lo, u_hi);
        lo <= u_lo && u_hi <= hi
    }

    /// Bijective-monotone cut check for unwrapping `CAST(ntz AS TIMESTAMP_LTZ) <op> u_const` to
    /// `ntz <op> w_const`, excluding fall-back overlaps and spring-forward 2-to-1 post-gap windows.
    pub fn bijective_monotone_local_ticks(&self, u_ticks: i64, unit: TimeUnit) -> Option<i64> {
        if self.fixed_offset_secs().is_none() {
            let u_us = ticks_to_micros_i64(u_ticks, unit)?;
            let (u_lo, u_hi) = (
                u_us.checked_sub(CUT_NEIGHBORHOOD_MICROS)?,
                u_us.checked_add(CUT_NEIGHBORHOOD_MICROS)?,
            );
            let (lo, hi, off) = self.offset_constant_bounds_around(u_us, u_lo, u_hi);
            if !(lo <= u_lo && u_hi <= hi) {
                let (has_prev, has_next) = (lo > u_lo, hi < u_hi);
                if has_prev && has_next {
                    return None;
                }
                if has_prev {
                    let prev_t = lo.checked_sub(1)?;
                    let (prev_lo, _, prev_off) =
                        self.offset_constant_bounds_around(prev_t, u_lo, prev_t);
                    let delta = (i64::from(off) - i64::from(prev_off)).unsigned_abs() as i64
                        * MICROS_PER_SECOND;
                    if prev_lo > u_lo || u_us < lo.saturating_add(delta) {
                        return None;
                    }
                }
                if has_next {
                    let next_start = hi.checked_add(1)?;
                    let (_, next_hi, next_off) =
                        self.offset_constant_bounds_around(next_start, next_start, u_hi);
                    let delta = i64::from(next_off) - i64::from(off);
                    if next_hi < u_hi
                        || (delta < 0
                            && u_us >= next_start.saturating_sub((-delta) * MICROS_PER_SECOND))
                    {
                        return None;
                    }
                }
            }
        }
        let w_ticks = self.utc_to_local_ticks(u_ticks, unit)?;
        (self.local_to_utc_ticks(w_ticks, unit) == Some(u_ticks)
            && w_ticks.checked_add(1).is_some())
        .then_some(w_ticks)
    }

    #[inline]
    pub fn days_to_utc_micros(&self, days: i32) -> Option<i64> {
        if let Some(fixed) = self.fixed_offset_secs() {
            let local = i128::from(days) * i128::from(MICROS_PER_DAY);
            let utc = local - i128::from(fixed) * i128::from(MICROS_PER_SECOND);
            return i64::try_from(utc).ok();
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

    /// Converts local calendar `days` (start of day) to UTC ticks using a [`LocalSafeSpan`] cache.
    #[inline]
    pub fn days_to_utc_ticks_with_span(
        &self,
        days: i32,
        unit: TimeUnit,
        cache: &mut Option<LocalSafeSpan>,
    ) -> Option<i64> {
        let local_us = i64::from(days).checked_mul(MICROS_PER_DAY);
        if let Some(fixed) = self.fixed_offset_secs() {
            if let Some(local_us) = local_us
                && let Some(utc_us) = local_us.checked_sub(i64::from(fixed) * MICROS_PER_SECOND)
            {
                return match unit {
                    TimeUnit::Microsecond => Some(utc_us),
                    TimeUnit::Nanosecond => utc_us.checked_mul(NANOS_PER_MICRO),
                    TimeUnit::Millisecond => Some(utc_us / MICROS_PER_MILLI),
                    TimeUnit::Second => Some(utc_us / MICROS_PER_SECOND),
                };
            }
            return self.days_to_utc_ticks(days, unit);
        }
        if let Some(local_us) = local_us
            && let Some(span) = *cache
            && span.contains(local_us)
            && let Some(utc_us) =
                local_us.checked_sub(i64::from(span.offset_secs) * MICROS_PER_SECOND)
        {
            return match unit {
                TimeUnit::Microsecond => Some(utc_us),
                TimeUnit::Nanosecond => utc_us.checked_mul(NANOS_PER_MICRO),
                TimeUnit::Millisecond => Some(utc_us / MICROS_PER_MILLI),
                TimeUnit::Second => Some(utc_us / MICROS_PER_SECOND),
            };
        }
        let utc = self.days_to_utc_ticks(days, unit)?;
        if let Some(local_us) = local_us
            && let Some(utc_us) = ticks_to_micros_i64(utc, unit)
            && let Some(span) = self.local_safe_span_around(utc_us, local_us)
        {
            *cache = Some(span);
        }
        Some(utc)
    }

    /// Computes checked UTC tick bounds `[S(days), S(days + 1))` in `unit` for local calendar
    /// `days` in `self`, requiring `S(days) < S(days + 1)` and `±36h` offset-stability at both
    /// endpoints.
    #[inline]
    pub fn date_utc_bounds_ticks(&self, days: i32, unit: TimeUnit) -> Option<(i64, i64)> {
        let lower = self.days_to_utc_ticks(days, unit)?;
        let upper = self.days_to_utc_ticks(days.checked_add(1)?, unit)?;
        (lower < upper
            && self.is_offset_stable_36h(lower, unit)
            && self.is_offset_stable_36h(upper, unit))
        .then_some((lower, upper))
    }

    #[inline]
    fn local_days_from_offset(utc_ticks: i64, unit: TimeUnit, offset_secs: i32) -> Option<i32> {
        let days = match utc_ticks.checked_add(offset_ticks_i64(offset_secs, unit)) {
            Some(local_i64) => local_i64.div_euclid(ticks_per_day(unit)),
            None => i64::try_from(
                (i128::from(utc_ticks) + offset_ticks_i128(offset_secs, unit))
                    .div_euclid(i128::from(ticks_per_day(unit))),
            )
            .ok()?,
        };
        i32::try_from(days).ok()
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
        let mut no_utc = None;
        let mut no_local = None;
        self.add_interval_delta_with_spans(
            utc_ticks,
            unit,
            IntervalDelta::new(months.into(), days, sub_day_nanos),
            &mut no_utc,
            &mut no_local,
        )
    }

    #[inline]
    pub fn add_interval_ticks_with_span(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        months: impl Into<i64>,
        days: i64,
        sub_day_nanos: i128,
        cached_span: &mut Option<UtcSpan>,
    ) -> Option<i64> {
        let mut no_local = None;
        self.add_interval_delta_with_spans(
            utc_ticks,
            unit,
            IntervalDelta::new(months.into(), days, sub_day_nanos),
            cached_span,
            &mut no_local,
        )
    }

    /// Adds `delta` (`months`, `days`, `sub_day_nanos`) to `(utc_ticks, unit)` using `i64` fast
    /// paths and dual `(UtcSpan, LocalSafeSpan)` caching.
    pub fn add_interval_delta_with_spans(
        &self,
        utc_ticks: i64,
        unit: TimeUnit,
        delta: IntervalDelta,
        cached_span: &mut Option<UtcSpan>,
        cached_local_span: &mut Option<LocalSafeSpan>,
    ) -> Option<i64> {
        let IntervalDelta {
            months,
            days,
            sub_day_nanos,
        } = delta;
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
            let cand_us = u_us.checked_add(days.checked_mul(MICROS_PER_DAY)?)?;
            if self.fixed_offset_secs().is_some() {
                return Some(i128::from(cand_us) * i128::from(NANOS_PER_MICRO) + sub_ns);
            }
            let span = match *cached_span {
                Some(s) if s.contains(u_us) => s,
                _ => {
                    let s = self.utc_span_at_micros(u_us);
                    *cached_span = Some(s);
                    s
                }
            };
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
                if days != 0 && self.fixed_offset_secs().is_none() {
                    let mid_sub_ns = civil.nanosecond % 1_000;
                    let mid_local = civil_to_micros_i128(
                        my,
                        mm,
                        md,
                        civil.hour,
                        civil.minute,
                        civil.second,
                        civil.nanosecond / 1_000,
                    )?;
                    let mid_utc =
                        self.local_to_utc_micros_wide_i128(mid_local, Some(prev_off), false)?;
                    let (mut mid_civil, mid_off) = if let Ok(mid_i64) = i64::try_from(mid_utc) {
                        self.utc_to_local_civil_and_offset_with_span(
                            mid_i64,
                            TimeUnit::Microsecond,
                            cached_span,
                        )
                        .ok()?
                    } else {
                        let off = self.offset_secs_at_utc_secs_i128(
                            mid_utc.div_euclid(i128::from(MICROS_PER_SECOND)),
                        );
                        let local = mid_utc + i128::from(off) * i128::from(MICROS_PER_SECOND);
                        (
                            split_ticks_i128_to_civil(local, TimeUnit::Microsecond)?,
                            off,
                        )
                    };
                    mid_civil.nanosecond =
                        mid_civil.nanosecond - (mid_civil.nanosecond % 1_000) + mid_sub_ns;
                    (civil, prev_off) = (mid_civil, mid_off);
                } else {
                    (civil.year, civil.month, civil.day) = (my, mm, md);
                }
            }
            let (ny, nm, nd) = if days != 0 {
                if let Some(base_days) = days_from_civil(civil.year, civil.month, civil.day)
                    && let Some(sum_days) = base_days.checked_add(days)
                {
                    civil_from_days(sum_days)
                } else {
                    civil_from_days_i128(
                        days_from_civil_i128(civil.year, civil.month, civil.day)?
                            .checked_add(i128::from(days))?,
                    )?
                }
            } else {
                (civil.year, civil.month, civil.day)
            };
            let new_utc: i128 = if let Some(new_local_us) = civil_to_micros_i64(
                ny,
                nm,
                nd,
                civil.hour,
                civil.minute,
                civil.second,
                civil.nanosecond / 1_000,
            ) {
                if let Some(fixed) = self.fixed_offset_secs() {
                    i128::from(new_local_us) - i128::from(fixed) * i128::from(MICROS_PER_SECOND)
                } else if let Some(cand_utc) =
                    new_local_us.checked_sub(i64::from(prev_off) * MICROS_PER_SECOND)
                    && let Some(span) = *cached_span
                    && span.offset_secs == prev_off
                    && span
                        .start_utc_micros
                        .saturating_add(CUT_NEIGHBORHOOD_MICROS)
                        <= cand_utc
                    && cand_utc
                        <= span
                            .end_utc_micros_inclusive
                            .saturating_sub(CUT_NEIGHBORHOOD_MICROS)
                {
                    i128::from(cand_utc)
                } else if let Some(lspan) = *cached_local_span
                    && lspan.contains(new_local_us)
                {
                    i128::from(new_local_us)
                        - i128::from(lspan.offset_secs) * i128::from(MICROS_PER_SECOND)
                } else {
                    let utc_wide = self.local_to_utc_micros_wide_i128(
                        i128::from(new_local_us),
                        Some(prev_off),
                        false,
                    )?;
                    if let Ok(utc_i64) = i64::try_from(utc_wide)
                        && let Some(lspan) = self.local_safe_span_around(utc_i64, new_local_us)
                    {
                        *cached_local_span = Some(lspan);
                    }
                    utc_wide
                }
            } else {
                let new_local = civil_to_micros_i128(
                    ny,
                    nm,
                    nd,
                    civil.hour,
                    civil.minute,
                    civil.second,
                    civil.nanosecond / 1_000,
                )?;
                self.local_to_utc_micros_wide_i128(new_local, Some(prev_off), false)?
            };
            if matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond)
                && i64::try_from(new_utc).is_err()
            {
                return None;
            }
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

    pub fn local_safe_span_around(
        &self,
        utc_micros: i64,
        local_micros: i64,
    ) -> Option<LocalSafeSpan> {
        let (off, raw_start, raw_end) = match self.resolve() {
            ResolvedTz::Fixed(s) => {
                let off_us = i64::from(s) * MICROS_PER_SECOND;
                let safe_start = if off_us > 0 {
                    i64::MIN.saturating_add(off_us)
                } else {
                    i64::MIN
                };
                let safe_end = if off_us < 0 {
                    i64::MAX.saturating_add(off_us)
                } else {
                    i64::MAX
                };
                return (safe_start <= local_micros && local_micros <= safe_end).then_some(
                    LocalSafeSpan {
                        start_local_micros: safe_start,
                        end_local_micros_inclusive: safe_end,
                        offset_secs: s,
                    },
                );
            }
            ResolvedTz::Iana(tz)
                if (UTC_1800_01_01_MICROS..UTC_2100_01_01_MICROS).contains(&utc_micros) =>
            {
                let spans = iana_spans(tz);
                let (begin, end, off, _, prev_off_opt, next_off_opt) =
                    lookup_iana_chunk_span(tz, spans, utc_micros.div_euclid(MICROS_PER_SECOND));
                let off_us = i64::from(off) * MICROS_PER_SECOND;
                let start_utc = begin.saturating_mul(MICROS_PER_SECOND);
                let end_utc = end.saturating_mul(MICROS_PER_SECOND).saturating_sub(1);
                let safe_start = match prev_off_opt {
                    Some(prev_off) => {
                        start_utc.saturating_add(i64::from(prev_off.max(off)) * MICROS_PER_SECOND)
                    }
                    None if begin == UTC_1800_01_01_SECS => {
                        let lmt = spans.lmt_offset_secs(tz);
                        start_utc.saturating_add(i64::from(lmt.max(off)) * MICROS_PER_SECOND)
                    }
                    None => start_utc
                        .saturating_add(off_us)
                        .saturating_add(CUT_NEIGHBORHOOD_MICROS),
                };
                let safe_end = match next_off_opt {
                    Some(next_off) => {
                        end_utc.saturating_add(i64::from(off.min(next_off)) * MICROS_PER_SECOND)
                    }
                    None => end_utc
                        .saturating_add(off_us)
                        .saturating_sub(CUT_NEIGHBORHOOD_MICROS),
                };
                (off, safe_start, safe_end)
            }
            ResolvedTz::Iana(tz) if utc_micros < UTC_1800_01_01_MICROS => {
                let off = iana_spans(tz).lmt_offset_secs(tz);
                let off_us = i64::from(off) * MICROS_PER_SECOND;
                let safe_end = (UTC_1800_01_01_MICROS - 1)
                    .saturating_add(off_us)
                    .saturating_sub(CUT_NEIGHBORHOOD_MICROS);
                (off, i64::MIN, safe_end)
            }
            ResolvedTz::Iana(tz) if !iana_spans(tz).has_recurring_dst_after_2099(tz) => {
                let off = iana_spans(tz).final_state(tz).0;
                let off_us = i64::from(off) * MICROS_PER_SECOND;
                let safe_start = UTC_2100_01_01_MICROS
                    .saturating_add(off_us)
                    .saturating_add(CUT_NEIGHBORHOOD_MICROS);
                (off, safe_start, i64::MAX)
            }
            ResolvedTz::Iana(_) | ResolvedTz::SystemV(_) => {
                // `SystemV` or post-2099 recurring IANA: use conservative 36h guard on span ends.
                let utc_span = self.utc_span_at_micros(utc_micros);
                let off = utc_span.offset_secs;
                let off_us = i64::from(off) * MICROS_PER_SECOND;
                let safe_start = if utc_span.start_utc_micros == i64::MIN {
                    i64::MIN
                } else {
                    utc_span
                        .start_utc_micros
                        .saturating_add(off_us)
                        .saturating_add(CUT_NEIGHBORHOOD_MICROS)
                };
                let safe_end = if utc_span.end_utc_micros_inclusive == i64::MAX {
                    i64::MAX
                } else {
                    utc_span
                        .end_utc_micros_inclusive
                        .saturating_add(off_us)
                        .saturating_sub(CUT_NEIGHBORHOOD_MICROS)
                };
                (off, safe_start, safe_end)
            }
        };

        let off_us = i64::from(off) * MICROS_PER_SECOND;
        let safe_start = raw_start.max(if off_us > 0 {
            i64::MIN.saturating_add(off_us)
        } else {
            i64::MIN
        });
        let safe_end = raw_end.min(if off_us < 0 {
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

    // -----------------------------------------------------------------------
    // Thin Wave 1 compatibility array shims (removed once W2/W4 delete callers
    // in `array/transform.rs` and `sail-function/.../timestamp.rs`).
    // -----------------------------------------------------------------------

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
            let prev = cache.get();
            let mut span = prev;
            let off = self.offset_secs_at_utc_ticks_with_span(v, T::UNIT, &mut span);
            if span != prev {
                cache.set(span);
            }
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
            let prev = cache.get();
            let mut span = prev;
            let utc = self.local_to_utc_ticks_with_span(v, T::UNIT, &mut span);
            if span != prev {
                cache.set(span);
            }
            utc
        })
    }
}
