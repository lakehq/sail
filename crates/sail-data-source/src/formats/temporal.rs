// SPDX-License-Identifier: Apache-2.0

//! Shared Spark-compatible temporal parsing and formatting helpers for CSV and JSON file formats.

use std::fmt;
use std::io::Write as _;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveBuilder, StringArray, StringBuilder};
use arrow::datatypes::{
    ArrowPrimitiveType, ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow::error::ArrowError;
use arrow::json::reader::{ArrayDecoder, DecoderContext, DecoderFactory, Tape, TapeElement};
use arrow::json::writer::{Encoder, NullableEncoder};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND, civil_from_days,
    ticks_per_second, write_iso_date, write_iso_time,
};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseError, TimestampParseOptions, parse_date_string,
    parse_iso_timestamp_ticks_with_cache, parse_time_nanoseconds,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common_datafusion::metadata::field_time_precision;
use sail_common_datafusion::session::time_zone::{QueryStartTimestamp, SparkSessionTimeZone};
use sail_function::scalar::datetime::utils::format::{
    DateTimeFormat, WideDateTimeFormatInput, ZoneRule, resolve_zone_rule,
};

/// Spark 4.x default CSV/JSON `timestampFormat` on write (`FileSourceOptions.scala:38-44`,
/// `CSVOptions.scala:219-220`, `JSONOptions.scala:129-130`), preserving `.000` milliseconds.
pub(crate) const WRITE_TIMESTAMP_LTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]";

/// Spark 4.x default CSV/JSON `timestampNTZFormat` on write (`CSVOptions.scala:223-224`,
/// `JSONOptions.scala:133-134`), preserving `.000` milliseconds.
pub(crate) const WRITE_TIMESTAMP_NTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS]";

/// Uncompiled temporal format options resolved from CSV/JSON table properties or DataFrame
/// reader/writer `.option(...)` layers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileTemporalOptions {
    pub time_zone: Option<String>,
    pub date_format: Option<String>,
    pub timestamp_format: Option<String>,
    pub timestamp_ntz_format: Option<String>,
    pub time_format: Option<String>,
}

impl FileTemporalOptions {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.time_zone.is_none()
            && self.date_format.is_none()
            && self.timestamp_format.is_none()
            && self.timestamp_ntz_format.is_none()
            && self.time_format.is_none()
    }

    /// Validates an explicit `timeZone` option eagerly, matching Spark `CSVOptions.zoneId` /
    /// `JSONOptions.zoneId`.
    pub fn validate_time_zone(&self) -> Result<()> {
        if let Some(tz) = self.time_zone.as_deref() {
            SparkTimeZone::parse(tz).map_err(|e| DataFusionError::Configuration(e.to_string()))?;
        }
        Ok(())
    }

    /// Validates `timeZone` and all custom write format patterns eagerly at sink creation time,
    /// matching Spark `UnivocityGenerator` / `JacksonGenerator`.
    pub fn validate_for_write(&self) -> Result<()> {
        self.validate_time_zone()?;
        if let Some(p) = self.date_format.as_deref() {
            DateTimeFormat::for_formatting_cached(p)?;
        }
        if let Some(p) = self.timestamp_format.as_deref() {
            DateTimeFormat::for_formatting_cached(p)?;
        }
        if let Some(p) = self.timestamp_ntz_format.as_deref() {
            DateTimeFormat::for_formatting_cached(p)?;
        }
        if let Some(p) = self.time_format.as_deref() {
            DateTimeFormat::for_formatting_cached(p)?;
        }
        Ok(())
    }

    pub(crate) fn resolve_for_read(
        &self,
        session_timezone: Option<&str>,
        query_start: Option<QueryStartTimestamp>,
    ) -> Result<ResolvedReadTemporalOptions> {
        let timezone = match self.time_zone.as_deref().or(session_timezone) {
            Some(tz) => SparkTimeZone::parse(tz)
                .map_err(|e| DataFusionError::Configuration(e.to_string()))?,
            None => SparkTimeZone::UTC,
        };
        let query_start_utc_micros = query_start
            .unwrap_or_else(QueryStartTimestamp::now)
            .utc_micros();
        Ok(ResolvedReadTemporalOptions {
            timezone,
            date_format: self
                .date_format
                .as_deref()
                .map(DateTimeFormat::for_parsing_cached)
                .transpose()?,
            timestamp_format: self
                .timestamp_format
                .as_deref()
                .map(DateTimeFormat::for_parsing_cached)
                .transpose()?,
            timestamp_ntz_format: self
                .timestamp_ntz_format
                .as_deref()
                .map(DateTimeFormat::for_parsing_cached)
                .transpose()?,
            time_format: self
                .time_format
                .as_deref()
                .map(DateTimeFormat::for_parsing_cached)
                .transpose()?,
            query_start_utc_micros,
        })
    }

    pub(crate) fn resolve_for_write(
        &self,
        config_options: &ConfigOptions,
    ) -> Result<ResolvedWriteTemporalOptions> {
        let (timezone_id, timezone) = match self.time_zone.as_deref() {
            Some(tz) => (
                Arc::<str>::from(tz),
                SparkTimeZone::parse(tz)
                    .map_err(|e| DataFusionError::Configuration(e.to_string()))?,
            ),
            None => {
                let (raw_id, tz, _) = SparkSessionTimeZone::resolve(config_options)?;
                (Arc::<str>::from(raw_id), tz)
            }
        };
        let zone_rule = resolve_zone_rule(timezone, timezone_id.as_ref());
        let timestamp_format = match self.timestamp_format.as_deref() {
            Some(p) => DateTimeFormat::for_formatting_cached(p)?,
            None => DateTimeFormat::for_formatting_cached(WRITE_TIMESTAMP_LTZ_DEFAULT)?,
        };
        let timestamp_ntz_format = match self.timestamp_ntz_format.as_deref() {
            Some(p) => DateTimeFormat::for_formatting_cached(p)?,
            None => DateTimeFormat::for_formatting_cached(WRITE_TIMESTAMP_NTZ_DEFAULT)?,
        };
        Ok(ResolvedWriteTemporalOptions {
            timezone,
            timezone_id,
            zone_rule,
            date_format: self
                .date_format
                .as_deref()
                .map(DateTimeFormat::for_formatting_cached)
                .transpose()?,
            timestamp_format,
            timestamp_ntz_format,
            time_format: self
                .time_format
                .as_deref()
                .map(DateTimeFormat::for_formatting_cached)
                .transpose()?,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedReadTemporalOptions {
    pub timezone: SparkTimeZone,
    pub date_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_ntz_format: Option<Arc<DateTimeFormat>>,
    pub time_format: Option<Arc<DateTimeFormat>>,
    pub query_start_utc_micros: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedWriteTemporalOptions {
    pub timezone: SparkTimeZone,
    pub timezone_id: Arc<str>,
    pub zone_rule: Option<&'static ZoneRule>,
    pub date_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_format: Arc<DateTimeFormat>,
    pub timestamp_ntz_format: Arc<DateTimeFormat>,
    pub time_format: Option<Arc<DateTimeFormat>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SparkTemporalKind {
    TimestampLtz(TimeUnit),
    TimestampNtz(TimeUnit),
    Date32,
    Date64,
    Time32(TimeUnit),
    Time64(TimeUnit),
}

impl SparkTemporalKind {
    #[inline]
    pub(crate) fn from_data_type(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Timestamp(unit, Some(_)) => Some(Self::TimestampLtz(*unit)),
            DataType::Timestamp(unit, None) => Some(Self::TimestampNtz(*unit)),
            DataType::Date32 => Some(Self::Date32),
            DataType::Date64 => Some(Self::Date64),
            DataType::Time32(unit @ (TimeUnit::Second | TimeUnit::Millisecond)) => {
                Some(Self::Time32(*unit))
            }
            DataType::Time64(unit @ (TimeUnit::Microsecond | TimeUnit::Nanosecond)) => {
                Some(Self::Time64(*unit))
            }
            _ => None,
        }
    }
}

/// Truncates `nanos` to `precision` fractional digits (`0..=9`) without overflow.
#[inline]
fn truncate_nanos(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos - (nanos % factor)
    }
}

#[inline]
fn time_precision_for_field(field: &Field, unit: TimeUnit) -> u8 {
    let max_p = match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    };
    field_time_precision(field).unwrap_or(max_p).min(max_p)
}

#[inline]
fn timestamp_parse_options(
    is_ltz: bool,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
) -> TimestampParseOptions {
    if is_ltz {
        TimestampParseOptions {
            allow_tz_for_ntz: false,
            allow_just_time: true,
            just_time_date_days: session_tz.current_date_days(query_start_utc_micros),
            now_utc_micros: Some(query_start_utc_micros),
        }
    } else {
        TimestampParseOptions {
            allow_tz_for_ntz: false,
            allow_just_time: false,
            just_time_date_days: None,
            now_utc_micros: None,
        }
    }
}

fn format_parse_error(s: &str, data_type: &DataType, err: TimestampParseError) -> String {
    match err {
        TimestampParseError::Overflow => {
            format!("timestamp \"{s}\" overflows {data_type}")
        }
        TimestampParseError::InvalidTimeZone(tz) => {
            format!("invalid timezone \"{tz}\" in \"{s}\" for {data_type}")
        }
        TimestampParseError::InvalidSyntax => {
            format!("failed to parse \"{s}\" as {data_type}")
        }
    }
}

#[inline]
fn parse_date32_str(s: &str, custom_format: Option<&DateTimeFormat>) -> Result<i32> {
    match custom_format {
        Some(fmt) => fmt.parse_wide(s)?.to_date32(),
        None => parse_date_string(s).ok_or_else(|| {
            DataFusionError::Execution(format!("failed to parse \"{s}\" as Date32"))
        }),
    }
}

#[inline]
fn parse_date64_str(s: &str, custom_format: Option<&DateTimeFormat>) -> Result<i64> {
    let days = parse_date32_str(s, custom_format)?;
    i64::from(days).checked_mul(MILLIS_PER_DAY).ok_or_else(|| {
        DataFusionError::Execution(format!("date \"{s}\" overflows Date64 milliseconds"))
    })
}

#[inline]
fn parse_time_nanos_str(s: &str, custom_format: Option<&DateTimeFormat>) -> Result<i64> {
    match custom_format {
        Some(fmt) => Ok(fmt.parse_wide(s)?.to_time_nanos()),
        None => parse_time_nanoseconds(s)
            .ok_or_else(|| DataFusionError::Execution(format!("failed to parse \"{s}\" as Time"))),
    }
}

#[inline]
fn parse_time32_ticks(
    s: &str,
    unit: TimeUnit,
    precision: u8,
    custom_format: Option<&DateTimeFormat>,
) -> Result<i32> {
    let nanos = truncate_nanos(parse_time_nanos_str(s, custom_format)?, precision);
    let divisor = match unit {
        TimeUnit::Second => NANOS_PER_SECOND,
        TimeUnit::Millisecond => NANOS_PER_MILLI,
        TimeUnit::Microsecond | TimeUnit::Nanosecond => {
            return Err(DataFusionError::Internal(format!(
                "invalid Time32 unit: {unit:?}"
            )));
        }
    };
    i32::try_from(nanos.div_euclid(divisor))
        .map_err(|_| DataFusionError::Execution(format!("time \"{s}\" overflows Time32({unit:?})")))
}

#[inline]
fn parse_time64_ticks(
    s: &str,
    unit: TimeUnit,
    precision: u8,
    custom_format: Option<&DateTimeFormat>,
) -> Result<i64> {
    let nanos = truncate_nanos(parse_time_nanos_str(s, custom_format)?, precision);
    match unit {
        TimeUnit::Microsecond => Ok(nanos.div_euclid(NANOS_PER_MICRO)),
        TimeUnit::Nanosecond => Ok(nanos),
        TimeUnit::Second | TimeUnit::Millisecond => Err(DataFusionError::Internal(format!(
            "invalid Time64 unit: {unit:?}"
        ))),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SparkTimestampDecoderFactory {
    opts: Arc<ResolvedReadTemporalOptions>,
}

impl SparkTimestampDecoderFactory {
    pub(crate) fn new(opts: Arc<ResolvedReadTemporalOptions>) -> Self {
        Self { opts }
    }
}

impl DecoderFactory for SparkTimestampDecoderFactory {
    fn make_default_decoder(
        &self,
        ctx: &DecoderContext,
        field: &FieldRef,
        _is_nullable: bool,
    ) -> std::result::Result<Option<Box<dyn ArrayDecoder>>, ArrowError> {
        let Some(kind) = SparkTemporalKind::from_data_type(field.data_type()) else {
            return Ok(None);
        };
        let time_precision = match kind {
            SparkTemporalKind::Time32(unit) | SparkTemporalKind::Time64(unit) => {
                time_precision_for_field(field.as_ref(), unit)
            }
            SparkTemporalKind::TimestampLtz(_)
            | SparkTemporalKind::TimestampNtz(_)
            | SparkTemporalKind::Date32
            | SparkTemporalKind::Date64 => 0,
        };
        Ok(Some(Box::new(SparkTimestampDecoder {
            data_type: field.data_type().clone(),
            kind,
            time_precision,
            opts: Arc::clone(&self.opts),
            ignore_type_conflicts: ctx.ignore_type_conflicts(),
            parse_cache: TimestampParseCache::default(),
            local_span: None,
        })))
    }
}

struct SparkTimestampDecoder {
    data_type: DataType,
    kind: SparkTemporalKind,
    time_precision: u8,
    opts: Arc<ResolvedReadTemporalOptions>,
    ignore_type_conflicts: bool,
    parse_cache: TimestampParseCache,
    local_span: Option<LocalSafeSpan>,
}

impl SparkTimestampDecoder {
    fn decode_timestamp_typed<P: ArrowTimestampType>(
        &mut self,
        tape: &Tape<'_>,
        pos: &[u32],
        is_ltz: bool,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let mut builder =
            PrimitiveBuilder::<P>::with_capacity(pos.len()).with_data_type(self.data_type.clone());
        let session_tz = if is_ltz {
            self.opts.timezone
        } else {
            SparkTimeZone::UTC
        };
        let custom_fmt = if is_ltz {
            self.opts.timestamp_format.as_deref()
        } else {
            self.opts.timestamp_ntz_format.as_deref()
        };
        let ts_opts = timestamp_parse_options(is_ltz, session_tz, self.opts.query_start_utc_micros);
        let tps = ticks_per_second(P::UNIT);
        for &p in pos {
            let value = match tape.get(p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    if s.is_empty() {
                        Err(ArrowError::JsonError(format!(
                            "empty string is not a valid {}",
                            self.data_type
                        )))
                    } else {
                        match custom_fmt {
                            Some(fmt) => {
                                let parsed = fmt
                                    .parse_wide(s)
                                    .map_err(|e| ArrowError::JsonError(e.to_string()));
                                match parsed {
                                    Ok(wide) if is_ltz => wide
                                        .to_utc_ticks_with_span(
                                            P::UNIT,
                                            &session_tz,
                                            &mut self.local_span,
                                        )
                                        .map_err(|e| ArrowError::JsonError(e.to_string())),
                                    Ok(wide) => wide
                                        .to_ntz_ticks(P::UNIT, false)
                                        .map_err(|e| ArrowError::JsonError(e.to_string())),
                                    Err(e) => Err(e),
                                }
                            }
                            None => parse_iso_timestamp_ticks_with_cache(
                                s,
                                P::UNIT,
                                is_ltz,
                                &session_tz,
                                ts_opts,
                                &mut self.parse_cache,
                            )
                            .map_err(|e| {
                                ArrowError::JsonError(format_parse_error(s, &self.data_type, e))
                            }),
                        }
                    }
                }
                // Per Spark `JacksonParser.scala:400-405`, JSON integer epoch seconds apply
                // strictly to `Timestamp(_, Some(_))` (LTZ); NTZ accepts strings only.
                TapeElement::Number(idx) if is_ltz => {
                    let s = tape.get_string(idx);
                    s.parse::<i64>()
                        .ok()
                        .and_then(|secs| secs.checked_mul(tps))
                        .ok_or_else(|| {
                            ArrowError::JsonError(format!(
                                "failed to parse {s} as {}",
                                self.data_type
                            ))
                        })
                }
                TapeElement::I32(v) if is_ltz => i64::from(v).checked_mul(tps).ok_or_else(|| {
                    ArrowError::JsonError(format!("failed to parse {v} as {}", self.data_type))
                }),
                TapeElement::I64(high) if is_ltz => {
                    match p.checked_add(1).map(|next| tape.get(next)) {
                        Some(TapeElement::I32(low)) => {
                            let secs = (i64::from(high) << 32) | i64::from(low as u32);
                            secs.checked_mul(tps).ok_or_else(|| {
                                ArrowError::JsonError(format!(
                                    "failed to parse {secs} as {}",
                                    self.data_type
                                ))
                            })
                        }
                        _ => Err(tape.error(p, "timestamp")),
                    }
                }
                _ => Err(tape.error(
                    p,
                    if is_ltz {
                        "timestamp"
                    } else {
                        "timestamp string"
                    },
                )),
            };

            match value {
                Ok(v) => builder.append_value(v),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }
        Ok(Arc::new(builder.finish()))
    }

    fn decode_string_primitive<T: ArrowPrimitiveType>(
        &self,
        tape: &Tape<'_>,
        pos: &[u32],
        token_label: &'static str,
        parse: impl Fn(&str) -> Result<T::Native>,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let mut builder = PrimitiveBuilder::<T>::with_capacity(pos.len());
        for &p in pos {
            let value = match tape.get(p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    if s.is_empty() {
                        Err(ArrowError::JsonError(format!(
                            "empty string is not a valid {token_label}"
                        )))
                    } else {
                        parse(s).map_err(|e| ArrowError::JsonError(e.to_string()))
                    }
                }
                _ => Err(tape.error(p, token_label)),
            };
            match value {
                Ok(v) => builder.append_value(v),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

impl ArrayDecoder for SparkTimestampDecoder {
    fn decode(
        &mut self,
        tape: &Tape<'_>,
        pos: &[u32],
    ) -> std::result::Result<ArrayRef, ArrowError> {
        match self.kind {
            SparkTemporalKind::TimestampLtz(unit) | SparkTemporalKind::TimestampNtz(unit) => {
                let is_ltz = matches!(self.kind, SparkTemporalKind::TimestampLtz(_));
                match unit {
                    TimeUnit::Second => {
                        self.decode_timestamp_typed::<TimestampSecondType>(tape, pos, is_ltz)
                    }
                    TimeUnit::Millisecond => {
                        self.decode_timestamp_typed::<TimestampMillisecondType>(tape, pos, is_ltz)
                    }
                    TimeUnit::Microsecond => {
                        self.decode_timestamp_typed::<TimestampMicrosecondType>(tape, pos, is_ltz)
                    }
                    TimeUnit::Nanosecond => {
                        self.decode_timestamp_typed::<TimestampNanosecondType>(tape, pos, is_ltz)
                    }
                }
            }
            SparkTemporalKind::Date32 => {
                let fmt = self.opts.date_format.as_deref();
                self.decode_string_primitive::<Date32Type>(tape, pos, "date string", |s| {
                    parse_date32_str(s, fmt)
                })
            }
            SparkTemporalKind::Date64 => {
                let fmt = self.opts.date_format.as_deref();
                self.decode_string_primitive::<Date64Type>(tape, pos, "date string", |s| {
                    parse_date64_str(s, fmt)
                })
            }
            SparkTemporalKind::Time32(TimeUnit::Second) => {
                let fmt = self.opts.time_format.as_deref();
                let precision = self.time_precision;
                self.decode_string_primitive::<Time32SecondType>(tape, pos, "time string", |s| {
                    parse_time32_ticks(s, TimeUnit::Second, precision, fmt)
                })
            }
            SparkTemporalKind::Time32(TimeUnit::Millisecond) => {
                let fmt = self.opts.time_format.as_deref();
                let precision = self.time_precision;
                self.decode_string_primitive::<Time32MillisecondType>(
                    tape,
                    pos,
                    "time string",
                    |s| parse_time32_ticks(s, TimeUnit::Millisecond, precision, fmt),
                )
            }
            SparkTemporalKind::Time64(TimeUnit::Microsecond) => {
                let fmt = self.opts.time_format.as_deref();
                let precision = self.time_precision;
                self.decode_string_primitive::<Time64MicrosecondType>(
                    tape,
                    pos,
                    "time string",
                    |s| parse_time64_ticks(s, TimeUnit::Microsecond, precision, fmt),
                )
            }
            SparkTemporalKind::Time64(TimeUnit::Nanosecond) => {
                let fmt = self.opts.time_format.as_deref();
                let precision = self.time_precision;
                self.decode_string_primitive::<Time64NanosecondType>(
                    tape,
                    pos,
                    "time string",
                    |s| parse_time64_ticks(s, TimeUnit::Nanosecond, precision, fmt),
                )
            }
            SparkTemporalKind::Time32(unit) | SparkTemporalKind::Time64(unit) => Err(
                ArrowError::InvalidArgumentError(format!("Unsupported Arrow TIME unit: {unit:?}")),
            ),
        }
    }
}

fn parse_timestamp_string_array_typed<P: ArrowTimestampType>(
    strings: &StringArray,
    target_type: &DataType,
    is_ltz: bool,
    opts: &ResolvedReadTemporalOptions,
    parse_cache: &mut TimestampParseCache,
    local_span: &mut Option<LocalSafeSpan>,
) -> std::result::Result<ArrayRef, ArrowError> {
    let mut builder =
        PrimitiveBuilder::<P>::with_capacity(strings.len()).with_data_type(target_type.clone());
    let tz = if is_ltz {
        opts.timezone
    } else {
        SparkTimeZone::UTC
    };
    let custom_fmt = if is_ltz {
        opts.timestamp_format.as_deref()
    } else {
        opts.timestamp_ntz_format.as_deref()
    };
    let ts_opts = timestamp_parse_options(is_ltz, tz, opts.query_start_utc_micros);
    for value in strings.iter() {
        match value {
            None => builder.append_null(),
            Some(s) => {
                let ticks = match custom_fmt {
                    Some(fmt) => {
                        let wide = fmt
                            .parse_wide(s)
                            .map_err(|e| ArrowError::ParseError(e.to_string()))?;
                        if is_ltz {
                            wide.to_utc_ticks_with_span(P::UNIT, &tz, local_span)
                                .map_err(|e| ArrowError::ParseError(e.to_string()))?
                        } else {
                            wide.to_ntz_ticks(P::UNIT, false)
                                .map_err(|e| ArrowError::ParseError(e.to_string()))?
                        }
                    }
                    None => parse_iso_timestamp_ticks_with_cache(
                        s,
                        P::UNIT,
                        is_ltz,
                        &tz,
                        ts_opts,
                        parse_cache,
                    )
                    .map_err(|e| ArrowError::ParseError(format_parse_error(s, target_type, e)))?,
                };
                builder.append_value(ticks);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn parse_primitive_string_array<T: ArrowPrimitiveType>(
    strings: &StringArray,
    parse: impl Fn(&str) -> Result<T::Native>,
) -> std::result::Result<ArrayRef, ArrowError> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(strings.len());
    for value in strings.iter() {
        match value {
            None => builder.append_null(),
            Some(s) => {
                let parsed = parse(s).map_err(|e| ArrowError::ParseError(e.to_string()))?;
                builder.append_value(parsed);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Parses a UTF-8 string array into a Spark temporal Arrow column (`Timestamp`, `Date32`,
/// `Date64`, `Time32`, or `Time64`), honoring `"SPARK::time::precision"` and custom format options.
pub(crate) fn parse_spark_temporal_string_array(
    strings: &StringArray,
    target_field: &Field,
    opts: &ResolvedReadTemporalOptions,
    parse_cache: &mut TimestampParseCache,
    local_span: &mut Option<LocalSafeSpan>,
) -> std::result::Result<ArrayRef, ArrowError> {
    let target_type = target_field.data_type();
    let Some(kind) = SparkTemporalKind::from_data_type(target_type) else {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Expected Spark temporal type, got {target_type}"
        )));
    };
    match kind {
        SparkTemporalKind::TimestampLtz(unit) | SparkTemporalKind::TimestampNtz(unit) => {
            let is_ltz = matches!(kind, SparkTemporalKind::TimestampLtz(_));
            macro_rules! parse_ts {
                ($ty:ty) => {
                    parse_timestamp_string_array_typed::<$ty>(
                        strings,
                        target_type,
                        is_ltz,
                        opts,
                        parse_cache,
                        local_span,
                    )
                };
            }
            match unit {
                TimeUnit::Second => parse_ts!(TimestampSecondType),
                TimeUnit::Millisecond => parse_ts!(TimestampMillisecondType),
                TimeUnit::Microsecond => parse_ts!(TimestampMicrosecondType),
                TimeUnit::Nanosecond => parse_ts!(TimestampNanosecondType),
            }
        }
        SparkTemporalKind::Date32 => {
            let fmt = opts.date_format.as_deref();
            parse_primitive_string_array::<Date32Type>(strings, |s| parse_date32_str(s, fmt))
        }
        SparkTemporalKind::Date64 => {
            let fmt = opts.date_format.as_deref();
            parse_primitive_string_array::<Date64Type>(strings, |s| parse_date64_str(s, fmt))
        }
        SparkTemporalKind::Time32(TimeUnit::Second) => {
            let fmt = opts.time_format.as_deref();
            let precision = time_precision_for_field(target_field, TimeUnit::Second);
            parse_primitive_string_array::<Time32SecondType>(strings, |s| {
                parse_time32_ticks(s, TimeUnit::Second, precision, fmt)
            })
        }
        SparkTemporalKind::Time32(TimeUnit::Millisecond) => {
            let fmt = opts.time_format.as_deref();
            let precision = time_precision_for_field(target_field, TimeUnit::Millisecond);
            parse_primitive_string_array::<Time32MillisecondType>(strings, |s| {
                parse_time32_ticks(s, TimeUnit::Millisecond, precision, fmt)
            })
        }
        SparkTemporalKind::Time64(TimeUnit::Microsecond) => {
            let fmt = opts.time_format.as_deref();
            let precision = time_precision_for_field(target_field, TimeUnit::Microsecond);
            parse_primitive_string_array::<Time64MicrosecondType>(strings, |s| {
                parse_time64_ticks(s, TimeUnit::Microsecond, precision, fmt)
            })
        }
        SparkTemporalKind::Time64(TimeUnit::Nanosecond) => {
            let fmt = opts.time_format.as_deref();
            let precision = time_precision_for_field(target_field, TimeUnit::Nanosecond);
            parse_primitive_string_array::<Time64NanosecondType>(strings, |s| {
                parse_time64_ticks(s, TimeUnit::Nanosecond, precision, fmt)
            })
        }
        SparkTemporalKind::Time32(unit) | SparkTemporalKind::Time64(unit) => Err(
            ArrowError::InvalidArgumentError(format!("Unsupported Arrow TIME unit: {unit:?}")),
        ),
    }
}

/// Formats one temporal cell directly into `out` (`K5.2` / `K5.3`) using Spark 4.x output rules:
/// - `Timestamp(unit, Some(_))` -> `timestampFormat` (default `"yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]"`)
/// - `Timestamp(unit, None)` -> `timestampNTZFormat` (default `"yyyy-MM-dd'T'HH:mm:ss[.SSS]"`)
/// - `Date32` / `Date64` -> `dateFormat` (default `"yyyy-MM-dd"` with wide years `±YYYYY-MM-DD`)
/// - `Time32` / `Time64` -> `timeFormat` (default `FractionTimeFormatter` `HH:mm:ss[.fff...]`)
pub(crate) fn write_spark_temporal_value(
    kind: SparkTemporalKind,
    raw_value: i64,
    opts: &ResolvedWriteTemporalOptions,
    cached_span: &mut Option<UtcSpan>,
    out: &mut (impl fmt::Write + ?Sized),
) -> std::result::Result<(), ArrowError> {
    match kind {
        SparkTemporalKind::TimestampLtz(unit) => {
            let input = WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                raw_value,
                unit,
                opts.timezone,
                opts.timezone_id.as_ref(),
                opts.zone_rule,
                cached_span,
            )
            .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
            opts.timestamp_format
                .write_into(input, out)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))
        }
        SparkTemporalKind::TimestampNtz(unit) => {
            let input = WideDateTimeFormatInput::from_ntz_ticks(raw_value, unit)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
            opts.timestamp_ntz_format
                .write_into(input, out)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))
        }
        SparkTemporalKind::Date32 => match opts.date_format.as_ref() {
            Some(fmt) => {
                let days = i32::try_from(raw_value).map_err(|_| {
                    ArrowError::InvalidArgumentError(format!(
                        "Date32 value out of range: {raw_value}"
                    ))
                })?;
                let input = WideDateTimeFormatInput::from_date32(days)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                fmt.write_into(input, out)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))
            }
            None => {
                let (year, month, day) = civil_from_days(raw_value);
                write_iso_date(out, year, month, day)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))
            }
        },
        SparkTemporalKind::Date64 => match opts.date_format.as_ref() {
            Some(fmt) => {
                let input = WideDateTimeFormatInput::from_date64(raw_value)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                fmt.write_into(input, out)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))
            }
            None => {
                let (year, month, day) = civil_from_days(raw_value.div_euclid(MILLIS_PER_DAY));
                write_iso_date(out, year, month, day)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))
            }
        },
        SparkTemporalKind::Time32(unit) | SparkTemporalKind::Time64(unit) => {
            match opts.time_format.as_ref() {
                Some(fmt) => {
                    let input = WideDateTimeFormatInput::from_time_ticks(raw_value, unit)
                        .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                    fmt.write_into(input, out)
                        .map_err(|e| ArrowError::ExternalError(Box::new(e)))
                }
                None => write_iso_time(out, raw_value, unit)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e))),
            }
        }
    }
}

fn format_primitive_temporal_array<T>(
    array: &dyn Array,
    kind: SparkTemporalKind,
    opts: &ResolvedWriteTemporalOptions,
) -> std::result::Result<StringArray, ArrowError>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i64>,
{
    let arr = array.as_primitive_opt::<T>().ok_or_else(|| {
        ArrowError::InvalidArgumentError(format!(
            "Expected {} array for temporal formatting, got {}",
            std::any::type_name::<T>(),
            array.data_type()
        ))
    })?;
    // K5.2: Write directly into `StringBuilder` via `fmt::Write`, committing each row with
    // `append_value("")` to eliminate any per-row `scratch: String` double-copy.
    let mut builder = StringBuilder::with_capacity(arr.len(), arr.len().saturating_mul(28));
    let mut cached_span = None;
    for value in arr.iter() {
        match value {
            None => builder.append_null(),
            Some(v) => {
                write_spark_temporal_value(kind, v.into(), opts, &mut cached_span, &mut builder)?;
                builder.append_value("");
            }
        }
    }
    Ok(builder.finish())
}

/// Formats a primitive temporal array (`Timestamp`, `Date32`, `Date64`, `Time32`, or `Time64`)
/// directly into a UTF-8 [`StringArray`] (`K5.2`). Used by `SparkCsvSink`.
pub(crate) fn format_spark_temporal_primitive_array(
    array: &dyn Array,
    kind: SparkTemporalKind,
    opts: &ResolvedWriteTemporalOptions,
) -> std::result::Result<StringArray, ArrowError> {
    match kind {
        SparkTemporalKind::TimestampLtz(TimeUnit::Second)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Second) => {
            format_primitive_temporal_array::<TimestampSecondType>(array, kind, opts)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Millisecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Millisecond) => {
            format_primitive_temporal_array::<TimestampMillisecondType>(array, kind, opts)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Microsecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Microsecond) => {
            format_primitive_temporal_array::<TimestampMicrosecondType>(array, kind, opts)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Nanosecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Nanosecond) => {
            format_primitive_temporal_array::<TimestampNanosecondType>(array, kind, opts)
        }
        SparkTemporalKind::Date32 => {
            format_primitive_temporal_array::<Date32Type>(array, kind, opts)
        }
        SparkTemporalKind::Date64 => {
            format_primitive_temporal_array::<Date64Type>(array, kind, opts)
        }
        SparkTemporalKind::Time32(TimeUnit::Second) => {
            format_primitive_temporal_array::<Time32SecondType>(array, kind, opts)
        }
        SparkTemporalKind::Time32(TimeUnit::Millisecond) => {
            format_primitive_temporal_array::<Time32MillisecondType>(array, kind, opts)
        }
        SparkTemporalKind::Time64(TimeUnit::Microsecond) => {
            format_primitive_temporal_array::<Time64MicrosecondType>(array, kind, opts)
        }
        SparkTemporalKind::Time64(TimeUnit::Nanosecond) => {
            format_primitive_temporal_array::<Time64NanosecondType>(array, kind, opts)
        }
        SparkTemporalKind::Time32(unit) | SparkTemporalKind::Time64(unit) => Err(
            ArrowError::InvalidArgumentError(format!("Unsupported Arrow TIME unit: {unit:?}")),
        ),
    }
}

struct JsonQuotedFmtWriter<'a> {
    out: &'a mut Vec<u8>,
}

impl fmt::Write for JsonQuotedFmtWriter<'_> {
    #[inline]
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let bytes = s.as_bytes();
        if !bytes.iter().any(|&b| b == b'"' || b == b'\\' || b < 0x20) {
            self.out.extend_from_slice(bytes);
            return Ok(());
        }
        for ch in s.chars() {
            match ch {
                '"' => self.out.extend_from_slice(b"\\\""),
                '\\' => self.out.extend_from_slice(b"\\\\"),
                '\x08' => self.out.extend_from_slice(b"\\b"),
                '\x0c' => self.out.extend_from_slice(b"\\f"),
                '\n' => self.out.extend_from_slice(b"\\n"),
                '\r' => self.out.extend_from_slice(b"\\r"),
                '\t' => self.out.extend_from_slice(b"\\t"),
                c if (c as u32) < 0x20 => {
                    write!(self.out, "\\u{:04x}", c as u32).map_err(|_| fmt::Error)?;
                }
                c => {
                    let mut buf = [0u8; 4];
                    self.out
                        .extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                }
            }
        }
        Ok(())
    }
}

struct SparkDirectTemporalEncoder<'a, T: ArrowPrimitiveType> {
    values: &'a [T::Native],
    kind: SparkTemporalKind,
    opts: Arc<ResolvedWriteTemporalOptions>,
    cached_span: Option<UtcSpan>,
    first_error: Arc<OnceLock<ArrowError>>,
}

impl<T> Encoder for SparkDirectTemporalEncoder<'_, T>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i64>,
{
    #[inline]
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        if let Some(&raw) = self.values.get(idx) {
            out.push(b'"');
            let mut writer = JsonQuotedFmtWriter { out };
            if let Err(err) = write_spark_temporal_value(
                self.kind,
                raw.into(),
                &self.opts,
                &mut self.cached_span,
                &mut writer,
            ) {
                let _ = self.first_error.set(err);
            }
            out.push(b'"');
        }
    }
}

fn make_typed_json_temporal_encoder<'a, T>(
    array: &'a dyn Array,
    kind: SparkTemporalKind,
    opts: &Arc<ResolvedWriteTemporalOptions>,
    first_error: &Arc<OnceLock<ArrowError>>,
) -> std::result::Result<NullableEncoder<'a>, ArrowError>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i64>,
{
    let arr = array.as_primitive_opt::<T>().ok_or_else(|| {
        ArrowError::InvalidArgumentError(format!(
            "Expected {} array for JSON temporal encoding, got {}",
            std::any::type_name::<T>(),
            array.data_type()
        ))
    })?;
    let nulls = arr.nulls().cloned();
    let encoder = SparkDirectTemporalEncoder::<T> {
        values: arr.values().as_ref(),
        kind,
        opts: Arc::clone(opts),
        cached_span: None,
        first_error: Arc::clone(first_error),
    };
    Ok(NullableEncoder::new(
        Box::new(encoder) as Box<dyn Encoder + 'a>,
        nulls,
    ))
}

/// Builds a zero-allocation [`NullableEncoder`] (`K5.3`) that formats temporal values directly
/// into Arrow's JSON byte buffer `out: &mut Vec<u8>` without allocating intermediate `StringArray`s.
pub(crate) fn make_json_temporal_encoder<'a>(
    array: &'a dyn Array,
    kind: SparkTemporalKind,
    opts: &Arc<ResolvedWriteTemporalOptions>,
    first_error: &Arc<OnceLock<ArrowError>>,
) -> std::result::Result<NullableEncoder<'a>, ArrowError> {
    match kind {
        SparkTemporalKind::TimestampLtz(TimeUnit::Second)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Second) => {
            make_typed_json_temporal_encoder::<TimestampSecondType>(array, kind, opts, first_error)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Millisecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Millisecond) => {
            make_typed_json_temporal_encoder::<TimestampMillisecondType>(
                array,
                kind,
                opts,
                first_error,
            )
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Microsecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Microsecond) => {
            make_typed_json_temporal_encoder::<TimestampMicrosecondType>(
                array,
                kind,
                opts,
                first_error,
            )
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Nanosecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Nanosecond) => {
            make_typed_json_temporal_encoder::<TimestampNanosecondType>(
                array,
                kind,
                opts,
                first_error,
            )
        }
        SparkTemporalKind::Date32 => {
            make_typed_json_temporal_encoder::<Date32Type>(array, kind, opts, first_error)
        }
        SparkTemporalKind::Date64 => {
            make_typed_json_temporal_encoder::<Date64Type>(array, kind, opts, first_error)
        }
        SparkTemporalKind::Time32(TimeUnit::Second) => {
            make_typed_json_temporal_encoder::<Time32SecondType>(array, kind, opts, first_error)
        }
        SparkTemporalKind::Time32(TimeUnit::Millisecond) => make_typed_json_temporal_encoder::<
            Time32MillisecondType,
        >(
            array, kind, opts, first_error
        ),
        SparkTemporalKind::Time64(TimeUnit::Microsecond) => make_typed_json_temporal_encoder::<
            Time64MicrosecondType,
        >(
            array, kind, opts, first_error
        ),
        SparkTemporalKind::Time64(TimeUnit::Nanosecond) => {
            make_typed_json_temporal_encoder::<Time64NanosecondType>(array, kind, opts, first_error)
        }
        SparkTemporalKind::Time32(unit) | SparkTemporalKind::Time64(unit) => Err(
            ArrowError::InvalidArgumentError(format!("Unsupported Arrow TIME unit: {unit:?}")),
        ),
    }
}
