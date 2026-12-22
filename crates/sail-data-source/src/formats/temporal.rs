// SPDX-License-Identifier: Apache-2.0

//! Shared Spark-compatible temporal parsing and formatting helpers for CSV and JSON formats.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveBuilder, StringArray, StringBuilder};
use arrow::datatypes::{
    ArrowPrimitiveType, ArrowTimestampType, DataType, Date32Type, Date64Type, FieldRef, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow::error::ArrowError;
use arrow::json::reader::{ArrayDecoder, DecoderContext, DecoderFactory, Tape, TapeElement};
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, civil_from_days, ticks_per_second, write_iso_date,
    write_iso_timestamp_rfc3339_with_span, write_iso_timestamp_utc,
};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseError, TimestampParseOptions, parse_date_string,
    parse_iso_timestamp_ticks_with_cache,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};

#[derive(Debug, Clone, Copy)]
pub(crate) enum SparkTemporalKind {
    TimestampLtz(TimeUnit),
    TimestampNtz(TimeUnit),
    Date32,
    Date64,
}

impl SparkTemporalKind {
    pub(crate) fn from_data_type(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Timestamp(unit, Some(_)) => Some(Self::TimestampLtz(*unit)),
            DataType::Timestamp(unit, None) => Some(Self::TimestampNtz(*unit)),
            DataType::Date32 => Some(Self::Date32),
            DataType::Date64 => Some(Self::Date64),
            _ => None,
        }
    }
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
fn parse_date64_str(s: &str) -> Option<i64> {
    parse_date_string(s).and_then(|days| i64::from(days).checked_mul(MILLIS_PER_DAY))
}

#[derive(Debug, Clone)]
pub(crate) struct SparkTimestampDecoderFactory {
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
}

impl SparkTimestampDecoderFactory {
    pub(crate) fn new(session_tz: SparkTimeZone, query_start_utc_micros: i64) -> Self {
        Self {
            session_tz,
            query_start_utc_micros,
        }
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
        let session_tz = match kind {
            SparkTemporalKind::TimestampLtz(_) => self.session_tz,
            SparkTemporalKind::TimestampNtz(_)
            | SparkTemporalKind::Date32
            | SparkTemporalKind::Date64 => SparkTimeZone::UTC,
        };
        Ok(Some(Box::new(SparkTimestampDecoder {
            data_type: field.data_type().clone(),
            kind,
            session_tz,
            query_start_utc_micros: self.query_start_utc_micros,
            ignore_type_conflicts: ctx.ignore_type_conflicts(),
            parse_cache: TimestampParseCache::default(),
        })))
    }
}

struct SparkTimestampDecoder {
    data_type: DataType,
    kind: SparkTemporalKind,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
    ignore_type_conflicts: bool,
    parse_cache: TimestampParseCache,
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
        let opts = timestamp_parse_options(is_ltz, self.session_tz, self.query_start_utc_micros);
        let tps = ticks_per_second(P::UNIT);
        for &p in pos {
            let value = match tape.get(p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    parse_iso_timestamp_ticks_with_cache(
                        s,
                        P::UNIT,
                        is_ltz,
                        &self.session_tz,
                        opts,
                        &mut self.parse_cache,
                    )
                    .map_err(|e| ArrowError::JsonError(format_parse_error(s, &self.data_type, e)))
                }
                // Per Spark `JacksonParser.scala:377, 381-425`, JSON integer epoch seconds apply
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

    fn decode_date<T: ArrowPrimitiveType>(
        &self,
        tape: &Tape<'_>,
        pos: &[u32],
        label: &str,
        parse: impl Fn(&str) -> Option<T::Native>,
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
                    parse(s).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse \"{s}\" as {label}"))
                    })
                }
                _ => Err(tape.error(p, "date string")),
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
                self.decode_date::<Date32Type>(tape, pos, "Date32", parse_date_string)
            }
            SparkTemporalKind::Date64 => {
                self.decode_date::<Date64Type>(tape, pos, "Date64", parse_date64_str)
            }
        }
    }
}

fn parse_timestamp_string_array_typed<P: ArrowTimestampType>(
    strings: &StringArray,
    target_type: &DataType,
    is_ltz: bool,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
    parse_cache: &mut TimestampParseCache,
) -> std::result::Result<ArrayRef, ArrowError> {
    let mut builder =
        PrimitiveBuilder::<P>::with_capacity(strings.len()).with_data_type(target_type.clone());
    let opts = timestamp_parse_options(is_ltz, session_tz, query_start_utc_micros);
    for value in strings.iter() {
        match value {
            None => builder.append_null(),
            Some(s) => {
                let ticks = parse_iso_timestamp_ticks_with_cache(
                    s,
                    P::UNIT,
                    is_ltz,
                    &session_tz,
                    opts,
                    parse_cache,
                )
                .map_err(|e| ArrowError::ParseError(format_parse_error(s, target_type, e)))?;
                builder.append_value(ticks);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn parse_date_string_array<T: ArrowPrimitiveType>(
    strings: &StringArray,
    label: &str,
    parse: impl Fn(&str) -> Option<T::Native>,
) -> std::result::Result<ArrayRef, ArrowError> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(strings.len());
    for value in strings.iter() {
        match value {
            None => builder.append_null(),
            Some(s) => {
                let parsed = parse(s).ok_or_else(|| {
                    ArrowError::ParseError(format!("failed to parse \"{s}\" as {label}"))
                })?;
                builder.append_value(parsed);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Parses a UTF-8 string array into one of the 4 Spark temporal Arrow types
/// (`Timestamp(_, Some(_))`, `Timestamp(_, None)`, `Date32`, or `Date64`).
/// Shared by CSV and JSON readers for 1-to-1 temporal parsing symmetry.
pub(crate) fn parse_spark_temporal_string_array(
    strings: &StringArray,
    target_type: &DataType,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
    parse_cache: &mut TimestampParseCache,
) -> std::result::Result<ArrayRef, ArrowError> {
    let Some(kind) = SparkTemporalKind::from_data_type(target_type) else {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Expected Spark temporal type, got {target_type}"
        )));
    };
    match kind {
        SparkTemporalKind::TimestampLtz(unit) | SparkTemporalKind::TimestampNtz(unit) => {
            let is_ltz = matches!(kind, SparkTemporalKind::TimestampLtz(_));
            let tz = if is_ltz {
                session_tz
            } else {
                SparkTimeZone::UTC
            };
            macro_rules! parse_ts {
                ($ty:ty) => {
                    parse_timestamp_string_array_typed::<$ty>(
                        strings,
                        target_type,
                        is_ltz,
                        tz,
                        query_start_utc_micros,
                        parse_cache,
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
            parse_date_string_array::<Date32Type>(strings, "Date32", parse_date_string)
        }
        SparkTemporalKind::Date64 => {
            parse_date_string_array::<Date64Type>(strings, "Date64", parse_date64_str)
        }
    }
}

/// Formats one temporal cell into `out` using Spark-compatible ISO-8601 output:
/// - `Timestamp(unit, Some(_))` -> RFC-3339 with `session_tz` offset (`Z` or `±HH:MM[:SS]`)
/// - `Timestamp(unit, None)` -> offset-free ISO `YYYY-MM-DDTHH:MM:SS[.fff...]`
/// - `Date32` / `Date64` -> proleptic ISO date `YYYY-MM-DD` (wide years `±YYYYY-MM-DD`)
fn write_spark_temporal_value(
    kind: SparkTemporalKind,
    raw_value: i64,
    session_tz: SparkTimeZone,
    cached_span: &mut Option<UtcSpan>,
    out: &mut String,
) -> std::result::Result<(), ArrowError> {
    match kind {
        SparkTemporalKind::TimestampLtz(unit) => {
            write_iso_timestamp_rfc3339_with_span(out, raw_value, unit, &session_tz, cached_span)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))
        }
        SparkTemporalKind::TimestampNtz(unit) => write_iso_timestamp_utc(out, raw_value, unit, 'T')
            .map_err(|e| ArrowError::ExternalError(Box::new(e))),
        SparkTemporalKind::Date32 => {
            let (year, month, day) = civil_from_days(raw_value);
            write_iso_date(out, year, month, day)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))
        }
        SparkTemporalKind::Date64 => {
            let (year, month, day) = civil_from_days(raw_value.div_euclid(MILLIS_PER_DAY));
            write_iso_date(out, year, month, day)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))
        }
    }
}

fn format_primitive_temporal_array<T>(
    array: &dyn Array,
    kind: SparkTemporalKind,
    session_tz: SparkTimeZone,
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
    let mut builder = StringBuilder::with_capacity(arr.len(), arr.len().saturating_mul(28));
    let mut scratch = String::with_capacity(36);
    let mut cached_span = None;
    for value in arr.iter() {
        match value {
            None => builder.append_null(),
            Some(v) => {
                scratch.clear();
                write_spark_temporal_value(
                    kind,
                    v.into(),
                    session_tz,
                    &mut cached_span,
                    &mut scratch,
                )?;
                builder.append_value(&scratch);
            }
        }
    }
    Ok(builder.finish())
}

/// Formats a primitive temporal array (`Timestamp`, `Date32`, or `Date64`) into a UTF-8
/// [`StringArray`] using Spark-compatible ISO-8601 output, propagating any conversion error.
/// Shared by both `SparkJsonSink` and `SparkCsvSink`.
pub(crate) fn format_spark_temporal_primitive_array(
    array: &dyn Array,
    kind: SparkTemporalKind,
    session_tz: SparkTimeZone,
) -> std::result::Result<StringArray, ArrowError> {
    match kind {
        SparkTemporalKind::TimestampLtz(TimeUnit::Second)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Second) => {
            format_primitive_temporal_array::<TimestampSecondType>(array, kind, session_tz)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Millisecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Millisecond) => {
            format_primitive_temporal_array::<TimestampMillisecondType>(array, kind, session_tz)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Microsecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Microsecond) => {
            format_primitive_temporal_array::<TimestampMicrosecondType>(array, kind, session_tz)
        }
        SparkTemporalKind::TimestampLtz(TimeUnit::Nanosecond)
        | SparkTemporalKind::TimestampNtz(TimeUnit::Nanosecond) => {
            format_primitive_temporal_array::<TimestampNanosecondType>(array, kind, session_tz)
        }
        SparkTemporalKind::Date32 => {
            format_primitive_temporal_array::<Date32Type>(array, kind, session_tz)
        }
        SparkTemporalKind::Date64 => {
            format_primitive_temporal_array::<Date64Type>(array, kind, session_tz)
        }
    }
}
