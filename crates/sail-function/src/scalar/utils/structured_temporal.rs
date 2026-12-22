// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array, AsArray, MapArray, RunArray};
use arrow::datatypes::{
    ArrowDictionaryKeyType, DataType, Date32Type, Date64Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Field, Int8Type,
    Int16Type, Int32Type, Int64Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalUnit,
    IntervalYearMonthType, RunEndIndexType, TimeUnit, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::calendar::{MILLIS_PER_DAY, MILLIS_PER_SECOND, NANOS_PER_SECOND};
use sail_common::datetime::format_iso::format_iso_time;
use sail_common::datetime::parse::{
    TimestampParseError, TimestampParseOptions, parse_date_string, parse_iso_timestamp_ticks,
    parse_time_nanoseconds,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec::{
    SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME, SparkIntervalMetadata,
};
use sail_common_datafusion::formatter::{
    DurationMicrosecondFormatter, DurationMillisecondFormatter, DurationNanosecondFormatter,
    DurationSecondFormatter, IntervalDayTimeFormatter, IntervalMonthDayNanoFormatter,
    IntervalYearMonthFormatter, SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};
use sail_common_datafusion::metadata::field_spark_interval_metadata;
use sail_common_datafusion::session::time_zone::effective_query_start_utc_micros;

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_valid_spark_timezone_const, unpack_array_if_encoded, with_time_array,
    with_timestamp_array,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, WideDateTimeFormatInput};

pub(crate) const WRITE_TIMESTAMP_LTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]";
pub(crate) const WRITE_TIMESTAMP_NTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS]";
pub(crate) const DATE_FORMAT_DEFAULT: &str = "yyyy-MM-dd";

/// Case-insensitive options map extracted from row `0` of a Spark `MAP<STRING, STRING>` options
/// argument. Later case-variants shadow earlier ones (including explicit `NULL` values).
#[derive(Debug, Default, Clone)]
pub(crate) struct StructuredOptionsMap {
    entries: BTreeMap<String, Option<String>>,
}

impl StructuredOptionsMap {
    pub(crate) fn parse_map(
        map: &MapArray,
        reject_null_keys: bool,
        reject_null_values: bool,
    ) -> Result<Self> {
        if map.is_empty() || map.is_null(0) {
            return Ok(Self::default());
        }
        let entry = map.value(0);
        let (Some(keys_col), Some(values_col)) = (
            entry
                .column_by_name(SAIL_MAP_KEY_FIELD_NAME)
                .or_else(|| entry.columns().first()),
            entry
                .column_by_name(SAIL_MAP_VALUE_FIELD_NAME)
                .or_else(|| entry.columns().get(1)),
        ) else {
            return Ok(Self::default());
        };
        let keys = StringArgAccessor::try_from_array(keys_col)?;
        let values = StringArgAccessor::try_from_array(values_col)?;
        let mut entries = BTreeMap::new();
        for i in 0..entry.len() {
            match (keys.value_at(i), values.value_at(i)) {
                (None, _) if reject_null_keys => {
                    return exec_err!(
                        "[INVALID_OPTIONS.NON_STRING_TYPE] Null key is not allowed in options map."
                    );
                }
                (None, _) => continue,
                (Some(k), None) if reject_null_values => {
                    return exec_err!(
                        "[INVALID_OPTIONS.NULL_VALUE] Null value is not allowed for option '{k}'."
                    );
                }
                (Some(k), v) => {
                    entries.insert(k.to_ascii_lowercase(), v.map(str::to_owned));
                }
            }
        }
        Ok(Self { entries })
    }

    pub(crate) fn parse_columnar(
        col: &ColumnarValue,
        reject_null_keys: bool,
        reject_null_values: bool,
    ) -> Result<Self> {
        let array = unpack_array_if_encoded(&col.to_array(1)?)?;
        if array.data_type().is_null() {
            return Ok(Self::default());
        }
        let map = array.as_map_opt().ok_or_else(|| {
            exec_datafusion_err!("expected MAP options argument, got {}", array.data_type())
        })?;
        Self::parse_map(map, reject_null_keys, reject_null_values)
    }

    #[inline]
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .get(&key.to_ascii_lowercase())
            .and_then(Option::as_deref)
    }

    #[inline]
    pub(crate) fn entries(&self) -> &BTreeMap<String, Option<String>> {
        &self.entries
    }
}

/// Shared per-batch temporal options for `from_json`/`to_json`/`from_csv`/`to_csv`/`from_xml`/
/// `to_xml`/`variant_get`. Reuses `DateTimeFormat::for_*_cached`, caches `UtcSpan` per batch via
/// `Cell`, and captures `query_start_utc_micros` once per batch (never `SystemTime::now()`/row).
#[derive(Debug, Clone)]
pub(crate) struct StructuredTemporalOptions {
    pub timezone: SparkTimeZone,
    pub timezone_id: Arc<str>,
    pub date_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_ntz_format: Option<Arc<DateTimeFormat>>,
    pub time_format: Option<Arc<DateTimeFormat>>,
    pub query_start_utc_micros: i64,
    cached_span: Cell<Option<UtcSpan>>,
}

impl StructuredTemporalOptions {
    pub(crate) fn new(
        timezone_id: Arc<str>,
        timezone: SparkTimeZone,
        config: &ConfigOptions,
    ) -> Self {
        Self {
            timezone,
            timezone_id,
            date_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            time_format: None,
            query_start_utc_micros: effective_query_start_utc_micros(config, None),
            cached_span: Cell::new(None),
        }
    }

    pub(crate) fn from_options_map(
        session_timezone: &Arc<str>,
        config: &ConfigOptions,
        options: &StructuredOptionsMap,
        for_write: bool,
    ) -> Result<Self> {
        let timezone_id: Arc<str> = options
            .get("timeZone")
            .map(Arc::from)
            .unwrap_or_else(|| Arc::clone(session_timezone));
        let timezone = is_valid_spark_timezone_const(&timezone_id)?;
        let compile: fn(&str) -> Result<Arc<DateTimeFormat>> = if for_write {
            DateTimeFormat::for_formatting_cached
        } else {
            DateTimeFormat::for_parsing_cached
        };
        let compile_time: fn(&str) -> Result<Arc<DateTimeFormat>> = if for_write {
            DateTimeFormat::for_time_formatting_cached
        } else {
            DateTimeFormat::for_time_parsing_cached
        };
        let mut out = Self::new(timezone_id, timezone, config);
        out.date_format = options.get("dateFormat").map(compile).transpose()?;
        out.timestamp_format = options.get("timestampFormat").map(compile).transpose()?;
        out.timestamp_ntz_format = options.get("timestampNTZFormat").map(compile).transpose()?;
        out.time_format = options.get("timeFormat").map(compile_time).transpose()?;
        Ok(out)
    }

    fn effective_write_format(
        slot: Option<&Arc<DateTimeFormat>>,
        default_pattern: &str,
    ) -> Result<Arc<DateTimeFormat>> {
        match slot {
            Some(fmt) => Ok(Arc::clone(fmt)),
            None => DateTimeFormat::for_formatting_cached(default_pattern),
        }
    }
}

fn resolve_dict_cell<K: ArrowDictionaryKeyType>(
    array: &dyn Array,
    index: usize,
) -> Result<Option<(&dyn Array, usize)>> {
    let dict = array
        .as_dictionary_opt::<K>()
        .ok_or_else(|| exec_datafusion_err!("expected DictionaryArray"))?;
    if index >= dict.len() {
        return Ok(None);
    }
    match dict.key(index) {
        Some(key) => resolve_encoded_cell(dict.values().as_ref(), key),
        None => Ok(None),
    }
}

fn resolve_run_cell<R: RunEndIndexType>(
    array: &dyn Array,
    index: usize,
) -> Result<Option<(&dyn Array, usize)>> {
    let run = array
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| exec_datafusion_err!("expected RunArray"))?;
    if index >= run.len() {
        return Ok(None);
    }
    resolve_encoded_cell(run.values().as_ref(), run.get_physical_index(index))
}

/// Peels `Dictionary` / `RunEndEncoded` layers at `index` in place (zero `slice` / `take`),
/// returning `Ok(None)` when logically `NULL` or out of bounds.
pub(crate) fn resolve_encoded_cell(
    array: &dyn Array,
    index: usize,
) -> Result<Option<(&dyn Array, usize)>> {
    if index >= array.len() || array.is_null(index) || array.data_type().is_null() {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => resolve_dict_cell::<Int8Type>(array, index),
            DataType::Int16 => resolve_dict_cell::<Int16Type>(array, index),
            DataType::Int32 => resolve_dict_cell::<Int32Type>(array, index),
            DataType::Int64 => resolve_dict_cell::<Int64Type>(array, index),
            DataType::UInt8 => resolve_dict_cell::<UInt8Type>(array, index),
            DataType::UInt16 => resolve_dict_cell::<UInt16Type>(array, index),
            DataType::UInt32 => resolve_dict_cell::<UInt32Type>(array, index),
            DataType::UInt64 => resolve_dict_cell::<UInt64Type>(array, index),
            other => exec_err!("unsupported dictionary key type: {other}"),
        },
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => resolve_run_cell::<Int16Type>(array, index),
            DataType::Int32 => resolve_run_cell::<Int32Type>(array, index),
            DataType::Int64 => resolve_run_cell::<Int64Type>(array, index),
            other => exec_err!("unsupported RunEndEncoded index type: {other}"),
        },
        _ => Ok(Some((array, index))),
    }
}

/// Formats a single non-null temporal cell (`Date*`, `Time*`, `Timestamp*`) with per-batch
/// `UtcSpan` caching. Returns `Ok(None)` for non-temporal types.
pub(crate) fn format_temporal_value(
    array: &dyn Array,
    index: usize,
    options: &StructuredTemporalOptions,
) -> Result<Option<String>> {
    match array.data_type() {
        DataType::Date32 => {
            let a = array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date32Array"))?;
            let &days = a
                .values()
                .get(index)
                .ok_or_else(|| exec_datafusion_err!("Date32 index {index} out of bounds"))?;
            let fmt = StructuredTemporalOptions::effective_write_format(
                options.date_format.as_ref(),
                DATE_FORMAT_DEFAULT,
            )?;
            Ok(Some(fmt.format_wide(
                WideDateTimeFormatInput::from_date32(days)?,
            )?))
        }
        DataType::Date64 => {
            let a = array
                .as_primitive_opt::<Date64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
            let &ms = a
                .values()
                .get(index)
                .ok_or_else(|| exec_datafusion_err!("Date64 index {index} out of bounds"))?;
            let fmt = StructuredTemporalOptions::effective_write_format(
                options.date_format.as_ref(),
                DATE_FORMAT_DEFAULT,
            )?;
            Ok(Some(
                fmt.format_wide(WideDateTimeFormatInput::from_date64(ms)?)?,
            ))
        }
        DataType::Time32(_) | DataType::Time64(_) => with_time_array!(array, |_T, arr, unit| {
            let &raw = arr
                .values()
                .get(index)
                .ok_or_else(|| exec_datafusion_err!("TIME index {index} out of bounds"))?;
            let ticks = crate::scalar::datetime::utils::common::time_tick_i64(raw);
            let s = match options.time_format.as_ref() {
                None => format_iso_time(ticks, unit).map_err(|e| exec_datafusion_err!("{e}"))?,
                Some(fmt) => {
                    fmt.format_wide(WideDateTimeFormatInput::from_time_ticks(ticks, unit)?)?
                }
            };
            Ok(Some(s))
        }),
        DataType::Timestamp(unit, tz) => {
            let ticks = with_timestamp_array!(array, |_T, arr| {
                arr.values()
                    .get(index)
                    .copied()
                    .ok_or_else(|| exec_datafusion_err!("Timestamp index {index} out of bounds"))
            })?;
            let formatted = if tz.is_some() {
                let mut span = options.cached_span.get();
                let input = WideDateTimeFormatInput::from_utc_ticks_with_span(
                    ticks,
                    *unit,
                    options.timezone,
                    options.timezone_id.as_ref(),
                    &mut span,
                )?;
                options.cached_span.set(span);
                StructuredTemporalOptions::effective_write_format(
                    options.timestamp_format.as_ref(),
                    WRITE_TIMESTAMP_LTZ_DEFAULT,
                )?
                .format_wide(input)?
            } else {
                StructuredTemporalOptions::effective_write_format(
                    options.timestamp_ntz_format.as_ref(),
                    WRITE_TIMESTAMP_NTZ_DEFAULT,
                )?
                .format_wide(WideDateTimeFormatInput::from_ntz_ticks(ticks, *unit)?)?
            };
            Ok(Some(formatted))
        }
        _ => Ok(None),
    }
}

/// Formats a single non-null `Duration` or `Interval` cell directly without per-cell
/// `ArrayFormatter` or `array.slice`. Returns `Ok(None)` for non-interval types.
pub(crate) fn format_interval_value(
    array: &dyn Array,
    index: usize,
    field: Option<&Field>,
) -> Result<Option<String>> {
    let qualifier = field
        .map(field_spark_interval_metadata)
        .transpose()?
        .flatten();
    macro_rules! read_val {
        ($ty:ty) => {{
            let a = array
                .as_primitive_opt::<$ty>()
                .ok_or_else(|| exec_datafusion_err!("expected {} array", stringify!($ty)))?;
            *a.values()
                .get(index)
                .ok_or_else(|| exec_datafusion_err!("interval index {index} out of bounds"))?
        }};
    }
    let s = match array.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            DurationSecondFormatter(read_val!(DurationSecondType)).to_string()
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            DurationMillisecondFormatter(read_val!(DurationMillisecondType)).to_string()
        }
        DataType::Duration(TimeUnit::Microsecond) => match qualifier {
            Some(SparkIntervalMetadata::DayTime {
                start_field,
                end_field,
            }) => SparkDayTimeIntervalFormatter(
                read_val!(DurationMicrosecondType),
                start_field,
                end_field,
            )
            .to_string(),
            _ => DurationMicrosecondFormatter(read_val!(DurationMicrosecondType)).to_string(),
        },
        DataType::Duration(TimeUnit::Nanosecond) => {
            DurationNanosecondFormatter(read_val!(DurationNanosecondType)).to_string()
        }
        DataType::Interval(IntervalUnit::YearMonth) => match qualifier {
            Some(SparkIntervalMetadata::YearMonth {
                start_field,
                end_field,
            }) => SparkYearMonthIntervalFormatter(
                read_val!(IntervalYearMonthType),
                start_field,
                end_field,
            )
            .to_string(),
            _ => IntervalYearMonthFormatter(read_val!(IntervalYearMonthType)).to_string(),
        },
        DataType::Interval(IntervalUnit::DayTime) => {
            IntervalDayTimeFormatter(read_val!(IntervalDayTimeType)).to_string()
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            IntervalMonthDayNanoFormatter(read_val!(IntervalMonthDayNanoType)).to_string()
        }
        _ => return Ok(None),
    };
    Ok(Some(s))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParsedTemporalValue {
    Date32(i32),
    Date64(i64),
    Time32Second(i32),
    Time32Millisecond(i32),
    Time64Microsecond(i64),
    Time64Nanosecond(i64),
    Timestamp {
        ticks: i64,
        unit: TimeUnit,
        is_ltz: bool,
    },
}

/// Unwraps `Dictionary` / `RunEndEncoded` layers on `field`, merging any inner REE value metadata.
pub(crate) fn unwrap_encoded_field(field: &Field) -> Field {
    let mut current_dt = field.data_type();
    let mut metadata: HashMap<String, String> = field.metadata().clone().into();
    loop {
        match current_dt {
            DataType::Dictionary(_, value_type) => current_dt = value_type.as_ref(),
            DataType::RunEndEncoded(_, values_field) => {
                for (k, v) in values_field.metadata() {
                    metadata.entry(k.clone()).or_insert_with(|| v.clone());
                }
                current_dt = values_field.data_type();
            }
            _ => break,
        }
    }
    Field::new(field.name(), current_dt.clone(), field.is_nullable()).with_metadata(metadata)
}

#[inline]
pub(crate) fn is_just_time_iso(value: &str) -> bool {
    let bytes = value
        .trim_matches(|c: char| c <= ' ' || c == '\x7f')
        .as_bytes();
    bytes.first() == Some(&b'T') || bytes.iter().find(|b| !b.is_ascii_digit()) == Some(&b':')
}

pub(crate) fn parse_structured_date32(
    value: &str,
    options: &StructuredTemporalOptions,
) -> Result<i32> {
    match options.date_format.as_ref() {
        Some(fmt) => fmt.parse_wide(value)?.to_date32(),
        None => parse_date_string(value)
            .ok_or_else(|| exec_datafusion_err!("Failed to parse date '{value}'")),
    }
}

pub(crate) fn parse_structured_timestamp(
    value: &str,
    unit: TimeUnit,
    is_ltz: bool,
    options: &StructuredTemporalOptions,
) -> Result<i64> {
    let custom = if is_ltz {
        options.timestamp_format.as_ref()
    } else {
        options.timestamp_ntz_format.as_ref()
    };
    if let Some(fmt) = custom {
        let parsed = fmt.parse_wide(value)?;
        return if is_ltz {
            parsed.to_utc_ticks(unit, &options.timezone)
        } else {
            parsed.to_ntz_ticks(unit, false)
        };
    }
    if !is_ltz && is_just_time_iso(value) {
        return exec_err!("Failed to parse TIMESTAMP_NTZ '{value}'");
    }
    parse_iso_timestamp_ticks(
        value,
        unit,
        is_ltz,
        &options.timezone,
        TimestampParseOptions {
            allow_tz_for_ntz: false,
            allow_just_time: true,
            just_time_date_days: None,
            now_utc_micros: Some(options.query_start_utc_micros),
        },
    )
    .map_err(|err| match err {
        TimestampParseError::InvalidSyntax => {
            exec_datafusion_err!("Failed to parse timestamp '{value}'")
        }
        TimestampParseError::InvalidTimeZone(tz) => {
            exec_datafusion_err!("Invalid embedded timezone '{tz}' in '{value}'")
        }
        TimestampParseError::Overflow => {
            exec_datafusion_err!("Timestamp '{value}' overflows {unit:?}")
        }
    })
}

pub(crate) fn parse_structured_time_nanos(
    value: &str,
    options: &StructuredTemporalOptions,
) -> Result<i64> {
    match options.time_format.as_ref() {
        Some(fmt) => Ok(fmt.parse_wide(value)?.to_time_nanos()),
        None => parse_time_nanoseconds(value)
            .ok_or_else(|| exec_datafusion_err!("Failed to parse time '{value}'")),
    }
}

pub(crate) fn parse_temporal_value(
    value: &str,
    target: &DataType,
    options: &StructuredTemporalOptions,
) -> Result<ParsedTemporalValue> {
    match target {
        DataType::Date32 => Ok(ParsedTemporalValue::Date32(parse_structured_date32(
            value, options,
        )?)),
        DataType::Date64 => {
            let days = parse_structured_date32(value, options)?;
            let ms = i64::from(days).checked_mul(MILLIS_PER_DAY).ok_or_else(|| {
                exec_datafusion_err!("Date32 {days} overflows Date64 milliseconds")
            })?;
            Ok(ParsedTemporalValue::Date64(ms))
        }
        DataType::Time32(TimeUnit::Second) => {
            let s = i32::try_from(
                parse_structured_time_nanos(value, options)?.div_euclid(NANOS_PER_SECOND),
            )
            .map_err(|_| exec_datafusion_err!("Time32(Second) overflow for '{value}'"))?;
            Ok(ParsedTemporalValue::Time32Second(s))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let ms = i32::try_from(
                parse_structured_time_nanos(value, options)?
                    .div_euclid(NANOS_PER_SECOND / MILLIS_PER_SECOND),
            )
            .map_err(|_| exec_datafusion_err!("Time32(Millisecond) overflow for '{value}'"))?;
            Ok(ParsedTemporalValue::Time32Millisecond(ms))
        }
        DataType::Time64(TimeUnit::Microsecond) => Ok(ParsedTemporalValue::Time64Microsecond(
            parse_structured_time_nanos(value, options)?.div_euclid(1_000),
        )),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(ParsedTemporalValue::Time64Nanosecond(
            parse_structured_time_nanos(value, options)?,
        )),
        DataType::Timestamp(unit, tz) => {
            let is_ltz = tz.is_some();
            let ticks = parse_structured_timestamp(value, *unit, is_ltz, options)?;
            Ok(ParsedTemporalValue::Timestamp {
                ticks,
                unit: *unit,
                is_ltz,
            })
        }
        other => exec_err!("unsupported temporal target type: {other}"),
    }
}
