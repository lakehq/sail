// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, MapArray, RunArray, Time32MillisecondBuilder, Time32SecondBuilder,
    Time64MicrosecondBuilder, Time64NanosecondBuilder, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowPrimitiveType, DataType, Date32Type, Date64Type, Decimal32Type,
    Decimal64Type, Decimal128Type, Decimal256Type, DecimalType, Field, FieldRef, Float16Type,
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, IntervalUnit,
    RunEndIndexType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, plan_datafusion_err,
    plan_err,
};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND, civil_from_days,
    truncate_nanos, write_iso_date, write_iso_time,
};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseError, TimestampParseOptions, parse_date_string,
    parse_iso_timestamp_ticks_with_cache, parse_time_nanoseconds,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec::{
    self, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
    SparkIntervalMetadata,
};
use sail_common_datafusion::data_type::{DataTypeResolver, unwrap_dictionary_and_ree};
use sail_common_datafusion::display::{write_spark_f32, write_spark_f64};
use sail_common_datafusion::formatter::write_hex_bytes;
use sail_common_datafusion::metadata::{field_spark_interval_metadata, field_time_precision};
use sail_common_datafusion::session::time_zone::effective_query_start_utc_micros;
use sail_sql_analyzer::literal::interval::{IntervalValue, parse_interval_with_qualifier};
use sail_sql_analyzer::parser::parse_interval;

pub(crate) use crate::scalar::datetime::utils::common::PinnedTimeZone;
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, make_timestamp_scalar, unpack_array_if_encoded,
};
use crate::scalar::datetime::utils::format::{
    DateTimeFormat, WideDateTimeFormatInput, ZoneRule, resolve_zone_rule,
};

pub(crate) const WRITE_TIMESTAMP_LTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]";
pub(crate) const WRITE_TIMESTAMP_NTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS]";
pub(crate) const DATE_FORMAT_DEFAULT: &str = "yyyy-MM-dd";

#[inline]
fn parse_spark_timezone(tz: &str) -> Result<SparkTimeZone> {
    SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}"))
}

#[inline]
fn read_prim<T: ArrowPrimitiveType>(array: &dyn Array, index: usize) -> Result<T::Native> {
    let arr = array
        .as_primitive_opt::<T>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", T::DATA_TYPE))?;
    arr.values()
        .get(index)
        .copied()
        .ok_or_else(|| exec_datafusion_err!("{} index {index} out of bounds", T::DATA_TYPE))
}

/// Writes a non-null primitive (`Boolean`, `Int*`, `UInt*`, `Float16`, `Float32`, `Float64`),
/// decimal (`Decimal32` / `Decimal64` / `Decimal128` / `Decimal256`), string (`Utf8` /
/// `LargeUtf8` / `Utf8View`), or binary (`Binary` / `LargeBinary` / `BinaryView` /
/// `FixedSizeBinary`) cell directly from `array` at `index` into `out` in Spark's plain display
/// form (shared by `to_csv` and `to_xml`) with zero intermediate `ScalarValue` or heap clones.
/// Returns `Ok(false)` for unhandled types.
pub(crate) fn write_primitive_cell_display(
    array: &dyn Array,
    index: usize,
    out: &mut String,
) -> Result<bool> {
    match array.data_type() {
        DataType::Boolean => {
            let arr = array
                .as_boolean_opt()
                .ok_or_else(|| exec_datafusion_err!("expected BooleanArray"))?;
            if index >= arr.len() {
                return exec_err!("Boolean index {index} out of bounds");
            }
            let _ = write!(out, "{}", arr.value(index));
        }
        DataType::Int8 => {
            let _ = write!(out, "{}", read_prim::<Int8Type>(array, index)?);
        }
        DataType::Int16 => {
            let _ = write!(out, "{}", read_prim::<Int16Type>(array, index)?);
        }
        DataType::Int32 => {
            let _ = write!(out, "{}", read_prim::<Int32Type>(array, index)?);
        }
        DataType::Int64 => {
            let _ = write!(out, "{}", read_prim::<Int64Type>(array, index)?);
        }
        DataType::UInt8 => {
            let _ = write!(out, "{}", read_prim::<UInt8Type>(array, index)?);
        }
        DataType::UInt16 => {
            let _ = write!(out, "{}", read_prim::<UInt16Type>(array, index)?);
        }
        DataType::UInt32 => {
            let _ = write!(out, "{}", read_prim::<UInt32Type>(array, index)?);
        }
        DataType::UInt64 => {
            let _ = write!(out, "{}", read_prim::<UInt64Type>(array, index)?);
        }
        DataType::Float16 => {
            let _ = write!(out, "{}", read_prim::<Float16Type>(array, index)?);
        }
        DataType::Float32 => {
            let _ = write_spark_f32(read_prim::<Float32Type>(array, index)?, out);
        }
        DataType::Float64 => {
            let _ = write_spark_f64(read_prim::<Float64Type>(array, index)?, out);
        }
        DataType::Decimal32(p, scale) => {
            let raw = read_prim::<Decimal32Type>(array, index)?;
            out.push_str(&Decimal32Type::format_decimal(raw, *p, *scale));
        }
        DataType::Decimal64(p, scale) => {
            let raw = read_prim::<Decimal64Type>(array, index)?;
            out.push_str(&Decimal64Type::format_decimal(raw, *p, *scale));
        }
        DataType::Decimal128(p, scale) => {
            let raw = read_prim::<Decimal128Type>(array, index)?;
            out.push_str(&Decimal128Type::format_decimal(raw, *p, *scale));
        }
        DataType::Decimal256(p, scale) => {
            let raw = read_prim::<Decimal256Type>(array, index)?;
            out.push_str(&Decimal256Type::format_decimal(raw, *p, *scale));
        }
        DataType::Utf8 => {
            let arr = array
                .as_string_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("expected StringArray"))?;
            if index >= arr.len() {
                return exec_err!("Utf8 index {index} out of bounds");
            }
            out.push_str(arr.value(index));
        }
        DataType::LargeUtf8 => {
            let arr = array
                .as_string_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("expected LargeStringArray"))?;
            if index >= arr.len() {
                return exec_err!("LargeUtf8 index {index} out of bounds");
            }
            out.push_str(arr.value(index));
        }
        DataType::Utf8View => {
            let arr = array
                .as_string_view_opt()
                .ok_or_else(|| exec_datafusion_err!("expected StringViewArray"))?;
            if index >= arr.len() {
                return exec_err!("Utf8View index {index} out of bounds");
            }
            out.push_str(arr.value(index));
        }
        DataType::Binary => {
            let arr = array
                .as_binary_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("expected BinaryArray"))?;
            if index >= arr.len() {
                return exec_err!("Binary index {index} out of bounds");
            }
            write_hex_bytes(arr.value(index), out);
        }
        DataType::LargeBinary => {
            let arr = array
                .as_binary_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("expected LargeBinaryArray"))?;
            if index >= arr.len() {
                return exec_err!("LargeBinary index {index} out of bounds");
            }
            write_hex_bytes(arr.value(index), out);
        }
        DataType::BinaryView => {
            let arr = array
                .as_binary_view_opt()
                .ok_or_else(|| exec_datafusion_err!("expected BinaryViewArray"))?;
            if index >= arr.len() {
                return exec_err!("BinaryView index {index} out of bounds");
            }
            write_hex_bytes(arr.value(index), out);
        }
        DataType::FixedSizeBinary(_) => {
            let arr = array
                .as_fixed_size_binary_opt()
                .ok_or_else(|| exec_datafusion_err!("expected FixedSizeBinaryArray"))?;
            if index >= arr.len() {
                return exec_err!("FixedSizeBinary index {index} out of bounds");
            }
            write_hex_bytes(arr.value(index), out);
        }
        _ => return Ok(false),
    }
    Ok(true)
}

pub(crate) fn resolve_structured_data_type(
    dt: &spec::DataType,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<DataType> {
    let resolver = DataTypeResolver {
        session_timezone: Arc::from(session_timezone),
        default_timestamp_ltz: !timestamp_ntz,
        use_large_var_types: false,
    };
    let dt = match dt {
        spec::DataType::UserDefined { sql_type, .. } => sql_type,
        dt => dt,
    };
    resolver
        .resolve_data_type(dt)
        .map_err(|e| DataFusionError::Plan(e.to_string()))
}

pub(crate) fn string_options_map_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            SAIL_MAP_FIELD_NAME,
            DataType::Struct(
                vec![
                    Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                    Field::new(SAIL_MAP_VALUE_FIELD_NAME, DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
}

/// Validates that `dt` is `Null` or a `Map` whose keys and values are string-like (`Utf8`,
/// `LargeUtf8`, `Utf8View`, or `Null`), coercing it to `Map<Utf8, Utf8>`.
pub(crate) fn coerce_string_options_map(dt: &DataType, fn_name: &str) -> Result<DataType> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Null => Ok(string_options_map_type()),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                let is_str_or_null = |f: &FieldRef| {
                    let leaf = unwrap_dictionary_and_ree(f.data_type());
                    leaf.is_string() || leaf.is_null()
                };
                if fields.iter().all(is_str_or_null) {
                    Ok(string_options_map_type())
                } else {
                    plan_err!(
                        "[INVALID_OPTIONS.NON_STRING_TYPE] Invalid options for `{fn_name}`: \
                         keys and values must be of string type, got {dt}"
                    )
                }
            }
            _ => plan_err!("invalid options map type for `{fn_name}`: {dt}"),
        },
        other => plan_err!(
            "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options for `{fn_name}`: \
             Must use the `map()` function for options, got {other}."
        ),
    }
}

/// Short-circuits structured format UDFs when `number_rows == 0` or the primary (`args[0]`)
/// input is all-null. Callers must run structural option checks before invoking this helper.
pub(crate) fn short_circuit_first_arg_empty_or_null(
    args: &[ColumnarValue],
    return_type: &DataType,
    number_rows: usize,
) -> Result<Option<ColumnarValue>> {
    let Some(first) = args.first() else {
        return Ok(None);
    };
    let effective_rows = match first {
        ColumnarValue::Array(a) => a.len(),
        ColumnarValue::Scalar(_) => args
            .iter()
            .find_map(|arg| match arg {
                ColumnarValue::Array(a) => Some(a.len()),
                ColumnarValue::Scalar(_) => None,
            })
            .unwrap_or(number_rows),
    };
    if effective_rows == 0 && args.iter().any(|a| matches!(a, ColumnarValue::Array(_))) {
        return Ok(Some(ColumnarValue::Array(new_empty_array(return_type))));
    }
    let all_null = match first {
        ColumnarValue::Scalar(s) => s.is_null(),
        ColumnarValue::Array(a) => match a.data_type() {
            DataType::Null => true,
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => {
                a.is_empty() || a.logical_null_count() == a.len()
            }
            _ => a.is_empty() || a.null_count() == a.len(),
        },
    };
    if !all_null {
        return Ok(None);
    }
    if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
        Ok(Some(ColumnarValue::Scalar(ScalarValue::try_new_null(
            return_type,
        )?)))
    } else {
        Ok(Some(ColumnarValue::Array(new_null_array(
            return_type,
            effective_rows,
        ))))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NullEntryPolicy {
    /// Skip null keys; allow null values to clear/shadow earlier entries.
    IgnoreNullKeysAllowNullValues,
    /// Return a `Plan` error if any entry has a null key or null value (including shadowed entries).
    RejectAnyNullPlan,
    /// Return a `Plan` error on null keys; stringify null values as `"null"` (Spark `ExprUtils`).
    RejectNullKeysNullValueAsStr,
}

/// Case-insensitive options map extracted from row `0` of a Spark `MAP<STRING, STRING>` options
/// argument, retaining original key casing for error reporting.
#[derive(Debug, Default, Clone)]
pub(crate) struct StructuredOptionsMap {
    entries: BTreeMap<String, (String, Option<String>)>,
}

impl StructuredOptionsMap {
    pub(crate) fn parse_map(
        map: &MapArray,
        policy: NullEntryPolicy,
        fn_name: &str,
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
            match (keys.value_at(i), values.value_at(i), policy) {
                (None, _, NullEntryPolicy::IgnoreNullKeysAllowNullValues) => continue,
                (None, _, NullEntryPolicy::RejectAnyNullPlan)
                | (Some(_), None, NullEntryPolicy::RejectAnyNullPlan) => {
                    return plan_err!("Unexpected null options key or value in `{fn_name}`");
                }
                (None, _, NullEntryPolicy::RejectNullKeysNullValueAsStr) => {
                    return plan_err!("{fn_name} options must not contain null keys");
                }
                (Some(k), None, NullEntryPolicy::RejectNullKeysNullValueAsStr) => {
                    entries.insert(
                        k.to_ascii_lowercase(),
                        (k.to_owned(), Some("null".to_owned())),
                    );
                }
                (Some(k), v, _) => {
                    entries.insert(k.to_ascii_lowercase(), (k.to_owned(), v.map(str::to_owned)));
                }
            }
        }
        Ok(Self { entries })
    }

    pub(crate) fn parse_columnar(
        col: &ColumnarValue,
        policy: NullEntryPolicy,
        fn_name: &str,
    ) -> Result<Self> {
        let array = unpack_array_if_encoded(&col.to_array(1)?)?;
        if array.data_type().is_null() {
            return Ok(Self::default());
        }
        let map = array.as_map_opt().ok_or_else(|| {
            plan_datafusion_err!(
                "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options for `{fn_name}`: \
                 Must use the `map()` function for options, got {}.",
                array.data_type()
            )
        })?;
        Self::parse_map(map, policy, fn_name)
    }

    #[inline]
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .get(&key.to_ascii_lowercase())
            .and_then(|(_, v)| v.as_deref())
    }

    pub(crate) fn get_bool(&self, key: &str, default: bool) -> Result<bool> {
        let Some((orig_key, Some(value))) = self.entries.get(&key.to_ascii_lowercase()) else {
            return Ok(default);
        };
        if value.eq_ignore_ascii_case("true") {
            Ok(true)
        } else if value.eq_ignore_ascii_case("false") {
            Ok(false)
        } else {
            plan_err!("Invalid boolean value `{value}` for option `{orig_key}`")
        }
    }

    #[inline]
    pub(crate) fn entries(&self) -> &BTreeMap<String, (String, Option<String>)> {
        &self.entries
    }
}

/// Shared per-batch temporal options for structured format readers/inferences (`from_*`,
/// `schema_of_*`) and builders of [`ResolvedWriteTemporalOptions`] (`to_*`).
#[derive(Debug, Clone)]
pub(crate) struct StructuredTemporalOptions {
    pub timezone: SparkTimeZone,
    pub timezone_id: Arc<str>,
    pub date_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_format: Option<Arc<DateTimeFormat>>,
    pub timestamp_ntz_format: Option<Arc<DateTimeFormat>>,
    pub time_format: Option<Arc<DateTimeFormat>>,
    pub query_start_utc_micros: i64,
    parse_cache: RefCell<TimestampParseCache>,
}

impl StructuredTemporalOptions {
    pub(crate) fn new(session_timezone: &PinnedTimeZone, config: &ConfigOptions) -> Result<Self> {
        Ok(Self {
            timezone: session_timezone.resolve()?,
            timezone_id: Arc::clone(session_timezone.as_arc()),
            date_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            time_format: None,
            query_start_utc_micros: effective_query_start_utc_micros(config, None),
            parse_cache: RefCell::new(TimestampParseCache::default()),
        })
    }

    pub(crate) fn from_lookup<'a>(
        session_timezone: &PinnedTimeZone,
        config: &ConfigOptions,
        for_write: bool,
        get: impl Fn(&str) -> Option<&'a str>,
    ) -> Result<Self> {
        let (timezone_id, timezone) = match get("timeZone") {
            Some(tz) => (Arc::from(tz), parse_spark_timezone(tz)?),
            None => (
                Arc::clone(session_timezone.as_arc()),
                session_timezone.resolve()?,
            ),
        };
        let compile: fn(&str) -> Result<Arc<DateTimeFormat>> = if for_write {
            DateTimeFormat::for_formatting_cached
        } else {
            DateTimeFormat::for_parsing_cached
        };
        Ok(Self {
            timezone,
            timezone_id,
            date_format: get("dateFormat").map(compile).transpose()?,
            timestamp_format: get("timestampFormat").map(compile).transpose()?,
            timestamp_ntz_format: get("timestampNTZFormat").map(compile).transpose()?,
            time_format: get("timeFormat").map(compile).transpose()?,
            query_start_utc_micros: effective_query_start_utc_micros(config, None),
            parse_cache: RefCell::new(TimestampParseCache::default()),
        })
    }

    pub(crate) fn from_options_map(
        session_timezone: &PinnedTimeZone,
        config: &ConfigOptions,
        options: &StructuredOptionsMap,
        for_write: bool,
    ) -> Result<Self> {
        Self::from_lookup(session_timezone, config, for_write, |k| options.get(k))
    }

    /// Pre-resolves default write formats and zone rule once per batch so row loops perform
    /// zero `OnceLock` lookups or `Arc::clone`s.
    pub(crate) fn into_write_options(self) -> Result<ResolvedWriteTemporalOptions> {
        let timestamp_format = match self.timestamp_format {
            Some(fmt) => fmt,
            None => DateTimeFormat::for_formatting_cached(WRITE_TIMESTAMP_LTZ_DEFAULT)?,
        };
        let timestamp_ntz_format = match self.timestamp_ntz_format {
            Some(fmt) => fmt,
            None => DateTimeFormat::for_formatting_cached(WRITE_TIMESTAMP_NTZ_DEFAULT)?,
        };
        let zone_rule = resolve_zone_rule(self.timezone, self.timezone_id.as_ref());
        Ok(ResolvedWriteTemporalOptions {
            timezone: self.timezone,
            timezone_id: self.timezone_id,
            zone_rule,
            date_format: self.date_format,
            timestamp_format,
            timestamp_ntz_format,
            time_format: self.time_format,
            cached_span: None,
        })
    }
}

/// Pre-resolved per-batch temporal formatting state with inline `UtcSpan` & `ZoneRule` caching.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedWriteTemporalOptions {
    pub timezone: SparkTimeZone,
    pub timezone_id: Arc<str>,
    zone_rule: Option<&'static ZoneRule>,
    pub(crate) date_format: Option<Arc<DateTimeFormat>>,
    pub(crate) timestamp_format: Arc<DateTimeFormat>,
    pub(crate) timestamp_ntz_format: Arc<DateTimeFormat>,
    pub(crate) time_format: Option<Arc<DateTimeFormat>>,
    cached_span: Option<UtcSpan>,
}

/// Writes a single non-null temporal cell (`Date*`, `Time*`, `Timestamp*`) directly into `out`
/// with zero per-row `OnceLock`/`Arc::clone`/`String` allocations. Returns `Ok(false)` for
/// non-temporal types.
pub(crate) fn write_temporal_value(
    array: &dyn Array,
    index: usize,
    opts: &mut ResolvedWriteTemporalOptions,
    out: &mut String,
) -> Result<bool> {
    match array.data_type() {
        DataType::Date32 => {
            let days = read_prim::<Date32Type>(array, index)?;
            match opts.date_format.as_ref() {
                Some(fmt) => fmt.write_into(WideDateTimeFormatInput::from_date32(days)?, out)?,
                None => {
                    let (y, m, d) = civil_from_days(i64::from(days));
                    write_iso_date(out, y, m, d)
                        .map_err(|e| exec_datafusion_err!("failed to format Date32: {e}"))?;
                }
            }
            Ok(true)
        }
        DataType::Date64 => {
            let ms = read_prim::<Date64Type>(array, index)?;
            match opts.date_format.as_ref() {
                Some(fmt) => fmt.write_into(WideDateTimeFormatInput::from_date64(ms)?, out)?,
                None => {
                    let (y, m, d) = civil_from_days(ms.div_euclid(MILLIS_PER_DAY));
                    write_iso_date(out, y, m, d)
                        .map_err(|e| exec_datafusion_err!("failed to format Date64: {e}"))?;
                }
            }
            Ok(true)
        }
        DataType::Time32(unit) | DataType::Time64(unit) => {
            let ticks = match (array.data_type(), unit) {
                (DataType::Time32(_), TimeUnit::Second) => {
                    i64::from(read_prim::<Time32SecondType>(array, index)?)
                }
                (DataType::Time32(_), TimeUnit::Millisecond) => {
                    i64::from(read_prim::<Time32MillisecondType>(array, index)?)
                }
                (DataType::Time64(_), TimeUnit::Microsecond) => {
                    read_prim::<Time64MicrosecondType>(array, index)?
                }
                (DataType::Time64(_), TimeUnit::Nanosecond) => {
                    read_prim::<Time64NanosecondType>(array, index)?
                }
                (other, _) => return exec_err!("unsupported TIME type: {other}"),
            };
            match opts.time_format.as_ref() {
                Some(fmt) => {
                    fmt.write_into(WideDateTimeFormatInput::from_time_ticks(ticks, *unit)?, out)?;
                }
                None => {
                    write_iso_time(out, ticks, *unit).map_err(|e| exec_datafusion_err!("{e}"))?
                }
            }
            Ok(true)
        }
        DataType::Timestamp(unit, tz) => {
            let ticks = match unit {
                TimeUnit::Second => read_prim::<TimestampSecondType>(array, index)?,
                TimeUnit::Millisecond => read_prim::<TimestampMillisecondType>(array, index)?,
                TimeUnit::Microsecond => read_prim::<TimestampMicrosecondType>(array, index)?,
                TimeUnit::Nanosecond => read_prim::<TimestampNanosecondType>(array, index)?,
            };
            if tz.is_some() {
                let input = WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                    ticks,
                    *unit,
                    opts.timezone,
                    opts.timezone_id.as_ref(),
                    opts.zone_rule,
                    &mut opts.cached_span,
                )?;
                opts.timestamp_format.write_into(input, out)?;
            } else {
                opts.timestamp_ntz_format
                    .write_into(WideDateTimeFormatInput::from_ntz_ticks(ticks, *unit)?, out)?;
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Extracts `SparkIntervalMetadata` only when `field` is a `Duration` or `Interval` type,
/// avoiding metadata map lookups and JSON parsing on non-interval columns.
#[inline]
pub(crate) fn interval_metadata_for_field(
    field: Option<&Field>,
) -> Result<Option<SparkIntervalMetadata>> {
    let Some(field) = field else {
        return Ok(None);
    };
    if !matches!(
        unwrap_dictionary_and_ree(field.data_type()),
        DataType::Duration(_) | DataType::Interval(_)
    ) {
        return Ok(None);
    }
    field_spark_interval_metadata(field)
}

fn resolve_dict_cell<K: ArrowDictionaryKeyType>(
    array: &dyn Array,
    index: usize,
) -> Result<Option<(&dyn Array, usize)>> {
    let dict = array
        .as_dictionary_opt::<K>()
        .ok_or_else(|| exec_datafusion_err!("expected DictionaryArray"))?;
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
    resolve_encoded_cell(run.values().as_ref(), run.get_physical_index(index))
}

#[cold]
fn resolve_encoded_cell_slow(
    array: &dyn Array,
    index: usize,
) -> Result<Option<(&dyn Array, usize)>> {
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

/// Peels `Dictionary` / `RunEndEncoded` layers at `index` in place (zero `slice` / `take`),
/// returning `Ok(None)` when logically `NULL` or out of bounds.
#[inline]
pub(crate) fn resolve_encoded_cell(
    array: &dyn Array,
    index: usize,
) -> Result<Option<(&dyn Array, usize)>> {
    if index >= array.len() || array.is_null(index) || array.data_type().is_null() {
        return Ok(None);
    }
    if !matches!(
        array.data_type(),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        return Ok(Some((array, index)));
    }
    resolve_encoded_cell_slow(array, index)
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
    let parse_opts = TimestampParseOptions {
        allow_tz_for_ntz: false,
        allow_just_time: true,
        just_time_date_days: None,
        now_utc_micros: Some(options.query_start_utc_micros),
    };
    let parsed = if let Ok(mut cache) = options.parse_cache.try_borrow_mut() {
        parse_iso_timestamp_ticks_with_cache(
            value,
            unit,
            is_ltz,
            &options.timezone,
            parse_opts,
            &mut cache,
        )
    } else {
        let mut fallback = TimestampParseCache::default();
        parse_iso_timestamp_ticks_with_cache(
            value,
            unit,
            is_ltz,
            &options.timezone,
            parse_opts,
            &mut fallback,
        )
    };
    parsed.map_err(|err| match err {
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

pub(crate) fn parse_structured_temporal_field_scalar(
    value: &str,
    field: &Field,
    options: &StructuredTemporalOptions,
) -> Result<ScalarValue> {
    match field.data_type() {
        DataType::Date32 => Ok(ScalarValue::Date32(Some(parse_structured_date32(
            value, options,
        )?))),
        DataType::Date64 => {
            let days = parse_structured_date32(value, options)?;
            let ms = i64::from(days).checked_mul(MILLIS_PER_DAY).ok_or_else(|| {
                exec_datafusion_err!("Date32 {days} overflows Date64 milliseconds")
            })?;
            Ok(ScalarValue::Date64(Some(ms)))
        }
        DataType::Time32(TimeUnit::Second) => {
            let s = i32::try_from(
                parse_structured_time_nanos(value, options)?.div_euclid(NANOS_PER_SECOND),
            )
            .map_err(|_| exec_datafusion_err!("Time32(Second) overflow for '{value}'"))?;
            Ok(ScalarValue::Time32Second(Some(s)))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let p = field_time_precision(field).unwrap_or(3).min(3);
            let ns = truncate_nanos(parse_structured_time_nanos(value, options)?, p);
            let ms = i32::try_from(ns.div_euclid(NANOS_PER_MILLI))
                .map_err(|_| exec_datafusion_err!("Time32(Millisecond) overflow for '{value}'"))?;
            Ok(ScalarValue::Time32Millisecond(Some(ms)))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let p = field_time_precision(field).unwrap_or(6).min(6);
            let ns = truncate_nanos(parse_structured_time_nanos(value, options)?, p);
            Ok(ScalarValue::Time64Microsecond(Some(
                ns.div_euclid(NANOS_PER_MICRO),
            )))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let p = field_time_precision(field).unwrap_or(9).min(9);
            let ns = truncate_nanos(parse_structured_time_nanos(value, options)?, p);
            Ok(ScalarValue::Time64Nanosecond(Some(ns)))
        }
        DataType::Timestamp(unit, tz) => {
            let ticks = parse_structured_timestamp(value, *unit, tz.is_some(), options)?;
            Ok(make_timestamp_scalar(ticks, *unit, tz.clone()))
        }
        other => exec_err!("unsupported temporal target type: {other}"),
    }
}

pub(crate) fn parse_structured_ansi_interval_scalar(
    value: &str,
    data_type: &DataType,
    qualifier: Option<SparkIntervalMetadata>,
) -> Result<ScalarValue> {
    let parsed = match qualifier {
        Some(qualifier) => parse_interval_with_qualifier(value, qualifier),
        None => parse_interval(value),
    }
    .map_err(|e| exec_datafusion_err!("{e}"))?;
    match (data_type, parsed) {
        (
            DataType::Duration(TimeUnit::Microsecond),
            IntervalValue::Microsecond { microseconds, .. },
        ) => Ok(ScalarValue::DurationMicrosecond(Some(microseconds))),
        (DataType::Duration(TimeUnit::Microsecond), _) => {
            exec_err!("expected day time interval, but got: {value}")
        }
        (DataType::Interval(IntervalUnit::YearMonth), IntervalValue::YearMonth { months, .. }) => {
            Ok(ScalarValue::IntervalYearMonth(Some(months)))
        }
        (DataType::Interval(IntervalUnit::YearMonth), _) => {
            exec_err!("expected year month interval, but got: {value}")
        }
        (other, _) => exec_err!("expected an ANSI interval type, got {other}"),
    }
}

/// Direct `PrimitiveBuilder`-backed `TIME` builder (`K6`) supporting Spark 4.x 2-tier
/// `Time64(Microsecond | Nanosecond)` with `"SPARK::time::precision"` quantization (`0..=9`)
/// and foreign Arrow `Time32(Second | Millisecond)` without `Vec<Option<i64>>` allocations.
#[derive(Debug)]
pub(crate) enum TimeArrayBuilder {
    Second(Time32SecondBuilder),
    Millisecond {
        builder: Time32MillisecondBuilder,
        precision: u8,
    },
    Microsecond {
        builder: Time64MicrosecondBuilder,
        precision: u8,
    },
    Nanosecond {
        builder: Time64NanosecondBuilder,
        precision: u8,
    },
}

impl TimeArrayBuilder {
    pub(crate) fn try_from_field(field: &Field, capacity: usize) -> Result<Self> {
        let meta_p = field_time_precision(field);
        match field.data_type() {
            DataType::Time32(TimeUnit::Second) => {
                Ok(Self::Second(Time32SecondBuilder::with_capacity(capacity)))
            }
            DataType::Time32(TimeUnit::Millisecond) => Ok(Self::Millisecond {
                builder: Time32MillisecondBuilder::with_capacity(capacity),
                precision: meta_p.unwrap_or(3).min(3),
            }),
            DataType::Time64(TimeUnit::Microsecond) => Ok(Self::Microsecond {
                builder: Time64MicrosecondBuilder::with_capacity(capacity),
                precision: meta_p.unwrap_or(6).min(6),
            }),
            DataType::Time64(TimeUnit::Nanosecond) => Ok(Self::Nanosecond {
                builder: Time64NanosecondBuilder::with_capacity(capacity),
                precision: meta_p.unwrap_or(9).min(9),
            }),
            other => exec_err!("expected TIME field, got {other}"),
        }
    }

    #[inline]
    pub(crate) fn append_nanos(&mut self, nanos: i64) -> Result<()> {
        match self {
            Self::Second(b) => {
                let s = i32::try_from(nanos.div_euclid(NANOS_PER_SECOND))
                    .map_err(|_| exec_datafusion_err!("Time32(Second) overflow: {nanos}"))?;
                b.append_value(s);
            }
            Self::Millisecond { builder, precision } => {
                let ms =
                    i32::try_from(truncate_nanos(nanos, *precision).div_euclid(NANOS_PER_MILLI))
                        .map_err(|_| {
                            exec_datafusion_err!("Time32(Millisecond) overflow: {nanos}")
                        })?;
                builder.append_value(ms);
            }
            Self::Microsecond { builder, precision } => {
                builder.append_value(truncate_nanos(nanos, *precision).div_euclid(NANOS_PER_MICRO));
            }
            Self::Nanosecond { builder, precision } => {
                builder.append_value(truncate_nanos(nanos, *precision));
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn append_null(&mut self) {
        match self {
            Self::Second(b) => b.append_null(),
            Self::Millisecond { builder, .. } => builder.append_null(),
            Self::Microsecond { builder, .. } => builder.append_null(),
            Self::Nanosecond { builder, .. } => builder.append_null(),
        }
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Second(mut b) => Arc::new(b.finish()),
            Self::Millisecond { mut builder, .. } => Arc::new(builder.finish()),
            Self::Microsecond { mut builder, .. } => Arc::new(builder.finish()),
            Self::Nanosecond { mut builder, .. } => Arc::new(builder.finish()),
        }
    }
}
