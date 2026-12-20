// SPDX-License-Identifier: Apache-2.0

use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::array::{Array, MapArray, UnionArray, new_empty_array, new_null_array};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, MILLIS_PER_SECOND, NANOS_PER_SECOND, days_from_civil_i128, days_in_month,
};
use sail_common::datetime::format_iso::{
    format_iso_time32_millis, format_iso_time32_seconds, format_iso_time64_micros,
    format_iso_time64_nanos,
};
use sail_common::datetime::parse::{
    parse_date_string, parse_time_nanoseconds, parse_timestamp_string_nanos,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::display::{ArrayFormatter, FormatOptions};

use crate::scalar::datetime::utils::exec::{
    DictKeyView, ReeIndexView, StringColumnAccessor, local_date_for_utc_micros,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, WideDateTimeFormatInput};

pub(crate) const WRITE_TIMESTAMP_LTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]";
pub(crate) const WRITE_TIMESTAMP_NTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS]";
pub(crate) const DATE_FORMAT_DEFAULT: &str = "yyyy-MM-dd";

pub(crate) fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}

pub(crate) type MapRowEntries = Vec<(Option<String>, Option<String>)>;

/// Returns `true` when `array` is logically null at `index` without allocating a
/// `NullBuffer`. Covers physical validity bitmaps, `DataType::Null`, `Dictionary`
/// value-nulls, `RunEndEncoded` run-value nulls, and `Union` child nulls.
pub(crate) fn is_logical_null(array: &dyn Array, index: usize) -> bool {
    if index >= array.len() || array.is_null(index) {
        return true;
    }
    match array.data_type() {
        DataType::Null => true,
        DataType::Dictionary(key_type, _) => {
            let Ok(view) = DictKeyView::try_new(array, key_type) else {
                return false;
            };
            match view.key_at(index) {
                Some(k) => is_logical_null(view.values(), k),
                None => true,
            }
        }
        DataType::RunEndEncoded(index_type, _) => {
            let Ok(view) = ReeIndexView::try_new(array, index_type.data_type()) else {
                return false;
            };
            is_logical_null(view.values(), view.physical_index(index))
        }
        DataType::Union(fields, _) => {
            array
                .as_any()
                .downcast_ref::<UnionArray>()
                .is_some_and(|ua| {
                    let type_id = ua.type_id(index);
                    fields.iter().any(|(id, _)| id == type_id)
                        && is_logical_null(ua.child(type_id).as_ref(), ua.value_offset(index))
                })
        }
        _ => false,
    }
}

/// Returns `true` when `col` is logically `NULL` across all `number_rows` rows, covering
/// `DataType::Null`, `Dictionary` value-nulls, `RunEndEncoded` run-value nulls, `Union` child
/// nulls, and `NULL` scalars without allocating a `NullBuffer`.
pub(crate) fn is_columnar_all_logical_null(col: &ColumnarValue, number_rows: usize) -> bool {
    if number_rows == 0 {
        return true;
    }
    match col {
        ColumnarValue::Scalar(s) => s.is_null(),
        ColumnarValue::Array(a) => {
            a.is_empty() || (0..a.len()).all(|i| is_logical_null(a.as_ref(), i))
        }
    }
}

/// Short-circuits `number_rows == 0` to an empty array of `return_type`, and all-logical-`NULL`
/// `args[0]` to a `NULL` scalar (when all arguments are scalars) or `new_null_array(return_type, number_rows)`.
pub(crate) fn short_circuit_empty_or_null_first_arg(
    args: &[ColumnarValue],
    number_rows: usize,
    return_type: &DataType,
) -> Result<Option<ColumnarValue>> {
    if number_rows == 0 {
        return Ok(Some(ColumnarValue::Array(new_empty_array(return_type))));
    }
    let Some(first_arg) = args.first() else {
        return Ok(None);
    };
    if !is_columnar_all_logical_null(first_arg, number_rows) {
        return Ok(None);
    }
    let all_scalar = args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
    if all_scalar {
        Ok(Some(ColumnarValue::Scalar(ScalarValue::try_new_null(
            return_type,
        )?)))
    } else {
        Ok(Some(ColumnarValue::Array(new_null_array(
            return_type,
            number_rows,
        ))))
    }
}

/// Extracts `(Option<String>, Option<String>)` key-value pairs strictly from sliced row `0`
/// of `map_array`, returning `Ok(None)` when `map_array` is empty or row `0` is `NULL`.
/// Supports all string encodings (`Utf8`, `LargeUtf8`, `Utf8View`, `Dictionary`, `RunEndEncoded`)
/// as well as `DataType::Null` value columns.
pub(crate) fn extract_map_row0_entries(map_array: &MapArray) -> Result<Option<MapRowEntries>> {
    if map_array.is_empty() || map_array.is_null(0) {
        return Ok(None);
    }
    let entry = map_array.value(0);
    let Some(keys_col) = entry
        .column_by_name(SAIL_MAP_KEY_FIELD_NAME)
        .or_else(|| entry.columns().first())
    else {
        return Ok(Some(Vec::new()));
    };
    let Some(values_col) = entry
        .column_by_name(SAIL_MAP_VALUE_FIELD_NAME)
        .or_else(|| entry.columns().get(1))
    else {
        return Ok(Some(Vec::new()));
    };

    let keys = StringColumnAccessor::try_from_array(keys_col.as_ref())?;
    let values = if values_col.data_type().is_null() {
        None
    } else {
        Some(StringColumnAccessor::try_from_array(values_col.as_ref())?)
    };

    let len = entry.len();
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let key = keys.value_at(i).map(str::to_string);
        let val = values
            .as_ref()
            .and_then(|acc| acc.value_at(i))
            .map(str::to_string);
        out.push((key, val));
    }
    Ok(Some(out))
}

/// Parses a structured-data (`from_csv`, `from_json`, `from_xml`, `schema_of_*`) timestamp string
/// into ticks of `unit`:
/// - When `format` is `Some(fmt)`, parses strictly via `DateTimeFormat::parse_wide` (`allow_timezone = false` for `NTZ`).
/// - When `format` is `None`, parses flexibly via Spark ISO rules (`allowTimeZone = false` for `NTZ`).
pub(crate) fn parse_structured_timestamp(
    value: &str,
    unit: TimeUnit,
    is_ltz: bool,
    format: Option<&DateTimeFormat>,
    zone: &SparkTimeZone,
) -> Result<i64> {
    if let Some(fmt) = format {
        let parsed = fmt.parse_wide(value)?;
        return if is_ltz {
            parsed.to_utc_ticks(unit, zone)
        } else {
            parsed.to_ntz_ticks(unit, false)
        };
    }

    let (parsed, sub_micro_nanos) = parse_timestamp_string_nanos(value)
        .ok_or_else(|| exec_datafusion_err!("Failed to parse timestamp '{value}'"))?;

    if !is_ltz {
        if parsed.just_time || parsed.timezone.is_some() {
            return Err(exec_datafusion_err!(
                "Failed to parse TIMESTAMP_NTZ '{value}'"
            ));
        }
        let [year, s1, s2, s3, s4, s5, s6, ..] = parsed.segments;
        let local_micros_i128 = validated_local_micros_i128(year, s1, s2, s3, s4, s5, s6)
            .ok_or_else(|| exec_datafusion_err!("Failed to parse TIMESTAMP_NTZ '{value}'"))?;
        return scale_local_ntz_to_unit(local_micros_i128, sub_micro_nanos, unit)
            .ok_or_else(|| exec_datafusion_err!("Timestamp NTZ '{value}' overflows {unit:?}"));
    }

    let parsed_zone = match parsed.timezone.as_deref() {
        Some(tz_str) => Some(
            SparkTimeZone::parse_embedded(tz_str)
                .map_err(|_| exec_datafusion_err!("Invalid embedded timezone in '{value}'"))?,
        ),
        None => None,
    };
    let eff_tz = parsed_zone.as_ref().unwrap_or(zone);

    let [s0, s1, s2, s3, s4, s5, s6, ..] = parsed.segments;
    let (year, m_raw, d_raw) = if parsed.just_time {
        let now_us = system_now_utc_micros();
        let days = i64::from(local_date_for_utc_micros(now_us, eff_tz));
        let (y, m, d) = sail_common::datetime::calendar::civil_from_days_wide(days)
            .ok_or_else(|| exec_datafusion_err!("Current date out of range"))?;
        (y, i64::from(m), i64::from(d))
    } else {
        (s0, s1, s2)
    };

    let local_micros_i128 = validated_local_micros_i128(year, m_raw, d_raw, s3, s4, s5, s6)
        .ok_or_else(|| exec_datafusion_err!("Failed to parse timestamp '{value}'"))?;

    if let Some(utc_micros) = eff_tz.local_to_utc_micros_i128(local_micros_i128) {
        match unit {
            TimeUnit::Second => Ok(utc_micros.div_euclid(1_000_000)),
            TimeUnit::Millisecond => Ok(utc_micros.div_euclid(1_000)),
            TimeUnit::Microsecond => Ok(utc_micros),
            TimeUnit::Nanosecond => utc_micros
                .checked_mul(1_000)
                .and_then(|ns| ns.checked_add(i64::from(sub_micro_nanos)))
                .ok_or_else(|| exec_datafusion_err!("Timestamp '{value}' overflows nanoseconds")),
        }
    } else if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) {
        let divisor = if unit == TimeUnit::Second {
            1_000_000
        } else {
            1_000
        };
        let local_ticks = i64::try_from(local_micros_i128.div_euclid(divisor))
            .map_err(|_| exec_datafusion_err!("Timestamp '{value}' overflows {unit:?}"))?;
        eff_tz
            .local_to_utc_ticks(local_ticks, unit)
            .ok_or_else(|| exec_datafusion_err!("Timestamp '{value}' overflows {unit:?}"))
    } else {
        Err(exec_datafusion_err!(
            "Timestamp '{value}' overflows microseconds"
        ))
    }
}

fn validated_local_micros_i128(
    year: i64,
    month_raw: i64,
    day_raw: i64,
    hour_raw: i64,
    minute_raw: i64,
    second_raw: i64,
    micros_raw: i64,
) -> Option<i128> {
    let month = u8::try_from(month_raw).ok()?;
    let day = u8::try_from(day_raw).ok()?;
    if day == 0
        || day > days_in_month(year, month)?
        || !(0..24).contains(&hour_raw)
        || !(0..60).contains(&minute_raw)
        || !(0..60).contains(&second_raw)
        || !(0..1_000_000).contains(&micros_raw)
    {
        return None;
    }
    let days = days_from_civil_i128(year, month, day)?;
    days.checked_mul(86_400_000_000)?.checked_add(
        i128::from(hour_raw) * 3_600_000_000
            + i128::from(minute_raw) * 60_000_000
            + i128::from(second_raw) * 1_000_000
            + i128::from(micros_raw),
    )
}

fn scale_local_ntz_to_unit(
    local_micros_i128: i128,
    sub_micro_nanos: u32,
    unit: TimeUnit,
) -> Option<i64> {
    match unit {
        TimeUnit::Second => i64::try_from(local_micros_i128.div_euclid(1_000_000)).ok(),
        TimeUnit::Millisecond => i64::try_from(local_micros_i128.div_euclid(1_000)).ok(),
        TimeUnit::Microsecond => i64::try_from(local_micros_i128).ok(),
        TimeUnit::Nanosecond => local_micros_i128
            .checked_mul(1_000)
            .and_then(|ns| ns.checked_add(i128::from(sub_micro_nanos)))
            .and_then(|ns| i64::try_from(ns).ok()),
    }
}

/// Parses a structured-data date string into Arrow `Date32` epoch days:
/// - When `format` is `Some(fmt)`, parses strictly via `DateTimeFormat::parse_wide`.
/// - When `format` is `None`, parses flexibly via Spark ISO `stringToDate` (rejecting SQL special keywords).
pub(crate) fn parse_structured_date32(
    value: &str,
    format: Option<&DateTimeFormat>,
    _zone: Option<&SparkTimeZone>,
) -> Result<i32> {
    if let Some(fmt) = format {
        return fmt.parse_wide(value)?.to_date32();
    }
    parse_date_string(value).ok_or_else(|| exec_datafusion_err!("Failed to parse date '{value}'"))
}

/// Converts Arrow `Date32` epoch days into `Date64` epoch milliseconds using checked arithmetic.
#[inline]
pub(crate) fn date32_to_date64_millis(days: i32) -> Result<i64> {
    i64::from(days)
        .checked_mul(MILLIS_PER_DAY)
        .ok_or_else(|| exec_datafusion_err!("Date32 {days} overflows Date64 milliseconds"))
}

/// Parses a structured-data `TIME` string into nanoseconds since midnight (`0..86_400_000_000_000`).
pub(crate) fn parse_structured_time_nanos(
    value: &str,
    format: Option<&DateTimeFormat>,
) -> Result<i64> {
    if let Some(fmt) = format {
        return Ok(fmt.parse_wide(value)?.to_time_nanos());
    }
    parse_time_nanoseconds(value)
        .ok_or_else(|| exec_datafusion_err!("Failed to parse time '{value}'"))
}

/// Scales nanoseconds since midnight (`0..86_400_000_000_000`) to an Arrow `Time32` / `Time64` tick.
#[inline]
pub(crate) fn scale_time_nanos_to_unit(nanos: i64, unit: TimeUnit) -> Result<i64> {
    match unit {
        TimeUnit::Second => Ok(nanos.div_euclid(NANOS_PER_SECOND)),
        TimeUnit::Millisecond => Ok(nanos.div_euclid(NANOS_PER_SECOND / MILLIS_PER_SECOND)),
        TimeUnit::Microsecond => Ok(nanos.div_euclid(1_000)),
        TimeUnit::Nanosecond => Ok(nanos),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct StructuredDateFormat {
    format: DateTimeFormat,
    is_date_only: bool,
    pattern: Box<str>,
}

impl StructuredDateFormat {
    pub(crate) fn for_formatting(pattern: &str) -> Result<Self> {
        let format = DateTimeFormat::for_formatting(pattern)?;
        let is_date_only = !format.has_time_or_zone_fields();
        Ok(Self {
            format,
            is_date_only,
            pattern: pattern.into(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct StructuredTimestampNtzFormat {
    format: DateTimeFormat,
    is_zoneless: bool,
    pattern: Box<str>,
}

impl StructuredTimestampNtzFormat {
    pub(crate) fn for_formatting(pattern: &str) -> Result<Self> {
        let format = DateTimeFormat::for_formatting(pattern)?;
        let is_zoneless = !format.has_zone_fields();
        Ok(Self {
            format,
            is_zoneless,
            pattern: pattern.into(),
        })
    }
}

#[inline]
pub(crate) fn format_structured_timestamp_ltz_with_span(
    ticks: i64,
    unit: TimeUnit,
    format: &DateTimeFormat,
    zone: SparkTimeZone,
    raw_tz_id: &str,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    let input = WideDateTimeFormatInput::from_utc_ticks_with_span(
        ticks,
        unit,
        zone,
        raw_tz_id,
        cached_span,
    )?;
    format.format_wide(input)
}

#[inline]
pub(crate) fn format_structured_timestamp_ntz(
    ticks: i64,
    unit: TimeUnit,
    format: &StructuredTimestampNtzFormat,
) -> Result<String> {
    if !format.is_zoneless {
        format.format.validate_timestamp_ntz(&format.pattern)?;
    }
    let input = WideDateTimeFormatInput::from_ntz_ticks(ticks, unit)?;
    format.format.format_wide(input)
}

#[inline]
pub(crate) fn format_structured_date32_checked(
    days: i32,
    format: &StructuredDateFormat,
) -> Result<String> {
    if !format.is_date_only {
        format.format.validate_date_only(&format.pattern)?;
    }
    format
        .format
        .format_wide(WideDateTimeFormatInput::from_date32(days)?)
}

#[inline]
pub(crate) fn format_structured_date64_checked(
    millis: i64,
    format: &StructuredDateFormat,
) -> Result<String> {
    if !format.is_date_only {
        format.format.validate_date_only(&format.pattern)?;
    }
    format
        .format
        .format_wide(WideDateTimeFormatInput::from_date64(millis)?)
}

pub(crate) fn format_structured_interval_or_duration(
    array: &dyn Array,
    index: usize,
    field: Option<&Field>,
) -> Result<String> {
    let sliced = array.slice(index, 1);
    let options = FormatOptions::default().with_field(field);
    let formatter = ArrayFormatter::try_new(sliced.as_ref(), &options)?;
    Ok(formatter.value(0).try_to_string()?)
}

pub(crate) fn format_structured_time32(
    value: i32,
    unit: TimeUnit,
    format: Option<&DateTimeFormat>,
) -> Result<String> {
    match (unit, format) {
        (TimeUnit::Second, None) => {
            format_iso_time32_seconds(value).map_err(|e| exec_datafusion_err!("{e}"))
        }
        (TimeUnit::Millisecond, None) => {
            format_iso_time32_millis(value).map_err(|e| exec_datafusion_err!("{e}"))
        }
        (TimeUnit::Second, Some(fmt)) => {
            let nanos = i64::from(value)
                .checked_mul(NANOS_PER_SECOND)
                .ok_or_else(|| exec_datafusion_err!("Time32(Second) {value} overflows nanos"))?;
            fmt.format_wide(WideDateTimeFormatInput::from_time_nanos(nanos)?)
        }
        (TimeUnit::Millisecond, Some(fmt)) => {
            let nanos = i64::from(value)
                .checked_mul(NANOS_PER_SECOND / MILLIS_PER_SECOND)
                .ok_or_else(|| {
                    exec_datafusion_err!("Time32(Millisecond) {value} overflows nanos")
                })?;
            fmt.format_wide(WideDateTimeFormatInput::from_time_nanos(nanos)?)
        }
        (other, _) => Err(exec_datafusion_err!("Invalid Time32 unit: {other:?}")),
    }
}

pub(crate) fn format_structured_time64(
    value: i64,
    unit: TimeUnit,
    format: Option<&DateTimeFormat>,
) -> Result<String> {
    match (unit, format) {
        (TimeUnit::Microsecond, None) => {
            format_iso_time64_micros(value).map_err(|e| exec_datafusion_err!("{e}"))
        }
        (TimeUnit::Nanosecond, None) => {
            format_iso_time64_nanos(value).map_err(|e| exec_datafusion_err!("{e}"))
        }
        (TimeUnit::Microsecond, Some(fmt)) => {
            let nanos = value.checked_mul(1_000).ok_or_else(|| {
                exec_datafusion_err!("Time64(Microsecond) {value} overflows nanos")
            })?;
            fmt.format_wide(WideDateTimeFormatInput::from_time_nanos(nanos)?)
        }
        (TimeUnit::Nanosecond, Some(fmt)) => {
            fmt.format_wide(WideDateTimeFormatInput::from_time_nanos(value)?)
        }
        (other, _) => Err(exec_datafusion_err!("Invalid Time64 unit: {other:?}")),
    }
}
