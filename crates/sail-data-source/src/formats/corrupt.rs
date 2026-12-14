// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::LazyLock;

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};
use chrono::Timelike;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DecimalType, Schema, TimeUnit, i256,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{Result, plan_err};
use regex::Regex;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::TimestampParser;

use crate::formats::csv::decoder::LossyUtf8Decoder;

pub(crate) const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";

/// Incremental UTF-8 BOM detector that buffers only matching prefix bytes at offset 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BomState {
    Pending { matched: u8 },
    Done,
}

impl BomState {
    /// Consumes leading UTF-8 BOM bytes from `buf`.
    /// Returns `None` if all of `buf` stays within a partial BOM prefix, or `Some((replayed, pos))`
    /// where `replayed` holds mismatching partial prefix bytes and `pos` is the next unread index in `buf`.
    pub(crate) fn consume(&mut self, buf: &[u8]) -> Option<(Option<&'static [u8]>, usize)> {
        let Self::Pending { mut matched } = *self else {
            return Some((None, 0));
        };
        let mut pos = 0;
        while pos < buf.len() {
            if buf[pos] == UTF8_BOM[usize::from(matched)] {
                pos += 1;
                matched += 1;
                if matched == 3 {
                    *self = Self::Done;
                    return Some((None, pos));
                }
            } else {
                let replayed = (matched > 0).then(|| &UTF8_BOM[..usize::from(matched)]);
                *self = Self::Done;
                return Some((replayed, pos));
            }
        }
        *self = Self::Pending { matched };
        None
    }

    /// Flushes any partial BOM prefix held at EOF.
    pub(crate) fn finish(&mut self) -> Option<&'static [u8]> {
        let Self::Pending { matched } = *self else {
            return None;
        };
        *self = Self::Done;
        (matched > 0).then(|| &UTF8_BOM[..usize::from(matched)])
    }
}

/// Decodes a complete line as UTF-8, replacing malformed byte sequences identically to Spark's
/// JDK decoder.
pub(crate) fn repair_lossy_utf8(raw: &[u8]) -> Cow<'_, str> {
    if let Ok(valid) = std::str::from_utf8(raw) {
        return Cow::Borrowed(valid);
    }
    let mut decoder = LossyUtf8Decoder::default();
    let mut repaired = decoder.decode(raw).to_vec();
    repaired.extend_from_slice(&decoder.finish());
    Cow::Owned(
        String::from_utf8(repaired)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()),
    )
}

#[expect(clippy::expect_used)]
static DECIMAL_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE]([+-]?[0-9]+))?$")
        .expect("valid decimal pattern")
});

/// Returns the index of `corrupt_col` in `file_schema` using exact name matching,
/// or `None` when `corrupt_col` is empty or absent from `file_schema`.
pub(crate) fn corrupt_record_column_index(
    file_schema: &Schema,
    corrupt_col: &str,
) -> Option<usize> {
    if corrupt_col.is_empty() {
        return None;
    }
    file_schema
        .fields()
        .iter()
        .position(|field| field.name() == corrupt_col)
}

/// Validates Spark's corrupt-record column type requirement when the column is present.
pub(crate) fn validate_corrupt_record_schema(
    file_schema: &Schema,
    corrupt_col: &str,
) -> Result<()> {
    let Some(index) = corrupt_record_column_index(file_schema, corrupt_col) else {
        return Ok(());
    };
    let field = file_schema.field(index);
    if !matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) || !field.is_nullable()
    {
        return plan_err!(
            "[INVALID_CORRUPT_RECORD_TYPE] The column `{}` for corrupt records must have the nullable STRING type, but got `{}`.",
            corrupt_col,
            field.data_type()
        );
    }
    Ok(())
}

fn query_only_corrupt_record_error(corrupt_col: &str) -> datafusion_common::DataFusionError {
    datafusion_common::plan_datafusion_err!(
        "[UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_RECORD_COLUMN] The feature is not supported: Queries from raw JSON/CSV/XML files are disallowed when the referenced columns only include the internal corrupt record column (named `{corrupt_col}`)."
    )
}

/// Rejects table scans whose projected file columns consist exclusively of `corrupt_col`.
/// Zero file-column projections (e.g. `df.count()` or partition-only queries) are allowed.
pub(crate) fn validate_corrupt_record_projection(
    file_schema: &Schema,
    corrupt_col: &str,
    projection: Option<&[usize]>,
) -> Result<()> {
    let Some(corrupt_idx) = corrupt_record_column_index(file_schema, corrupt_col) else {
        return Ok(());
    };
    let only_corrupt = match projection {
        None => file_schema.fields().len() == 1,
        Some(indices) => {
            is_only_corrupt_file_projection(indices, file_schema.fields().len(), corrupt_idx)
        }
    };
    if only_corrupt {
        return Err(query_only_corrupt_record_error(corrupt_col));
    }
    Ok(())
}

/// Rejects physical file-level projections consisting exclusively of `corrupt_col`.
pub(crate) fn validate_corrupt_record_file_projection(
    file_schema: &Schema,
    corrupt_col: &str,
    file_indices: &[usize],
) -> Result<()> {
    let Some(corrupt_idx) = corrupt_record_column_index(file_schema, corrupt_col) else {
        return Ok(());
    };
    if is_only_corrupt_file_projection(file_indices, file_schema.fields().len(), corrupt_idx) {
        return Err(query_only_corrupt_record_error(corrupt_col));
    }
    Ok(())
}

fn is_only_corrupt_file_projection(indices: &[usize], file_len: usize, corrupt_idx: usize) -> bool {
    let mut saw_corrupt = false;
    for &idx in indices {
        if idx < file_len {
            if idx == corrupt_idx {
                saw_corrupt = true;
            } else {
                return false;
            }
        }
    }
    saw_corrupt
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ParsedDecimal {
    D32(i32),
    D64(i64),
    D128(i128),
    D256(i256),
}

/// Parses an ASCII numeric/decimal literal string into an unscaled integer checked
/// against the target precision and scale, rounding half-up when truncating extra scale.
pub(crate) fn parse_decimal_unscaled(input: &str, target: &DataType) -> Option<ParsedDecimal> {
    let (precision, scale) = match target {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => (*p, *s),
        _ => return None,
    };
    let captures = DECIMAL_PATTERN.captures(input)?;
    if let Some(exponent) = captures.get(1) {
        exponent.as_str().parse::<i32>().ok()?;
    }
    let decimal = input.parse::<BigDecimal>().ok()?;
    i32::try_from(decimal.fractional_digit_count()).ok()?;
    let digits_before_point =
        i128::from(decimal.digits()) - i128::from(decimal.fractional_digit_count());
    let unscaled = if decimal.is_zero() || digits_before_point < -i128::from(scale) {
        Zero::zero()
    } else if digits_before_point > i128::from(precision) - i128::from(scale) {
        return None;
    } else {
        decimal
            .with_scale_round(i64::from(scale), RoundingMode::HalfUp)
            .into_bigint_and_exponent()
            .0
    };
    match target {
        DataType::Decimal32(..) => {
            let v = unscaled.to_i32()?;
            Decimal32Type::validate_decimal_precision(v, precision, scale).ok()?;
            Some(ParsedDecimal::D32(v))
        }
        DataType::Decimal64(..) => {
            let v = unscaled.to_i64()?;
            Decimal64Type::validate_decimal_precision(v, precision, scale).ok()?;
            Some(ParsedDecimal::D64(v))
        }
        DataType::Decimal128(..) => {
            let v = unscaled.to_i128()?;
            Decimal128Type::validate_decimal_precision(v, precision, scale).ok()?;
            Some(ParsedDecimal::D128(v))
        }
        DataType::Decimal256(..) => {
            let v = unscaled.to_string().parse::<i256>().ok()?;
            Decimal256Type::validate_decimal_precision(v, precision, scale).ok()?;
            Some(ParsedDecimal::D256(v))
        }
        _ => None,
    }
}

/// Parses a Spark-compatible date string into epoch days (`Date32`).
pub(crate) fn parse_spark_date32(value: &str) -> Option<i32> {
    Date::string_to_date32(value, true)
        .ok()
        .flatten()
        .or_else(|| {
            value
                .parse::<chrono::NaiveDate>()
                .ok()
                .map(Date32Type::from_naive_date)
        })
}

/// Parses a Spark-compatible timestamp string and converts to the requested Arrow `TimeUnit`.
pub(crate) fn parse_spark_timestamp(
    value: &str,
    unit: TimeUnit,
    tz: Option<&str>,
    strict_ntz: bool,
) -> Option<i64> {
    if strict_ntz && tz.is_none() && TimestampParser::has_explicit_timezone(value) {
        return None;
    }
    let parser = match tz {
        Some(zone) => TimestampParser::Ltz {
            default_timezone: zone.to_string(),
        },
        None if strict_ntz => TimestampParser::Ntz,
        None => {
            if TimestampParser::has_explicit_timezone(value) {
                TimestampParser::Ltz {
                    default_timezone: "UTC".to_string(),
                }
            } else {
                TimestampParser::Ntz
            }
        }
    };
    let micros = parser.parse_unformatted(value).ok()?;
    micros_to_time_unit(micros, unit)
}

/// Converts a microsecond timestamp to the target Arrow `TimeUnit`.
pub(crate) fn micros_to_time_unit(micros: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => Some(micros.div_euclid(1_000_000)),
        TimeUnit::Millisecond => Some(micros.div_euclid(1_000)),
        TimeUnit::Microsecond => Some(micros),
        TimeUnit::Nanosecond => micros.checked_mul(1_000),
    }
}

/// Parses an ISO time string (`HH:MM[:SS[.fffffffff]]`) and converts to the target `TimeUnit`.
pub(crate) fn parse_spark_time(value: &str, unit: TimeUnit) -> Option<i64> {
    let time = chrono::NaiveTime::parse_from_str(value, "%H:%M:%S%.f")
        .or_else(|_| chrono::NaiveTime::parse_from_str(value, "%H:%M:%S"))
        .or_else(|_| chrono::NaiveTime::parse_from_str(value, "%H:%M"))
        .ok()?;
    let nanos =
        i64::from(time.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(time.nanosecond());
    match unit {
        TimeUnit::Second => Some(nanos / 1_000_000_000),
        TimeUnit::Millisecond => Some(nanos / 1_000_000),
        TimeUnit::Microsecond => Some(nanos / 1_000),
        TimeUnit::Nanosecond => Some(nanos),
    }
}

pub(crate) fn parse_error(msg: impl Into<String>) -> ArrowError {
    ArrowError::ParseError(msg.into())
}
