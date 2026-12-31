// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use csv_core::{ReadFieldResult, ReaderBuilder, Terminator};
use datafusion_common::config::CsvOptions;
use datafusion_common::{Result, exec_datafusion_err};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use regex::Regex;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_function::scalar::json::from_json::FromJsonOptions;

/// Infer from the original tokens. Arrow's CSV inference collapses integer
/// widths and cannot recover the original digits once a value becomes a float.
fn field_type(value: &str, temporal: &FromJsonOptions, zone: &str, prefer_ntz: bool) -> DataType {
    if let Ok(n) = value.parse::<i64>() {
        return if i32::try_from(n).is_ok() {
            DataType::Int32
        } else {
            DataType::Int64
        };
    }
    let digits = value
        .strip_prefix(['+', '-'])
        .unwrap_or(value)
        .trim_start_matches('0');
    if !digits.is_empty() && digits.len() <= 38 && digits.bytes().all(|b| b.is_ascii_digit()) {
        return DataType::Decimal128(digits.len() as u8, 0);
    }
    if value.parse::<f64>().is_ok() {
        return DataType::Float64;
    }
    if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
        return DataType::Boolean;
    }
    if !value.contains(':') && temporal.date(value).is_some() {
        return DataType::Date32;
    }
    if prefer_ntz && temporal.timestamp_micros(value, true).is_some() {
        return DataType::Timestamp(TimeUnit::Microsecond, None);
    }
    if temporal.timestamp_micros(value, false).is_some() {
        return DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into()));
    }
    DataType::Utf8
}

pub(super) fn merge_types(a: &DataType, b: &DataType) -> DataType {
    use DataType::*;
    match (a, b) {
        (a, b) if a == b => a.clone(),
        (Null, other) | (other, Null) => other.clone(),
        (Int32, Int64) | (Int64, Int32) => Int64,
        (Decimal128(x, 0), Decimal128(y, 0)) => Decimal128(*x.max(y), 0),
        (d @ Decimal128(_, 0), Int32 | Int64) | (Int32 | Int64, d @ Decimal128(_, 0)) => d.clone(),
        (Float64, n) | (n, Float64) if n.is_numeric() => Float64,
        (Date32, t @ Timestamp(_, _)) | (t @ Timestamp(_, _), Date32) => t.clone(),
        (Timestamp(_, None), t @ Timestamp(_, Some(_)))
        | (t @ Timestamp(_, Some(_)), Timestamp(_, None)) => t.clone(),
        _ => Utf8,
    }
}

/// The first logical record defines the width. Field conversion and the
/// malformed-record policy are applied only during the scan.
pub(super) async fn infer_types(
    mut stream: BoxStream<'static, Result<Bytes>>,
    options: &CsvOptions,
    zone: &str,
    prefer_ntz: bool,
    limit: usize,
) -> Result<(Schema, usize)> {
    let mut builder = ReaderBuilder::new();
    builder
        .delimiter(options.delimiter)
        .quote(options.quote)
        .escape(options.escape)
        .comment(options.comment);
    if let Some(terminator) = options.terminator {
        builder.terminator(Terminator::Any(terminator));
    }
    let mut reader = builder.build();
    let temporal = FromJsonOptions::for_records(
        zone,
        options.date_format.as_deref(),
        options.timestamp_tz_format.as_deref(),
        options.timestamp_format.as_deref(),
    )?;
    let zone = arrow_timezone_label(zone);
    let nulls = options
        .null_regex
        .as_deref()
        .map(Regex::new)
        .transpose()
        .map_err(|e| exec_datafusion_err!("Invalid CSV null regex: {e}"))?;
    let mut fields = Vec::new();
    let mut column = 0;
    let mut rows = 0;
    let mut first = true;
    let mut header = options.has_header.unwrap_or(false);
    let mut token = vec![0; 1024];
    let mut len = 0;
    'input: loop {
        let chunk = stream.try_next().await?;
        let mut input = chunk.as_deref().unwrap_or_default();
        while !input.is_empty() || chunk.is_none() {
            let (result, read, written) = reader.read_field(input, &mut token[len..]);
            input = &input[read..];
            len += written;
            match result {
                ReadFieldResult::End => break 'input,
                ReadFieldResult::InputEmpty => break,
                ReadFieldResult::OutputFull => token.resize(token.len() * 2, 0),
                ReadFieldResult::Field { record_end } => {
                    let value = std::str::from_utf8(&token[..len])
                        .map_err(|e| exec_datafusion_err!("Invalid UTF-8 in CSV: {e}"))?;
                    if first {
                        let name = if header {
                            value.to_owned()
                        } else {
                            format!("_c{column}")
                        };
                        fields.push(Field::new(name, DataType::Null, true));
                    }
                    if !header
                        && let Some(field) = fields.get_mut(column)
                        && field.data_type() != &DataType::Utf8
                        && !nulls
                            .as_ref()
                            .map_or(value.is_empty(), |re| re.is_match(value))
                    {
                        field.set_data_type(merge_types(
                            field.data_type(),
                            &field_type(value, &temporal, &zone, prefer_ntz),
                        ));
                    }
                    column += 1;
                    len = 0;
                    if record_end {
                        rows += usize::from(!header);
                        first = false;
                        header = false;
                        column = 0;
                        if rows >= limit {
                            break 'input;
                        }
                    }
                }
            }
        }
    }
    Ok((Schema::new(fields), rows))
}
