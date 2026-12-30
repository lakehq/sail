// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    DurationMicrosecondArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, IntervalYearMonthArray, ListArray, MapArray, NullArray, RecordBatch,
    RecordBatchOptions, StringArray, StringViewArray, StructArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::kernels::cast_utils::parse_decimal;
use arrow::datatypes::{DataType, Decimal128Type, Field, IntervalUnit, SchemaRef, TimeUnit};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion_common::{DataFusionError, Result, exec_err, not_impl_err};
use indexmap::IndexMap;
use regex::Regex;
use sail_common::spec::{self, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::datetime::utils::parse_time_nanoseconds;
use sail_function::scalar::json::from_json::FromJsonOptions;
use sail_function::scalar::variant::parse_json::from_utf8view_arr;
use sail_sql_analyzer::literal::interval::{IntervalValue, parse_interval_with_qualifier};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::options::ParseMode;
use crate::options::r#gen::JsonReadOptions;

pub(super) type Object<'a> = IndexMap<String, &'a RawValue>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOptions {
    time_zone: String,
    date_format: Option<String>,
    timestamp_format: Option<String>,
    timestamp_ntz_format: Option<String>,
    mode: String,
    corrupt_field: String,
    allow_non_numeric_numbers: bool,
}

impl From<&JsonReadOptions> for ReadOptions {
    fn from(o: &JsonReadOptions) -> Self {
        Self {
            time_zone: o.time_zone.clone(),
            date_format: o.date_format.clone(),
            timestamp_format: o.timestamp_format.clone(),
            timestamp_ntz_format: o.timestamp_ntz_format.clone(),
            mode: o.mode.clone(),
            allow_non_numeric_numbers: o.allow_non_numeric_numbers,
            corrupt_field: o.column_name_of_corrupt_record.clone(),
        }
    }
}

impl ReadOptions {
    pub(super) fn formats(&self) -> Result<FromJsonOptions> {
        FromJsonOptions::for_records(
            &self.time_zone,
            self.date_format.as_deref(),
            self.timestamp_format.as_deref(),
            self.timestamp_ntz_format.as_deref(),
        )
    }
}

pub(super) struct JsonDecoder {
    schema: SchemaRef,
    projection: Vec<usize>,
    formats: FromJsonOptions,
    mode: ParseMode,
    date_fallback: bool,
    corrupt_field: String,
    allow_non_numeric_numbers: bool,
}

/// Jackson accepts bare non-finite numbers. Only rewrite tokens in value
/// positions, skipping quoted strings (including their escaped contents).
/// For inference use an out-of-decimal-range exponent so that even
/// prefersDecimal infers DOUBLE. For decoding preserve the original spelling.
pub(super) fn normalize(line: &str, allow_non_numeric: bool, infer: bool) -> Cow<'_, str> {
    if !allow_non_numeric
        || !(line.contains("NaN") || line.contains("Infinity") || line.contains("INF"))
    {
        return Cow::Borrowed(line);
    }
    #[expect(clippy::expect_used)]
    static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#""(?:[^"\\]|\\.)*"|[:,\[]\s*(NaN|[+-]?Infinity|[+-]INF)"#)
            .expect("valid JSON token regex")
    });
    let mut out = String::new();
    let mut offset = 0;
    for token in TOKEN.captures_iter(line).filter_map(|c| c.get(1)) {
        out.push_str(&line[offset..token.start()]);
        if infer {
            out.push_str("1e309");
        } else {
            out.push('"');
            out.push_str(token.as_str());
            out.push('"');
        }
        offset = token.end();
    }
    if offset == 0 {
        return Cow::Borrowed(line);
    }
    out.push_str(&line[offset..]);
    Cow::Owned(out)
}

pub(super) fn objects(line: &str) -> serde_json::Result<Vec<Object<'_>>> {
    if line.trim_start().starts_with('[') {
        serde_json::from_str(line)
    } else {
        serde_json::from_str(line).map(|row| vec![row])
    }
}

pub(super) fn interval_qualifier(field: &Field) -> Result<SparkIntervalMetadata> {
    if let Some(data) = field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY) {
        let qualifier = SparkIntervalMetadata::from_json(data)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        if !matches!(
            (field.data_type(), qualifier),
            (
                DataType::Interval(IntervalUnit::YearMonth),
                SparkIntervalMetadata::YearMonth { .. }
            ) | (
                DataType::Duration(TimeUnit::Microsecond),
                SparkIntervalMetadata::DayTime { .. }
            )
        ) {
            return exec_err!(
                "JSON interval qualifier does not match {}",
                field.data_type()
            );
        }
        return Ok(qualifier);
    }
    let unit = if matches!(
        field.data_type(),
        DataType::Interval(IntervalUnit::YearMonth)
    ) {
        spec::IntervalUnit::YearMonth
    } else {
        spec::IntervalUnit::DayTime
    };
    SparkIntervalMetadata::try_new(unit, None, None)
        .map_err(|e| DataFusionError::Execution(e.to_string()))?
        .ok_or_else(|| DataFusionError::Execution("missing JSON interval qualifier".into()))
}

#[derive(Clone, Copy)]
struct Cell<'a> {
    row: usize,
    raw: Option<&'a RawValue>,
}

impl JsonDecoder {
    pub(super) fn new(
        schema: SchemaRef,
        projection: &[usize],
        options: &ReadOptions,
    ) -> Result<Self> {
        let mode = crate::options::parsers::parse_parse_mode("mode", &options.mode)?;
        Ok(Self {
            schema,
            projection: projection.to_vec(),
            mode,
            formats: options.formats()?,
            date_fallback: options.date_format.is_none(),
            corrupt_field: options.corrupt_field.clone(),
            allow_non_numeric_numbers: options.allow_non_numeric_numbers,
        })
    }

    pub(super) fn decode(&self, lines: &StringArray) -> Result<RecordBatch> {
        let mut rows = Vec::with_capacity(lines.len());
        let mut bad = Vec::with_capacity(lines.len());
        let mut source = Vec::with_capacity(lines.len());
        let inputs = lines
            .iter()
            .flatten()
            .filter(|line| !line.trim().is_empty())
            .map(|line| (line, normalize(line, self.allow_non_numeric_numbers, false)))
            .collect::<Vec<_>>();
        for (line, normalized) in &inputs {
            match objects(normalized) {
                Ok(records) => {
                    for record in records {
                        rows.push(record);
                        bad.push(false);
                        source.push(*line);
                    }
                }
                Err(_) => {
                    rows.push(Object::new());
                    bad.push(true);
                    source.push(*line);
                }
            }
        }
        let schema = Arc::new(self.schema.project(&self.projection)?);
        let mut columns = Vec::with_capacity(schema.fields().len());
        // DROP/FAIL and the corrupt-record column depend on the entire input row.
        let validate_all =
            self.mode != ParseMode::Permissive || schema.index_of(&self.corrupt_field).is_ok();
        let fields = if validate_all {
            self.schema.fields()
        } else {
            schema.fields()
        };
        for field in fields {
            if field.name() == &self.corrupt_field {
                columns.push(arrow::array::new_null_array(field.data_type(), rows.len()));
                continue;
            }
            let values = rows
                .iter()
                .enumerate()
                .map(|(row, obj)| Cell {
                    row,
                    raw: obj.get(field.name()).copied(),
                })
                .collect::<Vec<_>>();
            columns.push(self.column(field, &values, &mut bad)?);
        }
        if self.mode == ParseMode::FailFast && bad.iter().any(|b| *b) {
            return exec_err!(
                "Malformed records are detected in record parsing. Parse Mode: FAILFAST."
            );
        }
        if validate_all {
            if let Ok(i) = self.schema.index_of(&self.corrupt_field) {
                columns[i] = Arc::new(StringArray::from_iter(
                    source
                        .iter()
                        .zip(&bad)
                        .map(|(line, bad)| bad.then_some(*line)),
                ));
            }
            columns = self
                .projection
                .iter()
                .map(|i| Arc::clone(&columns[*i]))
                .collect();
        }
        let batch = RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?;
        if self.mode == ParseMode::DropMalformed && bad.iter().any(|b| *b) {
            return Ok(arrow::compute::filter_record_batch(
                &batch,
                &BooleanArray::from_iter(bad.into_iter().map(|b| !b)),
            )?);
        }
        Ok(batch)
    }

    fn column(&self, field: &Field, cells: &[Cell<'_>], bad: &mut [bool]) -> Result<ArrayRef> {
        // Use raw tokens so a DECIMAL or a numeric STRING never goes through f64.
        macro_rules! parsed {
            ($parse:expr) => {
                cells.iter().map(|c| {
                    let raw = c.raw?.get();
                    if raw == "null" {
                        return None;
                    }
                    let value = ($parse)(raw);
                    if value.is_none() {
                        bad[c.row] = true;
                    }
                    value
                })
            };
        }
        macro_rules! primitive {
            ($array:ty, $parse:expr) => {
                Arc::new(parsed!($parse).collect::<$array>()) as ArrayRef
            };
        }
        let data_type = field.data_type();
        let result: ArrayRef = match data_type {
            DataType::Null => Arc::new(NullArray::new(cells.len())),
            DataType::Boolean => primitive!(BooleanArray, |s: &str| s.parse::<bool>().ok()),
            DataType::Int8 => primitive!(Int8Array, |s: &str| s
                .parse::<i16>()
                .ok()
                .filter(|x| (-128..=255).contains(x))
                .map(|x| x as i8)),
            DataType::Int16 => primitive!(Int16Array, |s: &str| s.parse::<i16>().ok()),
            DataType::Int32 => primitive!(Int32Array, |s: &str| s.parse::<i32>().ok()),
            DataType::Int64 => primitive!(Int64Array, |s: &str| s.parse::<i64>().ok()),
            DataType::Float32 => {
                primitive!(Float32Array, |s: &str| parse_float(
                    s,
                    self.allow_non_numeric_numbers
                )
                .map(|v| v as f32))
            }
            DataType::Float64 => primitive!(Float64Array, |s| parse_float(
                s,
                self.allow_non_numeric_numbers
            )),
            DataType::Decimal128(p, scale) => {
                let array = parsed!(|s: &str| {
                    let text = text(s)?;
                    if text.trim() != text {
                        return None;
                    }
                    parse_decimal::<Decimal128Type>(&text, *p, *scale).ok()
                })
                .collect::<Decimal128Array>()
                .with_precision_and_scale(*p, *scale)?;
                Arc::new(array)
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let values = StringArray::from_iter(parsed!(text));
                arrow::compute::cast(&values, data_type)?
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                let values = BinaryArray::from_iter(parsed!(|s: &str| BASE64_STANDARD
                    .decode(quoted(s)?)
                    .ok()));
                arrow::compute::cast(&values, data_type)?
            }
            DataType::Date32 => primitive!(Date32Array, |s: &str| {
                let value = quoted(s)?;
                // Older Spark JSON writers stored the epoch day as a string.
                self.formats.date(&value).or_else(|| {
                    if self.date_fallback {
                        value.parse().ok()
                    } else {
                        None
                    }
                })
            }),
            DataType::Timestamp(_, zone) => {
                let values = parsed!(|s: &str| {
                    if s.starts_with('"') {
                        self.formats.timestamp_micros(&quoted(s)?, zone.is_none())
                    } else {
                        zone.as_ref()?;
                        Some(s.parse::<i64>().ok()?.wrapping_mul(1_000_000))
                    }
                })
                .collect::<TimestampMicrosecondArray>()
                .with_timezone_opt(zone.clone());
                arrow::compute::cast(&values, data_type)?
            }
            DataType::Time64(_) | DataType::Time32(_) => {
                let values = parsed!(|s: &str| Some(parse_time_nanoseconds(&quoted(s)?)? / 1000))
                    .collect::<Time64MicrosecondArray>();
                arrow::compute::cast(&values, data_type)?
            }
            DataType::Interval(IntervalUnit::YearMonth) => {
                let q = interval_qualifier(field)?;
                primitive!(
                    IntervalYearMonthArray,
                    |s: &str| match parse_interval_with_qualifier(&quoted(s)?, q).ok()? {
                        IntervalValue::YearMonth { months, .. } => Some(months),
                        _ => None,
                    }
                )
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                let q = interval_qualifier(field)?;
                primitive!(
                    DurationMicrosecondArray,
                    |s: &str| match parse_interval_with_qualifier(&quoted(s)?, q).ok()? {
                        IntervalValue::Microsecond { microseconds, .. } => Some(microseconds),
                        _ => None,
                    }
                )
            }
            DataType::Struct(_) if is_variant_storage_field(field) => {
                let raw =
                    StringViewArray::from_iter(cells.iter().map(|c| c.raw.map(RawValue::get)));
                from_utf8view_arr(
                    &(Arc::new(raw) as ArrayRef),
                    self.mode != ParseMode::FailFast,
                )?
            }
            DataType::Struct(fields) => {
                let nested = objects_for_cells(cells, bad);
                let children = fields
                    .iter()
                    .map(|child| {
                        let values = nested
                            .iter()
                            .zip(cells)
                            .map(|(obj, c)| Cell {
                                row: c.row,
                                raw: obj.as_ref().and_then(|obj| obj.get(child.name()).copied()),
                            })
                            .collect::<Vec<_>>();
                        self.column(child, &values, bad)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let validity = NullBuffer::from_iter(nested.iter().map(Option::is_some));
                Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    children,
                    Some(validity),
                    cells.len(),
                )?)
            }
            DataType::List(child) => {
                let mut items = vec![];
                let mut lengths = vec![];
                let mut valid = vec![];
                for (row, cell) in cells.iter().enumerate() {
                    let values = nested_value::<Vec<&RawValue>>(cell, bad);
                    valid.push(values.is_some());
                    lengths.push(values.as_ref().map_or(0, Vec::len));
                    items.extend(values.into_iter().flatten().map(|raw| Cell {
                        row,
                        raw: Some(raw),
                    }));
                }
                let values = self.collection_values(child, &items, cells, &mut valid, bad)?;
                Arc::new(ListArray::try_new(
                    Arc::clone(child),
                    OffsetBuffer::from_lengths(lengths),
                    values,
                    Some(valid.into()),
                )?)
            }
            DataType::Map(entries, sorted) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return exec_err!("invalid map entries");
                };
                let nested = objects_for_cells(cells, bad);
                let offsets = OffsetBuffer::from_lengths(
                    nested
                        .iter()
                        .map(|item| item.as_ref().map_or(0, IndexMap::len)),
                );
                let mut valid = nested.iter().map(Option::is_some).collect::<Vec<_>>();
                let mut keys = Vec::new();
                let mut values = Vec::new();
                for (row, obj) in nested.into_iter().enumerate() {
                    for (key, value) in obj.into_iter().flatten() {
                        keys.push(key);
                        values.push(Cell {
                            row,
                            raw: Some(value),
                        });
                    }
                }
                let keys = arrow::compute::cast(&StringArray::from(keys), fields[0].data_type())?;
                let values = self.collection_values(&fields[1], &values, cells, &mut valid, bad)?;
                let entries_array = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
                Arc::new(MapArray::try_new(
                    Arc::clone(entries),
                    offsets,
                    entries_array,
                    Some(valid.into()),
                    *sorted,
                )?)
            }
            _ => return not_impl_err!("JSON reader does not support {data_type}"),
        };
        Ok(result)
    }

    // A malformed array element or map value invalidates the containing
    // collection. Other columns in the same record remain readable.
    fn collection_values(
        &self,
        field: &Field,
        items: &[Cell<'_>],
        parents: &[Cell<'_>],
        valid: &mut [bool],
        bad: &mut [bool],
    ) -> Result<ArrayRef> {
        let mut invalid = vec![false; parents.len()];
        let values = self.column(field, items, &mut invalid)?;
        for ((parent, valid), invalid) in parents.iter().zip(valid).zip(invalid) {
            if invalid {
                bad[parent.row] = true;
                *valid = false;
            }
        }
        Ok(values)
    }
}

fn nested_value<'a, T: Deserialize<'a>>(cell: &Cell<'a>, bad: &mut [bool]) -> Option<T> {
    let raw = cell.raw?.get();
    if raw == "null" {
        return None;
    }
    serde_json::from_str(raw)
        .map_err(|_| bad[cell.row] = true)
        .ok()
}

fn objects_for_cells<'a>(cells: &[Cell<'a>], bad: &mut [bool]) -> Vec<Option<Object<'a>>> {
    cells.iter().map(|cell| nested_value(cell, bad)).collect()
}

fn quoted(raw: &str) -> Option<String> {
    serde_json::from_str(raw).ok()
}

fn text(raw: &str) -> Option<String> {
    if raw.starts_with('"') {
        quoted(raw)
    } else {
        Some(raw.to_string())
    }
}

fn parse_float(s: &str, allow_non_numeric: bool) -> Option<f64> {
    if s.starts_with('"') {
        if !allow_non_numeric {
            return None;
        }
        match quoted(s)?.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" | "+Infinity" | "+INF" => Some(f64::INFINITY),
            "-Infinity" | "-INF" => Some(f64::NEG_INFINITY),
            _ => None,
        }
    } else {
        s.parse().ok()
    }
}
