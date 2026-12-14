// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use csv_core::{ReadRecordResult, Reader, ReaderBuilder, Terminator};
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal32Array,
    Decimal64Array, Decimal128Array, Decimal256Array, Float16Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, NullArray,
    RecordBatch, RecordBatchOptions, StringArray, StringBuilder, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Float16Type, SchemaRef, TimeUnit, i256,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::ScalarValue;
use datafusion_datasource::decoder::Decoder;
use regex::Regex;

use crate::formats::corrupt::{
    BomState, ParsedDecimal, corrupt_record_column_index, parse_decimal_unscaled, parse_error,
    parse_spark_date32, parse_spark_time, parse_spark_timestamp,
};
use crate::options::ParseMode;

#[derive(Clone)]
pub struct PermissiveCsvOptions {
    pub schema: SchemaRef,
    pub projection: Vec<usize>,
    pub delimiter: u8,
    pub quote: u8,
    pub escape: Option<u8>,
    pub comment: Option<u8>,
    pub terminator: Option<u8>,
    pub has_header: bool,
    pub truncated_rows: bool,
    pub ignore_extra_fields: bool,
    pub null_regex: Option<Regex>,
    pub mode: ParseMode,
    pub column_name_of_corrupt_record: String,
    pub skip_bom: bool,
    pub batch_size: usize,
}

#[derive(Debug)]
enum OutputSlot {
    Corrupt,
    Data(usize),
}

#[derive(Debug)]
enum CsvColumnBuilder {
    Null(usize),
    Boolean(Vec<Option<bool>>),
    Int8(Vec<Option<i8>>),
    Int16(Vec<Option<i16>>),
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    UInt8(Vec<Option<u8>>),
    UInt16(Vec<Option<u16>>),
    UInt32(Vec<Option<u32>>),
    UInt64(Vec<Option<u64>>),
    Float16(Vec<Option<<Float16Type as ArrowPrimitiveType>::Native>>),
    Float32(Vec<Option<f32>>),
    Float64(Vec<Option<f64>>),
    Decimal32(u8, i8, Vec<Option<i32>>),
    Decimal64(u8, i8, Vec<Option<i64>>),
    Decimal128(u8, i8, Vec<Option<i128>>),
    Decimal256(u8, i8, Vec<Option<i256>>),
    Date32(Vec<Option<i32>>),
    Date64(Vec<Option<i64>>),
    Timestamp(TimeUnit, Option<Arc<str>>, Vec<Option<i64>>),
    Time32Second(Vec<Option<i32>>),
    Time32Millisecond(Vec<Option<i32>>),
    Time64Microsecond(Vec<Option<i64>>),
    Time64Nanosecond(Vec<Option<i64>>),
    Utf8(Vec<Option<String>>),
    LargeUtf8(Vec<Option<String>>),
    Utf8View(Vec<Option<String>>),
    Binary(Vec<Option<Vec<u8>>>),
    LargeBinary(Vec<Option<Vec<u8>>>),
    BinaryView(Vec<Option<Vec<u8>>>),
    Fallback(DataType, Vec<Option<String>>),
}

impl CsvColumnBuilder {
    fn new(data_type: &DataType) -> Result<Self, ArrowError> {
        let builder = match data_type {
            DataType::Null => Self::Null(0),
            DataType::Boolean => Self::Boolean(Vec::new()),
            DataType::Int8 => Self::Int8(Vec::new()),
            DataType::Int16 => Self::Int16(Vec::new()),
            DataType::Int32 => Self::Int32(Vec::new()),
            DataType::Int64 => Self::Int64(Vec::new()),
            DataType::UInt8 => Self::UInt8(Vec::new()),
            DataType::UInt16 => Self::UInt16(Vec::new()),
            DataType::UInt32 => Self::UInt32(Vec::new()),
            DataType::UInt64 => Self::UInt64(Vec::new()),
            DataType::Float16 => Self::Float16(Vec::new()),
            DataType::Float32 => Self::Float32(Vec::new()),
            DataType::Float64 => Self::Float64(Vec::new()),
            DataType::Decimal32(p, s) => Self::Decimal32(*p, *s, Vec::new()),
            DataType::Decimal64(p, s) => Self::Decimal64(*p, *s, Vec::new()),
            DataType::Decimal128(p, s) => Self::Decimal128(*p, *s, Vec::new()),
            DataType::Decimal256(p, s) => Self::Decimal256(*p, *s, Vec::new()),
            DataType::Date32 => Self::Date32(Vec::new()),
            DataType::Date64 => Self::Date64(Vec::new()),
            DataType::Timestamp(unit, tz) => Self::Timestamp(*unit, tz.clone(), Vec::new()),
            DataType::Time32(TimeUnit::Second) => Self::Time32Second(Vec::new()),
            DataType::Time32(TimeUnit::Millisecond) => Self::Time32Millisecond(Vec::new()),
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Microsecond(Vec::new()),
            DataType::Time64(TimeUnit::Nanosecond) => Self::Time64Nanosecond(Vec::new()),
            DataType::Utf8 => Self::Utf8(Vec::new()),
            DataType::LargeUtf8 => Self::LargeUtf8(Vec::new()),
            DataType::Utf8View => Self::Utf8View(Vec::new()),
            DataType::Binary => Self::Binary(Vec::new()),
            DataType::LargeBinary => Self::LargeBinary(Vec::new()),
            DataType::BinaryView => Self::BinaryView(Vec::new()),
            other => {
                if !can_cast_types(&DataType::Utf8, other) {
                    return Err(ArrowError::CsvError(format!(
                        "Unsupported data type in CSV reader: {other:?}"
                    )));
                }
                Self::Fallback(other.clone(), Vec::new())
            }
        };
        Ok(builder)
    }

    fn append_null(&mut self) {
        match self {
            Self::Null(count) => *count += 1,
            Self::Boolean(v) => v.push(None),
            Self::Int8(v) => v.push(None),
            Self::Int16(v) => v.push(None),
            Self::Int32(v) => v.push(None),
            Self::Int64(v) => v.push(None),
            Self::UInt8(v) => v.push(None),
            Self::UInt16(v) => v.push(None),
            Self::UInt32(v) => v.push(None),
            Self::UInt64(v) => v.push(None),
            Self::Float16(v) => v.push(None),
            Self::Float32(v) => v.push(None),
            Self::Float64(v) => v.push(None),
            Self::Decimal32(_, _, v) => v.push(None),
            Self::Decimal64(_, _, v) => v.push(None),
            Self::Decimal128(_, _, v) => v.push(None),
            Self::Decimal256(_, _, v) => v.push(None),
            Self::Date32(v) => v.push(None),
            Self::Date64(v) => v.push(None),
            Self::Timestamp(_, _, v) => v.push(None),
            Self::Time32Second(v) => v.push(None),
            Self::Time32Millisecond(v) => v.push(None),
            Self::Time64Microsecond(v) => v.push(None),
            Self::Time64Nanosecond(v) => v.push(None),
            Self::Utf8(v) | Self::LargeUtf8(v) | Self::Utf8View(v) | Self::Fallback(_, v) => {
                v.push(None);
            }
            Self::Binary(v) | Self::LargeBinary(v) | Self::BinaryView(v) => v.push(None),
        }
    }

    fn truncate(&mut self, len: usize) {
        match self {
            Self::Null(count) => *count = (*count).min(len),
            Self::Boolean(v) => v.truncate(len),
            Self::Int8(v) => v.truncate(len),
            Self::Int16(v) => v.truncate(len),
            Self::Int32(v) => v.truncate(len),
            Self::Int64(v) => v.truncate(len),
            Self::UInt8(v) => v.truncate(len),
            Self::UInt16(v) => v.truncate(len),
            Self::UInt32(v) => v.truncate(len),
            Self::UInt64(v) => v.truncate(len),
            Self::Float16(v) => v.truncate(len),
            Self::Float32(v) => v.truncate(len),
            Self::Float64(v) => v.truncate(len),
            Self::Decimal32(_, _, v) => v.truncate(len),
            Self::Decimal64(_, _, v) => v.truncate(len),
            Self::Decimal128(_, _, v) => v.truncate(len),
            Self::Decimal256(_, _, v) => v.truncate(len),
            Self::Date32(v) => v.truncate(len),
            Self::Date64(v) => v.truncate(len),
            Self::Timestamp(_, _, v) => v.truncate(len),
            Self::Time32Second(v) => v.truncate(len),
            Self::Time32Millisecond(v) => v.truncate(len),
            Self::Time64Microsecond(v) => v.truncate(len),
            Self::Time64Nanosecond(v) => v.truncate(len),
            Self::Utf8(v) | Self::LargeUtf8(v) | Self::Utf8View(v) | Self::Fallback(_, v) => {
                v.truncate(len);
            }
            Self::Binary(v) | Self::LargeBinary(v) | Self::BinaryView(v) => v.truncate(len),
        }
    }

    /// Parses and appends `raw`, returning `Ok(true)` if valid or `Ok(false)` if conversion failed.
    fn append_csv_field(&mut self, raw: &str) -> Result<bool, ArrowError> {
        let ok = match self {
            Self::Null(count) => {
                *count += 1;
                return Ok(true);
            }
            Self::Boolean(v) => {
                if raw.eq_ignore_ascii_case("true") {
                    v.push(Some(true));
                    true
                } else if raw.eq_ignore_ascii_case("false") {
                    v.push(Some(false));
                    true
                } else {
                    false
                }
            }
            Self::Int8(v) => push_parsed(v, raw.parse::<i8>().ok()),
            Self::Int16(v) => push_parsed(v, raw.parse::<i16>().ok()),
            Self::Int32(v) => push_parsed(v, raw.parse::<i32>().ok()),
            Self::Int64(v) => push_parsed(v, raw.parse::<i64>().ok()),
            Self::UInt8(v) => push_parsed(v, raw.parse::<u8>().ok()),
            Self::UInt16(v) => push_parsed(v, raw.parse::<u16>().ok()),
            Self::UInt32(v) => push_parsed(v, raw.parse::<u32>().ok()),
            Self::UInt64(v) => push_parsed(v, raw.parse::<u64>().ok()),
            Self::Float16(v) => push_parsed(
                v,
                parse_spark_csv_f32(raw).map(<Float16Type as ArrowPrimitiveType>::Native::from_f32),
            ),
            Self::Float32(v) => push_parsed(v, parse_spark_csv_f32(raw)),
            Self::Float64(v) => push_parsed(v, parse_spark_csv_f64(raw)),
            Self::Decimal32(p, s, v) => push_parsed(
                v,
                match parse_decimal_unscaled(raw, &DataType::Decimal32(*p, *s)) {
                    Some(ParsedDecimal::D32(x)) => Some(x),
                    _ => None,
                },
            ),
            Self::Decimal64(p, s, v) => push_parsed(
                v,
                match parse_decimal_unscaled(raw, &DataType::Decimal64(*p, *s)) {
                    Some(ParsedDecimal::D64(x)) => Some(x),
                    _ => None,
                },
            ),
            Self::Decimal128(p, s, v) => push_parsed(
                v,
                match parse_decimal_unscaled(raw, &DataType::Decimal128(*p, *s)) {
                    Some(ParsedDecimal::D128(x)) => Some(x),
                    _ => None,
                },
            ),
            Self::Decimal256(p, s, v) => push_parsed(
                v,
                match parse_decimal_unscaled(raw, &DataType::Decimal256(*p, *s)) {
                    Some(ParsedDecimal::D256(x)) => Some(x),
                    _ => None,
                },
            ),
            Self::Date32(v) => push_parsed(v, parse_spark_date32(raw)),
            Self::Date64(v) => push_parsed(
                v,
                parse_spark_date32(raw).and_then(|days| i64::from(days).checked_mul(86_400_000)),
            ),
            Self::Timestamp(unit, tz, v) => {
                push_parsed(v, parse_spark_timestamp(raw, *unit, tz.as_deref(), false))
            }
            Self::Time32Second(v) => push_parsed(
                v,
                parse_spark_time(raw, TimeUnit::Second).and_then(|x| i32::try_from(x).ok()),
            ),
            Self::Time32Millisecond(v) => push_parsed(
                v,
                parse_spark_time(raw, TimeUnit::Millisecond).and_then(|x| i32::try_from(x).ok()),
            ),
            Self::Time64Microsecond(v) => {
                push_parsed(v, parse_spark_time(raw, TimeUnit::Microsecond))
            }
            Self::Time64Nanosecond(v) => {
                push_parsed(v, parse_spark_time(raw, TimeUnit::Nanosecond))
            }
            Self::Utf8(v) | Self::LargeUtf8(v) | Self::Utf8View(v) => {
                v.push(Some(raw.to_string()));
                true
            }
            Self::Binary(v) | Self::LargeBinary(v) | Self::BinaryView(v) => {
                push_parsed(v, BASE64_STANDARD.decode(raw.as_bytes()).ok())
            }
            Self::Fallback(data_type, v) => {
                let probe = StringArray::from(vec![Some(raw)]);
                let options = CastOptions {
                    safe: false,
                    ..Default::default()
                };
                if let Ok(casted) = cast_with_options(&probe, data_type, &options)
                    && ScalarValue::try_from_array(&casted, 0).is_ok_and(|scalar| !scalar.is_null())
                {
                    v.push(Some(raw.to_string()));
                    true
                } else {
                    false
                }
            }
        };
        Ok(ok)
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        let array: ArrayRef = match self {
            Self::Null(count) => Arc::new(NullArray::new(std::mem::take(count))),
            Self::Boolean(v) => Arc::new(BooleanArray::from(std::mem::take(v))),
            Self::Int8(v) => Arc::new(Int8Array::from(std::mem::take(v))),
            Self::Int16(v) => Arc::new(Int16Array::from(std::mem::take(v))),
            Self::Int32(v) => Arc::new(Int32Array::from(std::mem::take(v))),
            Self::Int64(v) => Arc::new(Int64Array::from(std::mem::take(v))),
            Self::UInt8(v) => Arc::new(UInt8Array::from(std::mem::take(v))),
            Self::UInt16(v) => Arc::new(UInt16Array::from(std::mem::take(v))),
            Self::UInt32(v) => Arc::new(UInt32Array::from(std::mem::take(v))),
            Self::UInt64(v) => Arc::new(UInt64Array::from(std::mem::take(v))),
            Self::Float16(v) => Arc::new(Float16Array::from(std::mem::take(v))),
            Self::Float32(v) => Arc::new(Float32Array::from(std::mem::take(v))),
            Self::Float64(v) => Arc::new(Float64Array::from(std::mem::take(v))),
            Self::Decimal32(p, s, v) => {
                Arc::new(Decimal32Array::from(std::mem::take(v)).with_precision_and_scale(*p, *s)?)
            }
            Self::Decimal64(p, s, v) => {
                Arc::new(Decimal64Array::from(std::mem::take(v)).with_precision_and_scale(*p, *s)?)
            }
            Self::Decimal128(p, s, v) => {
                Arc::new(Decimal128Array::from(std::mem::take(v)).with_precision_and_scale(*p, *s)?)
            }
            Self::Decimal256(p, s, v) => {
                Arc::new(Decimal256Array::from(std::mem::take(v)).with_precision_and_scale(*p, *s)?)
            }
            Self::Date32(v) => Arc::new(Date32Array::from(std::mem::take(v))),
            Self::Date64(v) => Arc::new(Date64Array::from(std::mem::take(v))),
            Self::Timestamp(unit, tz, v) => {
                let values = std::mem::take(v);
                match unit {
                    TimeUnit::Second => {
                        Arc::new(TimestampSecondArray::from(values).with_timezone_opt(tz.clone()))
                    }
                    TimeUnit::Millisecond => Arc::new(
                        TimestampMillisecondArray::from(values).with_timezone_opt(tz.clone()),
                    ),
                    TimeUnit::Microsecond => Arc::new(
                        TimestampMicrosecondArray::from(values).with_timezone_opt(tz.clone()),
                    ),
                    TimeUnit::Nanosecond => Arc::new(
                        TimestampNanosecondArray::from(values).with_timezone_opt(tz.clone()),
                    ),
                }
            }
            Self::Time32Second(v) => Arc::new(Time32SecondArray::from(std::mem::take(v))),
            Self::Time32Millisecond(v) => Arc::new(Time32MillisecondArray::from(std::mem::take(v))),
            Self::Time64Microsecond(v) => Arc::new(Time64MicrosecondArray::from(std::mem::take(v))),
            Self::Time64Nanosecond(v) => Arc::new(Time64NanosecondArray::from(std::mem::take(v))),
            Self::Utf8(v) => Arc::new(StringArray::from(std::mem::take(v))),
            Self::LargeUtf8(v) => Arc::new(LargeStringArray::from(std::mem::take(v))),
            Self::Utf8View(v) => Arc::new(StringViewArray::from(std::mem::take(v))),
            Self::Binary(v) => {
                let items = std::mem::take(v);
                Arc::new(BinaryArray::from_iter(items.iter().map(|x| x.as_deref())))
            }
            Self::LargeBinary(v) => {
                let items = std::mem::take(v);
                Arc::new(LargeBinaryArray::from_iter(
                    items.iter().map(|x| x.as_deref()),
                ))
            }
            Self::BinaryView(v) => {
                let items = std::mem::take(v);
                Arc::new(BinaryViewArray::from_iter(
                    items.iter().map(|x| x.as_deref()),
                ))
            }
            Self::Fallback(data_type, v) => {
                let source = StringArray::from(std::mem::take(v));
                cast_with_options(
                    &source,
                    data_type,
                    &CastOptions {
                        safe: true,
                        ..Default::default()
                    },
                )?
            }
        };
        Ok(array)
    }
}

fn push_parsed<T>(dst: &mut Vec<Option<T>>, value: Option<T>) -> bool {
    if let Some(value) = value {
        dst.push(Some(value));
        true
    } else {
        false
    }
}

fn parse_spark_csv_f64(raw: &str) -> Option<f64> {
    let trimmed = raw.trim_matches(|c: char| c <= ' ');
    match trimmed {
        "NaN" => return Some(f64::NAN),
        "Infinity" | "+Infinity" => return Some(f64::INFINITY),
        "-Infinity" => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    let numeric = trimmed
        .strip_suffix(|c| matches!(c, 'f' | 'F' | 'd' | 'D'))
        .unwrap_or(trimmed);
    let value = numeric.parse::<f64>().ok()?;
    value.is_finite().then_some(value)
}

fn parse_spark_csv_f32(raw: &str) -> Option<f32> {
    parse_spark_csv_f64(raw).map(|v| v as f32)
}

pub struct PermissiveCsvDecoder {
    output_schema: SchemaRef,
    terminator: Option<u8>,
    comment: Option<u8>,
    mode: ParseMode,
    has_corrupt_col: bool,
    corrupt_column_name: String,
    num_data_columns: usize,
    all_data_columns_projected: bool,
    truncated_rows: bool,
    ignore_extra_fields: bool,
    null_regex: Option<Regex>,
    batch_size: usize,
    // Ordered output layout matching `output_schema`.
    output_slots: Vec<OutputSlot>,
    // `(csv_field_idx, builder_slot)` ordered by `csv_field_idx`.
    wanted_data: Vec<(usize, usize)>,
    data_builders: Vec<CsvColumnBuilder>,
    data_nullable: Vec<bool>,
    corrupt_builder: Option<StringBuilder>,
    collect_raw: bool,
    rows: usize,
    to_skip: usize,
    line_number: usize,
    bom: BomState,
    in_comment: bool,
    in_record: bool,
    raw_record: Vec<u8>,
    reader: Reader,
    out: Vec<u8>,
    out_len: usize,
    ends: Vec<usize>,
    ends_len: usize,
}

impl std::fmt::Debug for PermissiveCsvDecoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermissiveCsvDecoder")
            .field("output_schema", &self.output_schema)
            .field("mode", &self.mode)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl PermissiveCsvDecoder {
    pub fn try_new(options: PermissiveCsvOptions) -> Result<Self, ArrowError> {
        let PermissiveCsvOptions {
            schema,
            projection,
            delimiter,
            quote,
            escape,
            comment,
            terminator,
            has_header,
            truncated_rows,
            ignore_extra_fields,
            null_regex,
            mode,
            column_name_of_corrupt_record,
            skip_bom,
            batch_size,
        } = options;
        let output_schema = Arc::new(schema.project(&projection)?);
        let corrupt_idx = corrupt_record_column_index(&schema, &column_name_of_corrupt_record);
        let has_corrupt_col = corrupt_idx.is_some();
        let num_data_columns = schema.fields().len() - usize::from(has_corrupt_col);

        let mut output_slots = Vec::with_capacity(projection.len());
        let mut wanted_data = Vec::new();
        let mut data_builders = Vec::new();
        let mut data_nullable = Vec::new();
        let mut seen_data_cols = vec![false; num_data_columns];
        let mut has_corrupt_output = false;

        for &file_idx in &projection {
            if Some(file_idx) == corrupt_idx {
                output_slots.push(OutputSlot::Corrupt);
                has_corrupt_output = true;
            } else {
                let field = schema.field(file_idx);
                let builder = CsvColumnBuilder::new(field.data_type())?;
                let csv_col = if corrupt_idx.is_some_and(|c| file_idx > c) {
                    file_idx - 1
                } else {
                    file_idx
                };
                let slot = data_builders.len();
                data_builders.push(builder);
                data_nullable.push(field.is_nullable());
                seen_data_cols[csv_col] = true;
                wanted_data.push((csv_col, slot));
                output_slots.push(OutputSlot::Data(slot));
            }
        }
        wanted_data.sort_unstable();
        let all_data_columns_projected =
            num_data_columns > 0 && seen_data_cols.iter().all(|&seen| seen);

        let mut builder = ReaderBuilder::new();
        builder
            .escape(escape)
            .comment(comment)
            .delimiter(delimiter)
            .quote(quote);
        if let Some(t) = terminator {
            builder.terminator(Terminator::Any(t));
        }
        let mut reader = builder.build();
        // Disarm csv_core's built-in one-shot BOM strip because `decode` strips UTF-8 BOM safely
        // across arbitrary chunk boundaries only at file offset 0.
        let _ = reader.read_record(&[], &mut [], &mut []);

        let collect_raw = has_corrupt_output && mode == ParseMode::Permissive;

        Ok(Self {
            output_schema,
            terminator,
            comment,
            mode,
            has_corrupt_col,
            corrupt_column_name: column_name_of_corrupt_record,
            num_data_columns,
            all_data_columns_projected,
            truncated_rows,
            ignore_extra_fields,
            null_regex,
            batch_size,
            output_slots,
            wanted_data,
            data_builders,
            data_nullable,
            corrupt_builder: has_corrupt_output.then(StringBuilder::new),
            collect_raw,
            rows: 0,
            to_skip: usize::from(has_header),
            line_number: 1,
            bom: if skip_bom {
                BomState::Pending { matched: 0 }
            } else {
                BomState::Done
            },
            in_comment: false,
            in_record: false,
            raw_record: Vec::new(),
            reader,
            out: vec![0; 4096],
            out_len: 0,
            ends: vec![0; num_data_columns.max(1) + 4],
            ends_len: 0,
        })
    }

    #[inline]
    fn is_terminator(&self, byte: u8) -> bool {
        match self.terminator {
            Some(t) => byte == t,
            None => byte == b'\n' || byte == b'\r',
        }
    }

    fn strip_trailing_terminator(&mut self) {
        match self.terminator {
            Some(t) => {
                if self.raw_record.ends_with(&[t]) {
                    self.raw_record.pop();
                }
            }
            None => {
                if self.raw_record.ends_with(b"\r\n") {
                    self.raw_record
                        .truncate(self.raw_record.len().saturating_sub(2));
                } else if matches!(self.raw_record.last(), Some(b'\n' | b'\r')) {
                    self.raw_record.pop();
                }
            }
        }
    }

    fn feed_bytes(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
        let mut pos = 0;
        while pos < buf.len() {
            if self.rows == self.batch_size {
                break;
            }
            if !self.in_record {
                if self.in_comment {
                    let end = match self.terminator {
                        Some(t) => memchr::memchr(t, &buf[pos..]),
                        None => memchr::memchr2(b'\n', b'\r', &buf[pos..]),
                    };
                    match end {
                        Some(i) => {
                            pos += i + 1;
                            self.in_comment = false;
                            continue;
                        }
                        None => return Ok(buf.len()),
                    }
                }
                while pos < buf.len() && self.is_terminator(buf[pos]) {
                    pos += 1;
                }
                if pos == buf.len() {
                    break;
                }
                if self.comment == Some(buf[pos]) {
                    self.in_comment = true;
                    pos += 1;
                    continue;
                }
                self.in_record = true;
                self.raw_record.clear();
                self.out_len = 0;
                self.ends_len = 0;
            }

            let slice = &buf[pos..];
            let (result, read, written, ends) = self.reader.read_record(
                slice,
                &mut self.out[self.out_len..],
                &mut self.ends[self.ends_len..],
            );
            if self.collect_raw {
                self.raw_record.extend_from_slice(&slice[..read]);
            }
            pos += read;
            self.out_len += written;
            self.ends_len += ends;

            match result {
                ReadRecordResult::InputEmpty => {}
                ReadRecordResult::OutputFull => {
                    let new_len = self.out.len() * 2;
                    self.out.resize(new_len, 0);
                }
                ReadRecordResult::OutputEndsFull => {
                    let new_len = self.ends.len() * 2;
                    self.ends.resize(new_len, 0);
                }
                ReadRecordResult::Record => {
                    self.in_record = false;
                    if self.collect_raw && read > 0 {
                        self.strip_trailing_terminator();
                    }
                    self.emit_current_record()?;
                }
                ReadRecordResult::End => {
                    self.in_record = false;
                }
            }
        }
        Ok(pos)
    }

    fn finish_eof_record(&mut self) -> Result<(), ArrowError> {
        while self.in_record {
            let (result, _, written, ends) = self.reader.read_record(
                &[],
                &mut self.out[self.out_len..],
                &mut self.ends[self.ends_len..],
            );
            self.out_len += written;
            self.ends_len += ends;
            match result {
                ReadRecordResult::OutputFull => {
                    let new_len = self.out.len() * 2;
                    self.out.resize(new_len, 0);
                }
                ReadRecordResult::OutputEndsFull => {
                    let new_len = self.ends.len() * 2;
                    self.ends.resize(new_len, 0);
                }
                ReadRecordResult::Record => {
                    self.in_record = false;
                    self.emit_current_record()?;
                }
                ReadRecordResult::End | ReadRecordResult::InputEmpty => {
                    self.in_record = false;
                }
            }
        }
        Ok(())
    }

    fn emit_current_record(&mut self) -> Result<(), ArrowError> {
        let num_fields = self.ends_len;
        if self.to_skip != 0 {
            if !self.has_corrupt_col
                && ((num_fields < self.num_data_columns && !self.truncated_rows)
                    || (num_fields > self.num_data_columns
                        && !self.ignore_extra_fields
                        && self.mode != ParseMode::Permissive))
            {
                return Err(ArrowError::CsvError(format!(
                    "incorrect number of fields for line {}, expected {} got {}",
                    self.line_number, self.num_data_columns, num_fields
                )));
            }
            self.line_number += 1;
            self.to_skip -= 1;
            return Ok(());
        }

        if !self.has_corrupt_col {
            if num_fields < self.num_data_columns && !self.truncated_rows {
                if self.mode == ParseMode::DropMalformed {
                    self.line_number += 1;
                    return Ok(());
                }
                return Err(ArrowError::CsvError(format!(
                    "incorrect number of fields for line {}, expected {} got {}",
                    self.line_number, self.num_data_columns, num_fields
                )));
            }
            if num_fields > self.num_data_columns
                && !self.ignore_extra_fields
                && self.mode != ParseMode::Permissive
            {
                if self.mode == ParseMode::DropMalformed {
                    self.line_number += 1;
                    return Ok(());
                }
                return Err(ArrowError::CsvError(format!(
                    "incorrect number of fields for line {}, expected {} got {}",
                    self.line_number, self.num_data_columns, num_fields
                )));
            }
        }

        let prev_rows = self.rows;
        let mut row_corrupt = false;
        let mut corrupt_reason: Option<String> = None;

        for &(csv_col, slot) in &self.wanted_data {
            if csv_col < num_fields {
                let start = if csv_col == 0 {
                    0
                } else {
                    self.ends[csv_col - 1]
                };
                let end = self.ends[csv_col];
                let bytes = &self.out[start..end];
                let raw = std::str::from_utf8(bytes).map_err(|e| {
                    ArrowError::CsvError(format!("invalid UTF-8 in CSV field: {e}"))
                })?;
                let is_null = match &self.null_regex {
                    Some(regex) => regex.is_match(raw),
                    None => raw.is_empty(),
                };
                if is_null {
                    if !self.data_nullable[slot] {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "null value in non-nullable CSV column at line {}",
                            self.line_number
                        )));
                    }
                    self.data_builders[slot].append_null();
                } else if !self.data_builders[slot].append_csv_field(raw)? {
                    if self.mode == ParseMode::FailFast {
                        return Err(parse_error(format!(
                            "Malformed CSV record at line {}: failed to parse value '{raw}'",
                            self.line_number
                        )));
                    }
                    row_corrupt = true;
                    corrupt_reason.get_or_insert_with(|| {
                        format!(
                            "Malformed CSV record at line {}: failed to parse value '{raw}'",
                            self.line_number
                        )
                    });
                    if !self.data_nullable[slot] {
                        for builder in &mut self.data_builders {
                            builder.truncate(prev_rows);
                        }
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "null value after failed parse in non-nullable CSV column at line {}",
                            self.line_number
                        )));
                    }
                    self.data_builders[slot].append_null();
                }
            } else {
                if !self.data_nullable[slot] {
                    for builder in &mut self.data_builders {
                        builder.truncate(prev_rows);
                    }
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "missing value in non-nullable CSV column at line {}",
                        self.line_number
                    )));
                }
                self.data_builders[slot].append_null();
            }
        }

        if self.has_corrupt_col
            && self.all_data_columns_projected
            && num_fields != self.num_data_columns
        {
            if self.mode == ParseMode::FailFast {
                for builder in &mut self.data_builders {
                    builder.truncate(prev_rows);
                }
                return Err(parse_error(format!(
                    "Malformed CSV record at line {}: expected {} fields, got {}",
                    self.line_number, self.num_data_columns, num_fields
                )));
            }
            row_corrupt = true;
            corrupt_reason.get_or_insert_with(|| {
                format!(
                    "Malformed CSV record at line {}: expected {} fields, got {}",
                    self.line_number, self.num_data_columns, num_fields
                )
            });
        }

        if self.mode == ParseMode::DropMalformed && row_corrupt {
            for builder in &mut self.data_builders {
                builder.truncate(prev_rows);
            }
            self.line_number += 1;
            return Ok(());
        }

        if let Some(corrupt_builder) = &mut self.corrupt_builder {
            if row_corrupt {
                let raw = String::from_utf8_lossy(&self.raw_record);
                corrupt_builder.append_value(raw.as_ref());
            } else {
                corrupt_builder.append_null();
            }
        } else if self.mode == ParseMode::FailFast
            && let Some(reason) = corrupt_reason
        {
            return Err(parse_error(format!(
                "{reason} (corrupt column `{}`)",
                self.corrupt_column_name
            )));
        }

        self.rows += 1;
        self.line_number += 1;
        Ok(())
    }
}

impl Decoder for PermissiveCsvDecoder {
    fn decode(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
        if buf.is_empty() {
            if let Some(leftover) = self.bom.finish() {
                let mut fed = 0;
                while fed < leftover.len() && self.rows < self.batch_size {
                    let consumed = self.feed_bytes(&leftover[fed..])?;
                    if consumed == 0 {
                        break;
                    }
                    fed += consumed;
                }
            }
            if self.in_record {
                self.finish_eof_record()?;
            }
            self.in_comment = false;
            return Ok(0);
        }

        let Some((replayed, pos)) = self.bom.consume(buf) else {
            return Ok(buf.len());
        };
        if let Some(leftover) = replayed {
            let mut fed = 0;
            while fed < leftover.len() {
                let consumed = self.feed_bytes(&leftover[fed..])?;
                if consumed == 0 {
                    break;
                }
                fed += consumed;
            }
        }

        let consumed = self.feed_bytes(&buf[pos..])?;
        Ok(pos + consumed)
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        if self.rows == 0 {
            return Ok(None);
        }
        let rows = std::mem::take(&mut self.rows);
        let mut data_arrays = self
            .data_builders
            .iter_mut()
            .map(CsvColumnBuilder::finish)
            .collect::<Result<Vec<_>, ArrowError>>()?;
        let mut corrupt_array: Option<ArrayRef> = self
            .corrupt_builder
            .as_mut()
            .map(|b| Arc::new(b.finish()) as ArrayRef);

        let mut columns = Vec::with_capacity(self.output_slots.len());
        let placeholder = Arc::new(NullArray::new(0)) as ArrayRef;
        for slot in &self.output_slots {
            match slot {
                OutputSlot::Corrupt => {
                    if let Some(arr) = corrupt_array.take() {
                        columns.push(arr);
                    }
                }
                OutputSlot::Data(idx) => {
                    columns.push(std::mem::replace(
                        &mut data_arrays[*idx],
                        placeholder.clone(),
                    ));
                }
            }
        }

        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            columns,
            &RecordBatchOptions::new()
                .with_match_field_names(true)
                .with_row_count(Some(rows)),
        )?;
        Ok(Some(batch))
    }

    fn can_flush_early(&self) -> bool {
        self.rows == self.batch_size
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Array, BooleanArray, Decimal128Array, Float64Array, Int32Array, StringArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn run_decoder(
        options: PermissiveCsvOptions,
        input: &[u8],
        chunk: usize,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let mut decoder = PermissiveCsvDecoder::try_new(options)?;
        let mut batches = Vec::new();
        for piece in input.chunks(chunk) {
            let mut slice = piece;
            while !slice.is_empty() {
                let consumed = decoder.decode(slice)?;
                slice = &slice[consumed..];
                if consumed == 0 || decoder.can_flush_early() {
                    batches.extend(decoder.flush()?);
                }
                assert!(consumed != 0 || slice.is_empty(), "decoder stalled");
            }
        }
        assert_eq!(decoder.decode(&[])?, 0);
        batches.extend(decoder.flush()?);
        Ok(batches)
    }

    #[test]
    fn test_permissive_csv_decoder_corrupt_positions_and_chunking() -> Result<(), ArrowError> {
        let input = b"\xef\xbb\xbfid;age;name\r\n1;20;Alice\r\n2;bad;Bob\r\n3;30\r\n4;40;Carol;extra\r\n;50;Dave\r\n";
        let schema = Arc::new(Schema::new(vec![
            Field::new("_corrupt_record", DataType::Utf8, true),
            Field::new("id", DataType::Int32, true),
            Field::new("age", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        for chunk in [1, 2, 3, 7, 64] {
            for batch_size in [1, 2, 16] {
                let batches = run_decoder(
                    PermissiveCsvOptions {
                        schema: Arc::clone(&schema),
                        projection: vec![0, 1, 2, 3],
                        delimiter: b';',
                        quote: b'"',
                        escape: None,
                        comment: None,
                        terminator: None,
                        has_header: true,
                        truncated_rows: true,
                        ignore_extra_fields: false,
                        null_regex: None,
                        mode: ParseMode::Permissive,
                        column_name_of_corrupt_record: "_corrupt_record".to_string(),
                        skip_bom: true,
                        batch_size,
                    },
                    input,
                    chunk,
                )?;
                let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
                let corrupt = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ArrowError::CsvError("expected string".to_string()))?;
                let id = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| ArrowError::CsvError("expected i32".to_string()))?;
                let age = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| ArrowError::CsvError("expected i32".to_string()))?;
                let name = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ArrowError::CsvError("expected string".to_string()))?;

                assert_eq!(
                    corrupt.iter().collect::<Vec<_>>(),
                    vec![
                        None,
                        Some("2;bad;Bob"),
                        Some("3;30"),
                        Some("4;40;Carol;extra"),
                        None,
                    ]
                );
                assert_eq!(
                    id.iter().collect::<Vec<_>>(),
                    vec![Some(1), Some(2), Some(3), Some(4), None,]
                );
                assert_eq!(
                    age.iter().collect::<Vec<_>>(),
                    vec![Some(20), None, Some(30), Some(40), Some(50),]
                );
                assert_eq!(
                    name.iter().collect::<Vec<_>>(),
                    vec![
                        Some("Alice"),
                        Some("Bob"),
                        None,
                        Some("Carol"),
                        Some("Dave"),
                    ]
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_permissive_csv_decoder_partial_projection_and_modes() -> Result<(), ArrowError> {
        let input = b"id,a,b\n1,bad_a,10\n2,20,bad_b\n3,30\n";
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("_corrupt_record", DataType::Utf8, true),
        ]));
        // Partial projection of `(id, _corrupt_record)` only checks `id`, not `a`/`b` or width.
        let batches = run_decoder(
            PermissiveCsvOptions {
                schema: Arc::clone(&schema),
                projection: vec![0, 3],
                delimiter: b',',
                quote: b'"',
                escape: None,
                comment: None,
                terminator: None,
                has_header: true,
                truncated_rows: true,
                ignore_extra_fields: false,
                null_regex: None,
                mode: ParseMode::Permissive,
                column_name_of_corrupt_record: "_corrupt_record".to_string(),
                skip_bom: true,
                batch_size: 1024,
            },
            input,
            7,
        )?;
        let projected = Arc::new(schema.project(&[0, 3])?);
        let batch = datafusion::arrow::compute::concat_batches(&projected, &batches)?;
        let corrupt = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| ArrowError::CsvError("expected string".to_string()))?;
        assert_eq!(corrupt.iter().collect::<Vec<_>>(), vec![None, None, None]);

        // DropMalformed drops any malformed row cleanly.
        let dropped = run_decoder(
            PermissiveCsvOptions {
                schema: Arc::clone(&schema),
                projection: vec![0, 1, 2, 3],
                delimiter: b',',
                quote: b'"',
                escape: None,
                comment: None,
                terminator: None,
                has_header: true,
                truncated_rows: false,
                ignore_extra_fields: false,
                null_regex: None,
                mode: ParseMode::DropMalformed,
                column_name_of_corrupt_record: "_corrupt_record".to_string(),
                skip_bom: true,
                batch_size: 1024,
            },
            b"id,a,b\n1,bad_a,10\n2,20,30\n",
            5,
        )?;
        let batch = datafusion::arrow::compute::concat_batches(&schema, &dropped)?;
        assert_eq!(batch.num_rows(), 1);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| ArrowError::CsvError("expected i32".to_string()))?;
        assert_eq!(ids.value(0), 2);
        Ok(())
    }

    #[test]
    fn test_permissive_csv_decoder_scalar_types() -> Result<(), ArrowError> {
        let input = b"b,f,d\ntrue,NaN,12.34\n 1 ,nan,bad\nt,Infinity,99999.99\n";
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("f", DataType::Float64, true),
            Field::new("d", DataType::Decimal128(5, 2), true),
            Field::new("_corrupt_record", DataType::Utf8, true),
        ]));
        let batches = run_decoder(
            PermissiveCsvOptions {
                schema: Arc::clone(&schema),
                projection: vec![0, 1, 2, 3],
                delimiter: b',',
                quote: b'"',
                escape: None,
                comment: None,
                terminator: None,
                has_header: true,
                truncated_rows: true,
                ignore_extra_fields: false,
                null_regex: None,
                mode: ParseMode::Permissive,
                column_name_of_corrupt_record: "_corrupt_record".to_string(),
                skip_bom: true,
                batch_size: 16,
            },
            input,
            3,
        )?;
        let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
        let b = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| ArrowError::CsvError("expected bool".to_string()))?;
        let f = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| ArrowError::CsvError("expected f64".to_string()))?;
        let d = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| ArrowError::CsvError("expected decimal".to_string()))?;
        let corrupt = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| ArrowError::CsvError("expected string".to_string()))?;

        assert_eq!(b.iter().collect::<Vec<_>>(), vec![Some(true), None, None]);
        assert!(f.value(0).is_nan());
        assert!(f.is_null(1));
        assert!(f.value(2).is_infinite());
        assert_eq!(d.iter().collect::<Vec<_>>(), vec![Some(1234), None, None]);
        assert_eq!(
            corrupt.iter().collect::<Vec<_>>(),
            vec![None, Some(" 1 ,nan,bad"), Some("t,Infinity,99999.99"),]
        );
        Ok(())
    }
}
