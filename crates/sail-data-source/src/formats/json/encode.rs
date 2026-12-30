// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch, StringArray, StringBuilder, make_array};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, DurationMicrosecondType, FieldRef, Float32Type,
    Float64Type, IntervalYearMonthType, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
};
use arrow::error::ArrowError;
use arrow::json::writer::{
    Encoder, EncoderFactory, EncoderOptions, LineDelimited, NullableEncoder, WriterBuilder,
    make_encoder,
};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use datafusion_common::{DataFusionError, Result, exec_err};
use datafusion_datasource::write::BatchSerializer;
use datafusion_expr::ColumnarValue;
use sail_common::spec::SparkIntervalMetadata;
use sail_common_datafusion::display::{
    ArrayFormatter, FormatOptions, spark_f32_to_string, spark_f64_to_string,
};
use sail_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter, Time64MicrosecondFormatter,
};
use sail_common_datafusion::utils::datetime::SparkZone;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_function::scalar::datetime::date_format::format_timestamp_value;
use sail_function::scalar::datetime::utils::format::DateTimeFormat;
use sail_function::scalar::json::format_date;
use sail_function::scalar::variant::variant_to_json::variant_to_json_columnar;
use serde::{Deserialize, Serialize};

use super::decode::interval_qualifier;
use crate::options::r#gen::JsonWriteOptions;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteOptions {
    time_zone: String,
    date_format: Option<String>,
    timestamp_format: Option<String>,
    timestamp_ntz_format: Option<String>,
    ignore_null_fields: bool,
}

impl From<&JsonWriteOptions> for WriteOptions {
    fn from(o: &JsonWriteOptions) -> Self {
        Self {
            time_zone: o.time_zone.clone(),
            date_format: o.date_format.clone(),
            timestamp_format: o.timestamp_format.clone(),
            timestamp_ntz_format: o.timestamp_ntz_format.clone(),
            ignore_null_fields: o.ignore_null_fields,
        }
    }
}

#[derive(Debug)]
struct SparkEncoder {
    timezone: Arc<str>,
    date: DateTimeFormat,
    timestamp: DateTimeFormat,
    ntz: DateTimeFormat,
}

pub(super) struct Serializer {
    encoder: Arc<SparkEncoder>,
    explicit_nulls: bool,
}

impl Serializer {
    pub(super) fn new(o: &WriteOptions) -> Result<Self> {
        Ok(Self {
            encoder: Arc::new(SparkEncoder {
                timezone: o.time_zone.as_str().into(),
                date: DateTimeFormat::for_formatting(
                    o.date_format.as_deref().unwrap_or("yyyy-MM-dd"),
                )?,
                timestamp: DateTimeFormat::for_formatting(
                    o.timestamp_format
                        .as_deref()
                        .unwrap_or("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
                )?,
                ntz: DateTimeFormat::for_formatting(
                    o.timestamp_ntz_format
                        .as_deref()
                        .unwrap_or("yyyy-MM-dd'T'HH:mm:ss.SSS"),
                )?,
            }),
            explicit_nulls: !o.ignore_null_fields,
        })
    }
}

impl BatchSerializer for Serializer {
    fn serialize(&self, batch: RecordBatch, _initial: bool) -> Result<Bytes> {
        let mut out = Vec::new();
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(self.explicit_nulls)
            .with_encoder_factory(self.encoder.clone())
            .build::<_, LineDelimited>(&mut out);
        writer.write(&batch)?;
        writer.finish()?;
        Ok(Bytes::from(out))
    }
}

// The Arrow writer calls the factory recursively, including arrays and maps.
// Prepare fallible conversions before the infallible Encoder::encode call.
struct RawTokens(StringArray);

impl Encoder for RawTokens {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0.value(idx).as_bytes());
    }
}

// Spark always emits a map entry, even if its value is null. The JSON
// ignoreNullFields setting only governs struct members.
struct MapEncoder<'a> {
    offsets: &'a [i32],
    keys: Vec<String>,
    values: NullableEncoder<'a>,
}

impl Encoder for MapEncoder<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let start = self.offsets[idx] as usize;
        out.push(b'{');
        for i in start..self.offsets[idx + 1] as usize {
            if i > start {
                out.push(b',');
            }
            out.extend_from_slice(self.keys[i].as_bytes());
            out.push(b':');
            if self.values.is_null(i) {
                out.extend_from_slice(b"null");
            } else {
                self.values.encode(i, out);
            }
        }
        out.push(b'}');
    }
}

impl EncoderFactory for SparkEncoder {
    fn make_default_encoder<'a>(
        &self,
        field: &'a FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> std::result::Result<Option<NullableEncoder<'a>>, ArrowError> {
        if let DataType::Map(entries, _) = array.data_type()
            && let DataType::Struct(fields) = entries.data_type()
        {
            let map = array.as_map();
            let formatter =
                ArrayFormatter::try_new(map.keys().as_ref(), &FormatOptions::default())?;
            let keys = (0..map.keys().len())
                .map(|i| {
                    serde_json::to_string(&formatter.value(i).to_string())
                        .map_err(|e| ArrowError::JsonError(e.to_string()))
                })
                .collect::<std::result::Result<_, _>>()?;
            let encoder = MapEncoder {
                offsets: map.value_offsets(),
                keys,
                values: make_encoder(&fields[1], map.values().as_ref(), options)?,
            };
            return Ok(Some(NullableEncoder::new(
                Box::new(encoder),
                array.nulls().cloned(),
            )));
        }
        let tokens = self
            .tokens(field, array)
            .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
        Ok(tokens.map(|tokens| {
            NullableEncoder::new(Box::new(RawTokens(tokens)), array.nulls().cloned())
        }))
    }
}

fn quote(s: &str) -> Result<String> {
    serde_json::to_string(s).map_err(|e| DataFusionError::External(Box::new(e)))
}

impl SparkEncoder {
    fn tokens(&self, field: &FieldRef, array: &dyn Array) -> Result<Option<StringArray>> {
        let build = |format: &dyn Fn(usize) -> Result<String>| -> Result<Option<StringArray>> {
            let mut tokens = StringBuilder::with_capacity(array.len(), array.len() * 16);
            for i in 0..array.len() {
                if array.is_null(i) {
                    tokens.append_null();
                } else {
                    tokens.append_value(format(i)?);
                }
            }
            Ok(Some(tokens.finish()))
        };
        // Arrow passes the outer field to list item encoders. Resolve the
        // child field before interpreting variant or interval metadata.
        let mut field = field;
        while field.data_type() != array.data_type() {
            match field.data_type() {
                DataType::List(item)
                | DataType::LargeList(item)
                | DataType::FixedSizeList(item, _)
                | DataType::ListView(item)
                | DataType::LargeListView(item) => field = item,
                _ => break,
            }
        }
        if is_marked_variant_storage_type(array.data_type())
            || (array.data_type() == field.data_type() && is_variant_storage_field(field))
        {
            let values = variant_to_json_columnar(
                &ColumnarValue::Array(make_array(array.to_data())),
                &SparkZone::parse(&self.timezone)?,
            )?;
            let ColumnarValue::Array(values) = values else {
                return exec_err!("expected a variant array");
            };
            return Ok(Some(StringArray::from_iter(values.as_string_view().iter())));
        }
        match array.data_type() {
            DataType::Float32 => build(&|i| {
                let value = array.as_primitive::<Float32Type>().value(i);
                let s = spark_f32_to_string(value);
                if value.is_finite() { Ok(s) } else { quote(&s) }
            }),
            DataType::Float64 => build(&|i| {
                let value = array.as_primitive::<Float64Type>().value(i);
                let s = spark_f64_to_string(value);
                if value.is_finite() { Ok(s) } else { quote(&s) }
            }),
            DataType::Time64(TimeUnit::Microsecond) => build(&|i| {
                quote(
                    &Time64MicrosecondFormatter(
                        array.as_primitive::<Time64MicrosecondType>().value(i),
                    )
                    .to_string(),
                )
            }),
            DataType::Decimal128(_, scale) if *scale > 6 => {
                let values = array.as_primitive::<Decimal128Type>();
                build(&|i| {
                    let value = values.value(i);
                    // Java BigDecimal switches to exponent notation below 1E-6.
                    if value.unsigned_abs() < 10u128.pow((*scale - 6) as u32) {
                        if value == 0 {
                            Ok(format!("0E-{scale}"))
                        } else {
                            Ok(bigdecimal::BigDecimal::new(value.into(), i64::from(*scale))
                                .to_scientific_notation()
                                .to_ascii_uppercase())
                        }
                    } else {
                        Ok(values.value_as_string(i))
                    }
                })
            }
            DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::BinaryView => {
                let values = arrow::compute::cast(array, &DataType::LargeBinary)?;
                build(&|i| {
                    Ok(format!(
                        "\"{}\"",
                        BASE64_STANDARD.encode(values.as_binary::<i64>().value(i))
                    ))
                })
            }
            DataType::Date32 => build(&|i| {
                quote(&format_date(
                    array.as_primitive::<Date32Type>().value(i),
                    &self.date,
                ))
            }),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                let format = if tz.is_some() {
                    &self.timestamp
                } else {
                    &self.ntz
                };
                build(&|i| {
                    quote(&format_timestamp_value(
                        array.as_primitive::<TimestampMicrosecondType>().value(i),
                        &TimeUnit::Microsecond,
                        tz.as_ref().map(|_| &self.timezone),
                        format,
                    )?)
                })
            }
            DataType::Interval(arrow::datatypes::IntervalUnit::YearMonth)
            | DataType::Duration(TimeUnit::Microsecond) => match interval_qualifier(field)? {
                SparkIntervalMetadata::YearMonth {
                    start_field,
                    end_field,
                } => build(&|i| {
                    quote(
                        &SparkYearMonthIntervalFormatter(
                            array.as_primitive::<IntervalYearMonthType>().value(i),
                            start_field,
                            end_field,
                        )
                        .to_string(),
                    )
                }),
                SparkIntervalMetadata::DayTime {
                    start_field,
                    end_field,
                } => build(&|i| {
                    quote(
                        &SparkDayTimeIntervalFormatter(
                            array.as_primitive::<DurationMicrosecondType>().value(i),
                            start_field,
                            end_field,
                        )
                        .to_string(),
                    )
                }),
            },
            _ => Ok(None),
        }
    }
}
