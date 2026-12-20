// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::csv::ReaderBuilder as ArrowCsvReaderBuilder;
use datafusion::arrow::csv::reader::Format as ArrowCsvFormat;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::Session;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::config::CsvOptions;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{
    DataFusionError, Result, exec_datafusion_err, exec_err, plan_datafusion_err,
};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt, pin_mut};
use object_store::delimited::newline_delimited_stream;
use object_store::{Error as ObjectStoreError, ObjectStoreExt};
use regex::Regex;
use sail_common::datetime::calendar::{civil_from_days_wide, days_from_civil_i128, days_in_month};
use sail_common::datetime::parse::{parse_time_nanoseconds, parse_timestamp_string_nanos};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_common_datafusion::type_coercion::binary_type_coercion::type_union_coercion;
use sail_function::scalar::datetime::utils::format::DateTimeFormat;

use super::decoder::{CsvInputDecoder, decode_csv_input_stream};
use super::source::CsvSource;
use crate::listing::source::{
    ListingFileSample, ListingScanInput, ReadFormat, TextTemporalPhysicalEncoding,
    TextTemporalReadOptions, scan_exec_with_text_temporal_options,
};
use crate::listing::utils::{
    NanosecondTimestamps, SchemaSampling, infer_listing_compression, try_merge_normalized,
};
use crate::options::ParseMode;
use crate::options::r#gen::CsvReadOptions;

const DEFAULT_CSV_DATE_FORMAT: &str = "yyyy-MM-dd";

#[derive(Debug, Clone)]
pub struct CsvReadFormat {
    pub(super) options: CsvReadOptions,
}

struct CsvTemporalInferConfig {
    prefer_date: bool,
    prefer_ntz: bool,
    time_type_enabled: bool,
    zone: SparkTimeZone,
    date_format: Option<DateTimeFormat>,
    timestamp_format: Option<DateTimeFormat>,
    timestamp_ntz_format: Option<DateTimeFormat>,
    time_format: Option<DateTimeFormat>,
    can_parse_date_as_ltz: bool,
    can_parse_date_as_ntz: bool,
    now_utc_micros: i64,
}

impl CsvTemporalInferConfig {
    fn try_new(ctx: &dyn Session, options: &CsvReadOptions) -> Result<Self> {
        let service = ctx.config().get_extension::<SessionConfigService>();
        let is_default_ntz = service
            .as_ref()
            .and_then(|s| s.get_option("spark.sql.timestampType").ok().flatten())
            .is_some_and(|v| v.eq_ignore_ascii_case("TIMESTAMP_NTZ"));
        let time_type_enabled = service
            .as_ref()
            .and_then(|s| s.get_option("spark.sql.timeType.enabled").ok().flatten())
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let tz_id = options
            .time_zone
            .as_deref()
            .or_else(|| session_time_zone(ctx.config_options()))
            .unwrap_or("UTC");
        let zone = SparkTimeZone::parse(tz_id).map_err(|e| plan_datafusion_err!("{e}"))?;
        let prefer_date = options.prefer_date;
        let date_pattern = options
            .date_format
            .as_deref()
            .unwrap_or(DEFAULT_CSV_DATE_FORMAT);
        let date_format = if prefer_date {
            Some(DateTimeFormat::for_parsing(date_pattern)?)
        } else {
            None
        };
        let timestamp_format = options
            .timestamp_format
            .as_deref()
            .map(DateTimeFormat::for_parsing)
            .transpose()?;
        let timestamp_ntz_format = options
            .timestamp_ntz_format
            .as_deref()
            .map(DateTimeFormat::for_parsing)
            .transpose()?;
        let time_format = options
            .time_format
            .as_deref()
            .map(DateTimeFormat::for_time_parsing)
            .transpose()?;
        let lenient_date_pattern = matches!(
            date_pattern,
            "yyyy-MM-dd" | "yyyy-M-d" | "yyyy-M-dd" | "yyyy-MM-d" | "yyyy-MM" | "yyyy-M" | "yyyy"
        );
        Ok(Self {
            prefer_date,
            prefer_ntz: options.prefer_timestamp_ntz || is_default_ntz,
            time_type_enabled,
            zone,
            date_format,
            can_parse_date_as_ltz: timestamp_format.is_none() && lenient_date_pattern,
            can_parse_date_as_ntz: timestamp_ntz_format.is_none() && lenient_date_pattern,
            timestamp_format,
            timestamp_ntz_format,
            time_format,
            now_utc_micros: system_now_utc_micros(),
        })
    }

    fn infer_field(&self, type_so_far: &DataType, value: &str) -> DataType {
        if value.is_empty() {
            return type_so_far.clone();
        }
        let candidate = match type_so_far {
            DataType::Null | DataType::Int64 => self.try_parse_int64(value),
            DataType::Float64 => self.try_parse_float64(value),
            DataType::Time64(_) => self.try_parse_time(value),
            DataType::Date32 => self.try_parse_date(value),
            DataType::Timestamp(_, None) => self.try_parse_timestamp_ntz(value),
            DataType::Timestamp(_, Some(_)) => self.try_parse_timestamp_ltz(value),
            DataType::Boolean => self.try_parse_boolean(value),
            DataType::Utf8 => DataType::Utf8,
            _ => DataType::Utf8,
        };
        self.compatible_type(type_so_far, &candidate)
    }

    fn compatible_type(&self, a: &DataType, b: &DataType) -> DataType {
        match (a, b) {
            (DataType::Null, other) | (other, DataType::Null) => other.clone(),
            (x, y) if x == y => x.clone(),
            (DataType::Utf8, _) | (_, DataType::Utf8) => DataType::Utf8,
            (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
                DataType::Float64
            }
            (DataType::Date32, ts @ DataType::Timestamp(_, Some(_)))
            | (ts @ DataType::Timestamp(_, Some(_)), DataType::Date32) => {
                if self.can_parse_date_as_ltz {
                    ts.clone()
                } else {
                    DataType::Utf8
                }
            }
            (DataType::Date32, ts @ DataType::Timestamp(_, None))
            | (ts @ DataType::Timestamp(_, None), DataType::Date32) => {
                if self.can_parse_date_as_ntz {
                    ts.clone()
                } else {
                    DataType::Utf8
                }
            }
            (DataType::Timestamp(_, None), ts @ DataType::Timestamp(_, Some(_)))
            | (ts @ DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => ts.clone(),
            (x, y) => type_union_coercion(x, y).unwrap_or(DataType::Utf8),
        }
    }

    fn try_parse_int64(&self, value: &str) -> DataType {
        let bytes = value.as_bytes();
        let digits_only = match bytes.first() {
            Some(b'+' | b'-') => bytes
                .get(1..)
                .is_some_and(|rest| !rest.is_empty() && rest.iter().all(u8::is_ascii_digit)),
            Some(b) if b.is_ascii_digit() => bytes.iter().all(u8::is_ascii_digit),
            _ => false,
        };
        if digits_only {
            if value.parse::<i64>().is_ok() {
                return DataType::Int64;
            }
            return DataType::Utf8;
        }
        self.try_parse_float64(value)
    }

    fn try_parse_float64(&self, value: &str) -> DataType {
        if matches!(value, "NaN" | "nan" | "Inf" | "inf" | "-Inf" | "-inf") {
            return DataType::Float64;
        }
        let is_float_syntax = value.trim() == value
            && value.bytes().any(|b| matches!(b, b'.' | b'e' | b'E'))
            && value
                .parse::<f64>()
                .is_ok_and(|v| v.is_finite() || value.bytes().any(|b| matches!(b, b'e' | b'E')));
        if is_float_syntax {
            DataType::Float64
        } else if self.prefer_date {
            self.try_parse_time(value)
        } else {
            self.try_parse_timestamp_ntz(value)
        }
    }

    fn try_parse_time(&self, value: &str) -> DataType {
        if self.time_type_enabled && self.can_parse_time(value) {
            DataType::Time64(TimeUnit::Microsecond)
        } else {
            self.try_parse_date(value)
        }
    }

    fn try_parse_date(&self, value: &str) -> DataType {
        if let Some(ref fmt) = self.date_format
            && fmt
                .parse_wide(value)
                .and_then(|parsed| parsed.to_date32())
                .is_ok()
        {
            return DataType::Date32;
        }
        self.try_parse_timestamp_ntz(value)
    }

    fn try_parse_timestamp_ntz(&self, value: &str) -> DataType {
        if self.prefer_ntz && self.can_parse_timestamp_ntz(value) {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        } else {
            self.try_parse_timestamp_ltz(value)
        }
    }

    fn try_parse_timestamp_ltz(&self, value: &str) -> DataType {
        if self.can_parse_timestamp_ltz(value) {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        } else {
            self.try_parse_boolean(value)
        }
    }

    fn try_parse_boolean(&self, value: &str) -> DataType {
        if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
            DataType::Boolean
        } else {
            DataType::Utf8
        }
    }

    fn can_parse_time(&self, value: &str) -> bool {
        match &self.time_format {
            Some(fmt) => fmt.parse_wide(value).is_ok(),
            None => parse_time_nanoseconds(value).is_some(),
        }
    }

    fn can_parse_timestamp_ntz(&self, value: &str) -> bool {
        if let Some(ref fmt) = self.timestamp_ntz_format {
            return fmt
                .parse_wide(value)
                .and_then(|p| p.to_ntz_ticks(TimeUnit::Microsecond, false))
                .is_ok();
        }
        let Some((parsed, _)) = parse_timestamp_string_nanos(value) else {
            return false;
        };
        if parsed.just_time || parsed.timezone.is_some() {
            return false;
        }
        let [year, m, d, h, min, s, us, ..] = parsed.segments;
        validated_local_micros_i128(year, m, d, h, min, s, us)
            .and_then(|micros| i64::try_from(micros).ok())
            .is_some()
    }

    fn can_parse_timestamp_ltz(&self, value: &str) -> bool {
        if let Some(ref fmt) = self.timestamp_format {
            return fmt
                .parse_wide(value)
                .and_then(|p| p.to_utc_ticks(TimeUnit::Microsecond, &self.zone))
                .is_ok();
        }
        let Some((parsed, _)) = parse_timestamp_string_nanos(value) else {
            return false;
        };
        let parsed_zone = match parsed.timezone.as_deref() {
            Some(tz_str) => match SparkTimeZone::parse_embedded(tz_str) {
                Ok(tz) => Some(tz),
                Err(_) => return false,
            },
            None => None,
        };
        let eff_tz = parsed_zone.as_ref().unwrap_or(&self.zone);
        let [s0, s1, s2, h, min, s, us, ..] = parsed.segments;
        let (year, m, d) = if parsed.just_time {
            let Some(days) = eff_tz.current_date_days(self.now_utc_micros) else {
                return false;
            };
            let Some((y, m, d)) = civil_from_days_wide(i64::from(days)) else {
                return false;
            };
            (y, i64::from(m), i64::from(d))
        } else {
            (s0, s1, s2)
        };
        validated_local_micros_i128(year, m, d, h, min, s, us)
            .and_then(|micros| eff_tz.local_to_utc_micros_i128(micros))
            .is_some()
    }
}

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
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

async fn infer_csv_schema_from_stream(
    ctx: &dyn Session,
    csv_options: &CsvOptions,
    infer_config: &CsvTemporalInferConfig,
    mut records_to_read: usize,
    stream: impl Stream<Item = Result<Bytes>>,
) -> Result<(Schema, usize)> {
    let mut total_records_read = 0usize;
    let mut column_names: Vec<String> = Vec::new();
    let mut column_types: Vec<DataType> = Vec::new();
    let mut chunk_idx = 0usize;

    let null_regex = csv_options
        .null_regex
        .as_ref()
        .map(|pattern| {
            Regex::new(pattern).map_err(|e| {
                exec_datafusion_err!("Unable to parse CSV null regex '{pattern}': {e}")
            })
        })
        .transpose()?;
    let has_header = csv_options
        .has_header
        .unwrap_or_else(|| ctx.config_options().catalog.has_header);
    let truncated_rows = csv_options.truncated_rows.unwrap_or(false);

    pin_mut!(stream);

    while let Some(chunk) = stream.next().await.transpose()? {
        let first_chunk = chunk_idx == 0;
        chunk_idx += 1;

        let mut format = ArrowCsvFormat::default()
            .with_header(first_chunk && has_header)
            .with_delimiter(csv_options.delimiter)
            .with_quote(csv_options.quote)
            .with_truncated_rows(truncated_rows);
        if let Some(ref regex) = null_regex {
            format = format.with_null_regex(regex.clone());
        }
        if let Some(escape) = csv_options.escape {
            format = format.with_escape(escape);
        }
        if let Some(comment) = csv_options.comment {
            format = format.with_comment(comment);
        }
        if let Some(terminator) = csv_options.terminator {
            format = format.with_terminator(terminator);
        }

        let (Schema { fields, .. }, _) = format.infer_schema(chunk.clone().reader(), Some(0))?;
        if first_chunk {
            column_names = fields.iter().map(|f| f.name().clone()).collect();
            column_types = vec![DataType::Null; column_names.len()];
        } else if fields.len() != column_names.len() && !truncated_rows {
            return exec_err!(
                "Encountered unequal lengths between records on CSV file whilst inferring schema. \
                 Expected {} fields, found {} fields at record {}",
                column_names.len(),
                fields.len(),
                chunk_idx
            );
        } else if fields.len() > column_names.len() {
            for field in fields.iter().skip(column_names.len()) {
                column_names.push(field.name().clone());
                column_types.push(DataType::Null);
            }
        }

        if records_to_read == 0 || fields.is_empty() {
            if records_to_read == 0 {
                break;
            }
            continue;
        }

        let utf8_fields: Fields = (0..column_names.len())
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect();
        let utf8_schema = Arc::new(Schema::new(utf8_fields));
        let mut builder = ArrowCsvReaderBuilder::new(utf8_schema)
            .with_header(first_chunk && has_header)
            .with_delimiter(csv_options.delimiter)
            .with_quote(csv_options.quote)
            .with_truncated_rows(truncated_rows)
            .with_batch_size(records_to_read.min(8192).max(1));
        if let Some(ref regex) = null_regex {
            builder = builder.with_null_regex(regex.clone());
        }
        if let Some(escape) = csv_options.escape {
            builder = builder.with_escape(escape);
        }
        if let Some(comment) = csv_options.comment {
            builder = builder.with_comment(comment);
        }
        if let Some(terminator) = csv_options.terminator {
            builder = builder.with_terminator(terminator);
        }

        let reader = builder.build(chunk.reader())?;
        for batch_result in reader {
            let batch = batch_result?;
            let rows_to_take = batch.num_rows().min(records_to_read);
            for (col_array, col_type) in batch.columns().iter().zip(column_types.iter_mut()) {
                let Some(str_arr) = col_array.as_string_opt::<i32>() else {
                    return exec_err!("expected Utf8 array during CSV schema inference");
                };
                for val in str_arr.iter().take(rows_to_take).flatten() {
                    *col_type = infer_config.infer_field(col_type, val);
                }
            }
            records_to_read = records_to_read.saturating_sub(rows_to_take);
            total_records_read += rows_to_take;
            if records_to_read == 0 {
                break;
            }
        }

        if records_to_read == 0 {
            break;
        }
    }

    let fields: Fields = column_names
        .into_iter()
        .zip(column_types)
        .map(|(name, dt)| Field::new(name, dt, true))
        .collect();
    Ok((Schema::new(fields), total_records_read))
}

fn align_csv_schemas_for_merge(
    mut schemas: Vec<Schema>,
    infer_config: &CsvTemporalInferConfig,
) -> Vec<Schema> {
    if schemas.len() <= 1 {
        return schemas;
    }
    let mut merged_by_name: Vec<(String, DataType)> = Vec::new();
    for schema in &schemas {
        for field in schema.fields() {
            if let Some((_, existing)) = merged_by_name
                .iter_mut()
                .find(|(name, _)| name == field.name())
            {
                *existing = infer_config.compatible_type(existing, field.data_type());
            } else {
                merged_by_name.push((field.name().clone(), field.data_type().clone()));
            }
        }
    }
    for schema in &mut schemas {
        let updated: Fields = schema
            .fields()
            .iter()
            .map(|field| {
                if let Some((_, target_dt)) =
                    merged_by_name.iter().find(|(name, _)| name == field.name())
                    && target_dt != field.data_type()
                {
                    return Arc::new(field.as_ref().clone().with_data_type(target_dt.clone()));
                }
                Arc::clone(field)
            })
            .collect();
        schema.fields = updated;
    }
    schemas
}

fn replace_null_csv_columns_with_utf8(schema: Schema) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|field| {
            if field.data_type().is_null() {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
            } else {
                Arc::clone(field)
            }
        })
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

#[async_trait::async_trait]
impl ReadFormat for CsvReadFormat {
    fn configure_schema_inference(
        &mut self,
        _ctx: &dyn Session,
        hadoop_paths: bool,
        _case_sensitive: bool,
    ) -> Result<SchemaSampling> {
        Ok(if hadoop_paths && self.options.multi_line {
            SchemaSampling::MultilineCsv
        } else {
            SchemaSampling::Sample
        })
    }

    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        if options.compression != CompressionTypeVariant::UNCOMPRESSED {
            return Ok(options.compression);
        }
        Ok(infer_listing_compression(files)?.unwrap_or(CompressionTypeVariant::UNCOMPRESSED))
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/0d1f2ebe2cc97c91b736bc0a160b5b73cf40437a/datafusion/datasource-csv/src/file_format.rs
    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut options = self.options.clone().into_table_options()?;
        options.compression = compression;

        let infer_config = self
            .options
            .infer_schema
            .then(|| CsvTemporalInferConfig::try_new(ctx, &self.options))
            .transpose()?;
        let csv_format = CsvFormat::default().with_options(options.clone());

        let mut schemas: Vec<Schema> = vec![];
        let Some(mut records_to_read) = options.schema_infer_max_rec else {
            return datafusion_common::internal_err!("CSV schema_infer_max_rec must be set");
        };

        'outer: for group in files {
            for object in &group.objects {
                let stream = group.store.get(&object.location).await?;
                let stream: BoxStream<'static, Result<Bytes>> = stream
                    .into_stream()
                    .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))
                    .boxed();

                let stream =
                    FileCompressionType::from(options.compression).convert_stream(stream)?;
                let stream = decode_csv_input_stream(stream, CsvInputDecoder::new(&options));
                let stream = newline_delimited_stream(stream.map_err(|error| match error {
                    DataFusionError::ObjectStore(error) => *error,
                    error => ObjectStoreError::Generic {
                        store: "CSV schema inference",
                        source: Box::new(error),
                    },
                }))
                .map_err(DataFusionError::from)
                .boxed();
                let (schema, records_read) = match &infer_config {
                    Some(cfg) => {
                        infer_csv_schema_from_stream(ctx, &options, cfg, records_to_read, stream)
                            .await
                    }
                    None => {
                        csv_format
                            .infer_schema_from_stream(ctx, records_to_read, stream)
                            .await
                    }
                }
                .map_err(|err| {
                    DataFusionError::Context(
                        format!("Error when processing CSV file {}", object.location),
                        Box::new(err),
                    )
                })?;

                // Blank or comment-only files do not supply the first multiline CSV header.
                if self.options.multi_line && schema.fields.is_empty() {
                    continue;
                }
                records_to_read = records_to_read.saturating_sub(records_read);
                schemas.push(schema);
                if records_to_read == 0 {
                    break 'outer;
                }
            }
        }

        // Spark takes multiline CSV field names from the first header and combines
        // the types inferred from each file by position.
        if self.options.multi_line && schemas.len() > 1 {
            let mut files = schemas.into_iter();
            let mut first = files.next().unwrap_or_else(Schema::empty);
            let mut fields = first.fields.to_vec();
            for file in files {
                for (field, other) in fields.iter_mut().zip(file.fields()) {
                    let (a, b) = (field.data_type(), other.data_type());
                    if a != b {
                        let ty = match &infer_config {
                            Some(cfg) => cfg.compatible_type(a, b),
                            None if a.is_string() || b.is_string() => DataType::Utf8,
                            None => type_union_coercion(a, b).unwrap_or(DataType::Utf8),
                        };
                        *field = Arc::new(field.as_ref().clone().with_data_type(ty));
                    }
                }
            }
            first.fields = fields.into();
            schemas = vec![first];
        } else if let Some(ref cfg) = infer_config {
            schemas = align_csv_schemas_for_merge(schemas, cfg);
        }
        let mut schema = try_merge_normalized(schemas, NanosecondTimestamps::WidenToMicrosecond)?;
        if !self.options.infer_schema {
            schema = super::convert_string_columns(schema);
        } else {
            schema = replace_null_csv_columns_with_utf8(schema);
        }
        schema = super::rename_default_csv_columns(schema);

        Ok(Arc::new(schema))
    }
    // SPDX-SnippetEnd

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/0d1f2ebe2cc97c91b736bc0a160b5b73cf40437a/datafusion/datasource-csv/src/file_format.rs
    async fn scan(&self, ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        options.compression = input.compression;

        // Consult configuration options for default values
        let has_header = options
            .has_header
            .unwrap_or_else(|| ctx.config_options().catalog.has_header);
        let newlines_in_values = options
            .newlines_in_values
            .unwrap_or_else(|| ctx.config_options().catalog.newlines_in_values);

        options.has_header = Some(has_header);
        options.newlines_in_values = Some(newlines_in_values);

        let source = CsvSource::new(input.schema).with_csv_options(options.clone());

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_file_compression_type(FileCompressionType::from(options.compression))
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }
    // SPDX-SnippetEnd

    async fn scan_exec(
        &self,
        ctx: &dyn Session,
        input: ListingScanInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        scan_exec_with_text_temporal_options(
            self,
            ctx,
            input,
            TextTemporalReadOptions {
                time_zone: self.options.time_zone.as_deref(),
                date_format: self.options.date_format.as_deref(),
                timestamp_format: self.options.timestamp_format.as_deref(),
                timestamp_ntz_format: self.options.timestamp_ntz_format.as_deref(),
                time_format: self.options.time_format.as_deref(),
                is_try: self.options.mode == ParseMode::Permissive,
                encoding: TextTemporalPhysicalEncoding::Csv,
            },
        )
        .await
    }

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}
