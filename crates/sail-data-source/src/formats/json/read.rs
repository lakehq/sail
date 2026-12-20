// SPDX-License-Identifier: Apache-2.0

use std::io::BufReader;
use std::sync::Arc;

use bytes::Buf;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::json::reader::{ValueIter, infer_json_schema_from_iterator};
use datafusion::catalog::Session;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource_json::utils::JsonArrayToNdjsonReader;
use object_store::{GetResultPayload, ObjectStoreExt};

use super::source::JsonSource;
use crate::listing::source::{
    ListingFileSample, ListingScanInput, ReadFormat, TextTemporalPhysicalEncoding,
    TextTemporalReadOptions, scan_exec_with_text_temporal_options,
};
use crate::listing::utils::{
    NanosecondTimestamps, infer_listing_compression, try_merge_normalized,
};
use crate::options::ParseMode;
use crate::options::r#gen::JsonReadOptions;

#[derive(Debug, Clone)]
pub struct JsonReadFormat {
    pub(super) options: JsonReadOptions,
}

#[async_trait::async_trait]
impl ReadFormat for JsonReadFormat {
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
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-json/src/file_format.rs
    async fn infer_schema(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut schemas: Vec<Schema> = vec![];
        let mut records_to_read = self.options.schema_infer_max_records;
        let file_compression_type = FileCompressionType::from(compression);
        let newline_delimited = true;

        'outer: for group in files {
            for object in &group.objects {
                if records_to_read == 0 {
                    break 'outer;
                }

                let r = group.store.as_ref().get(&object.location).await?;
                let decoder = match r.payload {
                    #[cfg(not(target_arch = "wasm32"))]
                    GetResultPayload::File(file, _) => file_compression_type.convert_read(file)?,
                    GetResultPayload::Stream(_) => {
                        // Fetching entire file is potentially wasteful but required for stream payloads.
                        let data = r.bytes().await?;
                        file_compression_type.convert_read(data.reader())?
                    }
                };
                let reader = BufReader::new(decoder);
                let (schema, records_consumed) = if newline_delimited {
                    let iter = ValueIter::new(reader, None);
                    let mut count = 0;
                    let schema = infer_json_schema_from_iterator(iter.take_while(|_| {
                        let should_take = count < records_to_read;
                        if should_take {
                            count += 1;
                        }
                        should_take
                    }))?;
                    (schema, count)
                } else {
                    infer_schema_from_json_array(reader, records_to_read)?
                };

                schemas.push(schema);
                records_to_read = records_to_read.saturating_sub(records_consumed);
            }
        }

        // Spark's JSON reader behaves like its CSV reader: with `inferTimestamp`
        // it infers a timestamp from a string and truncates to microseconds.
        // Nothing observable depends on this today, because `arrow-json` never
        // infers a timestamp from a string, so this path cannot produce one; the
        // policy is stated so that the day it can, it matches Spark rather than
        // inheriting Parquet's.
        let schema = try_merge_normalized(schemas, NanosecondTimestamps::WidenToMicrosecond)?;
        let schema = if self.options.drop_field_if_all_null {
            drop_all_null_fields(schema)
        } else {
            schema
        };
        Ok(Arc::new(schema))
    }
    // SPDX-SnippetEnd

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        options.compression = input.compression;

        let source =
            JsonSource::new(input.schema).with_newline_delimited(options.newline_delimited);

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
                encoding: TextTemporalPhysicalEncoding::Json,
            },
        )
        .await
    }

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}

/// Removes fields whose inferred JSON type contains no concrete value.
fn drop_all_null_fields(schema: Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .filter_map(|field| canonicalize_inferred_field(field))
        .collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Canonicalizes one field using Spark's `dropFieldIfAllNull` behavior.
fn canonicalize_inferred_field(field: &Field) -> Option<Field> {
    let data_type = match field.data_type() {
        DataType::Null => return None,
        DataType::List(element) => {
            let element = canonicalize_inferred_field(element)?;
            DataType::List(Arc::new(element))
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .filter_map(|field| canonicalize_inferred_field(field))
                .collect::<Vec<_>>();
            if fields.is_empty() {
                return None;
            }
            DataType::Struct(fields.into())
        }
        data_type => data_type.clone(),
    };
    Some(
        Field::new(field.name(), data_type, field.is_nullable())
            .with_metadata(field.metadata().clone()),
    )
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-json/src/file_format.rs
/// A tuple of (Schema, records_consumed) where records_consumed is the number of records that were
/// processed for schema inference.
fn infer_schema_from_json_array<R: std::io::Read>(
    reader: R,
    max_records: usize,
) -> Result<(Schema, usize)> {
    let ndjson_reader = JsonArrayToNdjsonReader::new(reader);
    let iter = ValueIter::new(ndjson_reader, None);
    let mut count = 0;
    let schema = infer_json_schema_from_iterator(iter.take_while(|_| {
        let should_take = count < max_records;
        if should_take {
            count += 1;
        }
        should_take
    }))?;
    Ok((schema, count))
}
// SPDX-SnippetEnd
