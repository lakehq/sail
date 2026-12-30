// SPDX-License-Identifier: Apache-2.0

use std::io::{BufRead, BufReader};
use std::sync::Arc;

use bytes::Buf;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use object_store::{GetResultPayload, ObjectStoreExt};

use super::SparkJsonSource;
use super::infer::Inference;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::infer_listing_compression;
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
        let mut inference = Inference::new(&self.options)?;
        let mut records_to_read = self.options.schema_infer_max_records;
        let file_compression_type = FileCompressionType::from(compression);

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
                for line in BufReader::new(decoder).lines() {
                    let line = line?;
                    if line.trim().is_empty() {
                        continue;
                    }
                    inference.observe(&line)?;
                    records_to_read -= 1;
                    if records_to_read == 0 {
                        break 'outer;
                    }
                }
            }
        }
        Ok(Arc::new(inference.finish()))
    }
    // SPDX-SnippetEnd

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let source = SparkJsonSource::new(input.schema, (&self.options).into());

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_file_compression_type(FileCompressionType::from(input.compression))
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}
