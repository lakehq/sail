// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion_common::Result;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource_avro::read_avro_schema_from_reader;
use object_store::{GetResultPayload, ObjectStoreExt};
use sail_common_datafusion::schema_evolution::StructFieldMatching;

use crate::formats::avro::AvroSource;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::{NanosecondTimestamps, SchemaSampling, try_merge_normalized};

#[derive(Debug, Clone)]
pub struct AvroReadFormat {
    matching: StructFieldMatching,
}

impl Default for AvroReadFormat {
    fn default() -> Self {
        Self {
            matching: StructFieldMatching::Name,
        }
    }
}

#[async_trait::async_trait]
impl ReadFormat for AvroReadFormat {
    fn configure_schema_inference(
        &mut self,
        _ctx: &dyn Session,
        _hadoop_paths: bool,
        case_sensitive: bool,
    ) -> Result<SchemaSampling> {
        self.matching = if !case_sensitive {
            StructFieldMatching::CaseInsensitiveName
        } else {
            StructFieldMatching::Name
        };
        Ok(SchemaSampling::Sample)
    }

    fn statistics_field_matching(&self) -> StructFieldMatching {
        self.matching
    }

    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        _files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        Ok(CompressionTypeVariant::UNCOMPRESSED)
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-avro/src/file_format.rs
    async fn infer_schema(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        _compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut schemas = vec![];
        for group in files {
            for object in &group.objects {
                let r = group.store.as_ref().get(&object.location).await?;
                let schema = match r.payload {
                    #[cfg(not(target_arch = "wasm32"))]
                    GetResultPayload::File(mut file, _) => read_avro_schema_from_reader(&mut file)?,
                    GetResultPayload::Stream(_) => {
                        // Fetching entire file to get schema is potentially wasteful but required for
                        // stream payloads.
                        let data = r.bytes().await?;
                        read_avro_schema_from_reader(&mut data.as_ref())?
                    }
                };
                schemas.push(schema);
            }
        }
        Ok(Arc::new(try_merge_normalized(
            schemas,
            NanosecondTimestamps::Report,
        )?))
    }
    // SPDX-SnippetEnd

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let source = AvroSource::new(input.schema).with_field_matching(self.matching);

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }
}
