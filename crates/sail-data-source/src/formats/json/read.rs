// SPDX-License-Identifier: Apache-2.0

use std::io::BufReader;
use std::sync::Arc;

use bytes::Buf;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use object_store::{GetResultPayload, ObjectStoreExt};

use super::infer::NdjsonSchemaInference;
use super::source::JsonSource;
use crate::formats::corrupt::{validate_corrupt_record_projection, validate_corrupt_record_schema};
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

    async fn infer_schema(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let file_compression_type = FileCompressionType::from(compression);
        let mut inference = NdjsonSchemaInference::new(
            self.options.mode,
            self.options.column_name_of_corrupt_record.clone(),
            self.options.drop_field_if_all_null,
            self.options.schema_infer_max_records,
        );

        'outer: for group in files {
            for object in &group.objects {
                if inference.is_exhausted() {
                    break 'outer;
                }

                let r = group.store.as_ref().get(&object.location).await?;
                match r.payload {
                    #[cfg(not(target_arch = "wasm32"))]
                    GetResultPayload::File(file, _) => {
                        let decoder = file_compression_type.convert_read(file)?;
                        inference.ingest_reader(BufReader::new(decoder))?;
                    }
                    GetResultPayload::Stream(_) => {
                        let data = r.bytes().await?;
                        let decoder = file_compression_type.convert_read(data.reader())?;
                        inference.ingest_reader(BufReader::new(decoder))?;
                    }
                }
            }
        }

        Ok(Arc::new(inference.finish()))
    }

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        options.compression = input.compression;

        let source = JsonSource::new(input.schema)
            .with_mode(self.options.mode)
            .with_column_name_of_corrupt_record(self.options.column_name_of_corrupt_record.clone());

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

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }

    fn corrupt_record_column(&self) -> Option<&str> {
        (!self.options.column_name_of_corrupt_record.is_empty())
            .then_some(self.options.column_name_of_corrupt_record.as_str())
    }

    fn validate_schema(&self, file_schema: &Schema) -> Result<()> {
        validate_corrupt_record_schema(file_schema, &self.options.column_name_of_corrupt_record)
    }

    fn validate_scan_projection(
        &self,
        file_schema: &Schema,
        projection: Option<&[usize]>,
    ) -> Result<()> {
        validate_corrupt_record_projection(
            file_schema,
            &self.options.column_name_of_corrupt_record,
            projection,
        )
    }
}
