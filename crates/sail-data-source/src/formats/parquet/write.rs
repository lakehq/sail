// SPDX-License-Identifier: Apache-2.0

use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::file_format::parquet::{ParquetFormat, ParquetSink};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{DataFusionError, GetExt, Result};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::sink::DataSinkExec;

use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::options::r#gen::ParquetWriteOptions;
use crate::utils::split_parquet_compression_string;

#[derive(Debug, Clone)]
pub struct ParquetWriteFormat {
    pub(super) options: ParquetWriteOptions,
}

#[async_trait]
impl WriteFormat for ParquetWriteFormat {
    async fn sink(
        &self,
        ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        input.sink.file_extension = self.file_extension()?;
        // DataFusion 56.0.0 records an Arrow field index as the Parquet `sorting_columns`
        // index, which points at the wrong leaf column once a field is nested. Leave the
        // sorting columns out for such a schema, but keep the ordering requirement.
        if input
            .sink
            .output_schema()
            .fields()
            .iter()
            .any(|field| field.data_type().is_nested())
        {
            let sink = Arc::new(ParquetSink::new(input.sink, options));
            return Ok(Arc::new(DataSinkExec::new(
                input.input,
                sink,
                input.sort_order,
            )));
        }
        let format = ParquetFormat::default().with_options(options);
        format
            .create_writer_physical_plan(input.input, ctx, input.sink, input.sort_order)
            .await
    }
}

impl ParquetWriteFormat {
    fn file_extension(&self) -> Result<String> {
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        let compression = options.global.compression;
        let format = ParquetFormat::default().with_options(options);
        if let Some(file_compression_type) = format.compression_type() {
            return match format.get_ext_with_compression(&file_compression_type) {
                Ok(ext) => Ok(ext),
                Err(_) => Ok(format.get_ext()),
            };
        }
        let ext = format.get_ext();
        let Some(compression) = compression else {
            return Ok(ext);
        };
        if !matches!(ext.as_str(), ".parquet" | "parquet") {
            return Ok(ext);
        }
        let ext = ext.strip_prefix('.').unwrap_or(&ext);
        let (compression, _level) = split_parquet_compression_string(&compression.to_string())?;
        let file_compression_type = FileCompressionType::from_str(compression.as_str());
        let compression = match file_compression_type {
            Ok(compression) => compression.get_ext(),
            Err(_) => compression,
        };
        let compression = compression.strip_prefix('.').unwrap_or(&compression);
        Ok(format!("{compression}.{ext}"))
    }
}
