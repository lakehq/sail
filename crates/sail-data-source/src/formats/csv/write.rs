// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{DataFusionError, GetExt, Result};
use datafusion_datasource::file_compression_type::FileCompressionType;

use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::listing::writer::exec::FileWriteSink;
use crate::listing::writer::{CommonWriteSettings, plan_listing_write};
use crate::options::r#gen::CsvWriteOptions;

#[derive(Debug, Clone)]
pub struct CsvWriteFormat {
    pub(super) options: CsvWriteOptions,
}

#[async_trait]
impl WriteFormat for CsvWriteFormat {
    async fn sink(
        &self,
        ctx: &dyn Session,
        input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let settings = CommonWriteSettings {
            max_open_files_per_task: self.options.max_open_files_per_task,
            max_records_per_file: self.options.max_records_per_file,
            write_success_file: self.options.write_success_file,
        };
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        let compression = FileCompressionType::from(options.compression);
        let file_suffix = format!(".csv{}", compression.get_ext());
        plan_listing_write(
            ctx,
            input,
            FileWriteSink::Csv {
                options: Box::new(options),
            },
            file_suffix,
            settings,
        )
    }
}
