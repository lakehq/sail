// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use sail_cache::scope::{PageIndexCacheMode, PageIndexParquetReaderFactory};
use sail_common_datafusion::input_file::InputFileMetadataSource;

/// Configures Parquet file reader factories after filter pushdown so predicated or row-selected
/// scans load and cache page indexes once while unpredicated scans remain footer-only.
#[derive(Debug, Default)]
pub struct ConfigureParquetPageIndexCache;

impl PhysicalOptimizerRule for ConfigureParquetPageIndexCache {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(scan) = plan.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(updated_source) = configure_file_source(&config.file_source)? else {
                return Ok(Transformed::no(plan));
            };
            let config = FileScanConfigBuilder::from(config.clone())
                .with_source(updated_source)
                .build();
            let scan = scan.clone().with_data_source(Arc::new(config));
            Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>))
        })
        .map(|result| result.data)
    }

    fn name(&self) -> &str {
        "ConfigureParquetPageIndexCache"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn configure_file_source(file_source: &Arc<dyn FileSource>) -> Result<Option<Arc<dyn FileSource>>> {
    if let Some(parquet) = file_source.downcast_ref::<ParquetSource>() {
        return Ok(configure_parquet_source(parquet).map(|source| Arc::new(source) as _));
    }
    if let Some(metadata_source) = file_source.downcast_ref::<InputFileMetadataSource>()
        && let Some(parquet) = metadata_source
            .file_source()
            .downcast_ref::<ParquetSource>()
        && let Some(updated) = configure_parquet_source(parquet)
    {
        let wrapped = InputFileMetadataSource::try_new_with_projection(
            Arc::new(updated),
            metadata_source.metadata_projection().clone(),
        )?;
        return Ok(Some(Arc::new(wrapped)));
    }
    Ok(None)
}

fn configure_parquet_source(parquet: &ParquetSource) -> Option<ParquetSource> {
    let factory = parquet.parquet_file_reader_factory()?;
    let mode = PageIndexCacheMode::for_scan(
        parquet.table_parquet_options().global.enable_page_index,
        parquet.filter().is_some(),
    );
    if mode == PageIndexCacheMode::RespectRequest {
        return None;
    }
    let wrapped = Arc::new(PageIndexParquetReaderFactory::new(
        Arc::clone(factory),
        mode,
    ));
    Some(parquet.clone().with_parquet_file_reader_factory(wrapped))
}
