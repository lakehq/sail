// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::AsArray;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_common::Result;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;

use super::decode::{JsonDecoder, ReadOptions};
use crate::formats::text::source::TextSource;

/// Reuse the text reader for line boundaries, file ranges and compression.
/// Keep the original JSON tokens until the requested Spark types are known.
#[derive(Clone)]
pub struct SparkJsonSource {
    schema: TableSchema,
    options: ReadOptions,
    lines: Arc<dyn FileSource>,
    projection: SplitProjection,
}

impl SparkJsonSource {
    pub fn new(schema: TableSchema, options: ReadOptions) -> Self {
        let line_schema = Arc::new(Schema::new(vec![Field::new("line", DataType::Utf8, false)]));
        Self {
            projection: SplitProjection::unprojected(&schema),
            schema,
            options,
            lines: Arc::new(TextSource::new(line_schema, false, None)),
        }
    }

    pub fn options(&self) -> &ReadOptions {
        &self.options
    }
}

impl FileSource for SparkJsonSource {
    fn create_file_opener(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let schema = self.schema.file_schema();
        let opener = JsonOpener {
            lines: self.lines.create_file_opener(store, config, partition)?,
            decoder: Arc::new(JsonDecoder::new(
                Arc::clone(schema),
                &self.projection.file_indices,
                &self.options,
            )?),
        };
        ProjectionOpener::try_new(self.projection.clone(), Arc::new(opener), schema)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(Self {
            lines: self.lines.with_batch_size(batch_size),
            ..self.clone()
        })
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.lines.metrics()
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let merged = self.projection.source.try_merge(projection)?;
        let projection = SplitProjection::new(self.schema.file_schema(), &merged);
        Ok(Some(Arc::new(Self {
            projection,
            ..self.clone()
        })))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn file_type(&self) -> &str {
        "json"
    }
    fn supports_repartitioning(&self) -> bool {
        true
    }
}

struct JsonOpener {
    lines: Arc<dyn FileOpener>,
    decoder: Arc<JsonDecoder>,
}

impl FileOpener for JsonOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let lines = self.lines.open(file)?;
        let decoder = Arc::clone(&self.decoder);
        Ok(Box::pin(async move {
            Ok(lines
                .await?
                .and_then(move |batch| {
                    futures::future::ready(decoder.decode(batch.column(0).as_string::<i32>()))
                })
                .boxed())
        }))
    }
}
