// SPDX-License-Identifier: Apache-2.0

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-avro/src/source.rs

//! Execution plan for reading line-delimited Avro files

use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow_avro::reader::{Reader, ReaderBuilder};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::BatchAdapterFactory;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion_common::error::Result;
use datafusion_common::internal_datafusion_err;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use object_store::ObjectStore;
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;

/// AvroSource holds the extra configuration that is necessary for opening avro files
#[derive(Clone)]
pub struct AvroSource {
    table_schema: TableSchema,
    batch_size: Option<usize>,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
}

impl AvroSource {
    /// Initialize an AvroSource with the provided schema
    pub fn new(table_schema: impl Into<TableSchema>) -> Self {
        let table_schema = table_schema.into();
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    fn open<R: std::io::BufRead>(
        &self,
        reader: R,
        projection: Option<Vec<usize>>,
    ) -> Result<Reader<R>> {
        let batch_size = self
            .batch_size
            .ok_or_else(|| internal_datafusion_err!("Batch size must be set before open"))?;
        let mut builder = ReaderBuilder::new().with_batch_size(batch_size);
        if let Some(projection) = projection {
            builder = builder.with_projection(projection);
        }
        builder.build(reader).map_err(Into::into)
    }

    fn projected_file_schema(&self) -> Result<SchemaRef> {
        Ok(Arc::new(
            self.table_schema
                .file_schema()
                .project(&self.projection.file_indices)?,
        ))
    }

    fn writer_projection_for_schema(
        &self,
        writer_schema: &Schema,
        target_schema: &Schema,
    ) -> Option<Vec<usize>> {
        // `arrow-avro` accepts projection ordinals against the file's writer schema,
        // while DataFusion plans projection against the logical table schema. Remap
        // projected column names to writer ordinals so reader-level pushdown still
        // preserves DataFusion's existing name-based projection semantics.
        let projection = target_schema
            .fields()
            .iter()
            .filter_map(|field| {
                writer_schema
                    .column_with_name(field.name())
                    .map(|(idx, _)| idx)
            })
            .collect::<Vec<_>>();

        let identity_projection = projection.len() == writer_schema.fields().len()
            && projection
                .iter()
                .enumerate()
                .all(|(idx, value)| idx == *value);

        (!identity_projection).then_some(projection)
    }
}

impl FileSource for AvroSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        _base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let mut opener = Arc::new(private::AvroOpener {
            config: Arc::new(self.clone()),
            object_store,
        }) as Arc<dyn FileOpener>;
        opener = ProjectionOpener::try_new(
            self.projection.clone(),
            Arc::clone(&opener),
            self.table_schema.file_schema(),
        )?;
        Ok(opener)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut conf = self.clone();
        conf.batch_size = Some(batch_size);
        Arc::new(conf)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let new_projection = self.projection.source.try_merge(projection)?;
        let split_projection =
            SplitProjection::new(self.table_schema.file_schema(), &new_projection);
        source.projection = split_projection;
        Ok(Some(Arc::new(source)))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        "avro"
    }

    fn supports_repartitioning(&self) -> bool {
        // Avro OCF does not support safe byte-range splitting in this reader path.
        false
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }
}

mod private {
    use std::io::{BufReader, Seek};

    use bytes::Buf;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file_stream::FileOpenFuture;
    use futures::StreamExt;
    use object_store::{GetResultPayload, ObjectStore, ObjectStoreExt};

    use super::*;

    pub struct AvroOpener {
        pub config: Arc<AvroSource>,
        pub object_store: Arc<dyn ObjectStore>,
    }

    impl FileOpener for AvroOpener {
        fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
            let object_store = Arc::clone(&self.object_store);
            let config = Arc::clone(&self.config);
            let projected_file_schema = config.projected_file_schema()?;

            Ok(Box::pin(async move {
                let r = object_store
                    .get(&partitioned_file.object_meta.location)
                    .await?;
                match r.payload {
                    #[cfg(not(target_arch = "wasm32"))]
                    GetResultPayload::File(mut file, _) => {
                        // Probe the writer schema first so logical projected columns can be
                        // translated to the writer-schema ordinals expected by `arrow-avro`.
                        let probe_reader = config.open(BufReader::new(file.try_clone()?), None)?;
                        let writer_projection = config.writer_projection_for_schema(
                            probe_reader.schema().as_ref(),
                            projected_file_schema.as_ref(),
                        );
                        file.rewind()?;
                        let reader = config.open(BufReader::new(file), writer_projection)?;
                        let reader_schema = reader.schema();
                        if reader_schema.as_ref() == projected_file_schema.as_ref() {
                            return Ok(futures::stream::iter(reader)
                                .map(|r| r.map_err(Into::into))
                                .boxed());
                        }
                        let batch_adapter =
                            BatchAdapterFactory::new(Arc::clone(&projected_file_schema))
                                .with_adapter_factory(Arc::new(
                                    SchemaEvolutionPhysicalExprAdapterFactory {},
                                ))
                                .make_adapter(&reader_schema)?;
                        Ok(futures::stream::iter(reader)
                            .map(move |r| {
                                r.map_err(Into::into)
                                    .and_then(|batch| batch_adapter.adapt_batch(&batch))
                            })
                            .boxed())
                    }
                    GetResultPayload::Stream(_) => {
                        let bytes = r.bytes().await?;
                        // As above, inspect the writer schema before constructing the real
                        // reader so `with_projection` can use writer-schema ordinals.
                        let probe_reader =
                            config.open(BufReader::new(bytes.clone().reader()), None)?;
                        let writer_projection = config.writer_projection_for_schema(
                            probe_reader.schema().as_ref(),
                            projected_file_schema.as_ref(),
                        );
                        let reader =
                            config.open(BufReader::new(bytes.reader()), writer_projection)?;
                        let reader_schema = reader.schema();
                        if reader_schema.as_ref() == projected_file_schema.as_ref() {
                            return Ok(futures::stream::iter(reader)
                                .map(|r| r.map_err(Into::into))
                                .boxed());
                        }
                        let batch_adapter =
                            BatchAdapterFactory::new(Arc::clone(&projected_file_schema))
                                .with_adapter_factory(Arc::new(
                                    SchemaEvolutionPhysicalExprAdapterFactory {},
                                ))
                                .make_adapter(&reader_schema)?;
                        Ok(futures::stream::iter(reader)
                            .map(move |r| {
                                r.map_err(Into::into)
                                    .and_then(|batch| batch_adapter.adapt_batch(&batch))
                            })
                            .boxed())
                    }
                }
            }))
        }
    }
}
// SPDX-SnippetEnd
