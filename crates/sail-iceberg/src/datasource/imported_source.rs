// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow_avro::reader::ReaderBuilder;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::physical_expr_adapter::BatchAdapterFactory;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::buffered::BufReader;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
};
use tokio_util::io::SyncIoBridge;

/// Streaming reader for externally imported Avro data.
#[derive(Clone)]
pub struct IcebergImportedFileSource {
    schema: TableSchema,
    batch_size: usize,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
}

impl IcebergImportedFileSource {
    pub fn new(schema: TableSchema) -> Self {
        Self {
            projection: SplitProjection::unprojected(&schema),
            schema,
            batch_size: 8192,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn with_schema(&self, schema: TableSchema) -> Result<Arc<dyn FileSource>> {
        let source = Self::new(schema);
        source
            .try_pushdown_projection(&self.projection.source)?
            .ok_or_else(|| DataFusionError::Internal("Cannot project imported file".into()))
    }
}

impl FileSource for IcebergImportedFileSource {
    fn create_file_opener(
        &self,
        store: Arc<dyn ObjectStore>,
        _config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let target = Arc::new(
            self.schema
                .file_schema()
                .project(&self.projection.file_indices)?,
        );
        let opener: Arc<dyn FileOpener> = Arc::new(ImportedOpener {
            store,
            target,
            batch_size: self.batch_size,
        });
        ProjectionOpener::try_new(self.projection.clone(), opener, self.schema.file_schema())
    }
    fn table_schema(&self) -> &TableSchema {
        &self.schema
    }
    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut source = self.clone();
        source.batch_size = batch_size;
        Arc::new(source)
    }
    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let merged = self.projection.source.try_merge(projection)?;
        source.projection = SplitProjection::new(self.schema.file_schema(), &merged);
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
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(self.projection.source.iter(), f)
    }
    fn supports_repartitioning(&self) -> bool {
        false
    }
}

struct ImportedOpener {
    store: Arc<dyn ObjectStore>,
    target: SchemaRef,
    batch_size: usize,
}

impl FileOpener for ImportedOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let store = self.store.clone();
        let target = self.target.clone();
        let batch_size = self.batch_size;
        Ok(Box::pin(async move {
            let input = BufReader::new(store, &file.object_meta);
            let reader = tokio::task::spawn_blocking(move || {
                ReaderBuilder::new()
                    .with_batch_size(batch_size)
                    .build(SyncIoBridge::new(input))
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
            let schema = reader.schema();
            // Poll one batch at a time so dropping the scan stops further reads.
            let batches = futures::stream::try_unfold(reader, |mut reader| async move {
                tokio::task::spawn_blocking(move || {
                    let batch = reader.next().transpose()?;
                    Ok::<_, DataFusionError>(batch.map(|batch| (batch, reader)))
                })
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
            });
            let adapter = BatchAdapterFactory::new(Arc::clone(&target))
                .with_adapter_factory(Arc::new(
                    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(
                        StructFieldMatching::FieldId,
                    ),
                ))
                .make_adapter(&schema)?;
            Ok(batches
                .map(move |batch| {
                    let adapted = adapter.adapt_batch(&batch?)?;
                    if Arc::ptr_eq(adapted.schema_ref(), &target)
                        || adapted.schema_ref().as_ref() == target.as_ref()
                    {
                        Ok(adapted)
                    } else {
                        Ok(RecordBatch::try_new_with_options(
                            Arc::clone(&target),
                            adapted.columns().to_vec(),
                            &RecordBatchOptions::default().with_row_count(Some(adapted.num_rows())),
                        )?)
                    }
                })
                .boxed())
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use datafusion::arrow::array::{
        ArrayRef, AsArray, Decimal128Array, Int32Array, RecordBatch, StringArray, StructArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Int32Type, Int64Type, Schema};
    use datafusion::arrow_avro::writer::WriterBuilder;
    use datafusion::arrow_avro::writer::format::AvroOcfFormat;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion_datasource::file::FileSource;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::file_stream::FileOpener;
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use sail_common_datafusion::schema_evolution::FIELD_ALIASES_METADATA_KEY;

    use super::{IcebergImportedFileSource, ImportedOpener};
    use crate::io::test_store::TestStore;

    #[tokio::test]
    async fn first_batch_does_not_read_entire_imported_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let values: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(16 * 1024); 16]));
        let batch = RecordBatch::try_from_iter([("value", values)])?;
        let target_field = batch.schema().field(0).clone().with_metadata([(
            FIELD_ALIASES_METADATA_KEY.to_string(),
            r#"["value"]"#.to_string(),
        )]);
        let target = Arc::new(Schema::new(vec![target_field]));
        let mut avro = WriterBuilder::new(batch.schema().as_ref().clone())
            .build::<_, AvroOcfFormat>(Vec::new())?;
        for _ in 0..32 {
            avro.write(&batch)?;
        }
        avro.finish()?;
        let bytes = avro.into_inner();
        let size = bytes.len();
        let inner = Arc::new(InMemory::new());
        let path = "data".into();
        inner.put(&path, bytes.into()).await?;
        let file = inner.head(&path).await?.into();
        let store = Arc::new(TestStore::new(inner));
        let opener = ImportedOpener {
            store: store.clone(),
            target,
            batch_size: 1,
        };
        let mut stream = opener.open(file)?.await?;
        let first = stream.try_next().await?.ok_or("missing first batch")?;
        assert_eq!(first.columns(), batch.slice(0, 1).columns());
        drop(stream);
        assert!(
            store.bytes_read.load(Ordering::Relaxed) < size,
            "read the entire Avro file"
        );
        Ok(())
    }

    #[tokio::test]
    async fn imported_avro_handles_optional_physical_to_required_iceberg_with_promotion()
    -> Result<(), Box<dyn std::error::Error>> {
        let struct_fields: Fields = vec![Field::new("z", DataType::Int32, true)].into();
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
            Field::new("c", DataType::Struct(struct_fields.clone()), true),
        ]));
        let clean_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
                Arc::new(
                    Decimal128Array::from(vec![Some(1234), Some(5678)])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(StructArray::try_new(
                    struct_fields.clone(),
                    vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)]))],
                    None,
                )?),
            ],
        )?;
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["id"]"#.to_string(),
            )]),
            Field::new("dec", DataType::Decimal128(18, 2), false).with_metadata([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["dec"]"#.to_string(),
            )]),
            Field::new(
                "c",
                DataType::Struct(
                    vec![Field::new("z", DataType::Int64, false).with_metadata([(
                        FIELD_ALIASES_METADATA_KEY.to_string(),
                        r#"["z"]"#.to_string(),
                    )])]
                    .into(),
                ),
                false,
            )
            .with_metadata([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["c"]"#.to_string(),
            )]),
        ]));

        // Clean file succeeds with type promotions into REQUIRED columns.
        let mut avro = WriterBuilder::new(source_schema.as_ref().clone())
            .build::<_, AvroOcfFormat>(Vec::new())?;
        avro.write(&clean_batch)?;
        avro.finish()?;
        let store = Arc::new(InMemory::new());
        let path = "clean.avro".into();
        store.put(&path, avro.into_inner().into()).await?;
        let file = store.head(&path).await?.into();
        let opener = ImportedOpener {
            store: store.clone(),
            target: Arc::clone(&target_schema),
            batch_size: 16,
        };
        let mut stream = opener.open(file)?.await?;
        let out = stream.try_next().await?.ok_or("missing batch")?;
        assert_eq!(out.schema(), target_schema);
        assert_eq!(
            out.column(0).as_primitive::<Int64Type>().values().as_ref(),
            &[10, 20]
        );

        // Dirty file with NULL in REQUIRED column fails cleanly without panicking.
        let dirty_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(10), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(1234), Some(5678)])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(StructArray::try_new(
                    struct_fields,
                    vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)]))],
                    None,
                )?),
            ],
        )?;
        let mut avro = WriterBuilder::new(source_schema.as_ref().clone())
            .build::<_, AvroOcfFormat>(Vec::new())?;
        avro.write(&dirty_batch)?;
        avro.finish()?;
        let dirty_path = "dirty.avro".into();
        store.put(&dirty_path, avro.into_inner().into()).await?;
        let dirty_file = store.head(&dirty_path).await?.into();
        let dirty_opener = ImportedOpener {
            store,
            target: target_schema,
            batch_size: 16,
        };
        let mut stream = dirty_opener.open(dirty_file)?.await?;
        assert!(stream.try_next().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn imported_avro_enforces_same_type_optional_to_required_nullability()
    -> Result<(), Box<dyn std::error::Error>> {
        let source_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["id"]"#.to_string(),
            )]),
        ]));

        let clean_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)]))],
        )?;
        let dirty_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
        )?;

        let store = Arc::new(InMemory::new());
        for (name, batch) in [
            ("clean_same.avro", &clean_batch),
            ("dirty_same.avro", &dirty_batch),
        ] {
            let mut avro = WriterBuilder::new(source_schema.as_ref().clone())
                .build::<_, AvroOcfFormat>(Vec::new())?;
            avro.write(batch)?;
            avro.finish()?;
            store.put(&name.into(), avro.into_inner().into()).await?;
        }

        // Direct ImportedOpener check (same type Int32 NULL -> Int32 NOT NULL)
        let direct_opener = ImportedOpener {
            store: store.clone(),
            target: Arc::clone(&target_schema),
            batch_size: 16,
        };
        let clean_file = store.head(&"clean_same.avro".into()).await?.into();
        let mut stream = direct_opener.open(clean_file)?.await?;
        let out = stream.try_next().await?.ok_or("missing batch")?;
        assert_eq!(out.schema(), target_schema);
        assert_eq!(
            out.column(0).as_primitive::<Int32Type>().values().as_ref(),
            &[1, 2]
        );

        let dirty_file = store.head(&"dirty_same.avro".into()).await?.into();
        let mut stream = direct_opener.open(dirty_file)?.await?;
        assert!(stream.try_next().await.is_err());

        // End-to-end IcebergImportedFileSource::create_file_opener check
        let source: Arc<dyn FileSource> =
            Arc::new(IcebergImportedFileSource::new(target_schema.clone().into()));
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::clone(&source))
                .build();
        let file_opener = source.create_file_opener(store.clone(), &config, 0)?;

        let clean_file = store.head(&"clean_same.avro".into()).await?.into();
        let mut stream = file_opener.open(clean_file)?.await?;
        let out = stream.try_next().await?.ok_or("missing batch")?;
        assert_eq!(out.schema(), target_schema);

        let dirty_file = store.head(&"dirty_same.avro".into()).await?.into();
        let mut stream = file_opener.open(dirty_file)?.await?;
        assert!(stream.try_next().await.is_err());
        Ok(())
    }
}
