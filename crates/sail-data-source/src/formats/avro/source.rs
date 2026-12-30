// SPDX-License-Identifier: Apache-2.0

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-avro/src/source.rs

//! Execution plan for reading line-delimited Avro files

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, RecordBatch, RecordBatchOptions, StructArray, new_null_array,
};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::arrow_avro::reader::{Reader, ReaderBuilder};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::BatchAdapterFactory;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion_common::error::Result;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, internal_datafusion_err};
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::ObjectStore;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
    project_file_schema_indices, schema_needs_same_type_nullability_check,
};

/// AvroSource holds the extra configuration that is necessary for opening avro files
#[derive(Clone)]
pub struct AvroSource {
    table_schema: TableSchema,
    batch_size: Option<usize>,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
    field_matching: StructFieldMatching,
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
            field_matching: StructFieldMatching::Name,
        }
    }

    /// Sets the field matching mode used to match columns and nested struct fields.
    pub fn with_field_matching(mut self, field_matching: StructFieldMatching) -> Self {
        self.field_matching = field_matching;
        self
    }

    /// Returns the configured field matching mode.
    pub fn field_matching(&self) -> StructFieldMatching {
        self.field_matching
    }

    fn open_stream<R: std::io::BufRead + Send + 'static>(
        &self,
        reader: R,
        probe: Reader<impl std::io::BufRead>,
        target: SchemaRef,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let writer_schema = probe.schema();
        let batch_size = self
            .batch_size
            .ok_or_else(|| internal_datafusion_err!("Batch size must be set before open"))?;
        if writer_schema.fields().iter().all(is_zero_width) {
            // A record consisting only of Avro nulls consumes no bytes. The
            // Arrow reader skips such blocks even when their row count is positive.
            let schema = Arc::new(sail_common_datafusion::schema::nullable_query_schema(
                &writer_schema,
            ));
            let batches = null_record_batches(reader, batch_size, schema.clone())?;
            return adapt_avro_stream(batches, schema, target, self.field_matching);
        }
        let mut builder = ReaderBuilder::new().with_batch_size(batch_size);
        if let Some(projection) = self.writer_projection_for_schema(&writer_schema, &target)? {
            builder = builder.with_projection(projection);
        }
        if let Some(schema) =
            super::schema::reader_schema(&probe, target.fields(), self.field_matching)?
        {
            builder = builder.with_reader_schema(schema);
        }
        let reader = builder.build(reader)?;
        let schema = reader.schema();
        let batches = futures::stream::iter(reader)
            .map(|r| r.map_err(Into::into))
            .boxed();
        adapt_avro_stream(batches, schema, target, self.field_matching)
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
    ) -> Result<Option<Vec<usize>>> {
        // `arrow-avro` accepts projection ordinals against the file's writer schema,
        // while DataFusion plans projection against the logical table schema. Remap
        // projected column names to writer ordinals so reader-level pushdown still
        // preserves DataFusion's existing name-based projection semantics.
        project_file_schema_indices(writer_schema, target_schema, self.field_matching)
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
    use std::io::BufReader;
    #[cfg(not(target_arch = "wasm32"))]
    use std::io::Seek;

    use bytes::Buf;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file_stream::FileOpenFuture;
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
                        let probe_reader =
                            ReaderBuilder::new().build(BufReader::new(file.try_clone()?))?;
                        file.rewind()?;
                        config.open_stream(
                            BufReader::new(file),
                            probe_reader,
                            projected_file_schema,
                        )
                    }
                    GetResultPayload::Stream(_) => {
                        let bytes = r.bytes().await?;
                        // As above, inspect the writer schema before constructing the real
                        // reader so `with_projection` can use writer-schema ordinals.
                        let probe_reader =
                            ReaderBuilder::new().build(BufReader::new(bytes.clone().reader()))?;
                        config.open_stream(bytes.reader(), probe_reader, projected_file_schema)
                    }
                }
            }))
        }
    }
}
// SPDX-SnippetEnd

fn is_zero_width(field: &FieldRef) -> bool {
    match field.data_type() {
        DataType::Null => true,
        DataType::Struct(fields) if !field.is_nullable() => fields.iter().all(is_zero_width),
        _ => false,
    }
}

fn zero_width_column(field: &FieldRef, rows: usize) -> Result<ArrayRef> {
    match field.data_type() {
        DataType::Struct(fields) => {
            let children = fields
                .iter()
                .map(|f| zero_width_column(f, rows))
                .collect::<Result<_>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                None,
                rows,
            )?))
        }
        ty => Ok(new_null_array(ty, rows)),
    }
}

fn null_record_batches<R: std::io::Read + Send + 'static>(
    input: R,
    batch_size: usize,
    schema: SchemaRef,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let avro_error = |err| DataFusionError::External(Box::new(err));
    let mut reader = apache_avro::Reader::new(input).map_err(avro_error)?;
    Ok(async_stream::try_stream! {
        loop {
            let rows = reader.by_ref().take(batch_size).try_fold(0, |count, row| {
                row.map(|_| count + 1).map_err(avro_error)
            })?;
            if rows == 0 {
                break;
            }
            let columns = schema.fields().iter().map(|f| zero_width_column(f, rows)).collect::<Result<_>>()?;
            yield RecordBatch::try_new_with_options(
                schema.clone(), columns, &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?;
        }
    }.boxed())
}

fn adapt_avro_stream(
    batches: BoxStream<'static, Result<RecordBatch>>,
    reader_schema: SchemaRef,
    projected_file_schema: SchemaRef,
    field_matching: StructFieldMatching,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    if reader_schema.as_ref() == projected_file_schema.as_ref()
        && !schema_needs_same_type_nullability_check(projected_file_schema.as_ref())
    {
        return Ok(batches);
    }
    let (reader_schema, batches) = super::schema::adapt_storage(
        reader_schema,
        &projected_file_schema,
        field_matching,
        batches,
    )?;
    super::schema::validate_fields(
        reader_schema.fields(),
        projected_file_schema.fields(),
        field_matching,
    )?;
    let batch_adapter = BatchAdapterFactory::new(projected_file_schema)
        .with_adapter_factory(Arc::new(
            SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(field_matching),
        ))
        .make_adapter(&reader_schema)?;
    Ok(batches
        .map(move |r| r.and_then(|batch| batch_adapter.adapt_batch(&batch)))
        .boxed())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        ArrayRef, AsArray, Decimal128Array, Int32Array, RecordBatch, StringArray, StructArray,
        TimestampMicrosecondArray, UnionArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema, TimeUnit};
    use datafusion::arrow_avro::writer::WriterBuilder;
    use datafusion::arrow_avro::writer::format::AvroOcfFormat;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource_avro::read_avro_schema_from_reader;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use sail_common_datafusion::schema::nullable_query_schema;

    use super::*;

    fn encode_avro(
        batch: &RecordBatch,
    ) -> std::result::Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut writer = WriterBuilder::new(batch.schema().as_ref().clone())
            .build::<_, AvroOcfFormat>(Vec::new())?;
        writer.write(batch)?;
        writer.finish()?;
        Ok(writer.into_inner())
    }

    async fn read_avro_batches(
        bytes: Vec<u8>,
        target_schema: SchemaRef,
        projection: Option<Vec<usize>>,
        field_matching: StructFieldMatching,
    ) -> std::result::Result<Vec<RecordBatch>, Box<dyn std::error::Error>> {
        let file_size = bytes.len() as u64;
        let store = Arc::new(InMemory::new());
        let file = PartitionedFile::new("test.avro", file_size);
        store.put(&file.object_meta.location, bytes.into()).await?;

        let source = AvroSource::new(target_schema)
            .with_field_matching(field_matching)
            .with_batch_size(1024);
        let mut builder =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::clone(&source));
        if let Some(projection) = projection {
            builder = builder.with_projection_indices(Some(projection))?;
        }
        let config = builder.build();
        let opener = config.file_source.create_file_opener(store, &config, 0)?;
        let mut stream = opener.open(file)?.await?;
        let mut batches = Vec::new();
        while let Some(b) = stream.next().await {
            batches.push(b?);
        }
        Ok(batches)
    }

    #[tokio::test]
    async fn avro_source_preserves_rows_with_no_encoded_bytes()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Null, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![new_null_array(&DataType::Null, 2051)])?;
        let bytes = encode_avro(&batch)?;
        let target = Arc::new(nullable_query_schema(&schema));
        for projection in [None, Some(vec![])] {
            let num_columns = if projection.is_none() { 1 } else { 0 };
            let batches = read_avro_batches(
                bytes.clone(),
                target.clone(),
                projection,
                StructFieldMatching::Name,
            )
            .await?;
            assert_eq!(
                batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .collect::<Vec<_>>(),
                [1024, 1024, 3]
            );
            assert!(batches.iter().all(|b| b.num_columns() == num_columns));
        }
        Ok(())
    }

    #[tokio::test]
    async fn avro_source_adapts_type_casts_non_null_fields_nulls_and_unions()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let struct_fields: Fields = vec![
            Field::new(
                "y",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("z", DataType::Int32, true),
        ]
        .into();
        let union_arr: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, false))),
                (1, Arc::new(Field::new("s", DataType::Utf8, false))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["ok"])),
            ],
        )?);
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("req_int", DataType::Int32, false),
            Field::new("opt_int", DataType::Int32, true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
            Field::new("c", DataType::Struct(struct_fields.clone()), true),
            Field::new("u", union_arr.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&physical_schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![Some(10), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(1234), Some(5678)])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(StructArray::try_new(
                    struct_fields,
                    vec![
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![Some(1_000), Some(2_000)])
                                .with_timezone("UTC"),
                        ),
                        Arc::new(Int32Array::from(vec![Some(100), Some(200)])),
                    ],
                    None,
                )?),
                union_arr,
            ],
        )?;

        let bytes = encode_avro(&batch)?;
        let inferred_schema = read_avro_schema_from_reader(&mut bytes.as_slice())?;
        let inferred_union = inferred_schema.field_with_name("u")?.data_type().clone();

        let target_schema = Arc::new(nullable_query_schema(&Schema::new(vec![
            Field::new("req_int", DataType::Int32, false),
            Field::new("opt_int", DataType::Int64, false),
            Field::new("dec", DataType::Decimal128(18, 2), false),
            Field::new(
                "c",
                DataType::Struct(
                    vec![
                        Field::new(
                            "y",
                            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                            false,
                        ),
                        Field::new("z", DataType::Int64, false),
                    ]
                    .into(),
                ),
                false,
            ),
            Field::new("u", inferred_union, false),
            Field::new("missing", DataType::Utf8, false),
        ])));

        let batches = read_avro_batches(
            bytes.clone(),
            Arc::clone(&target_schema),
            None,
            StructFieldMatching::Name,
        )
        .await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema(), target_schema);
        assert_eq!(batches[0].column(1).null_count(), 1);
        assert_eq!(
            batches[0].column(1).as_primitive::<Int64Type>().value(0),
            10
        );
        assert_eq!(batches[0].column(5).null_count(), 2);

        // Empty projection (e.g. SELECT count(*)) preserves row count.
        let empty_batches = read_avro_batches(
            bytes,
            target_schema,
            Some(vec![]),
            StructFieldMatching::Name,
        )
        .await?;
        assert_eq!(empty_batches.len(), 1);
        assert_eq!(empty_batches[0].num_columns(), 0);
        assert_eq!(empty_batches[0].num_rows(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn avro_source_case_insensitive_matching_handles_nested_structs_and_multi_file_casing()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let file1_struct_fields: Fields = vec![
            Field::new("y", DataType::Int32, true),
            Field::new("z", DataType::Int32, true),
        ]
        .into();
        let file1_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int32, true),
                Field::new("c", DataType::Struct(file1_struct_fields.clone()), true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(StructArray::try_new(
                    file1_struct_fields,
                    vec![
                        Arc::new(Int32Array::from(vec![100])),
                        Arc::new(Int32Array::from(vec![200])),
                    ],
                    None,
                )?),
            ],
        )?;

        let file2_struct_fields: Fields = vec![
            Field::new("Y", DataType::Int32, true),
            Field::new("Z", DataType::Int32, true),
        ]
        .into();
        let file2_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("K", DataType::Int32, true),
                Field::new("C", DataType::Struct(file2_struct_fields.clone()), true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![20])),
                Arc::new(StructArray::try_new(
                    file2_struct_fields,
                    vec![
                        Arc::new(Int32Array::from(vec![300])),
                        Arc::new(Int32Array::from(vec![400])),
                    ],
                    None,
                )?),
            ],
        )?;

        let target_schema = Arc::new(nullable_query_schema(&Schema::new(vec![
            Field::new("K", DataType::Int64, false),
            Field::new(
                "C",
                DataType::Struct(
                    vec![
                        Field::new("Y", DataType::Int64, false),
                        Field::new("z", DataType::Int32, false),
                    ]
                    .into(),
                ),
                false,
            ),
        ])));

        for (batch, expected_k, expected_y) in [
            (file1_batch, 10_i64, 100_i64),
            (file2_batch, 20_i64, 300_i64),
        ] {
            let bytes = encode_avro(&batch)?;
            let batches = read_avro_batches(
                bytes,
                Arc::clone(&target_schema),
                None,
                StructFieldMatching::CaseInsensitiveName,
            )
            .await?;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema(), target_schema);
            assert_eq!(
                batches[0].column(0).as_primitive::<Int64Type>().value(0),
                expected_k
            );
            assert_eq!(
                batches[0]
                    .column(1)
                    .as_struct()
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .value(0),
                expected_y
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn avro_source_deduplicates_case_insensitive_duplicate_logical_columns()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::Int32Type;

        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&physical_schema),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![7])),
            ],
        )?;
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("A", DataType::Int32, true),
        ]));
        let source = AvroSource::new(Arc::clone(&target_schema))
            .with_field_matching(StructFieldMatching::CaseInsensitiveName);
        assert_eq!(
            source
                .writer_projection_for_schema(physical_schema.as_ref(), target_schema.as_ref(),)?,
            Some(vec![1])
        );

        let bytes = encode_avro(&batch)?;
        let batches = read_avro_batches(
            bytes,
            Arc::clone(&target_schema),
            None,
            StructFieldMatching::CaseInsensitiveName,
        )
        .await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema(), target_schema);
        assert_eq!(batches[0].column(0).as_primitive::<Int32Type>().value(0), 7);
        assert_eq!(batches[0].column(1).as_primitive::<Int32Type>().value(0), 7);
        Ok(())
    }

    #[tokio::test]
    async fn avro_source_inferred_mixed_case_multi_file_reads()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::Array;
        use datafusion::arrow::datatypes::Int32Type;

        use crate::listing::utils::{NanosecondTimestamps, try_merge_normalized_with_matching};

        let f1_struct: Fields = vec![Field::new("x", DataType::Int32, true)].into();
        let f1_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("s", DataType::Struct(f1_struct.clone()), true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(StructArray::try_new(
                    f1_struct,
                    vec![Arc::new(Int32Array::from(vec![10]))],
                    None,
                )?),
            ],
        )?;
        let f2_struct: Fields = vec![Field::new("X", DataType::Int32, true)].into();
        let f2_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("A", DataType::Int32, true),
                Field::new("s", DataType::Struct(f2_struct.clone()), true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![20])),
                Arc::new(StructArray::try_new(
                    f2_struct,
                    vec![Arc::new(Int32Array::from(vec![20]))],
                    None,
                )?),
            ],
        )?;

        let f1_bytes = encode_avro(&f1_batch)?;
        let f2_bytes = encode_avro(&f2_batch)?;
        let s1 = read_avro_schema_from_reader(&mut f1_bytes.as_slice())?;
        let s2 = read_avro_schema_from_reader(&mut f2_bytes.as_slice())?;

        let merged_ci = Arc::new(try_merge_normalized_with_matching(
            [s1.clone(), s2.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )?);
        assert_eq!(merged_ci.fields().len(), 2);
        let DataType::Struct(merged_s) = merged_ci.field(1).data_type() else {
            return Err("expected struct".into());
        };
        assert_eq!(merged_s.len(), 1);
        for (bytes, expected) in [(f1_bytes.clone(), 10_i32), (f2_bytes.clone(), 20_i32)] {
            let out = read_avro_batches(
                bytes,
                Arc::clone(&merged_ci),
                None,
                StructFieldMatching::CaseInsensitiveName,
            )
            .await?;
            assert_eq!(
                out[0].column(0).as_primitive::<Int32Type>().value(0),
                expected
            );
            assert_eq!(
                out[0]
                    .column(1)
                    .as_struct()
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .value(0),
                expected
            );
        }

        let merged_cs = Arc::new(try_merge_normalized_with_matching(
            [s1, s2],
            NanosecondTimestamps::Report,
            StructFieldMatching::Name,
        )?);
        assert_eq!(merged_cs.fields().len(), 3);
        let out_f1 = read_avro_batches(
            f1_bytes,
            Arc::clone(&merged_cs),
            None,
            StructFieldMatching::Name,
        )
        .await?;
        assert_eq!(out_f1[0].column(0).as_primitive::<Int32Type>().value(0), 10);
        assert!(out_f1[0].column(2).is_null(0));
        let out_f2 = read_avro_batches(
            f2_bytes,
            Arc::clone(&merged_cs),
            None,
            StructFieldMatching::Name,
        )
        .await?;
        assert!(out_f2[0].column(0).is_null(0));
        assert_eq!(out_f2[0].column(2).as_primitive::<Int32Type>().value(0), 20);
        Ok(())
    }

    #[test]
    fn writer_projection_handles_ambiguity_unicode_dedup_and_wide_schemas()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        // Ambiguity error parity under CaseInsensitiveName; unqueried ambiguity does not error.
        let writer_schema = Schema::new(vec![
            Field::new("foo", DataType::Int32, true),
            Field::new("FOO", DataType::Int32, true),
            Field::new("über", DataType::Int32, true),
            Field::new("i\u{307}d", DataType::Int32, true),
        ]);
        let unicode_target = Arc::new(Schema::new(vec![
            Field::new("ÜBER", DataType::Int32, true),
            Field::new("İD", DataType::Int32, true),
            Field::new("über", DataType::Int32, true),
        ]));
        let ci_source = AvroSource::new(Arc::clone(&unicode_target))
            .with_field_matching(StructFieldMatching::CaseInsensitiveName);
        assert_eq!(
            ci_source.writer_projection_for_schema(&writer_schema, unicode_target.as_ref())?,
            Some(vec![2, 3])
        );
        let ambig_target = Schema::new(vec![
            Field::new("ÜBER", DataType::Int32, true),
            Field::new("Foo", DataType::Int32, true),
        ]);
        let Err(err) = ci_source.writer_projection_for_schema(&writer_schema, &ambig_target) else {
            return Err("expected ambiguity error".into());
        };
        assert!(
            err.to_string()
                .contains("Multiple physical fields match 'Foo'"),
            "unexpected error: {err}"
        );

        // Duplicate projection dedup under Name matching.
        let dedup_target = Arc::new(Schema::new(vec![
            Field::new("FOO", DataType::Int32, true),
            Field::new("FOO", DataType::Int32, true),
        ]));
        let cs_source = AvroSource::new(Arc::clone(&dedup_target))
            .with_field_matching(StructFieldMatching::Name);
        assert_eq!(
            cs_source.writer_projection_for_schema(&writer_schema, dedup_target.as_ref())?,
            Some(vec![1])
        );

        // Wide schema (2,000 columns): identity returns None; reversed returns exact indices.
        const WIDTH: usize = 2_000;
        let wide_writer = Schema::new(
            (0..WIDTH)
                .map(|i| Field::new(format!("col_{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        );
        let wide_upper = Arc::new(Schema::new(
            (0..WIDTH)
                .map(|i| Field::new(format!("COL_{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        ));
        let wide_ci_source = AvroSource::new(Arc::clone(&wide_upper))
            .with_field_matching(StructFieldMatching::CaseInsensitiveName);
        assert_eq!(
            wide_ci_source.writer_projection_for_schema(&wide_writer, wide_upper.as_ref())?,
            None
        );
        let wide_reversed = Schema::new(
            (0..WIDTH)
                .rev()
                .map(|i| Field::new(format!("COL_{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            wide_ci_source.writer_projection_for_schema(&wide_writer, &wide_reversed)?,
            Some((0..WIDTH).rev().collect())
        );
        let wide_cs_source = AvroSource::new(Arc::new(wide_writer.clone()))
            .with_field_matching(StructFieldMatching::Name);
        assert_eq!(
            wide_cs_source.writer_projection_for_schema(&wide_writer, &wide_writer)?,
            None
        );
        Ok(())
    }
}
