// SPDX-License-Identifier: Apache-2.0

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-arrow/src/source.rs

//! Execution plan for reading Arrow IPC files
//!
//! # Naming Note
//!
//! The naming in this module can be confusing:
//! - `ArrowFileOpener` handles the Arrow IPC **file format**
//!   (with footer, supports parallel reading)
//! - `ArrowStreamFileOpener` handles the Arrow IPC **stream format**
//!   (without footer, sequential only)
//! - `ArrowSource` is the unified `FileSource` implementation that uses either opener
//!   depending on the format specified at construction
//!
//! Despite the name "ArrowStreamFileOpener", it still reads from files - the "Stream"
//! refers to the Arrow IPC stream format, not streaming I/O. Both formats can be stored
//! in files on disk or object storage.

use std::io::Cursor;
#[cfg(not(target_arch = "wasm32"))]
use std::io::Seek;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchReader};
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::ipc;
use datafusion::arrow::ipc::reader::{FileDecoder, FileReader, StreamReader};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::{BatchAdapter, BatchAdapterFactory};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion_common::error::Result;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema, as_file_source};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::{GetOptions, GetRange, GetResultPayload, ObjectStore, ObjectStoreExt};
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
    project_file_schema_indices, schema_needs_same_type_nullability_check,
};

/// Enum indicating which Arrow IPC format to use
#[derive(Clone, Copy, Debug)]
enum ArrowFormat {
    /// Arrow IPC file format (with footer, supports parallel reading)
    File,
    /// Arrow IPC stream format (without footer, sequential only)
    Stream,
}

/// `FileOpener` for Arrow IPC stream format. Supports only sequential reading.
pub(crate) struct ArrowStreamFileOpener {
    object_store: Arc<dyn ObjectStore>,
    projected_file_schema: SchemaRef,
    field_matching: StructFieldMatching,
}

impl FileOpener for ArrowStreamFileOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        if partitioned_file.range.is_some() {
            return Err(exec_datafusion_err!(
                "ArrowStreamFileOpener does not support range-based reading"
            ));
        }
        let object_store = Arc::clone(&self.object_store);
        let projected_file_schema = Arc::clone(&self.projected_file_schema);
        let field_matching = self.field_matching;

        Ok(Box::pin(async move {
            let r = object_store
                .get(&partitioned_file.object_meta.location)
                .await?;

            let stream = match r.payload {
                #[cfg(not(target_arch = "wasm32"))]
                GetResultPayload::File(file, _) => open_ipc_stream(
                    file,
                    |f| Ok(StreamReader::try_new(f.try_clone()?, None)?),
                    |mut f, p| {
                        f.rewind()?;
                        Ok(StreamReader::try_new(f, Some(p))?)
                    },
                    &projected_file_schema,
                    field_matching,
                )?,
                GetResultPayload::Stream(_) => open_ipc_stream(
                    r.bytes().await?,
                    |bytes| Ok(StreamReader::try_new(Cursor::new(bytes.clone()), None)?),
                    |bytes, p| Ok(StreamReader::try_new(Cursor::new(bytes), Some(p))?),
                    &projected_file_schema,
                    field_matching,
                )?,
            };

            Ok(stream)
        }))
    }
}

/// `FileOpener` for Arrow IPC file format. Supports range-based parallel reading.
pub(crate) struct ArrowFileOpener {
    object_store: Arc<dyn ObjectStore>,
    projected_file_schema: SchemaRef,
    field_matching: StructFieldMatching,
}

impl FileOpener for ArrowFileOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let object_store = Arc::clone(&self.object_store);
        let projected_file_schema = Arc::clone(&self.projected_file_schema);
        let field_matching = self.field_matching;

        Ok(Box::pin(async move {
            let range = partitioned_file.range.clone();
            match range {
                None => {
                    let r = object_store
                        .get(&partitioned_file.object_meta.location)
                        .await?;
                    let stream = match r.payload {
                        #[cfg(not(target_arch = "wasm32"))]
                        GetResultPayload::File(file, _) => open_ipc_stream(
                            file,
                            |f| Ok(FileReader::try_new(f.try_clone()?, None)?),
                            |mut f, p| {
                                f.rewind()?;
                                Ok(FileReader::try_new(f, Some(p))?)
                            },
                            &projected_file_schema,
                            field_matching,
                        )?,
                        GetResultPayload::Stream(_) => open_ipc_stream(
                            r.bytes().await?,
                            |bytes| Ok(FileReader::try_new(Cursor::new(bytes.clone()), None)?),
                            |bytes, p| Ok(FileReader::try_new(Cursor::new(bytes), Some(p))?),
                            &projected_file_schema,
                            field_matching,
                        )?,
                    };

                    Ok(stream)
                }
                Some(range) => {
                    // range is not none, the file maybe split into multiple parts to scan in parallel
                    // get footer_len firstly
                    let get_option = GetOptions {
                        range: Some(GetRange::Suffix(10)),
                        ..Default::default()
                    };
                    let get_result = object_store
                        .get_opts(&partitioned_file.object_meta.location, get_option)
                        .await?;
                    let footer_len_buf = get_result.bytes().await?;
                    let footer_len_bytes: [u8; 10] =
                        footer_len_buf[..].try_into().map_err(|e| {
                            exec_datafusion_err!("Unable to read Arrow IPC footer length: {e}")
                        })?;
                    let footer_len = ipc::reader::read_footer_length(footer_len_bytes)?;
                    // read footer according to footer_len
                    let get_option = GetOptions {
                        range: Some(GetRange::Suffix(10 + (footer_len as u64))),
                        ..Default::default()
                    };
                    let get_result = object_store
                        .get_opts(&partitioned_file.object_meta.location, get_option)
                        .await?;
                    let footer_buf = get_result.bytes().await?;
                    let footer =
                        ipc::root_as_footer(footer_buf.get(..footer_len).ok_or_else(|| {
                            exec_datafusion_err!("Arrow IPC footer buffer shorter than footer_len")
                        })?)
                        .map_err(|err| {
                            exec_datafusion_err!("Unable to get root as footer: {err:?}")
                        })?;
                    // build decoder according to footer & projection
                    let fb_schema = footer.schema().ok_or_else(|| {
                        exec_datafusion_err!("Arrow IPC footer is missing schema")
                    })?;
                    let file_schema: SchemaRef =
                        Arc::new(ipc::convert::try_fb_to_schema(fb_schema).map_err(|err| {
                            exec_datafusion_err!("Unable to convert IPC schema: {err:?}")
                        })?);
                    let projection = ipc_projection_for_schema(
                        file_schema.as_ref(),
                        projected_file_schema.as_ref(),
                        field_matching,
                    )?;
                    let reader_schema = match &projection {
                        Some(indices) => Arc::new(file_schema.project(indices)?),
                        None => Arc::clone(&file_schema),
                    };
                    let adapter = ArrowBatchAdapter::try_new(
                        &reader_schema,
                        &projected_file_schema,
                        field_matching,
                    )?;
                    let mut decoder = FileDecoder::new(file_schema, footer.version());
                    if let Some(projection) = projection {
                        decoder = decoder.with_projection(projection);
                    }
                    let dict_ranges = footer
                        .dictionaries()
                        .iter()
                        .flatten()
                        .map(|block| {
                            let block_len =
                                block.bodyLength() as u64 + block.metaDataLength() as u64;
                            let block_offset = block.offset() as u64;
                            block_offset..block_offset + block_len
                        })
                        .collect::<Vec<_>>();
                    let dict_results = object_store
                        .get_ranges(&partitioned_file.object_meta.location, &dict_ranges)
                        .await?;
                    for (dict_block, dict_result) in
                        footer.dictionaries().iter().flatten().zip(dict_results)
                    {
                        decoder.read_dictionary(dict_block, &Buffer::from(dict_result))?;
                    }

                    // filter recordbatches according to range
                    let recordbatches = footer
                        .recordBatches()
                        .iter()
                        .flatten()
                        .filter(|block| {
                            let block_offset = block.offset() as u64;
                            block_offset >= range.start as u64 && block_offset < range.end as u64
                        })
                        .copied()
                        .collect::<Vec<_>>();

                    let recordbatch_ranges = recordbatches
                        .iter()
                        .map(|block| {
                            let block_len =
                                block.bodyLength() as u64 + block.metaDataLength() as u64;
                            let block_offset = block.offset() as u64;
                            block_offset..block_offset + block_len
                        })
                        .collect::<Vec<_>>();

                    let recordbatch_results = object_store
                        .get_ranges(&partitioned_file.object_meta.location, &recordbatch_ranges)
                        .await?;

                    let stream = futures::stream::iter(
                        recordbatches
                            .into_iter()
                            .zip(recordbatch_results)
                            .filter_map(move |(block, data)| {
                                decoder
                                    .read_record_batch(&block, &Buffer::from(data))
                                    .transpose()
                            }),
                    )
                    .map(move |r| {
                        r.map_err(Into::into)
                            .and_then(|batch| adapter.adapt_batch(batch))
                    })
                    .boxed();

                    Ok(stream)
                }
            }
        }))
    }
}

/// `FileSource` for both Arrow IPC file and stream formats
#[derive(Clone)]
pub struct ArrowSource {
    format: ArrowFormat,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
    table_schema: TableSchema,
    field_matching: StructFieldMatching,
}

impl ArrowSource {
    /// Creates an [`ArrowSource`] for file format
    pub fn new_file_source(table_schema: impl Into<TableSchema>) -> Self {
        let table_schema = table_schema.into();
        Self {
            format: ArrowFormat::File,
            metrics: ExecutionPlanMetricsSet::new(),
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            field_matching: StructFieldMatching::Name,
        }
    }

    /// Creates an [`ArrowSource`] for stream format
    pub fn new_stream_file_source(table_schema: impl Into<TableSchema>) -> Self {
        let table_schema = table_schema.into();
        Self {
            format: ArrowFormat::Stream,
            metrics: ExecutionPlanMetricsSet::new(),
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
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

    pub fn is_stream(&self) -> bool {
        matches!(self.format, ArrowFormat::Stream)
    }
}

impl FileSource for ArrowSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        _base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let split_projection = self.projection.clone();
        let projected_file_schema = Arc::new(
            self.table_schema
                .file_schema()
                .project(&split_projection.file_indices)?,
        );

        let opener: Arc<dyn FileOpener> = match self.format {
            ArrowFormat::File => Arc::new(ArrowFileOpener {
                object_store,
                projected_file_schema,
                field_matching: self.field_matching,
            }),
            ArrowFormat::Stream => Arc::new(ArrowStreamFileOpener {
                object_store,
                projected_file_schema,
                field_matching: self.field_matching,
            }),
        };
        ProjectionOpener::try_new(split_projection, opener, self.table_schema.file_schema())
    }

    fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(self.clone())
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        match self.format {
            ArrowFormat::File => "arrow",
            ArrowFormat::Stream => "arrow_stream",
        }
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> Result<Option<FileScanConfig>> {
        match self.format {
            ArrowFormat::Stream => {
                // The Arrow IPC stream format doesn't support range-based parallel reading
                // because it lacks a footer with the information that would be needed to
                // make range-based parallel reading practical. Without the data in the
                // footer you would either need to read the entire file and record the
                // offsets of the record batches and dictionaries, essentially recreating
                // the footer's contents, or else each partition would need to read the
                // entire file up to the correct offset which is a lot of duplicate I/O.
                // We're opting to avoid that entirely by only acting on a single partition
                // and reading sequentially.
                Ok(None)
            }
            ArrowFormat::File => {
                // Use the default trait implementation logic for file format
                use datafusion_datasource::file_groups::FileGroupPartitioner;

                if config.file_compression_type.is_compressed() {
                    return Ok(None);
                }

                let repartitioned_file_groups_option = FileGroupPartitioner::new()
                    .with_target_partitions(target_partitions)
                    .with_repartition_file_min_size(repartition_file_min_size)
                    .with_preserve_order_within_groups(output_ordering.is_some())
                    .repartition_file_groups(&config.file_groups);

                if let Some(repartitioned_file_groups) = repartitioned_file_groups_option {
                    let mut source = config.clone();
                    source.file_groups = repartitioned_file_groups;
                    return Ok(Some(source));
                }
                Ok(None)
            }
        }
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        source.projection = SplitProjection::new(
            self.table_schema().file_schema(),
            &source.projection.source.try_merge(projection)?,
        );
        Ok(Some(Arc::new(source)))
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
}

impl From<ArrowSource> for Arc<dyn FileSource> {
    fn from(source: ArrowSource) -> Self {
        as_file_source(source)
    }
}
// SPDX-SnippetEnd

fn ipc_projection_for_schema(
    file_schema: &Schema,
    target_schema: &Schema,
    field_matching: StructFieldMatching,
) -> Result<Option<Vec<usize>>> {
    project_file_schema_indices(file_schema, target_schema, field_matching)
}

enum ArrowBatchAdapter {
    Identity,
    Adapt(BatchAdapter),
}

impl ArrowBatchAdapter {
    fn try_new(
        reader_schema: &SchemaRef,
        target_schema: &SchemaRef,
        field_matching: StructFieldMatching,
    ) -> Result<Self> {
        if reader_schema.as_ref() == target_schema.as_ref()
            && !schema_needs_same_type_nullability_check(target_schema.as_ref())
        {
            return Ok(Self::Identity);
        }
        let adapter = BatchAdapterFactory::new(Arc::clone(target_schema))
            .with_adapter_factory(Arc::new(
                SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new_relaxed_timezone(
                    field_matching,
                ),
            ))
            .make_adapter(reader_schema)?;
        Ok(Self::Adapt(adapter))
    }

    fn adapt_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        match self {
            Self::Identity => Ok(batch),
            Self::Adapt(adapter) => adapter.adapt_batch(&batch),
        }
    }
}

fn open_ipc_stream<S, R>(
    state: S,
    probe: impl FnOnce(&S) -> Result<R>,
    reopen: impl FnOnce(S, Vec<usize>) -> Result<R>,
    target_schema: &SchemaRef,
    field_matching: StructFieldMatching,
) -> Result<BoxStream<'static, Result<RecordBatch>>>
where
    R: RecordBatchReader + Send + 'static,
{
    let probed = probe(&state)?;
    let reader = match ipc_projection_for_schema(
        probed.schema().as_ref(),
        target_schema.as_ref(),
        field_matching,
    )? {
        Some(projection) => reopen(state, projection)?,
        None => probed,
    };
    let adapter = ArrowBatchAdapter::try_new(&reader.schema(), target_schema, field_matching)?;
    Ok(futures::stream::iter(reader)
        .map(move |r| {
            r.map_err(Into::into)
                .and_then(|batch| adapter.adapt_batch(batch))
        })
        .boxed())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use datafusion::arrow::array::{
        Array, ArrayRef, AsArray, Decimal128Array, DictionaryArray, FixedSizeListArray, Int32Array,
        LargeListArray, LargeListViewArray, ListArray, ListViewArray, MapArray, RunArray,
        StringArray, StructArray, TimestampMicrosecondArray, UnionArray, make_array,
    };
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{
        DataType, Field, Fields, Int32Type, Int64Type, TimeUnit, UnionMode,
    };
    use datafusion::arrow::ipc::writer::{FileWriter, StreamWriter};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use object_store::memory::InMemory;
    use sail_common_datafusion::schema::nullable_query_schema;

    use super::*;

    fn encode_ipc(batch: &RecordBatch, stream_format: bool) -> Result<Bytes> {
        let mut buf = Vec::new();
        if stream_format {
            let mut writer = StreamWriter::try_new(&mut buf, &batch.schema())?;
            writer.write(batch)?;
            writer.finish()?;
        } else {
            let mut writer = FileWriter::try_new(&mut buf, &batch.schema())?;
            writer.write(batch)?;
            writer.finish()?;
        }
        Ok(Bytes::from(buf))
    }

    async fn read_batches_with_matching(
        bytes: Bytes,
        target_schema: SchemaRef,
        stream_format: bool,
        with_range: bool,
        projection: Option<Vec<usize>>,
        field_matching: StructFieldMatching,
    ) -> Result<Vec<RecordBatch>> {
        let file_size = bytes.len() as u64;
        let object_store = Arc::new(InMemory::new());
        let partitioned_file = if with_range {
            PartitionedFile::new_with_range("test.arrow".into(), file_size, 0, file_size as i64)
        } else {
            PartitionedFile::new("test.arrow", file_size)
        };
        object_store
            .put(&partitioned_file.object_meta.location, bytes.into())
            .await?;

        let source = if stream_format {
            ArrowSource::new_stream_file_source(target_schema).with_field_matching(field_matching)
        } else {
            ArrowSource::new_file_source(target_schema).with_field_matching(field_matching)
        };
        let source: Arc<dyn FileSource> = Arc::new(source);
        let mut builder =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::clone(&source));
        if let Some(projection) = projection {
            builder = builder.with_projection_indices(Some(projection))?;
        }
        let scan_config = builder.build();
        let opener = scan_config
            .file_source
            .create_file_opener(object_store, &scan_config, 0)?;
        let mut stream = opener.open(partitioned_file)?.await?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch?);
        }
        Ok(batches)
    }

    async fn read_batches(
        bytes: Bytes,
        target_schema: SchemaRef,
        stream_format: bool,
        with_range: bool,
        projection: Option<Vec<usize>>,
    ) -> Result<Vec<RecordBatch>> {
        read_batches_with_matching(
            bytes,
            target_schema,
            stream_format,
            with_range,
            projection,
            StructFieldMatching::Name,
        )
        .await
    }

    #[tokio::test]
    async fn reads_nested_non_nullable_arrow_types_into_nullable_schema() -> Result<()> {
        let leaf = Arc::new(Field::new("x", DataType::Int32, false));
        let struct_arr: ArrayRef = Arc::new(StructArray::try_new(
            vec![Arc::clone(&leaf)].into(),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
            None,
        )?);
        let list_arr: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&leaf),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(Int32Array::from(vec![10, 20])),
            None,
        )?);
        let large_list_arr: ArrayRef = Arc::new(LargeListArray::try_new(
            Arc::clone(&leaf),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(Int32Array::from(vec![11, 21])),
            None,
        )?);
        let fsl_arr: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            Arc::clone(&leaf),
            1,
            Arc::new(Int32Array::from(vec![12, 22])),
            None,
        )?);
        let lv_arr: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&leaf),
            ScalarBuffer::from(vec![0_i32, 1]),
            ScalarBuffer::from(vec![1_i32, 1]),
            Arc::new(Int32Array::from(vec![13, 23])),
            None,
        )?);
        let llv_arr: ArrayRef = Arc::new(LargeListViewArray::try_new(
            Arc::clone(&leaf),
            ScalarBuffer::from(vec![0_i64, 1]),
            ScalarBuffer::from(vec![1_i64, 1]),
            Arc::new(Int32Array::from(vec![14, 24])),
            None,
        )?);
        let map_entries = StructArray::try_new(
            vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, false),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int32Array::from(vec![15, 25])),
            ],
            None,
        )?;
        let map_arr: ArrayRef = Arc::new(MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                map_entries.data_type().clone(),
                false,
            )),
            OffsetBuffer::from_lengths([1, 1]),
            map_entries,
            None,
            false,
        )?);
        let dict_arr: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StructArray::try_new(
                vec![Arc::clone(&leaf)].into(),
                vec![Arc::new(Int32Array::from(vec![16, 26]))],
                None,
            )?),
        )?);
        let ree_type = DataType::RunEndEncoded(
            Arc::new(Field::new("ends", DataType::Int32, false)),
            Arc::new(Field::new("vals", DataType::Int32, false)),
        );
        let ree_raw = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2]),
            &Int32Array::from(vec![17, 27]),
        )?;
        let ree_arr = make_array(
            ree_raw
                .to_data()
                .into_builder()
                .data_type(ree_type)
                .build()?,
        );
        let union_dense: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, false))),
                (1, Arc::new(Field::new("s", DataType::Utf8, false))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![18])),
                Arc::new(StringArray::from(vec!["hi"])),
            ],
        )?);
        let union_sparse: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, false))),
                (1, Arc::new(Field::new("s", DataType::Utf8, false))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            None,
            vec![
                Arc::new(Int32Array::from(vec![19, 0])),
                Arc::new(StringArray::from(vec!["", "ok"])),
            ],
        )?);

        let columns = vec![
            struct_arr,
            list_arr,
            large_list_arr,
            fsl_arr,
            lv_arr,
            llv_arr,
            map_arr,
            dict_arr,
            ree_arr,
            union_dense,
            union_sparse,
        ];
        let names = [
            "s", "l", "ll", "fsl", "lv", "llv", "m", "dict", "ree", "ud", "us",
        ];
        let physical_schema = Arc::new(Schema::new(
            names
                .iter()
                .zip(columns.iter())
                .map(|(name, col)| Field::new(*name, col.data_type().clone(), false))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(Arc::clone(&physical_schema), columns)?;
        let nullable_schema = Arc::new(nullable_query_schema(physical_schema.as_ref()));

        for (stream_format, with_range) in [(false, false), (false, true), (true, false)] {
            let bytes = encode_ipc(&batch, stream_format)?;
            let batches = read_batches(
                bytes,
                Arc::clone(&nullable_schema),
                stream_format,
                with_range,
                None,
            )
            .await?;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema(), nullable_schema);
            assert_eq!(batches[0].num_rows(), 2);
            assert!(matches!(
                batches[0].column(9).data_type(),
                DataType::Union(_, UnionMode::Dense)
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn adapts_type_casts_reordering_and_missing_columns_for_not_null_schema() -> Result<()> {
        let physical_struct_fields: Fields = vec![
            Field::new(
                "y",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("z", DataType::Int32, true),
        ]
        .into();
        let dict_union_vals: ArrayRef = Arc::new(UnionArray::try_new(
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
        let dict_union: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            dict_union_vals,
        )?);
        let dict_struct: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StructArray::try_new(
                vec![
                    Field::new("a", DataType::Int32, false),
                    Field::new("b", DataType::Int32, false),
                ]
                .into(),
                vec![
                    Arc::new(Int32Array::from(vec![10, 20])),
                    Arc::new(Int32Array::from(vec![30, 40])),
                ],
                None,
            )?),
        )?);
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("c", DataType::Struct(physical_struct_fields.clone()), true),
            Field::new("du", dict_union.data_type().clone(), false),
            Field::new("ds", dict_struct.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            physical_schema,
            vec![
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
                Arc::new(
                    Decimal128Array::from(vec![Some(1234), Some(5678)])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(StructArray::try_new(
                    physical_struct_fields,
                    vec![
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![Some(1_000), Some(2_000)])
                                .with_timezone("UTC"),
                        ),
                        Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
                    ],
                    None,
                )?),
                dict_union,
                dict_struct,
            ],
        )?;

        let target_schema = Arc::new(nullable_query_schema(&Schema::new(vec![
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
            Field::new("k", DataType::Int64, false),
            Field::new("d", DataType::Decimal128(18, 2), false),
            Field::new(
                "du",
                DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Union(
                        [
                            (0, Arc::new(Field::new("i", DataType::Int32, false))),
                            (1, Arc::new(Field::new("s", DataType::Utf8, false))),
                        ]
                        .into_iter()
                        .collect(),
                        UnionMode::Dense,
                    )),
                ),
                false,
            ),
            Field::new(
                "ds",
                DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Struct(
                        vec![Field::new("a", DataType::Int64, false)].into(),
                    )),
                ),
                false,
            ),
            Field::new("missing", DataType::Utf8, false),
        ])));

        for (stream_format, with_range) in [(false, false), (false, true), (true, false)] {
            let bytes = encode_ipc(&batch, stream_format)?;
            let batches = read_batches(
                bytes.clone(),
                Arc::clone(&target_schema),
                stream_format,
                with_range,
                None,
            )
            .await?;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema(), target_schema);
            assert_eq!(
                batches[0]
                    .column(1)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[10, 20]
            );
            assert_eq!(batches[0].column(5).null_count(), 2);

            // Empty projection (e.g. SELECT count(*)) preserves row count.
            let empty_batches = read_batches(
                bytes,
                Arc::clone(&target_schema),
                stream_format,
                with_range,
                Some(vec![]),
            )
            .await?;
            assert_eq!(empty_batches.len(), 1);
            assert_eq!(empty_batches[0].num_columns(), 0);
            assert_eq!(empty_batches[0].num_rows(), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn case_insensitive_matching_handles_nested_structs_and_multi_file_casing() -> Result<()>
    {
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
            for (stream_format, with_range) in [(false, false), (false, true), (true, false)] {
                let bytes = encode_ipc(&batch, stream_format)?;
                let batches = read_batches_with_matching(
                    bytes,
                    Arc::clone(&target_schema),
                    stream_format,
                    with_range,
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
        }
        Ok(())
    }

    #[tokio::test]
    async fn arrow_source_rejects_same_type_non_nullable_dictionary_with_value_null() -> Result<()>
    {
        let dict_ty = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32));
        let schema = Arc::new(Schema::new(vec![Field::new("d", dict_ty, false)]));
        let dirty_dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(Int32Array::from(vec![Some(10), None])),
        )?);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![dirty_dict])?;
        for stream_format in [false, true] {
            let bytes = encode_ipc(&batch, stream_format)?;
            let Err(err) =
                read_batches(bytes, Arc::clone(&schema), stream_format, false, None).await
            else {
                return Err(exec_datafusion_err!(
                    "expected non-nullable error for stream_format={stream_format}"
                ));
            };
            assert!(
                err.to_string().contains("non-nullable"),
                "expected non-nullable error, got: {err}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn ipc_projection_deduplicates_case_insensitive_duplicate_logical_columns() -> Result<()>
    {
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
        assert_eq!(
            ipc_projection_for_schema(
                physical_schema.as_ref(),
                target_schema.as_ref(),
                StructFieldMatching::CaseInsensitiveName,
            )?,
            Some(vec![1])
        );
        for (stream_format, with_range) in [(false, false), (false, true), (true, false)] {
            let bytes = encode_ipc(&batch, stream_format)?;
            let batches = read_batches_with_matching(
                bytes,
                Arc::clone(&target_schema),
                stream_format,
                with_range,
                None,
                StructFieldMatching::CaseInsensitiveName,
            )
            .await?;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema(), target_schema);
            assert_eq!(batches[0].column(0).as_primitive::<Int32Type>().value(0), 7);
            assert_eq!(batches[0].column(1).as_primitive::<Int32Type>().value(0), 7);
        }
        Ok(())
    }

    #[tokio::test]
    async fn arrow_source_inferred_mixed_case_multi_file_reads() -> Result<()> {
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

        let merged_ci = Arc::new(try_merge_normalized_with_matching(
            [
                f1_batch.schema().as_ref().clone(),
                f2_batch.schema().as_ref().clone(),
            ],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )?);
        assert_eq!(merged_ci.fields().len(), 2);
        let DataType::Struct(merged_s) = merged_ci.field(1).data_type() else {
            return Err(exec_datafusion_err!("expected struct"));
        };
        assert_eq!(merged_s.len(), 1);
        for (batch, expected) in [(&f1_batch, 10_i32), (&f2_batch, 20_i32)] {
            for stream_format in [false, true] {
                let bytes = encode_ipc(batch, stream_format)?;
                let out = read_batches_with_matching(
                    bytes,
                    Arc::clone(&merged_ci),
                    stream_format,
                    false,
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
        }

        let merged_cs = Arc::new(try_merge_normalized_with_matching(
            [
                f1_batch.schema().as_ref().clone(),
                f2_batch.schema().as_ref().clone(),
            ],
            NanosecondTimestamps::Report,
            StructFieldMatching::Name,
        )?);
        assert_eq!(merged_cs.fields().len(), 3);
        let out_f1 = read_batches_with_matching(
            encode_ipc(&f1_batch, false)?,
            Arc::clone(&merged_cs),
            false,
            false,
            None,
            StructFieldMatching::Name,
        )
        .await?;
        assert_eq!(out_f1[0].column(0).as_primitive::<Int32Type>().value(0), 10);
        assert!(out_f1[0].column(2).is_null(0));
        let out_f2 = read_batches_with_matching(
            encode_ipc(&f2_batch, false)?,
            Arc::clone(&merged_cs),
            false,
            false,
            None,
            StructFieldMatching::Name,
        )
        .await?;
        assert!(out_f2[0].column(0).is_null(0));
        assert_eq!(out_f2[0].column(2).as_primitive::<Int32Type>().value(0), 20);
        Ok(())
    }

    #[tokio::test]
    async fn arrow_source_adapts_list_view_and_run_end_encoded_struct_to_spark_types() -> Result<()>
    {
        let lv: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0_i32, 2]),
            ScalarBuffer::from(vec![2_i32, 1]),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            None,
        )?);
        let llv: ArrayRef = Arc::new(LargeListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0_i64, 1]),
            ScalarBuffer::from(vec![1_i64, 2]),
            Arc::new(Int32Array::from(vec![4, 5, 6])),
            None,
        )?);
        let nested_lv_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("arr", lv.data_type().clone(), true)].into(),
            vec![Arc::clone(&lv)],
            None,
        )?);
        let ree_struct_vals = StructArray::try_new(
            vec![Field::new("a", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
            None,
        )?;
        let ree_struct: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2]),
            &ree_struct_vals,
        )?);

        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("lv", lv.data_type().clone(), true),
            Field::new("llv", llv.data_type().clone(), true),
            Field::new("s_lv", nested_lv_struct.data_type().clone(), true),
            Field::new("ree_s", ree_struct.data_type().clone(), true),
        ]));
        let batch =
            RecordBatch::try_new(physical_schema, vec![lv, llv, nested_lv_struct, ree_struct])?;

        let target_schema = Arc::new(Schema::new(vec![
            Field::new(
                "lv",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                false,
            ),
            Field::new(
                "llv",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                false,
            ),
            Field::new(
                "s_lv",
                DataType::Struct(
                    vec![Field::new(
                        "arr",
                        DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                        false,
                    )]
                    .into(),
                ),
                false,
            ),
            Field::new(
                "ree_s",
                DataType::Struct(vec![Field::new("a", DataType::Int64, false)].into()),
                false,
            ),
        ]));

        for (stream_format, with_range) in [(false, false), (false, true), (true, false)] {
            let bytes = encode_ipc(&batch, stream_format)?;
            let batches = read_batches(
                bytes,
                Arc::clone(&target_schema),
                stream_format,
                with_range,
                None,
            )
            .await?;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema(), target_schema);
            let lv_out = batches[0].column(0).as_list::<i32>();
            assert_eq!(
                lv_out
                    .value(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[1, 2]
            );
            assert_eq!(
                lv_out
                    .value(1)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[3]
            );
            let llv_out = batches[0].column(1).as_list::<i32>();
            assert_eq!(
                llv_out
                    .value(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[4]
            );
            assert_eq!(
                llv_out
                    .value(1)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[5, 6]
            );
            let s_lv_out = batches[0].column(2).as_struct().column(0).as_list::<i32>();
            assert_eq!(
                s_lv_out
                    .value(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[1, 2]
            );
            let ree_s_out = batches[0]
                .column(3)
                .as_struct()
                .column(0)
                .as_primitive::<Int64Type>();
            assert_eq!(ree_s_out.values().as_ref(), &[10, 20]);
        }
        Ok(())
    }

    #[test]
    fn ipc_projection_handles_ambiguity_unicode_dedup_and_wide_schemas() -> Result<()> {
        // Ambiguity error parity under CaseInsensitiveName; unqueried ambiguity does not error.
        let file_schema = Schema::new(vec![
            Field::new("foo", DataType::Int32, true),
            Field::new("FOO", DataType::Int32, true),
            Field::new("über", DataType::Int32, true),
            Field::new("i\u{307}d", DataType::Int32, true),
        ]);
        let unicode_target = Schema::new(vec![
            Field::new("ÜBER", DataType::Int32, true),
            Field::new("İD", DataType::Int32, true),
            Field::new("über", DataType::Int32, true),
        ]);
        assert_eq!(
            ipc_projection_for_schema(
                &file_schema,
                &unicode_target,
                StructFieldMatching::CaseInsensitiveName,
            )?,
            Some(vec![2, 3])
        );
        let ambig_target = Schema::new(vec![
            Field::new("ÜBER", DataType::Int32, true),
            Field::new("Foo", DataType::Int32, true),
        ]);
        let Err(err) = ipc_projection_for_schema(
            &file_schema,
            &ambig_target,
            StructFieldMatching::CaseInsensitiveName,
        ) else {
            return Err(exec_datafusion_err!("expected ambiguity error"));
        };
        assert!(
            err.to_string()
                .contains("Multiple physical fields match 'Foo'"),
            "unexpected error: {err}"
        );

        // Duplicate projection dedup under Name matching.
        let dedup_target = Schema::new(vec![
            Field::new("FOO", DataType::Int32, true),
            Field::new("FOO", DataType::Int32, true),
        ]);
        assert_eq!(
            ipc_projection_for_schema(&file_schema, &dedup_target, StructFieldMatching::Name)?,
            Some(vec![1])
        );

        // Wide schema (2,000 columns): identity returns None; reversed/subset returns exact indices.
        const WIDTH: usize = 2_000;
        let wide_file = Schema::new(
            (0..WIDTH)
                .map(|i| Field::new(format!("col_{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        );
        let wide_upper = Schema::new(
            (0..WIDTH)
                .map(|i| Field::new(format!("COL_{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            ipc_projection_for_schema(
                &wide_file,
                &wide_upper,
                StructFieldMatching::CaseInsensitiveName,
            )?,
            None
        );
        let wide_reversed = Schema::new(
            (0..WIDTH)
                .rev()
                .map(|i| Field::new(format!("COL_{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            ipc_projection_for_schema(
                &wide_file,
                &wide_reversed,
                StructFieldMatching::CaseInsensitiveName,
            )?,
            Some((0..WIDTH).rev().collect())
        );
        assert_eq!(
            ipc_projection_for_schema(&wide_file, &wide_file, StructFieldMatching::Name)?,
            None
        );
        Ok(())
    }
}
