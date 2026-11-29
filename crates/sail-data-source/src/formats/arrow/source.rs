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

use std::io::{Cursor, Seek};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, RecordBatch, RecordBatchOptions, make_array,
};
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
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
use object_store::{GetOptions, GetRange, GetResultPayload, ObjectStore, ObjectStoreExt};
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;

/// Enum indicating which Arrow IPC format to use
#[derive(Clone, Copy, Debug)]
enum ArrowFormat {
    /// Arrow IPC file format (with footer, supports parallel reading)
    File,
    /// Arrow IPC stream format (without footer, sequential only)
    Stream,
}

fn ipc_projection_for_schema(file_schema: &Schema, target_schema: &Schema) -> Option<Vec<usize>> {
    let projection = target_schema
        .fields()
        .iter()
        .filter_map(|field| {
            file_schema
                .column_with_name(field.name())
                .map(|(idx, _)| idx)
        })
        .collect::<Vec<_>>();

    let identity_projection = projection.len() == file_schema.fields().len()
        && projection
            .iter()
            .enumerate()
            .all(|(idx, value)| idx == *value);

    (!identity_projection).then_some(projection)
}

enum ArrowBatchAdapter {
    Identity,
    WidenNullability(SchemaRef),
    Adapt(BatchAdapter),
}

impl ArrowBatchAdapter {
    fn try_new(reader_schema: &SchemaRef, target_schema: &SchemaRef) -> Result<Self> {
        if reader_schema.as_ref() == target_schema.as_ref() {
            return Ok(Self::Identity);
        }
        if is_nullability_widening_schema(reader_schema.as_ref(), target_schema.as_ref()) {
            return Ok(Self::WidenNullability(Arc::clone(target_schema)));
        }
        let adapter = BatchAdapterFactory::new(Arc::clone(target_schema))
            .with_adapter_factory(Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {}))
            .make_adapter(reader_schema)?;
        Ok(Self::Adapt(adapter))
    }

    fn adapt_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        match self {
            Self::Identity => Ok(batch),
            Self::WidenNullability(target_schema) => {
                widen_record_batch_nullability(&batch, target_schema)
            }
            Self::Adapt(adapter) => adapter.adapt_batch(&batch),
        }
    }
}

fn is_nullability_widening_schema(source: &Schema, target: &Schema) -> bool {
    source.fields().len() == target.fields().len()
        && source
            .fields()
            .iter()
            .zip(target.fields().iter())
            .all(|(s, t)| is_nullability_widening_field(s, t))
}

fn is_nullability_widening_field(source: &Field, target: &Field) -> bool {
    source.name() == target.name()
        && source.metadata() == target.metadata()
        && (!source.is_nullable() || target.is_nullable())
        && is_nullability_widening_data_type(source.data_type(), target.data_type())
}

fn is_nullability_widening_data_type(source: &DataType, target: &DataType) -> bool {
    if source == target {
        return true;
    }
    match (source, target) {
        (DataType::Struct(s), DataType::Struct(t)) => {
            s.len() == t.len()
                && s.iter()
                    .zip(t.iter())
                    .all(|(sf, tf)| is_nullability_widening_field(sf, tf))
        }
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t)) => {
            is_nullability_widening_field(s, t)
        }
        (DataType::FixedSizeList(s, sn), DataType::FixedSizeList(t, tn)) => {
            sn == tn && is_nullability_widening_field(s, t)
        }
        (DataType::Map(se, ss), DataType::Map(te, ts)) => {
            ss == ts && is_nullability_widening_field(se, te)
        }
        (DataType::Dictionary(sk, sv), DataType::Dictionary(tk, tv)) => {
            sk == tk && is_nullability_widening_data_type(sv, tv)
        }
        (DataType::RunEndEncoded(sr, sv), DataType::RunEndEncoded(tr, tv)) => {
            sr == tr && is_nullability_widening_field(sv, tv)
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) => {
            sm == tm
                && sf.len() == tf.len()
                && sf
                    .iter()
                    .zip(tf.iter())
                    .all(|((sid, sfield), (tid, tfield))| {
                        sid == tid && is_nullability_widening_field(sfield, tfield)
                    })
        }
        _ => false,
    }
}

fn widen_record_batch_nullability(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .zip(target_schema.fields().iter())
        .map(|(column, target_field)| widen_array_nullability(column, target_field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(target_schema),
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

fn widen_array_nullability(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    Ok(make_array(widen_array_data_nullability(
        array.to_data(),
        target_type,
    )?))
}

fn widen_array_data_nullability(data: ArrayData, target_type: &DataType) -> Result<ArrayData> {
    if data.data_type() == target_type {
        return Ok(data);
    }
    let children = match target_type {
        DataType::Struct(fields) => data
            .child_data()
            .iter()
            .zip(fields.iter())
            .map(|(child, field)| widen_array_data_nullability(child.clone(), field.data_type()))
            .collect::<Result<Vec<_>>>()?,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => data
            .child_data()
            .iter()
            .map(|child| widen_array_data_nullability(child.clone(), field.data_type()))
            .collect::<Result<Vec<_>>>()?,
        DataType::Dictionary(_, value_type) => data
            .child_data()
            .iter()
            .map(|child| widen_array_data_nullability(child.clone(), value_type.as_ref()))
            .collect::<Result<Vec<_>>>()?,
        DataType::RunEndEncoded(_, value_field) => data
            .child_data()
            .iter()
            .enumerate()
            .map(|(index, child)| {
                if index == 1 {
                    widen_array_data_nullability(child.clone(), value_field.data_type())
                } else {
                    Ok(child.clone())
                }
            })
            .collect::<Result<Vec<_>>>()?,
        DataType::Union(fields, _) => data
            .child_data()
            .iter()
            .zip(fields.iter())
            .map(|(child, (_, field))| {
                widen_array_data_nullability(child.clone(), field.data_type())
            })
            .collect::<Result<Vec<_>>>()?,
        _ => data.child_data().to_vec(),
    };
    Ok(data
        .into_builder()
        .data_type(target_type.clone())
        .child_data(children)
        .build()?)
}

/// `FileOpener` for Arrow IPC stream format. Supports only sequential reading.
pub(crate) struct ArrowStreamFileOpener {
    object_store: Arc<dyn ObjectStore>,
    projected_file_schema: SchemaRef,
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

        Ok(Box::pin(async move {
            let r = object_store
                .get(&partitioned_file.object_meta.location)
                .await?;

            let stream = match r.payload {
                #[cfg(not(target_arch = "wasm32"))]
                GetResultPayload::File(mut file, _) => {
                    let probe = StreamReader::try_new(file.try_clone()?, None)?;
                    let projection = ipc_projection_for_schema(
                        probe.schema().as_ref(),
                        projected_file_schema.as_ref(),
                    );
                    let reader = match projection {
                        Some(projection) => {
                            file.rewind()?;
                            StreamReader::try_new(file, Some(projection))?
                        }
                        None => probe,
                    };
                    let adapter =
                        ArrowBatchAdapter::try_new(&reader.schema(), &projected_file_schema)?;
                    futures::stream::iter(reader)
                        .map(move |r| {
                            r.map_err(Into::into)
                                .and_then(|batch| adapter.adapt_batch(batch))
                        })
                        .boxed()
                }
                GetResultPayload::Stream(_) => {
                    let bytes = r.bytes().await?;
                    let probe = StreamReader::try_new(Cursor::new(bytes.clone()), None)?;
                    let projection = ipc_projection_for_schema(
                        probe.schema().as_ref(),
                        projected_file_schema.as_ref(),
                    );
                    let reader = match projection {
                        Some(projection) => {
                            StreamReader::try_new(Cursor::new(bytes), Some(projection))?
                        }
                        None => probe,
                    };
                    let adapter =
                        ArrowBatchAdapter::try_new(&reader.schema(), &projected_file_schema)?;
                    futures::stream::iter(reader)
                        .map(move |r| {
                            r.map_err(Into::into)
                                .and_then(|batch| adapter.adapt_batch(batch))
                        })
                        .boxed()
                }
            };

            Ok(stream)
        }))
    }
}

/// `FileOpener` for Arrow IPC file format. Supports range-based parallel reading.
pub(crate) struct ArrowFileOpener {
    object_store: Arc<dyn ObjectStore>,
    projected_file_schema: SchemaRef,
}

impl FileOpener for ArrowFileOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let object_store = Arc::clone(&self.object_store);
        let projected_file_schema = Arc::clone(&self.projected_file_schema);

        Ok(Box::pin(async move {
            let range = partitioned_file.range.clone();
            match range {
                None => {
                    let r = object_store
                        .get(&partitioned_file.object_meta.location)
                        .await?;
                    let stream = match r.payload {
                        #[cfg(not(target_arch = "wasm32"))]
                        GetResultPayload::File(mut file, _) => {
                            let probe = FileReader::try_new(file.try_clone()?, None)?;
                            let projection = ipc_projection_for_schema(
                                probe.schema().as_ref(),
                                projected_file_schema.as_ref(),
                            );
                            let reader = match projection {
                                Some(projection) => {
                                    file.rewind()?;
                                    FileReader::try_new(file, Some(projection))?
                                }
                                None => probe,
                            };
                            let adapter = ArrowBatchAdapter::try_new(
                                &reader.schema(),
                                &projected_file_schema,
                            )?;
                            futures::stream::iter(reader)
                                .map(move |r| {
                                    r.map_err(Into::into)
                                        .and_then(|batch| adapter.adapt_batch(batch))
                                })
                                .boxed()
                        }
                        GetResultPayload::Stream(_) => {
                            let bytes = r.bytes().await?;
                            let probe = FileReader::try_new(Cursor::new(bytes.clone()), None)?;
                            let projection = ipc_projection_for_schema(
                                probe.schema().as_ref(),
                                projected_file_schema.as_ref(),
                            );
                            let reader = match projection {
                                Some(projection) => {
                                    FileReader::try_new(Cursor::new(bytes), Some(projection))?
                                }
                                None => probe,
                            };
                            let adapter = ArrowBatchAdapter::try_new(
                                &reader.schema(),
                                &projected_file_schema,
                            )?;
                            futures::stream::iter(reader)
                                .map(move |r| {
                                    r.map_err(Into::into)
                                        .and_then(|batch| adapter.adapt_batch(batch))
                                })
                                .boxed()
                        }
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
                    );
                    let reader_schema = match &projection {
                        Some(indices) => Arc::new(file_schema.project(indices)?),
                        None => Arc::clone(&file_schema),
                    };
                    let adapter =
                        ArrowBatchAdapter::try_new(&reader_schema, &projected_file_schema)?;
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
        }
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
            }),
            ArrowFormat::Stream => Arc::new(ArrowStreamFileOpener {
                object_store,
                projected_file_schema,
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
            ArrowFormat::Stream => Ok(None),
            ArrowFormat::File => {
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

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use datafusion::arrow::array::{
        AsArray, Decimal128Array, DictionaryArray, FixedSizeListArray, Int32Array, LargeListArray,
        LargeListViewArray, ListArray, ListViewArray, MapArray, RunArray, StringArray, StructArray,
        TimestampMicrosecondArray, UnionArray,
    };
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{Int32Type, Int64Type, TimeUnit, UnionMode};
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

    async fn read_batches(
        bytes: Bytes,
        target_schema: SchemaRef,
        stream_format: bool,
        with_range: bool,
        projection: Option<Vec<usize>>,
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

        let source: Arc<dyn FileSource> = if stream_format {
            Arc::new(ArrowSource::new_stream_file_source(target_schema))
        } else {
            Arc::new(ArrowSource::new_file_source(target_schema))
        };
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
            let DataType::Union(_, UnionMode::Dense) = batches[0].column(9).data_type() else {
                unreachable!()
            };
        }
        Ok(())
    }

    #[tokio::test]
    async fn adapts_situation1_type_casts_reordering_and_missing_columns() -> Result<()> {
        let physical_struct_fields: datafusion::arrow::datatypes::Fields = vec![
            Field::new(
                "y",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("z", DataType::Int32, true),
        ]
        .into();
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("c", DataType::Struct(physical_struct_fields.clone()), true),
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
            assert_eq!(batches[0].column(3).null_count(), 2);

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
}
