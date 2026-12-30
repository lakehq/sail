// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array,
    DictionaryArray, DurationNanosecondArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float32Array, Float64Array, Int32Array, Int64Array, Int64Builder, IntervalDayTimeArray,
    IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeListArray, LargeListViewArray,
    ListArray, ListViewArray, MapArray, MapBuilder, NullArray, PrimitiveArray, RecordBatch,
    RecordBatchOptions, RunArray, StringArray, StringBuilder, StringViewArray, StructArray,
    UInt32Array, UnionArray, make_array, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{SortOptions, can_cast_types, cast, concat, concat_batches, take};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Float16Type, Float32Type, Int32Type, Int64Type,
    IntervalDayTime, IntervalMonthDayNano, IntervalUnit, Schema, SchemaRef, TimeUnit, UnionFields,
    UnionMode,
};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::config::ConfigOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
    UnboundedMemoryPool,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, SortingColumn};
use datafusion::parquet::file::properties::{WriterProperties, WriterPropertiesBuilder};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{Distribution, PhysicalExpr};
use datafusion::physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, Time};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    ReplaceChildrenOptions, collect,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::config::TableParquetOptions;
use datafusion_common::parquet_config::DFParquetCompression;
use datafusion_common::{DataFusionError, Result, ScalarValue, internal_datafusion_err};
use datafusion_datasource::ListingTableUrl;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common_datafusion::data_type::{
    contains_dictionary, map_dictionaries, without_dictionaries,
};
use sail_common_datafusion::error::panic_message;
use sail_common_datafusion::extension::{TaskAttemptNumber, task_context_with_extension};
use sail_physical_plan::key_distribution::KeyDistributionExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use uuid::Uuid;

use crate::formats::parquet::write::plan_writer_input;
use crate::formats::parquet::writer::encoder::{logical_size, logical_size_parts, row_group_fit};
use crate::formats::parquet::writer::exec::ParquetWriteExec;
use crate::formats::parquet::writer::file::{MAX_UPLOAD_CONCURRENCY, ParquetFileWriter};
use crate::formats::parquet::writer::resources::{EncodeLimits, EncodeResources};
use crate::formats::parquet::writer::schema::file_schema;
use crate::formats::parquet::writer::task::{
    ParquetWriteMetrics, ParquetWriteTask, write_partition,
};
use crate::listing::commit::{
    FileWriteCommitExec, WRITER_OUTPUT_BATCH_ROWS, WriterOutputs, writer_output_schema,
};
use crate::listing::helpers::pruned_partition_list;
use crate::listing::partition_write::is_string_partition_key;
use crate::listing::staging::{Publisher, StagedFile, StagedUpload};
use crate::listing::testing::{FaultStore, Mode};

const WRITE_ID: Uuid = Uuid::from_u128(0x0f1e2d3c_4b5a_4978_8a9b_acbdcedfe0f1);

/// The number of writer partitions that the test tasks report with their output.
const TASK_PARTITIONS: usize = 4;

fn test_task(store: Arc<dyn ObjectStore>, partition: usize) -> ParquetWriteTask {
    ParquetWriteTask {
        publisher: Publisher::Rename { store },
        table_path: Path::from("table"),
        write_id: WRITE_ID,
        partition,
        partitions: TASK_PARTITIONS.max(partition + 1),
        file_suffix: ".parquet".to_string(),
        partition_columns: vec![],
        partition_time_zone: None,
        partition_ansi_mode: true,
        options: TableParquetOptions::default(),
        ordering: None,
        write_sorting_columns: false,
        part_size: 10 * 1024 * 1024,
        max_records_per_file: 0,
        max_file_size: 0,
        max_open_files: 100,
        context: Arc::new(TaskContext::default()),
        limits: EncodeLimits::new(),
    }
}

/// The resources of a writer task for a file writer that is used without a task.
fn test_resources(limits: Arc<EncodeLimits>) -> Arc<EncodeResources> {
    Arc::new(EncodeResources::new(
        limits,
        Arc::new(UnboundedMemoryPool::default()),
        Time::new(),
    ))
}

/// The largest size of the values of a batch.
fn largest_batch(batches: &[RecordBatch]) -> usize {
    let size = |batch: &RecordBatch| -> usize {
        batch
            .columns()
            .iter()
            .map(|x| logical_size(x.as_ref()))
            .sum()
    };
    batches.iter().map(size).max().unwrap_or(0).max(1)
}

/// The sizes of a slab with which a writer task must write the same files
/// for the batches. No slab is smaller than a batch, so that no batch is divided.
fn slab_cases(batches: &[RecordBatch]) -> Vec<Arc<EncodeLimits>> {
    let batch = largest_batch(batches);
    vec![
        // The rows of a row group are one slab.
        EncodeLimits::new(),
        // A slab has one or two batches.
        EncodeLimits::with_slab_bytes(batch),
        EncodeLimits::with_slab_bytes(4 * batch),
    ]
}

fn test_stream(schema: &SchemaRef, batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(schema),
        futures::stream::iter(batches.into_iter().map(Ok)),
    ))
}

async fn run_task(
    task: ParquetWriteTask,
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<Vec<StagedFile>> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    run_task_with_pool(task, schema, batches, &pool).await
}

async fn run_task_with_pool(
    mut task: ParquetWriteTask,
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    pool: &Arc<dyn MemoryPool>,
) -> Result<Vec<StagedFile>> {
    // The memory pool of a task is the memory pool of its context.
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(pool))
        .build_arc()?;
    task.context = Arc::new(TaskContext::default().with_runtime(runtime));
    run_task_and_metrics(task, schema, batches, pool)
        .await
        .map(|(files, _)| files)
}

async fn run_task_and_metrics(
    task: ParquetWriteTask,
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    pool: &Arc<dyn MemoryPool>,
) -> Result<(Vec<StagedFile>, ExecutionPlanMetricsSet)> {
    let publisher = task.publisher.clone();
    let (stream, metrics) = task_stream_with_pool(task, test_stream(schema, batches), pool);
    let files = read_files(stream).await?;
    publish_files(&publisher, &files).await?;
    Ok((files, metrics))
}

/// Publishes the staged files of a writer task, as the commit of the write does.
async fn publish_files(publisher: &Publisher, files: &[StagedFile]) -> Result<()> {
    let table_path = Path::from("table");
    for file in files {
        publisher.publish(&table_path, &WRITE_ID, file).await?;
    }
    Ok(())
}

/// Creates the writer of a file that is visible at the location when it is closed.
fn file_writer(
    store: Arc<dyn ObjectStore>,
    location: Path,
    schema: SchemaRef,
    props: WriterProperties,
    skip_arrow_metadata: bool,
    part_size: usize,
    resources: Arc<EncodeResources>,
) -> Result<ParquetFileWriter> {
    let upload = StagedUpload::direct(store, location.clone(), part_size);
    ParquetFileWriter::try_new(
        upload,
        location,
        schema,
        props,
        skip_arrow_metadata,
        part_size,
        resources,
    )
}

pub(super) fn default_file_writer(
    store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    props: WriterProperties,
    limits: Arc<EncodeLimits>,
) -> Result<ParquetFileWriter> {
    file_writer(
        store,
        Path::from("file.parquet"),
        schema,
        props,
        false,
        10 * 1024 * 1024,
        test_resources(limits),
    )
}

/// Runs the writer task and returns the value of one of its metrics.
async fn run_task_for_metric(
    task: ParquetWriteTask,
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    metric: &str,
) -> Result<usize> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let (_, metrics) = run_task_and_metrics(task, schema, batches, &pool).await?;
    metrics
        .clone_inner()
        .sum_by_name(metric)
        .map(|x| x.as_usize())
        .ok_or_else(|| internal_datafusion_err!("missing metric {metric}"))
}

type TaskStream = BoxStream<'static, Result<RecordBatch>>;

fn task_stream_with_pool(
    task: ParquetWriteTask,
    input: SendableRecordBatchStream,
    pool: &Arc<dyn MemoryPool>,
) -> (TaskStream, ExecutionPlanMetricsSet) {
    let metrics = ExecutionPlanMetricsSet::new();
    let partition = task.partition;
    let stream = write_partition(
        task,
        input,
        MemoryConsumer::new("test").register(pool),
        ParquetWriteMetrics::new(&metrics, partition),
    )
    .boxed();
    (stream, metrics)
}

fn alive_tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

fn decode_writer_batches(batches: &[RecordBatch]) -> Result<(WriterOutputs, Vec<StagedFile>)> {
    let mut outputs = WriterOutputs::default();
    let mut files = Vec::new();
    for batch in batches {
        outputs.add_batch(&Path::from("table"), batch, &mut files)?;
    }
    Ok((outputs, files))
}

/// Reads the output batches of a single writer task to completion and returns
/// its decoded staged files.
async fn read_files(output: TaskStream) -> Result<Vec<StagedFile>> {
    let batches: Vec<_> = output.try_collect().await?;
    let (outputs, files) = decode_writer_batches(&batches)?;
    let (total_rows, any_retried) = outputs.single_partition_summary()?;
    let count = files.iter().map(|file| file.num_rows).sum();
    assert_eq!((total_rows, any_retried), (count, false));
    Ok(files)
}

/// A staged file: the location, size, and number of rows.
type FileRow = (String, u64, u64);

fn file_rows(files: &[StagedFile]) -> Vec<FileRow> {
    files
        .iter()
        .map(|file| (file.location.to_string(), file.size, file.num_rows))
        .collect()
}

async fn list_files(store: &dyn ObjectStore) -> Result<Vec<(String, u64)>> {
    let mut files: Vec<_> = store
        .list(None)
        .map_ok(|meta| (meta.location.to_string(), meta.size))
        .try_collect()
        .await?;
    files.sort();
    Ok(files)
}

async fn read_bytes(store: &dyn ObjectStore, path: &str) -> Result<Bytes> {
    Ok(store.get(&Path::parse(path)?).await?.bytes().await?)
}

fn read_parquet(data: Bytes) -> Result<(Arc<ParquetMetaData>, RecordBatch)> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(data)?;
    let metadata = Arc::clone(builder.metadata());
    let schema = Arc::clone(builder.schema());
    let batches = builder.build()?.collect::<Result<Vec<_>, _>>()?;
    Ok((metadata, concat_batches(&schema, &batches)?))
}

fn int_batch(schema: &SchemaRef, values: std::ops::Range<i64>) -> Result<RecordBatch> {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    Ok(RecordBatch::try_new(Arc::clone(schema), vec![column])?)
}

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]))
}

fn file_name(partition: usize, counter: usize, suffix: &str) -> String {
    format!("table/part-{partition:05}-{WRITE_ID}-c{counter:03}{suffix}")
}

async fn check_one_file_per_stream(store: Arc<dyn ObjectStore>) -> Result<()> {
    let schema = int_schema();
    let batches = vec![
        int_batch(&schema, 0..10)?,
        int_batch(&schema, 0..0)?,
        int_batch(&schema, 10..25)?,
    ];
    let staged = run_task(test_task(Arc::clone(&store), 3), &schema, batches).await?;
    let files = list_files(store.as_ref()).await?;
    let name = file_name(3, 0, ".parquet");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].0, name);
    assert_eq!(file_rows(&staged), vec![(name.clone(), files[0].1, 25)]);
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
    assert_eq!(data, int_batch(&schema, 0..25)?);
    Ok(())
}

#[tokio::test]
async fn test_one_file_per_stream_in_memory() -> Result<()> {
    check_one_file_per_stream(Arc::new(InMemory::new())).await
}

#[tokio::test]
async fn test_one_file_per_stream_local() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(directory.path())?);
    check_one_file_per_stream(store).await?;
    let entries = std::fs::read_dir(directory.path().join("table"))?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().to_string()))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(entries, vec![format!("part-00003-{WRITE_ID}-c000.parquet")]);
    Ok(())
}

#[tokio::test]
async fn test_upload_larger_than_buffer() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let mut task = test_task(Arc::clone(&store), 0);
    task.part_size = 1024;
    task.options.global.compression = Some(DFParquetCompression::Uncompressed);
    let batches = vec![
        int_batch(&schema, 0..5000)?,
        int_batch(&schema, 5000..10000)?,
    ];
    let staged = run_task(task, &schema, batches).await?;
    let files = list_files(store.as_ref()).await?;
    let name = file_name(0, 0, ".parquet");
    assert_eq!(file_rows(&staged), vec![(name.clone(), files[0].1, 10000)]);
    assert!(files[0].1 > 1024 * 10);
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
    assert_eq!(data, int_batch(&schema, 0..10000)?);
    Ok(())
}

#[tokio::test]
async fn test_row_limit_starts_new_file() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let mut task = test_task(Arc::clone(&store), 1);
    task.max_records_per_file = 10;
    task.options.global.max_row_group_size = 5;
    let batches = vec![
        int_batch(&schema, 0..7)?,
        int_batch(&schema, 7..14)?,
        int_batch(&schema, 14..21)?,
    ];
    let staged = run_task(task, &schema, batches).await?;
    let files = list_files(store.as_ref()).await?;
    let first = file_name(1, 0, ".parquet");
    let second = file_name(1, 1, ".parquet");
    let third = file_name(1, 2, ".parquet");
    // No file has more rows than the limit. The batch with which a file
    // reaches the limit is divided, and its other rows are in the next file.
    assert_eq!(
        file_rows(&staged),
        vec![
            (first.clone(), files[0].1, 10),
            (second.clone(), files[1].1, 10),
            (third.clone(), files[2].1, 1),
        ]
    );
    let (metadata, data) = read_parquet(read_bytes(store.as_ref(), &first).await?)?;
    assert_eq!(data, int_batch(&schema, 0..10)?);
    assert_eq!(metadata.num_row_groups(), 2);
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &second).await?)?;
    assert_eq!(data, int_batch(&schema, 10..20)?);
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &third).await?)?;
    assert_eq!(data, int_batch(&schema, 20..21)?);
    Ok(())
}

#[tokio::test]
async fn test_row_limit_divides_batches() -> Result<()> {
    let schema = int_schema();
    let batches = vec![
        int_batch(&schema, 0..8192)?,
        int_batch(&schema, 8192..16384)?,
    ];
    // (the limit, the number of rows in each file)
    for (limit, expected) in [
        (1000, [vec![1000; 16], vec![384]].concat()),
        (8192, vec![8192, 8192]),
        (16384, vec![16384]),
        (20000, vec![16384]),
        // The rows of a file are not limited.
        (0, vec![16384]),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.max_records_per_file = limit;
        task.options.global.max_row_group_size = 100;
        let files = file_rows(&run_task(task, &schema, batches.clone()).await?);
        let rows: Vec<_> = files.iter().map(|x| x.2).collect();
        assert_eq!(rows, expected, "limit {limit}");
        // The files have the rows in the order of the input,
        // and the files are in that order by their names.
        let mut start = 0;
        for (counter, file) in files.iter().enumerate() {
            let name = file_name(0, counter, ".parquet");
            assert_eq!(file.0, name);
            let (_, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
            let end = start + file.2 as i64;
            assert_eq!(data, int_batch(&schema, start..end)?);
            start = end;
        }
        assert_eq!(list_files(store.as_ref()).await?.len(), expected.len());
    }

    // A file can have a single row.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = test_task(Arc::clone(&store), 0);
    task.max_records_per_file = 1;
    let staged = run_task(task, &schema, vec![int_batch(&schema, 0..3)?]).await?;
    let rows: Vec<_> = file_rows(&staged).iter().map(|x| x.2).collect();
    assert_eq!(rows, vec![1, 1, 1]);
    Ok(())
}

#[tokio::test]
async fn test_file_size_limit_starts_new_file() -> Result<()> {
    let schema = int_schema();
    let batches: Vec<_> = (0..40)
        .map(|i| int_batch(&schema, i * 1000..(i + 1) * 1000))
        .collect::<Result<_>>()?;
    for chunking in [false, true] {
        // The size of a file without a limit, and the size of a row group in it.
        let new_task = |store: &Arc<dyn ObjectStore>| {
            let mut task = test_task(Arc::clone(store), 0);
            task.options.global.max_row_group_size = 1000;
            task.options.global.dictionary_enabled = Some(false);
            task.options.global.compression = Some(DFParquetCompression::Uncompressed);
            task.options.global.content_defined_chunking.enabled = chunking;
            task
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        run_task(new_task(&store), &schema, batches.clone()).await?;
        let files = list_files(store.as_ref()).await?;
        assert_eq!(files.len(), 1);
        let row_group = files[0].1 / 40;

        // A file ends at the row group with which it is expected to have the size.
        let limit = 10 * row_group;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = new_task(&store);
        task.max_file_size = limit;
        let files = file_rows(&run_task(task, &schema, batches.clone()).await?);
        assert!(files.len() > 1, "{files:?}");
        let mut start = 0;
        for (counter, file) in files.iter().enumerate() {
            let name = file_name(0, counter, ".parquet");
            assert_eq!(file.0, name);
            // The row group at which a file ends depends on the row groups
            // that are in the file when the size is checked.
            assert_eq!(file.2 % 1000, 0);
            if counter + 1 < files.len() {
                assert!(file.1 + 2 * row_group >= limit, "{chunking} {files:?}");
            }
            assert!(file.1 <= limit + 2 * row_group, "{chunking} {files:?}");
            let (_, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
            let end = start + file.2 as i64;
            assert_eq!(data, int_batch(&schema, start..end)?);
            start = end;
        }
        assert_eq!(start, 40_000);
    }
    Ok(())
}

#[tokio::test]
async fn test_row_limit_at_end_of_input() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let mut task = test_task(Arc::clone(&store), 0);
    task.max_records_per_file = 10;
    task.options.global.max_row_group_size = 5;
    let staged = run_task(task, &schema, vec![int_batch(&schema, 0..10)?]).await?;
    let files = list_files(store.as_ref()).await?;
    assert_eq!(
        file_rows(&staged),
        vec![(file_name(0, 0, ".parquet"), files[0].1, 10)]
    );
    assert_eq!(files.len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_empty_first_partition_writes_schema_file() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, true),
    ]));
    for batches in [vec![], vec![RecordBatch::new_empty(Arc::clone(&schema))]] {
        let staged = run_task(test_task(Arc::clone(&store), 0), &schema, batches).await?;
        let files = list_files(store.as_ref()).await?;
        let name = file_name(0, 0, ".parquet");
        assert_eq!(file_rows(&staged), vec![(name.clone(), files[0].1, 0)]);
        let (metadata, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
        assert_eq!(metadata.file_metadata().num_rows(), 0);
        assert_eq!(data.num_rows(), 0);
        assert_eq!(data.schema().fields(), schema.fields());
    }
    Ok(())
}

#[tokio::test]
async fn test_empty_other_partition_writes_no_file() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    for batches in [vec![], vec![int_batch(&schema, 0..0)?]] {
        let staged = run_task(test_task(Arc::clone(&store), 2), &schema, batches).await?;
        assert_eq!(file_rows(&staged), vec![]);
        assert_eq!(list_files(store.as_ref()).await?, vec![]);
    }
    Ok(())
}

#[tokio::test]
async fn test_suffix_in_file_name() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let mut task = test_task(Arc::clone(&store), 12);
    task.file_suffix = ".zstd.parquet".to_string();
    let staged = run_task(task, &schema, vec![int_batch(&schema, 0..3)?]).await?;
    let name = format!("table/part-00012-{WRITE_ID}-c000.zstd.parquet");
    let files = list_files(store.as_ref()).await?;
    assert_eq!(files[0].0, name);
    assert_eq!(file_rows(&staged), vec![(name, files[0].1, 3)]);
    Ok(())
}

#[tokio::test]
async fn test_failed_input_leaves_no_file() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(&schema),
        futures::stream::iter(vec![
            int_batch(&schema, 0..3),
            Err(internal_datafusion_err!("input failure")),
        ]),
    ));
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let (stream, _) = task_stream_with_pool(test_task(Arc::clone(&store), 0), input, &pool);
    let result = read_files(stream).await;
    assert!(matches!(result, Err(e) if e.to_string().contains("input failure")));
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn test_memory_limit() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16));
    let result = run_task_with_pool(
        test_task(Arc::clone(&store), 0),
        &schema,
        vec![int_batch(&schema, 0..1000)?],
        &pool,
    )
    .await;
    assert!(matches!(
        result,
        Err(DataFusionError::ResourcesExhausted(_))
    ));
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    assert_eq!(pool.reserved(), 0);

    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
    run_task_with_pool(
        test_task(Arc::clone(&store), 0),
        &schema,
        vec![int_batch(&schema, 0..1000)?],
        &pool,
    )
    .await?;
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn test_memory_limit_ends_row_groups_early() -> Result<()> {
    let schema = int_schema();
    let batches = large_batches(&schema, 30)?;
    let expected = concat_batches(&schema, &batches)?;
    // The row groups of the file with a memory pool of the given size.
    let row_groups = |limit: Option<usize>| {
        let batches = batches.clone();
        let (schema, expected) = (Arc::clone(&schema), expected.clone());
        async move {
            let store = FaultStore::new();
            let pool: Arc<dyn MemoryPool> = match limit {
                Some(limit) => Arc::new(GreedyMemoryPool::new(limit)),
                None => Arc::new(UnboundedMemoryPool::default()),
            };
            let mut task = large_file_task(&store, Mode::Multipart);
            task.options.global.max_row_group_size = 1024 * 1024;
            run_task_with_pool(task, &schema, batches, &pool).await?;
            assert_eq!(pool.reserved(), 0);
            let name = file_name(0, 0, ".parquet");
            let data = read_bytes(store.inner().as_ref(), &name).await?;
            let (metadata, written) = read_parquet(data)?;
            assert_eq!(written, expected);
            Ok::<_, DataFusionError>(metadata.num_row_groups())
        }
    };
    // The rows are 4.8 MiB when they are encoded, and they are in one row group.
    assert_eq!(row_groups(None).await?, 1);
    // The memory pool does not have the memory of the row group. The write does
    // not fail: the row group ends when the memory pool refuses its memory.
    let limited = row_groups(Some(2 * 1024 * 1024)).await?;
    assert!(limited > 1 && limited < 30, "{limited}");
    Ok(())
}

#[tokio::test]
async fn test_memory_limit_ends_row_groups_of_all_directories_early() -> Result<()> {
    let batches = keyed_batches(400_000, 20_000, |i| Some(i % 3))?;
    let schema = batches[0].schema();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The values of the three files are not compressed, so the memory pool
    // does not have the memory of their row groups.
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
    let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
    task.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task.options.global.dictionary_enabled = Some(false);
    run_task_with_pool(task, &schema, batches.clone(), &pool).await?;
    assert_eq!(pool.reserved(), 0);
    check_one_file_per_key(store.as_ref(), &batches).await?;
    let mut row_groups = 0;
    for (file, _) in list_files(store.as_ref()).await? {
        let (metadata, _) = read_parquet(read_bytes(store.as_ref(), &file).await?)?;
        row_groups += metadata.num_row_groups();
    }
    assert!(row_groups > 3, "{row_groups}");
    Ok(())
}

#[tokio::test]
async fn test_memory_limit_waits_for_the_jobs_before_it_ends_row_groups() -> Result<()> {
    // The runtime of the test has one thread, so the jobs run only when the task
    // waits for them. The rows have 5.3 MB of values, which the 4 MiB memory pool
    // does not have, while the three open Zstandard column writers fit once encoded.
    // So the task waits for the jobs of its file, and the file is the file of a
    // task without a limit on its memory: no row group ends early.
    let schema = three_int_schema();
    let batches = vec![three_int_batch(0..1100)?; 200];
    let expected = reference_file_of_batches(&TableParquetOptions::default(), &batches)?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    run_task_with_pool(test_task(Arc::clone(&store), 0), &schema, batches, &pool).await?;
    assert_eq!(pool.reserved(), 0);
    let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
    assert!(data == expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tasks_that_share_a_small_memory_pool_write_their_files() -> Result<()> {
    let schema = int_schema();
    let batches = large_batches(&schema, 30)?;
    let expected = concat_batches(&schema, &batches)?;
    let store = FaultStore::new();
    // The rows of a task are 4.8 MiB when they are encoded, so the memory pool
    // does not have the memory of the row groups of the tasks. No task waits
    // for the memory of another task: the row groups end early.
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2 * 1024 * 1024));
    let writes: Vec<_> = (0..8)
        .map(|partition| {
            let mut task = large_file_task(&store, Mode::Multipart);
            task.partition = partition;
            task.partitions = 8;
            task.options.global.max_row_group_size = 1024 * 1024;
            let (schema, batches, pool) = (Arc::clone(&schema), batches.clone(), Arc::clone(&pool));
            tokio::spawn(tokio::time::timeout(
                std::time::Duration::from_secs(120),
                async move { run_task_with_pool(task, &schema, batches, &pool).await },
            ))
        })
        .collect();
    for write in writes {
        write
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
    }
    assert_eq!(pool.reserved(), 0);
    let mut row_groups = 0;
    for partition in 0..8 {
        let name = file_name(partition, 0, ".parquet");
        let data = read_bytes(store.inner().as_ref(), &name).await?;
        let (metadata, written) = read_parquet(data)?;
        assert_eq!(written, expected);
        row_groups += metadata.num_row_groups();
    }
    assert!(row_groups > 8, "{row_groups}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_canceled_task_returns_its_memory_to_the_memory_pool() -> Result<()> {
    let tasks = alive_tasks();
    let schema = int_schema();
    let store = FaultStore::new();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;
    let mut task = large_file_task(&store, Mode::Multipart);
    task.context = Arc::new(TaskContext::default().with_runtime(runtime));
    task.options.global.max_row_group_size = 1024 * 1024;
    task.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task.options.global.dictionary_enabled = Some(false);
    // The input does not end, so the task waits for more data with the rows
    // of a row group that is not in the file.
    let input = task_input(&schema, large_batches(&schema, 5)?, false);
    let mut stream = Box::pin(task_stream_with_pool(task, input, &pool).0);
    let waiting = tokio::time::timeout(std::time::Duration::from_millis(200), stream.next());
    assert!(waiting.await.is_err());
    assert!(pool.reserved() >= 5 * 20_000 * 8, "{}", pool.reserved());
    drop(stream);
    wait_for_tasks(tasks).await?;
    assert_eq!(pool.reserved(), 0);
    store.wait_for(&[]).await?;
    Ok(())
}

#[tokio::test]
async fn test_metrics() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let (_, metrics) = run_task_and_metrics(
        test_task(Arc::clone(&store), 0),
        &schema,
        vec![int_batch(&schema, 0..3)?],
        &pool,
    )
    .await?;
    let files = list_files(store.as_ref()).await?;
    let metrics = metrics.clone_inner();
    let value = |name: &str| {
        metrics
            .sum_by_name(name)
            .map(|x| x.as_usize())
            .unwrap_or_default()
    };
    assert_eq!(value("rows_written"), 3);
    assert_eq!(value("bytes_written") as u64, files[0].1);
    assert_eq!(value("files_written"), 1);
    Ok(())
}

#[tokio::test]
async fn test_page_row_limit_is_checked_within_the_limit() -> Result<()> {
    // The page limits of a column without levels and of a column with nulls
    // are only checked each time a number of rows has been written.
    // The last column can have nulls and has none.
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, true),
        Field::new("c", DataType::Int64, true),
    ]));
    let batch = |rows: i64| -> Result<RecordBatch> {
        let a = Int64Array::from_iter_values(0..rows);
        let b: Int64Array = (0..rows).map(|x| (x % 7 != 0).then_some(x)).collect();
        let c = Int64Array::from_iter_values(0..rows);
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(a), Arc::new(b), Arc::new(c)],
        )?)
    };
    // A limit of zero means that the rows of a page are not limited. The pages
    // are limited by their size then, which is checked every 1024 rows.
    // The size limit of the last cases is the size of 1024 values.
    let mut files = vec![];
    for (limit, size_limit, rows, pages) in [
        (100, None, 5000, [50, 50, 50]),
        (1, None, 3, [3, 3, 3]),
        (0, None, 3, [1, 1, 1]),
        (0, None, 5000, [1, 1, 1]),
        (20000, None, 5000, [1, 1, 1]),
        (0, Some(8192), 5000, [5, 3, 5]),
        (1_000_000, Some(8192), 5000, [5, 3, 5]),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options.global.data_page_row_count_limit = limit;
        if let Some(size_limit) = size_limit {
            task.options.global.data_pagesize_limit = size_limit;
            task.options.global.dictionary_enabled = Some(false);
        }
        run_task(task, &schema, vec![batch(rows)?]).await?;
        let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
        files.push(data.clone());
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            data,
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )?;
        let metadata = Arc::clone(builder.metadata());
        assert_eq!(metadata.num_row_groups(), 1);
        let index = metadata
            .page_index()
            .ok_or_else(|| internal_datafusion_err!("missing offset index"))?;
        let actual = (0..metadata.row_group(0).num_columns())
            .map(|column| {
                let column = index
                    .offset_index(0, column)
                    .ok_or_else(|| internal_datafusion_err!("missing offset index"))?;
                Ok(column.page_locations().len())
            })
            .collect::<Result<Vec<usize>>>()?;
        assert_eq!(actual, pages, "limit {limit} {size_limit:?}");
        let batches = builder.build()?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(concat_batches(&schema, &batches)?, batch(rows)?);
    }
    // A limit of zero writes the same file as a limit that is not reached.
    assert!(files[3] == files[4]);
    assert!(files[5] == files[6]);
    Ok(())
}

#[tokio::test]
async fn test_options_reach_file_metadata() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..10)),
            Arc::new(Int64Array::from_iter_values((0..10).rev())),
        ],
    )?;
    let ordering = LexOrdering::new([
        PhysicalSortExpr::new(
            Arc::new(Column::new("b", 1)),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        ),
        PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0))),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;

    let mut task = test_task(Arc::clone(&store), 0);
    task.options.global.created_by = "sail version test".to_string();
    task.options.global.compression = Some(DFParquetCompression::Snappy);
    task.options.global.max_row_group_size = 4;
    task.ordering = Some(ordering);
    task.write_sorting_columns = true;
    run_task(task, &schema, vec![batch.clone()]).await?;
    let name = file_name(0, 0, ".parquet");
    let (metadata, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
    assert_eq!(data, batch);
    let file = metadata.file_metadata();
    assert_eq!(file.created_by(), Some("sail version test"));
    assert!(
        file.key_value_metadata()
            .is_some_and(|x| x.iter().any(|kv| kv.key == "ARROW:schema"))
    );
    assert_eq!(metadata.num_row_groups(), 3);
    for row_group in metadata.row_groups() {
        assert_eq!(row_group.column(0).compression(), Compression::SNAPPY);
        assert_eq!(
            row_group.sorting_columns(),
            Some(&vec![
                SortingColumn {
                    column_idx: 1,
                    descending: true,
                    nulls_first: false,
                },
                SortingColumn {
                    column_idx: 0,
                    descending: false,
                    nulls_first: true,
                },
            ])
        );
    }

    let mut task = test_task(Arc::clone(&store), 1);
    task.options.global.skip_arrow_metadata = true;
    run_task(task, &schema, vec![batch.clone()]).await?;
    let name = file_name(1, 0, ".parquet");
    let (metadata, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
    assert_eq!(data, batch);
    let file = metadata.file_metadata();
    assert!(
        !file
            .key_value_metadata()
            .is_some_and(|x| x.iter().any(|kv| kv.key == "ARROW:schema"))
    );
    assert_eq!(metadata.row_group(0).sorting_columns(), None);
    assert_eq!(
        metadata.row_group(0).column(0).compression(),
        Compression::ZSTD(Default::default())
    );
    Ok(())
}

fn cast_values(values: &dyn Array, data_types: &[DataType]) -> Result<Vec<ArrayRef>> {
    data_types
        .iter()
        .map(|data_type| Ok(cast(values, data_type)?))
        .collect()
}

fn type_cases() -> Result<Vec<ArrayRef>> {
    let mut cases: Vec<ArrayRef> = vec![];
    cases.push(Arc::new(NullArray::new(4)));
    cases.push(Arc::new(BooleanArray::from(vec![
        Some(true),
        None,
        Some(false),
        Some(true),
    ])));

    let int32 = Int32Array::from(vec![Some(1), None, Some(3), Some(100)]);
    let int64 = Int64Array::from(vec![Some(1), None, Some(3), Some(100)]);
    cases.extend(cast_values(
        &int64,
        &[
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Decimal32(9, 2),
            DataType::Decimal64(18, 2),
            DataType::Decimal128(38, 2),
            DataType::Decimal256(76, 2),
            DataType::Date64,
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Nanosecond),
        ],
    )?);
    cases.extend(cast_values(
        &int32,
        &[
            DataType::Date32,
            DataType::Time32(TimeUnit::Second),
            DataType::Time32(TimeUnit::Millisecond),
        ],
    )?);
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        cases.extend(cast_values(
            &int64,
            &[
                DataType::Timestamp(unit, None),
                DataType::Timestamp(unit, Some("UTC".into())),
                DataType::Timestamp(unit, Some("+08:00".into())),
                DataType::Timestamp(unit, Some("America/Los_Angeles".into())),
                DataType::Duration(unit),
            ],
        )?);
    }

    let float64 = Float64Array::from(vec![
        Some(1.5),
        None,
        Some(f64::NAN),
        Some(0.0),
        Some(-0.0),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
    ]);
    cases.extend(cast_values(
        &float64,
        &[DataType::Float16, DataType::Float32, DataType::Float64],
    )?);

    let string = StringArray::from(vec![Some("a"), None, Some(""), Some("h\u{e9}llo")]);
    cases.extend(cast_values(
        &string,
        &[
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        ],
    )?);
    let binary = BinaryArray::from(vec![Some(&b"ab"[..]), None, Some(b""), Some(b"\x00\xff")]);
    cases.extend(cast_values(
        &binary,
        &[
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ],
    )?);
    cases.push(Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            vec![Some(b"ab"), None, Some(b"cd"), Some(b"\x00\xff")].into_iter(),
            2,
        )?,
    ));

    cases.push(Arc::new(IntervalYearMonthArray::from(vec![
        Some(1),
        None,
        Some(-3),
        Some(100),
    ])));
    cases.push(Arc::new(IntervalDayTimeArray::from(vec![
        Some(IntervalDayTime::new(1, 2)),
        None,
        Some(IntervalDayTime::new(-3, 4)),
        Some(IntervalDayTime::new(100, 0)),
    ])));
    cases.push(Arc::new(IntervalMonthDayNanoArray::from(vec![
        Some(IntervalMonthDayNano::new(1, 2, 3)),
        None,
        Some(IntervalMonthDayNano::new(-3, 4, -5)),
        Some(IntervalMonthDayNano::new(100, 0, 0)),
    ])));

    let list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(3), Some(4)]),
        Some(vec![Some(5), Some(6)]),
    ]);
    let item = Arc::new(Field::new_list_field(DataType::Int64, true));
    cases.extend(cast_values(
        &list,
        &[
            DataType::List(Arc::clone(&item)),
            DataType::LargeList(Arc::clone(&item)),
        ],
    )?);
    let full_list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(1), None]),
        Some(vec![Some(2), Some(3)]),
        Some(vec![Some(3), Some(4)]),
        Some(vec![Some(5), Some(6)]),
    ]);
    cases.push(cast(
        &full_list,
        &DataType::FixedSizeList(Arc::clone(&item), 2),
    )?);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]));
    cases.push(Arc::new(ListViewArray::try_new(
        Arc::clone(&item),
        ScalarBuffer::from(vec![0, 2, 0, 1]),
        ScalarBuffer::from(vec![2, 2, 0, 3]),
        Arc::clone(&values),
        None,
    )?));
    cases.push(Arc::new(LargeListViewArray::try_new(
        Arc::clone(&item),
        ScalarBuffer::from(vec![0_i64, 2, 0, 1]),
        ScalarBuffer::from(vec![2_i64, 2, 0, 3]),
        Arc::clone(&values),
        None,
    )?));

    let inner = StructArray::from(vec![(
        Arc::new(Field::new("x", list.data_type().clone(), true)),
        Arc::new(list.clone()) as ArrayRef,
    )]);
    cases.push(Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("i", DataType::Int64, true)),
            Arc::new(int64.clone()) as ArrayRef,
        ),
        (
            Arc::new(Field::new("s", inner.data_type().clone(), true)),
            Arc::new(inner) as ArrayRef,
        ),
    ])));

    let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for i in 0..4 {
        if i == 1 {
            map.append(false)?;
            continue;
        }
        map.keys().append_value(format!("k{i}"));
        map.values().append_option((i != 2).then_some(i));
        map.append(true)?;
    }
    cases.push(Arc::new(map.finish()));

    cases.push(Arc::new(RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![2, 4]),
        &StringArray::from(vec![Some("a"), None]),
    )?));

    let fields = UnionFields::try_new(
        vec![0, 1],
        vec![
            Field::new("i", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ],
    )?;
    for (mode, offsets) in [
        (UnionMode::Sparse, None),
        (UnionMode::Dense, Some(ScalarBuffer::from(vec![0, 0, 1, 1]))),
    ] {
        let children: Vec<ArrayRef> = match mode {
            UnionMode::Sparse => vec![Arc::new(int64.clone()), Arc::new(string.clone())],
            UnionMode::Dense => vec![
                Arc::new(Int64Array::from(vec![Some(1), None])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
        };
        cases.push(Arc::new(UnionArray::try_new(
            fields.clone(),
            ScalarBuffer::from(vec![0_i8, 1, 0, 1]),
            offsets,
            children,
        )?));
    }
    Ok(cases)
}

/// Writes the batch with the Arrow writer and the properties
/// that the writer task is expected to use.
fn reference_file(
    options: &TableParquetOptions,
    batch: &RecordBatch,
) -> Result<Vec<u8>, datafusion::parquet::errors::ParquetError> {
    let mut options = options.clone();
    // NULL leaves carry a Spark schema alongside Arrow metadata. These cases
    // use native Arrow types, so the reference writer still writes the original
    // batch and must never need a Spark physical storage conversion.
    if let Some((footer, storage)) = super::spark::spark_footer(&batch.schema()) {
        assert!(
            storage.is_none(),
            "unexpected storage conversion for {:?}",
            batch.schema()
        );
        options
            .key_value_metadata
            .insert(super::super::SPARK_SCHEMA_KEY.to_owned(), Some(footer));
    }
    let schema = file_schema(&batch.schema());
    options.arrow_schema(&schema);
    options.global.write_batch_size = options.global.data_page_row_count_limit.clamp(1, 1024);
    let props = WriterPropertiesBuilder::try_from(&options)
        .map_err(|e| datafusion::parquet::errors::ParquetError::General(e.to_string()))?
        .build();
    let mut writer = ArrowWriter::try_new_with_options(
        vec![],
        schema,
        ArrowWriterOptions::new().with_properties(props),
    )?;
    writer.write(batch)?;
    writer.into_inner()
}

#[tokio::test]
async fn test_arrow_types() -> Result<()> {
    let mut unsupported = vec![];
    for (i, values) in type_cases()?.into_iter().enumerate() {
        let data_type = values.data_type().clone();
        let nullable = !matches!(data_type, DataType::Union(_, _));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            data_type.clone(),
            nullable,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values])?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let task = test_task(Arc::clone(&store), i);
        let task_options = task.options.clone();
        let actual = run_task(task, &schema, vec![batch.clone()]).await;
        if matches!(
            data_type,
            DataType::Union(_, _) | DataType::Interval(IntervalUnit::MonthDayNano)
        ) {
            let Err(actual) = actual else {
                return Err(internal_datafusion_err!(
                    "expected an error for {data_type}"
                ));
            };
            assert_eq!(
                actual.strip_backtrace(),
                format!(
                    "This feature is not implemented: Parquet write does not support the data type {data_type} of column c"
                )
            );
            assert_eq!(list_files(store.as_ref()).await?, vec![], "{data_type}");
            unsupported.push(data_type.to_string());
            continue;
        }
        let expected = reference_file(&task_options, &batch);
        match (expected, actual) {
            (Ok(expected), Ok(staged)) => {
                let name = file_name(i, 0, ".parquet");
                assert_eq!(
                    file_rows(&staged),
                    vec![(name.clone(), expected.len() as u64, batch.num_rows() as u64)],
                    "{data_type}"
                );
                let data = read_bytes(store.as_ref(), &name).await?;
                assert!(data == expected, "{data_type}");
                let (_, data) = read_parquet(data)?;
                assert_eq!(data.num_rows(), batch.num_rows(), "{data_type}");
                if data.schema().field(0).data_type() == &data_type {
                    assert_eq!(data.column(0), batch.column(0), "{data_type}");
                } else {
                    // The reader does not restore the type, so compare the values.
                    let restored = cast(data.column(0), &data_type)?;
                    assert_eq!(&restored, batch.column(0), "{data_type}");
                }
            }
            (expected, actual) => {
                return Err(internal_datafusion_err!(
                    "different outcomes for {data_type}: {:?} and {:?}",
                    expected.map(|x| x.len()),
                    actual.map(|x| x.len())
                ));
            }
        }
    }
    // These are the types that the Arrow writer rejects with an error (interval)
    // or panics for (union).
    assert_eq!(
        unsupported,
        vec![
            "Interval(MonthDayNano)",
            "Union(Sparse, 0: (\"i\": Int64), 1: (\"s\": Utf8))",
            "Union(Dense, 0: (\"i\": Int64), 1: (\"s\": Utf8))",
        ]
    );
    Ok(())
}

/// The rows of each directory, where a row is formatted as text and the rows are sorted.
type DirectoryRows = BTreeMap<String, Vec<String>>;

async fn read_directories(store: &dyn ObjectStore) -> Result<DirectoryRows> {
    let mut directories = DirectoryRows::new();
    for (file, _) in list_files(store).await? {
        let (directory, _) = file
            .rsplit_once('/')
            .ok_or_else(|| internal_datafusion_err!("invalid file path: {file}"))?;
        let (_, data) = read_parquet(read_bytes(store, &file).await?)?;
        let rows = directories.entry(directory.to_string()).or_default();
        for line in pretty_format_batches(&[data])?.to_string().lines().skip(3) {
            if !line.starts_with('+') {
                rows.push(line.to_string());
            }
        }
        rows.sort();
    }
    Ok(directories)
}

fn partition_task(
    store: Arc<dyn ObjectStore>,
    partition: usize,
    partition_columns: &[&str],
) -> ParquetWriteTask {
    let mut task = test_task(store, partition);
    task.partition_columns = partition_columns.iter().map(|x| x.to_string()).collect();
    task
}

/// Checks that the directories have the rows of the batches, with the rows that
/// have the same values of the partition columns in one directory, and the rows
/// that have other values in other directories. The rows without a value
/// have a directory of their own.
///
/// The names of the directories are not checked. The values of the partition
/// columns are compared as the text that Arrow displays for them, and not as
/// the text that the writer formats for the names of the directories.
/// The tests of the names of the directories give the names for the values.
fn check_rows_by_key(
    directories: &DirectoryRows,
    batches: &[RecordBatch],
    partition_columns: &[&str],
) -> Result<()> {
    let mut expected: BTreeMap<Vec<Option<String>>, Vec<String>> = BTreeMap::new();
    for batch in batches {
        let schema = batch.schema();
        // A date with milliseconds is in the directory of its UTC calendar day.
        let keys = partition_columns
            .iter()
            .map(|name| {
                let column = batch.column(schema.index_of(name)?);
                match column.data_type() {
                    DataType::Date64 => {
                        let ms = column.as_primitive::<datafusion::arrow::datatypes::Date64Type>();
                        let days: Int32Array = ms
                            .iter()
                            .map(|v| v.map(|ms| ms.div_euclid(86_400_000) as i32))
                            .collect();
                        Ok(cast(&days, &DataType::Date32)?)
                    }
                    _ => Ok(Arc::clone(column)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let nulls: Vec<_> = keys.iter().map(|column| column.logical_nulls()).collect();
        let data: Vec<_> = schema
            .fields()
            .iter()
            .zip(batch.columns())
            .filter(|(field, _)| !partition_columns.contains(&field.name().as_str()))
            .map(|(_, column)| column)
            .collect();
        for row in 0..batch.num_rows() {
            let key = keys
                .iter()
                .zip(&nulls)
                .map(
                    |(column, nulls)| match nulls.as_ref().is_some_and(|x| x.is_null(row)) {
                        true => Ok(None),
                        false => {
                            let value = array_value_to_string(column, row)?;
                            if (is_string_partition_key(column.data_type()) && value.is_empty())
                                || value == "__HIVE_DEFAULT_PARTITION__"
                            {
                                Ok(None)
                            } else {
                                Ok(Some(value))
                            }
                        }
                    },
                )
                .collect::<Result<Vec<_>>>()?;
            let cells = data
                .iter()
                .map(|column| Ok(array_value_to_string(column, row)?))
                .collect::<Result<Vec<_>>>()?;
            expected.entry(key).or_default().push(cells.join("|"));
        }
    }
    let mut expected: Vec<_> = expected.into_values().collect();
    // The width of a column in the text of a file depends on the values of the file.
    let cells = |row: &String| {
        let row = row.trim_matches('|');
        row.split('|').map(str::trim).collect::<Vec<_>>().join("|")
    };
    let mut actual: Vec<Vec<String>> = directories
        .values()
        .map(|rows| rows.iter().map(cells).collect())
        .collect();
    for rows in actual.iter_mut().chain(expected.iter_mut()) {
        rows.sort();
    }
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    Ok(())
}

/// Writes rows with the partition column `p` and the data column `v`,
/// and returns the directories of the rows. Each directory must have
/// the rows of one value of the partition column.
async fn partition_directories(values: ArrayRef) -> Result<Vec<String>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", values.data_type().clone(), true),
        Field::new("v", DataType::Int64, true),
    ]));
    let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..values.len() as i64));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values, v])?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let task = partition_task(Arc::clone(&store), 0, &["p"]);
    run_task(task, &schema, vec![batch.clone()]).await?;
    let actual = read_directories(store.as_ref()).await?;
    check_rows_by_key(&actual, &[batch], &["p"])?;
    Ok(actual.into_keys().collect())
}

#[tokio::test]
async fn test_partition_directory_name_has_the_column_name() -> Result<()> {
    let name = "k \u{e9}#=";
    let schema = Arc::new(Schema::new(vec![
        Field::new(name, DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let p: ArrayRef = Arc::new(StringArray::from(vec!["a:b"]));
    let v: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![p, v])?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let task = partition_task(Arc::clone(&store), 0, &[name]);
    run_task(task, &schema, vec![batch]).await?;
    let actual = read_directories(store.as_ref()).await?;
    let directories: Vec<_> = actual.into_keys().collect();
    let expected = if cfg!(windows) {
        "table/k%20\u{e9}%23%3D=a%3Ab"
    } else {
        "table/k \u{e9}%23%3D=a%3Ab"
    };
    assert_eq!(directories, vec![expected]);
    Ok(())
}

/// Partition directories follow Spark's `ExternalCatalogUtils.getPartitionPathString`:
/// empty strings and missing values map to `__HIVE_DEFAULT_PARTITION__`, Spark's ASCII
/// escape set is `%XX`-encoded on column names and values, and non-ASCII Unicode is kept verbatim.
#[tokio::test]
async fn test_partition_directory_names() -> Result<()> {
    let space = if cfg!(windows) { "%20" } else { " " };
    let strings = StringArray::from(vec![
        Some("a"),
        Some(""),
        None,
        Some("a/b"),
        Some("x=y"),
        Some("50%"),
        Some("sp ace"),
        Some("h\u{e9}llo"),
        Some("\u{65e5}\u{672c}"),
        Some("it's: \"{a}[b]^c\\d\"#?*"),
        Some("<y>|`~}"),
        Some("\u{1}\t\n\u{1f}\u{7f}"),
        Some("a"),
    ]);
    let mut expected = vec![
        "table/p=%01%09%0A%1F%7F".to_string(),
        "table/p=50%25".to_string(),
        if cfg!(windows) {
            "table/p=%3Cy%3E%7C`~}".to_string()
        } else {
            "table/p=<y>|`~}".to_string()
        },
        "table/p=__HIVE_DEFAULT_PARTITION__".to_string(),
        "table/p=a".to_string(),
        "table/p=a%2Fb".to_string(),
        "table/p=h\u{e9}llo".to_string(),
        format!("table/p=it%27s%3A{space}%22%7Ba}}%5Bb%5D%5Ec%5Cd%22%23%3F%2A"),
        format!("table/p=sp{space}ace"),
        "table/p=x%3Dy".to_string(),
        "table/p=\u{65e5}\u{672c}".to_string(),
    ];
    expected.sort();
    for data_type in [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ] {
        let directories = partition_directories(cast(&strings, &data_type)?).await?;
        assert_eq!(directories, expected, "{data_type}");
    }

    let fixed_bin: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [Some(b"a:b".as_slice()), None, Some(b"x=y".as_slice())].into_iter(),
        3,
    )?);
    assert_eq!(
        partition_directories(fixed_bin).await?,
        vec![
            "table/p=__HIVE_DEFAULT_PARTITION__",
            "table/p=a%3Ab",
            "table/p=x%3Dy",
        ]
    );

    let mixed_sign = IntervalDayTimeArray::from(vec![
        IntervalDayTime::new(1, -1),
        IntervalDayTime::new(1, 1),
    ]);
    assert_eq!(
        partition_directories(Arc::new(mixed_sign)).await?,
        vec![
            format!(
                "table/p=INTERVAL{space}%270{space}23%3A59%3A59.999%27{space}DAY{space}TO{space}SECOND"
            ),
            format!(
                "table/p=INTERVAL{space}%271{space}00%3A00%3A00.001%27{space}DAY{space}TO{space}SECOND"
            ),
        ]
    );

    let booleans = BooleanArray::from(vec![Some(true), None, Some(false)]);
    assert_eq!(
        partition_directories(Arc::new(booleans)).await?,
        vec![
            "table/p=__HIVE_DEFAULT_PARTITION__",
            "table/p=false",
            "table/p=true"
        ]
    );

    let integers = Int64Array::from(vec![Some(1), None, Some(0), Some(-3), Some(100), Some(1)]);
    let names = |names: &[&str]| -> Vec<String> {
        let mut names: Vec<_> = names.iter().map(|x| format!("table/p={x}")).collect();
        names.push("table/p=__HIVE_DEFAULT_PARTITION__".to_string());
        names.sort();
        names
    };
    let plain = names(&["-3", "0", "1", "100"]);
    let ts_sec_0 = format!("1969-12-31{space}23%3A59%3A57");
    let ts_sec_1 = format!("1970-01-01{space}00%3A00%3A00");
    let ts_sec_2 = format!("1970-01-01{space}00%3A00%3A01");
    let ts_sec_3 = format!("1970-01-01{space}00%3A01%3A40");
    let ts_us_0 = format!("1969-12-31{space}23%3A59%3A59.999997");
    let ts_us_1 = format!("1970-01-01{space}00%3A00%3A00");
    let ts_us_2 = format!("1970-01-01{space}00%3A00%3A00.000001");
    let ts_us_3 = format!("1970-01-01{space}00%3A00%3A00.0001");
    for (data_type, expected) in [
        (DataType::Int8, plain.clone()),
        (DataType::Int16, plain.clone()),
        (DataType::Int32, plain.clone()),
        (DataType::Int64, plain.clone()),
        (
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
            plain.clone(),
        ),
        (
            DataType::Decimal32(9, 2),
            names(&["-3.00", "0.00", "1.00", "100.00"]),
        ),
        (
            DataType::Decimal64(18, 1),
            names(&["-3.0", "0.0", "1.0", "100.0"]),
        ),
        (
            DataType::Decimal128(10, 2),
            names(&["-3.00", "0.00", "1.00", "100.00"]),
        ),
        (DataType::Decimal256(40, 0), plain.clone()),
        (
            DataType::Timestamp(TimeUnit::Second, None),
            names(&[&ts_sec_0, &ts_sec_1, &ts_sec_2, &ts_sec_3]),
        ),
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            names(&[&ts_us_0, &ts_us_1, &ts_us_2, &ts_us_3]),
        ),
        (
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float64)),
            names(&["-3.0", "0.0", "1.0", "100.0"]),
        ),
    ] {
        let directories = partition_directories(cast(&integers, &data_type)?).await?;
        assert_eq!(directories, expected, "{data_type}");
    }
    let integers = Int64Array::from(vec![Some(1), None, Some(0), Some(100), Some(1)]);
    for data_type in [
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        let directories = partition_directories(cast(&integers, &data_type)?).await?;
        assert_eq!(
            directories,
            vec![
                "table/p=0",
                "table/p=1",
                "table/p=100",
                "table/p=__HIVE_DEFAULT_PARTITION__"
            ],
            "{data_type}"
        );
    }

    let floats = Float64Array::from(vec![
        Some(1.5),
        None,
        Some(f64::NAN),
        Some(0.0),
        Some(-0.0),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(100.0),
    ]);
    for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
        let directories = partition_directories(cast(&floats, &data_type)?).await?;
        assert_eq!(
            directories,
            vec![
                "table/p=-0.0",
                "table/p=-Infinity",
                "table/p=0.0",
                "table/p=1.5",
                "table/p=100.0",
                "table/p=Infinity",
                "table/p=NaN",
                "table/p=__HIVE_DEFAULT_PARTITION__",
            ],
            "{data_type}"
        );
    }

    let days = Int32Array::from(vec![Some(0), None, Some(19000), Some(-1)]);
    assert_eq!(
        partition_directories(cast(&days, &DataType::Date32)?).await?,
        vec![
            "table/p=1969-12-31",
            "table/p=1970-01-01",
            "table/p=2022-01-08",
            "table/p=__HIVE_DEFAULT_PARTITION__",
        ]
    );
    let milliseconds = Int64Array::from(vec![Some(0), None, Some(1641600000123), Some(-1)]);
    assert_eq!(
        partition_directories(cast(&milliseconds, &DataType::Date64)?).await?,
        vec![
            "table/p=1969-12-31",
            "table/p=1970-01-01",
            "table/p=2022-01-08",
            "table/p=__HIVE_DEFAULT_PARTITION__"
        ]
    );
    assert_eq!(
        partition_directories(new_null_array(&DataType::Null, 3)).await?,
        vec!["table/p=__HIVE_DEFAULT_PARTITION__"]
    );
    Ok(())
}

/// Values that differ and that have the same name are written to one directory.
#[tokio::test]
async fn test_partition_values_with_the_same_directory_name() -> Result<()> {
    let name = |directory: &str| format!("table/p={directory}");
    for (values, expected) in [
        (
            Arc::new(StringArray::from(vec![
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some(""),
                Some("a"),
                None,
            ])) as ArrayRef,
            vec![(name("__HIVE_DEFAULT_PARTITION__"), 3), (name("a"), 1)],
        ),
        (
            Arc::new(Float64Array::from(vec![f64::NAN, 1.0, -f64::NAN])) as ArrayRef,
            vec![(name("1.0"), 1), (name("NaN"), 2)],
        ),
        (
            cast(
                &Int64Array::from(vec![0, 86_400_000, 1, 86_399_999]),
                &DataType::Date64,
            )?,
            vec![(name("1970-01-01"), 3), (name("1970-01-02"), 1)],
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", values.data_type().clone(), true),
            Field::new("v", DataType::Int64, true),
        ]));
        let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..values.len() as i64));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values, v])?;
        // The rows are written from one batch and from a batch for each row.
        let rows: Vec<_> = (0..batch.num_rows()).map(|i| batch.slice(i, 1)).collect();
        for batches in [vec![batch.clone()], rows] {
            let actual: Vec<_> = write_partitioned(&schema, &batches)
                .await?
                .into_iter()
                .map(|(directory, rows)| (directory, rows.len()))
                .collect();
            assert_eq!(actual, expected);
        }
    }
    Ok(())
}

/// Returns the array with the given rows marked as rows without a value.
/// The content of the array at these rows is kept.
fn with_null_rows(array: &ArrayRef, null_rows: impl Fn(usize) -> bool) -> Result<ArrayRef> {
    let nulls: NullBuffer = (0..array.len()).map(|i| !null_rows(i)).collect();
    let data = array.to_data().into_builder().nulls(Some(nulls)).build()?;
    Ok(make_array(data))
}

/// Returns an array with the default value of the type, which is a value
/// that an array can have in a row without a value.
fn default_partition_value(data_type: &DataType) -> Result<ArrayRef> {
    let value: ArrayRef = match data_type {
        DataType::Dictionary(_, values) => default_partition_value(values)?,
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => Arc::new(StringArray::from(vec![""])),
        DataType::Boolean => Arc::new(BooleanArray::from(vec![false])),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            Arc::new(Float64Array::from(vec![0.0]))
        }
        DataType::Date32 | DataType::Time32(_) => Arc::new(Int32Array::from(vec![0])),
        _ => Arc::new(Int64Array::from(vec![0])),
    };
    Ok(cast(&value, data_type)?)
}

/// Returns the array with the default value of its type in the given rows.
fn with_default_rows(array: &ArrayRef, default_rows: impl Fn(usize) -> bool) -> Result<ArrayRef> {
    let rows = array.len() as u32;
    let default = default_partition_value(array.data_type())?;
    let values = concat(&[array.as_ref(), default.as_ref()])?;
    let indices = UInt32Array::from_iter_values(
        (0..rows).map(|i| if default_rows(i as usize) { rows } else { i }),
    );
    Ok(take(&values, &indices, None)?)
}

/// Arrays of each type that a partition column can have, with values that
/// are repeated and that are not next to each other.
fn partition_value_cases() -> Result<Vec<(String, ArrayRef)>> {
    let mut cases: Vec<(String, ArrayRef)> = vec![];
    let mut add = |name: &str, array: ArrayRef| cases.push((name.to_string(), array));

    let strings: ArrayRef = Arc::new(StringArray::from(vec![
        "a",
        "b",
        "a",
        "",
        "a/b",
        "a value that is not stored in the view",
        "b",
        "x=y",
        "a value that is not stored in the view",
        "",
        "a",
    ]));
    for data_type in [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        DataType::Dictionary(Box::new(DataType::UInt64), Box::new(DataType::Utf8)),
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ] {
        add(&data_type.to_string(), cast(&strings, &data_type)?);
    }
    add(
        "Boolean",
        Arc::new(BooleanArray::from(vec![
            true, false, false, true, true, false, true,
        ])),
    );
    let integers: ArrayRef = Arc::new(Int64Array::from(vec![
        1, 0, -3, 100, 1, -128, 127, 0, -3, 1, 100,
    ]));
    for data_type in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Decimal32(9, 2),
        DataType::Decimal64(18, 1),
        DataType::Decimal128(10, 2),
        DataType::Decimal256(40, 0),
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Timestamp(TimeUnit::Millisecond, Some("+08:00".into())),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Duration(TimeUnit::Millisecond),
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float64)),
    ] {
        add(&data_type.to_string(), cast(&integers, &data_type)?);
    }
    let integers: ArrayRef = Arc::new(Int64Array::from(vec![
        1, 0, 3, 100, 1, 255, 0, 3, 1, 100, 255,
    ]));
    for data_type in [
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Time64(TimeUnit::Microsecond),
    ] {
        add(&data_type.to_string(), cast(&integers, &data_type)?);
    }
    let seconds: ArrayRef = Arc::new(Int32Array::from(vec![1, 0, 3, 100, 1, 255, 0, 3, 1, 100]));
    add(
        "Time32(s)",
        cast(&seconds, &DataType::Time32(TimeUnit::Second))?,
    );
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![
        0.5,
        1.0,
        f64::INFINITY,
        f64::NAN,
        0.0,
        -0.0,
        f64::NEG_INFINITY,
        -139.25,
        1.0,
        0.5,
        f64::INFINITY,
        -0.0,
        0.0,
        f64::NAN,
        285.5,
    ]));
    for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
        add(&data_type.to_string(), cast(&floats, &data_type)?);
    }
    // Values that are not a number and that differ in their bits, among other values.
    let bits: [u16; 9] = [
        0x7e00, 0x3c00, 0x7e01, 0xfe00, 0x7c00, 0x7dff, 0x3c00, 0x7e00, 0xfc00,
    ];
    add(
        "Float16 bits",
        Arc::new(PrimitiveArray::<Float16Type>::from_iter_values(
            bits.iter()
                .map(|x| <Float16Type as ArrowPrimitiveType>::Native::from_bits(*x)),
        )),
    );
    let bits: [u32; 9] = [
        0x7fc0_0000,
        0x3f80_0000,
        0x7fc0_0001,
        0xffc0_0000,
        0x7f80_0000,
        0x7fbf_ffff,
        0x3f80_0000,
        0x7fc0_0000,
        0xff80_0000,
    ];
    add(
        "Float32 bits",
        Arc::new(PrimitiveArray::<Float32Type>::from_iter_values(
            bits.iter().map(|x| f32::from_bits(*x)),
        )),
    );
    let bits: [u64; 9] = [
        0x7ff8_0000_0000_0000,
        0x3ff0_0000_0000_0000,
        0x7ff8_0000_0000_0001,
        0xfff8_0000_0000_0000,
        0x7ff0_0000_0000_0000,
        0x7ff7_ffff_ffff_ffff,
        0x3ff0_0000_0000_0000,
        0x7ff8_0000_0000_0000,
        0xfff0_0000_0000_0000,
    ];
    add(
        "Float64 bits",
        Arc::new(Float64Array::from_iter_values(
            bits.iter().map(|x| f64::from_bits(*x)),
        )),
    );
    let days: ArrayRef = Arc::new(Int32Array::from(vec![0, 19000, -1, 0, 1, 19000, -1, 2, 0]));
    add("Date32", cast(&days, &DataType::Date32)?);
    // Some of the values are on the same day.
    let milliseconds: ArrayRef = Arc::new(Int64Array::from(vec![
        0,
        1641600000123,
        86400000,
        1,
        1641600000000,
        -86400000,
        86400001,
        0,
    ]));
    add("Date64", cast(&milliseconds, &DataType::Date64)?);
    Ok(cases)
}

/// Writes the batches with the partition column `p`, and returns the rows of each directory.
async fn write_partitioned(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<DirectoryRows> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let task = partition_task(Arc::clone(&store), 0, &["p"]);
    run_task(task, schema, batches.to_vec()).await?;
    read_directories(store.as_ref()).await
}

#[tokio::test]
async fn test_partition_rows_are_in_the_directory_of_their_value() -> Result<()> {
    for (name, values) in partition_value_cases()? {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", values.data_type().clone(), true),
            Field::new("v", DataType::Int64, true),
        ]));
        let rows = values.len();
        let reversed = UInt32Array::from_iter_values((0..rows as u32).rev());
        type NullRows = fn(usize) -> bool;
        let null_cases: [(&str, NullRows); 4] = [
            ("no row", |_| false),
            ("some rows", |i| i % 3 == 1),
            ("first rows", |i| i < 5),
            ("every row", |_| true),
        ];
        for (null_rows_name, null_rows) in null_cases {
            let message = format!("{name}, {null_rows_name} without a value");
            // The rows without a value have the content of other rows of the array,
            // as in arrays that are read from Parquet files, or the default value,
            // or they are rows with the default value.
            let mut leftover = vec![];
            let mut zeroed = vec![];
            let mut filled = vec![];
            let mut null_ids = vec![];
            // The second batch has the values in another order, the third batch
            // has a single row, and the last batch has rows with the same value.
            for (i, values) in [
                Arc::clone(&values),
                take(&values, &reversed, None)?,
                values.slice(2, 1),
                take(&values, &UInt32Array::from(vec![2; 4]), None)?,
            ]
            .into_iter()
            .enumerate()
            {
                let start = (i * rows) as i64;
                let v: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    start..start + values.len() as i64,
                ));
                null_ids.extend(
                    (0..values.len())
                        .filter(|x| null_rows(*x))
                        .map(|x| start + x as i64),
                );
                let with_default = with_default_rows(&values, null_rows)?;
                for (batches, values) in [
                    (&mut leftover, with_null_rows(&values, null_rows)?),
                    (&mut zeroed, with_null_rows(&with_default, null_rows)?),
                    (&mut filled, with_default),
                ] {
                    batches.push(RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![values, Arc::clone(&v)],
                    )?);
                }
            }
            // A row without a value is written to the default partition,
            // whatever the content of the array at the row is.
            let expected = write_partitioned(&schema, &leftover).await?;
            check_rows_by_key(&expected, &leftover, &["p"])?;
            assert_eq!(
                write_partitioned(&schema, &zeroed).await?,
                expected,
                "{message}"
            );
            // A row with the default value of the type is written to the directory
            // of that value, or the default partition for empty strings and bytes.
            check_rows_by_key(&write_partitioned(&schema, &filled).await?, &filled, &["p"])?;
            let default_rows = expected
                .get("table/p=__HIVE_DEFAULT_PARTITION__")
                .cloned()
                .unwrap_or_default();
            for id in null_ids {
                assert!(
                    default_rows
                        .iter()
                        .any(|row| row.trim_matches(['|', ' ']) == id.to_string()),
                    "{message}: row {id} is not in the default partition"
                );
            }
            assert!(
                expected.len() >= 2 || null_rows_name == "every row",
                "{message}"
            );
            assert_eq!(
                expected.values().map(|x| x.len()).sum::<usize>(),
                2 * rows + 5,
                "{message}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_partition_rows_are_in_the_directory_of_their_values_of_several_columns() -> Result<()>
{
    let cases = partition_value_cases()?;
    let column = |name: &str| -> Result<ArrayRef> {
        cases
            .iter()
            .find(|(x, _)| x == name)
            .map(|(_, values)| values.slice(0, 7))
            .ok_or_else(|| internal_datafusion_err!("missing case {name}"))
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Float16, true),
        Field::new("v", DataType::Int64, true),
        Field::new("q", DataType::Utf8View, true),
        Field::new("r", DataType::Boolean, true),
    ]));
    let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..7));
    for null_rows in [[7, 7], [1, 7], [7, 2], [3, 3], [1, 5]] {
        let p_rows = |i: usize| i.is_multiple_of(null_rows[0]);
        let q_rows = |i: usize| i % null_rows[1] == 1;
        let batch = |p: ArrayRef, q: ArrayRef| -> Result<RecordBatch> {
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![p, Arc::clone(&v), q, column("Boolean")?],
            )?)
        };
        // The rows without a value have the content of other rows.
        let leftover = batch(
            with_null_rows(&column("Float16")?, p_rows)?,
            with_null_rows(&column("Utf8View")?, q_rows)?,
        )?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let task = partition_task(Arc::clone(&store), 0, &["r", "p", "q"]);
        run_task(task, &schema, vec![leftover.clone(), leftover.clone()]).await?;
        let actual = read_directories(store.as_ref()).await?;
        check_rows_by_key(&actual, &[leftover.clone(), leftover], &["r", "p", "q"])?;
        assert!(actual.len() >= 3, "{null_rows:?}");
    }
    Ok(())
}

#[tokio::test]
async fn test_partition_column_type_not_supported() -> Result<()> {
    let integers = Int64Array::from(vec![Some(1), None]);
    let entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Int64, false),
                Field::new("value", DataType::Int64, true),
            ]
            .into(),
        ),
        false,
    );
    for data_type in [
        DataType::Struct(vec![Field::new("a", DataType::Int64, true)].into()),
        DataType::Map(Arc::new(entries), false),
        DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
        DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int64, true)), 2),
        DataType::ListView(Arc::new(Field::new_list_field(DataType::Int64, true))),
        DataType::Union(
            UnionFields::from_iter([(0, Arc::new(Field::new("a", DataType::Int64, true)))]),
            UnionMode::Sparse,
        ),
        DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Struct(
                vec![Field::new("a", DataType::Int64, true)].into(),
            )),
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", data_type.clone(), true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![new_null_array(&data_type, 2), Arc::new(integers.clone())],
        )?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let task = partition_task(Arc::clone(&store), 0, &["p"]);
        let Err(actual) = run_task(task, &schema, vec![batch.clone()]).await else {
            return Err(internal_datafusion_err!(
                "expected an error for {data_type}"
            ));
        };
        assert!(
            actual.to_string().contains(&format!(
                "Parquet write does not support the data type {data_type} of partition column p"
            )),
            "{actual}"
        );
        assert_eq!(list_files(store.as_ref()).await?, vec![]);
    }
    Ok(())
}

fn partitioned_schema() -> SchemaRef {
    Arc::new(
        Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("a", DataType::Int32, true),
            Field::new("w", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ])
        .with_metadata(HashMap::from([("k".to_string(), "v".to_string())])),
    )
}

fn partitioned_batch(rows: &[(i64, i32, &str)]) -> Result<RecordBatch> {
    let v: Int64Array = rows.iter().map(|x| Some(x.0)).collect();
    let a: Int32Array = rows.iter().map(|x| Some(x.1)).collect();
    let w: StringArray = rows.iter().map(|x| Some(format!("w{}", x.0))).collect();
    let b: StringArray = rows.iter().map(|x| Some(x.2)).collect();
    Ok(RecordBatch::try_new(
        partitioned_schema(),
        vec![Arc::new(v), Arc::new(a), Arc::new(w), Arc::new(b)],
    )?)
}

#[tokio::test]
async fn test_partition_columns_are_not_written() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let batches = vec![
        partitioned_batch(&[(1, 1, "x"), (2, 2, "x"), (3, 1, "y"), (4, 1, "x")])?,
        partitioned_batch(&[(5, 1, "x"), (6, 2, "y")])?,
    ];
    // The directories follow the order of the partition columns of the task.
    let task = partition_task(Arc::clone(&store), 4, &["b", "a"]);
    let staged = run_task(task, &schema, batches).await?;
    let files = list_files(store.as_ref()).await?;
    let name = |directory: &str| format!("table/{directory}/part-00004-{WRITE_ID}.c000.parquet");
    assert_eq!(
        files.iter().map(|x| x.0.clone()).collect::<Vec<_>>(),
        vec![
            name("b=x/a=1"),
            name("b=x/a=2"),
            name("b=y/a=1"),
            name("b=y/a=2"),
        ]
    );
    let mut rows = file_rows(&staged);
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (name("b=x/a=1"), files[0].1, 3),
            (name("b=x/a=2"), files[1].1, 1),
            (name("b=y/a=1"), files[2].1, 1),
            (name("b=y/a=2"), files[3].1, 1),
        ]
    );
    let file_schema = Arc::new(schema.project(&[0, 2])?);
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &name("b=x/a=1")).await?)?;
    assert_eq!(data.schema(), file_schema);
    assert_eq!(
        data,
        partitioned_batch(&[(1, 1, "x"), (4, 1, "x"), (5, 1, "x")])?.project(&[0, 2])?
    );
    Ok(())
}

#[tokio::test]
async fn test_partition_single_value_batch() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let batch = partitioned_batch(&[(1, 7, "x"), (2, 7, "x"), (3, 7, "x")])?;
    let task = partition_task(Arc::clone(&store), 0, &["a", "b"]);
    let staged = run_task(task, &schema, vec![batch.clone()]).await?;
    let name = format!("table/a=7/b=x/part-00000-{WRITE_ID}.c000.parquet");
    let files = list_files(store.as_ref()).await?;
    assert_eq!(file_rows(&staged), vec![(name.clone(), files[0].1, 3)]);
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
    assert_eq!(data, batch.project(&[0, 2])?);
    Ok(())
}

/// The partition values that the writer task puts in the directory names
/// are the values that the listing reads from the directory names.
#[tokio::test]
async fn test_partition_values_are_read_back_from_directories() -> Result<()> {
    let strings: ArrayRef = Arc::new(StringArray::from(vec![
        Some("a"),
        None,
        Some(""),
        Some("a/b"),
        Some("x=y"),
        Some("50%"),
        Some("sp ace"),
        Some("h\u{e9}llo"),
        Some("it's: {a}[b]^c\\d"),
        Some("a"),
    ]));
    let integers: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(0),
        None,
        Some(1),
        Some(-3),
        None,
        Some(0),
    ]));
    let mut cases: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)])),
        cast(
            &Int32Array::from(vec![Some(0), None, Some(19000), Some(-1)]),
            &DataType::Date32,
        )?,
        Arc::new(Float64Array::from(vec![
            Some(0.0),
            None,
            Some(1.5),
            Some(1.0e20),
            Some(f64::INFINITY),
        ])),
        cast(
            &Int64Array::from(vec![Some(-1_500_000), None, Some(0), Some(1_500_000)]),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
        )?,
        cast(
            &Int64Array::from(vec![Some(-1_500), None, Some(0), Some(1_500)]),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("+08:00".into())),
        )?,
        cast(
            &Int64Array::from(vec![Some(0), None, Some(36_775_038_194)]),
            &DataType::Time64(TimeUnit::Microsecond),
        )?,
        cast(
            &Int64Array::from(vec![Some(-305), None, Some(0), Some(150)]),
            &DataType::Decimal128(10, 2),
        )?,
        Arc::new(
            Decimal128Array::from(vec![Some(-305), None, Some(0), Some(150)])
                .with_precision_and_scale(38, -2)?,
        ),
        Arc::new(DurationNanosecondArray::from(vec![
            Some(-1_500),
            Some(-500),
            None,
            Some(0),
            Some(500),
            Some(123_456_789),
        ])),
        Arc::new(BinaryArray::from(vec![
            Some(b"a:b".as_slice()),
            None,
            Some(b"".as_slice()),
            Some("h\u{e9}llo".as_bytes()),
        ])),
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(b"a:b".as_slice()), None, Some(b"x=y".as_slice())].into_iter(),
            3,
        )?),
    ];
    for data_type in [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
    ] {
        cases.push(cast(&strings, &data_type)?);
    }
    for data_type in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        cases.push(cast(&integers, &data_type)?);
    }
    for values in cases {
        let data_type = values.data_type().clone();
        // The values of a dictionary are read as their value type.
        let (read_type, values_read) = match &data_type {
            DataType::Dictionary(_, value_type) => {
                (value_type.as_ref().clone(), cast(&values, value_type)?)
            }
            // Spark reads a BINARY partition directly from the directory text.
            DataType::Binary => (
                DataType::Binary,
                Arc::new(BinaryArray::from(vec![
                    Some(b"a%3Ab".as_slice()),
                    None,
                    None,
                    Some("héllo".as_bytes()),
                ])) as ArrayRef,
            ),
            _ => (data_type.clone(), Arc::clone(&values)),
        };
        let nulls = values.logical_nulls();
        let schema = Arc::new(Schema::new(vec![
            Field::new("p=1:2", data_type.clone(), true),
            Field::new("v", DataType::Int64, true),
        ]));
        let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..values.len() as i64));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values, v])?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let task = partition_task(Arc::clone(&store), 0, &["p=1:2"]);
        run_task(task, &schema, vec![batch.clone()]).await?;

        let state = SessionContext::new().state();
        let files: Vec<_> = pruned_partition_list(
            &state,
            store.as_ref(),
            &ListingTableUrl::parse("memory:///table/")?,
            &[],
            &[("p=1:2".to_string(), read_type.clone())],
        )
        .await?
        .try_collect()
        .await?;
        let mut actual = BTreeMap::new();
        for file in files {
            let data = read_bytes(store.as_ref(), file.object_meta.location.as_ref()).await?;
            let (_, data) = read_parquet(data)?;
            for id in data.column(0).as_primitive::<Int64Type>().values() {
                assert!(
                    actual
                        .insert(*id as usize, file.partition_values[0].clone())
                        .is_none()
                );
            }
        }
        let expected: BTreeMap<_, _> = (0..batch.num_rows())
            .map(|i| {
                let value = match nulls.as_ref().is_some_and(|x| x.is_null(i)) {
                    true => ScalarValue::try_new_null(&read_type)?,
                    false => {
                        let scalar = ScalarValue::try_from_array(&values_read, i)?;
                        let is_empty_str_or_bin =
                            scalar.try_as_str().flatten().is_some_and(str::is_empty)
                                || matches!(
                                    &scalar,
                                    ScalarValue::Binary(Some(b))
                                        | ScalarValue::LargeBinary(Some(b))
                                        | ScalarValue::BinaryView(Some(b))
                                        | ScalarValue::FixedSizeBinary(_, Some(b))
                                        if b.is_empty()
                                );
                        if is_empty_str_or_bin {
                            ScalarValue::try_new_null(&read_type)?
                        } else {
                            scalar
                        }
                    }
                };
                Ok((i, value))
            })
            .collect::<Result<_>>()?;
        assert_eq!(actual, expected, "{data_type}");
    }
    Ok(())
}

#[tokio::test]
async fn test_partition_null_is_in_default_partition() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int32, true),
        Field::new("q", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![
                Some(0),
                None,
                Some(1),
                None,
                None,
                Some(0),
            ])),
            Arc::new(StringArray::from(vec![
                Some("a"),
                Some(""),
                None,
                None,
                Some("a"),
                Some(""),
            ])),
            Arc::new(Int64Array::from_iter_values(0..6)),
        ],
    )?;
    let task = partition_task(Arc::clone(&store), 0, &["p", "q"]);
    run_task(task, &schema, vec![batch.clone(), batch]).await?;
    let mut rows = vec![];
    for (file, _) in list_files(store.as_ref()).await? {
        let (_, data) = read_parquet(read_bytes(store.as_ref(), &file).await?)?;
        assert_eq!(data.num_columns(), 1);
        let mut values = data.column(0).as_primitive::<Int64Type>().values().to_vec();
        values.sort();
        rows.push((file, values));
    }
    // Both missing values and empty strings map to `__HIVE_DEFAULT_PARTITION__`.
    let default = "__HIVE_DEFAULT_PARTITION__";
    let name = format!("part-00000-{WRITE_ID}.c000.parquet");
    assert_eq!(
        rows,
        vec![
            (format!("table/p=0/q={default}/{name}"), vec![5, 5]),
            (format!("table/p=0/q=a/{name}"), vec![0, 0]),
            (format!("table/p=1/q={default}/{name}"), vec![2, 2]),
            (
                format!("table/p={default}/q={default}/{name}"),
                vec![1, 1, 3, 3]
            ),
            (format!("table/p={default}/q=a/{name}"), vec![4, 4]),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_partition_open_file_limit() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let batches = vec![
        partitioned_batch(&[(1, 1, "x")])?,
        partitioned_batch(&[(2, 2, "x")])?,
        partitioned_batch(&[(3, 1, "x")])?,
        // The rows of `a=3` and `a=4` are sorted, since two directories are open.
        partitioned_batch(&[(4, 3, "x")])?,
        partitioned_batch(&[(5, 1, "x"), (8, 4, "x")])?,
        partitioned_batch(&[(6, 2, "x"), (7, 1, "x"), (9, 3, "x")])?,
    ];
    let mut task = partition_task(Arc::clone(&store), 0, &["a"]);
    task.max_open_files = 2;
    let staged = run_task(task, &schema, batches.clone()).await?;
    let files = list_files(store.as_ref()).await?;
    // No file is completed to make room for another one, so each directory has one file.
    let name = |a: i32| format!("table/a={a}/part-00000-{WRITE_ID}.c000.parquet");
    let mut rows = file_rows(&staged);
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (name(1), files[0].1, 4),
            (name(2), files[1].1, 2),
            (name(3), files[2].1, 2),
            (name(4), files[3].1, 1),
        ]
    );
    assert_eq!(files.len(), 4);
    let read = |name: String| {
        let store = Arc::clone(&store);
        async move {
            let (_, data) = read_parquet(read_bytes(store.as_ref(), &name).await?)?;
            let values = datafusion_common::cast::as_int64_array(data.column(0))?;
            Ok::<_, DataFusionError>(values.values().to_vec())
        }
    };
    assert_eq!(read(name(1)).await?, vec![1, 3, 5, 7]);
    assert_eq!(read(name(2)).await?, vec![2, 6]);
    assert_eq!(read(name(3)).await?, vec![4, 9]);
    assert_eq!(read(name(4)).await?, vec![8]);

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = partition_task(store, 0, &["a"]);
    task.max_open_files = 2;
    assert_eq!(
        run_task_for_metric(task, &schema, batches, "rows_sorted").await?,
        3
    );
    Ok(())
}

/// A batch with the partition column `p`, which has the given keys, and the column `v`,
/// which numbers the rows from the given value on.
fn keyed_batch(keys: &[Option<i64>], start: i64) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let p: Int64Array = keys.iter().copied().collect();
    let v = Int64Array::from_iter_values(start..start + keys.len() as i64);
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(p), Arc::new(v)],
    )?)
}

/// Batches of the given number of rows, with the keys that the function returns for the rows.
fn keyed_batches(
    rows: usize,
    batch_size: usize,
    key: impl Fn(i64) -> Option<i64>,
) -> Result<Vec<RecordBatch>> {
    (0..rows)
        .step_by(batch_size)
        .map(|start| {
            let end = (start + batch_size).min(rows);
            let keys: Vec<_> = (start..end).map(|i| key(i as i64)).collect();
            keyed_batch(&keys, start as i64)
        })
        .collect()
}

/// Checks that the store has one file for each key, in the directory of the key,
/// and that the files have the rows of the batches.
async fn check_one_file_per_key(store: &dyn ObjectStore, batches: &[RecordBatch]) -> Result<()> {
    let mut expected: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for batch in batches {
        let p = batch.column(0).as_primitive::<Int64Type>();
        let v = batch.column(1).as_primitive::<Int64Type>();
        for (p, v) in p.iter().zip(v.values()) {
            let directory = match p {
                Some(p) => format!("table/p={p}"),
                None => "table/p=__HIVE_DEFAULT_PARTITION__".to_string(),
            };
            expected.entry(directory).or_default().push(*v);
        }
    }
    let mut actual: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    let files = list_files(store).await?;
    let files: Vec<_> = files
        .into_iter()
        .filter(|(file, _)| !file.ends_with("_SUCCESS"))
        .collect();
    for (file, _) in &files {
        let (directory, _) = file
            .rsplit_once('/')
            .ok_or_else(|| internal_datafusion_err!("invalid file path: {file}"))?;
        let (_, data) = read_parquet(read_bytes(store, file).await?)?;
        assert_eq!(data.num_columns(), 1);
        let rows = actual.entry(directory.to_string()).or_default();
        rows.extend(data.column(0).as_primitive::<Int64Type>().values());
    }
    assert_eq!(files.len(), expected.len());
    for rows in actual.values_mut().chain(expected.values_mut()) {
        rows.sort();
    }
    assert!(actual == expected);
    Ok(())
}

#[tokio::test]
async fn test_partition_writes_one_file_per_key() -> Result<()> {
    // The keys of the rows in the order of the rows, the number of directories
    // that can be open, and the number of rows that are sorted.
    type Case = (&'static str, Box<dyn Fn(i64) -> Option<i64>>, usize, usize);
    let rows = 20_000;
    let cases: Vec<Case> = vec![
        // Every key has an open directory.
        (
            "fewer keys than the limit",
            Box::new(|i| Some(i * 7919 % 50)),
            100,
            0,
        ),
        (
            "as many keys as the limit",
            Box::new(|i| Some(i * 7919 % 100)),
            100,
            0,
        ),
        // The keys 0, 7919 % 1000, ... of the first rows have the open directories.
        (
            "more keys than the limit",
            Box::new(|i| Some(i * 7919 % 1000)),
            100,
            18_000,
        ),
        (
            "one open directory",
            Box::new(|i| Some(i * 7919 % 1000)),
            1,
            19_980,
        ),
        // A tenth of the rows has one of 990 other keys than the 9 keys of most rows.
        (
            "skewed keys",
            Box::new(|i| match i % 10 {
                0 => Some(10 + (i / 10) * 7919 % 990),
                _ => Some(i % 10),
            }),
            20,
            // The first rows of the other keys open 11 directories, which get 3 rows each.
            2_000 - 11 * 3,
        ),
        (
            "keys without a value",
            Box::new(|i| match i * 7919 % 300 {
                0..100 => None,
                key => Some(key),
            }),
            50,
            // The rows without a value have one of the 50 directories that are open.
            10_052,
        ),
    ];
    for (name, key, max_open_files, rows_sorted) in cases {
        let batches = keyed_batches(rows, 1024, key)?;
        let schema = batches[0].schema();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
        task.max_open_files = max_open_files;
        let sorted = run_task_for_metric(task, &schema, batches.clone(), "rows_sorted").await?;
        check_one_file_per_key(store.as_ref(), &batches).await?;
        assert_eq!(sorted, rows_sorted, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn test_partition_clustered_input_is_not_sorted() -> Result<()> {
    // The rows of each key are next to each other, also the rows without a key,
    // which are the last rows.
    let rows = 20_000;
    let batches = keyed_batches(rows, 1024, |i| Some(i / 20).filter(|x| *x < 990))?;
    let schema = batches[0].schema();
    let ordering = |columns: &[(&str, usize)]| {
        LexOrdering::new(columns.iter().map(|(name, index)| {
            PhysicalSortExpr::new(
                Arc::new(Column::new(name, *index)),
                SortOptions::new(false, false),
            )
        }))
    };
    for (ordering, rows_sorted) in [
        (ordering(&[("p", 0)]), 0),
        (ordering(&[("p", 0), ("v", 1)]), 0),
        // An ordering that does not start with the partition column
        // does not put the rows of a key next to each other.
        (ordering(&[("v", 1), ("p", 0)]), 19_980),
        (None, 19_980),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
        task.max_open_files = 1;
        task.ordering = ordering.clone();
        let sorted = run_task_for_metric(task, &schema, batches.clone(), "rows_sorted").await?;
        check_one_file_per_key(store.as_ref(), &batches).await?;
        assert_eq!(sorted, rows_sorted, "{ordering:?}");
    }
    Ok(())
}

#[tokio::test]
async fn test_partition_clustered_input_with_repeated_key() -> Result<()> {
    // The name of the default partition as a value and the missing value have
    // the same directory, and other values are between them in the order of the input.
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("a"),
                Some("a"),
                Some("b"),
                None,
            ])),
            Arc::new(Int64Array::from_iter_values(0..5)),
        ],
    )?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
    task.ordering = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new("p", 0)),
        SortOptions::new(false, false),
    )]);
    run_task(task, &schema, vec![batch]).await?;
    let mut rows = vec![];
    for (file, _) in list_files(store.as_ref()).await? {
        let (_, data) = read_parquet(read_bytes(store.as_ref(), &file).await?)?;
        let values = data.column(0).as_primitive::<Int64Type>().values().to_vec();
        rows.push((file, values));
    }
    // The second file of the directory does not replace the first file.
    let name = |directory: &str, counter: usize| {
        format!("table/p={directory}/part-00000-{WRITE_ID}.c{counter:03}.parquet")
    };
    assert_eq!(
        rows,
        vec![
            (name("__HIVE_DEFAULT_PARTITION__", 0), vec![0]),
            (name("__HIVE_DEFAULT_PARTITION__", 3), vec![4]),
            (name("a", 1), vec![1, 2]),
            (name("b", 2), vec![3]),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_partition_sorted_keys_keep_input_ordering() -> Result<()> {
    // The input is sorted by the column `v` in descending order, and the rows
    // of all keys but the first one are sorted by their key before they are written.
    let rows = 5_000_i64;
    let p: Int64Array = (0..rows).map(|i| Some(i * 31 % 40)).collect();
    let v: Int64Array = (0..rows).map(|i| Some(rows - i)).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(p), Arc::new(v)])?;
    let batches: Vec<_> = (0..5).map(|i| batch.slice(i * 1000, 1000)).collect();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
    task.max_open_files = 1;
    task.max_records_per_file = 50;
    task.ordering = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new("v", 1)),
        SortOptions::new(true, false),
    )]);
    task.write_sorting_columns = true;
    run_task(task, &schema, batches).await?;
    let files = list_files(store.as_ref()).await?;
    // Each directory has 125 rows in files of at most 50 rows.
    assert_eq!(files.len(), 40 * 3);
    let mut last: HashMap<String, i64> = HashMap::new();
    let mut total = 0;
    for (file, _) in files {
        let (directory, _) = file
            .rsplit_once('/')
            .ok_or_else(|| internal_datafusion_err!("invalid file path: {file}"))?;
        let (metadata, data) = read_parquet(read_bytes(store.as_ref(), &file).await?)?;
        assert_eq!(
            metadata.row_group(0).sorting_columns(),
            Some(&vec![SortingColumn {
                column_idx: 0,
                descending: true,
                nulls_first: false,
            }])
        );
        // The files of a directory are listed in the order in which they were written.
        for v in data.column(0).as_primitive::<Int64Type>().values() {
            let last = last.entry(directory.to_string()).or_insert(i64::MAX);
            assert!(*v < *last, "{file}");
            *last = *v;
            total += 1;
        }
    }
    assert_eq!(total, rows);
    Ok(())
}

#[tokio::test]
#[ignore = "slow test"]
async fn test_partition_sorted_keys_use_temporary_files() -> Result<()> {
    // The rows that are sorted do not fit in the memory pool of the task.
    let rows = 400_000;
    let batches = keyed_batches(rows, 8192, |i| Some(i * 7919 % 2000))?;
    let schema = batches[0].schema();
    let size: usize = batches.iter().map(|x| x.get_array_memory_size()).sum();
    let limit = 2 * 1024 * 1024;
    assert!(size > 2 * limit);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(limit)))
        .build_arc()?;
    let config = SessionConfig::new()
        .with_sort_spill_reservation_bytes(64 * 1024)
        .with_sort_in_place_threshold_bytes(0);
    let context = TaskContext::default()
        .with_session_config(config)
        .with_runtime(Arc::clone(&runtime));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
    task.max_open_files = 10;
    task.context = Arc::new(context);
    let sorted = run_task_for_metric(task, &schema, batches.clone(), "rows_sorted").await?;
    assert_eq!(sorted, rows - 10 * 200);
    check_one_file_per_key(store.as_ref(), &batches).await?;
    assert_eq!(runtime.memory_pool.reserved(), 0);
    Ok(())
}

/// A memory pool without a limit that panics when memory is requested
/// from it after it has been told to fail.
#[derive(Debug, Default)]
struct FailingPool {
    inner: UnboundedMemoryPool,
    fails: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for FailingPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailingPool")
    }
}

impl FailingPool {
    fn check(&self, additional: usize) {
        if self.fails.load(Ordering::SeqCst) {
            // The index is out of bounds, which panics.
            let values: [u8; 0] = [];
            std::hint::black_box(values[std::hint::black_box(additional)]);
        }
    }
}

impl MemoryPool for FailingPool {
    fn name(&self) -> &str {
        "FailingPool"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.check(additional);
        self.inner.grow(reservation, additional)
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.check(additional);
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

/// The batches as the input of a writer task, followed by the given end of the input.
fn test_stream_with_end(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    end: impl Stream<Item = Result<RecordBatch>> + Send + 'static,
) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(schema),
        futures::stream::iter(batches.into_iter().map(Ok)).chain(end),
    ))
}

/// A task that sorts the rows of all keys of [`sorted_key_batches`] but the first ten,
/// with the memory pool for the sort.
fn sorted_key_task(
    store: Arc<dyn ObjectStore>,
    pool: Arc<dyn MemoryPool>,
) -> Result<ParquetWriteTask> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .build_arc()?;
    let mut task = partition_task(store, 0, &["p"]);
    task.max_open_files = 10;
    task.context = Arc::new(TaskContext::default().with_runtime(runtime));
    Ok(task)
}

fn sorted_key_batches() -> Result<Vec<RecordBatch>> {
    keyed_batches(40_000, 1000, |i| Some(i * 7919 % 2000))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_partition_sort_panic_fails_the_task() -> Result<()> {
    let tasks = alive_tasks();
    let batches = sorted_key_batches()?;
    let schema = batches[0].schema();
    // The sort panics when it asks for memory after the task has read its input,
    // which the sort does to return its rows.
    let pool = Arc::new(FailingPool::default());
    let end = {
        let pool = Arc::clone(&pool);
        futures::stream::poll_fn(move |_| {
            pool.fails.store(true, Ordering::SeqCst);
            std::task::Poll::Ready(None)
        })
    };
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let task = sorted_key_task(Arc::clone(&store), pool.clone())?;
    let input = test_stream_with_end(&schema, batches, end);
    let mut stream = Box::pin(write_stream(task, input));
    // The task does not report the files of the other keys as the result of the write.
    let result = stream.next().await;
    assert!(
        matches!(&result, Some(Err(e)) if e.to_string().contains("panic")),
        "{result:?}"
    );
    assert!(stream.next().await.is_none());
    drop(stream);
    wait_for_tasks(tasks).await?;
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_partition_sort_error_fails_the_task() -> Result<()> {
    let tasks = alive_tasks();
    let batches = sorted_key_batches()?;
    let schema = batches[0].schema();
    let size: usize = batches.iter().map(|x| x.get_array_memory_size()).sum();
    // The rows that are sorted do not fit in the memory pool,
    // and the sort cannot write them to temporary files.
    let limit = 64 * 1024;
    assert!(size > 2 * limit);
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = sorted_key_task(Arc::clone(&store), Arc::clone(&pool))?;
    task.context = Arc::new(TaskContext::default().with_runtime(runtime));
    let mut stream = Box::pin(write_stream(task, test_stream(&schema, batches)));
    let result = stream.next().await;
    assert!(
        matches!(&result, Some(Err(e)) if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_))),
        "{result:?}"
    );
    assert!(stream.next().await.is_none());
    drop(stream);
    wait_for_tasks(tasks).await?;
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_partition_input_error_with_sorted_keys_leaves_no_file() -> Result<()> {
    let tasks = alive_tasks();
    let batches = sorted_key_batches()?;
    let schema = batches[0].schema();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let task = sorted_key_task(Arc::clone(&store), Arc::clone(&pool))?;
    let end = futures::stream::once(async { Err(internal_datafusion_err!("input failure")) });
    let input = test_stream_with_end(&schema, batches, end);
    let mut stream = Box::pin(write_stream(task, input));
    let result = stream.next().await;
    assert!(
        matches!(&result, Some(Err(e)) if e.to_string().contains("input failure")),
        "{result:?}"
    );
    assert!(stream.next().await.is_none());
    drop(stream);
    wait_for_tasks(tasks).await?;
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_partition_canceled_task_with_sorted_keys_leaves_no_file() -> Result<()> {
    let tasks = alive_tasks();
    let batches = sorted_key_batches()?;
    let schema = batches[0].schema();

    // The task is canceled while it reads its input, with rows in the sort.
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let task = sorted_key_task(Arc::clone(&store), Arc::clone(&pool))?;
    let input = test_stream_with_end(&schema, batches.clone(), futures::stream::pending());
    let mut stream = Box::pin(write_stream(task, input));
    let write = tokio::spawn(async move { stream.next().await });
    for _ in 0..6000 {
        if pool.reserved() > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(pool.reserved() > 0);
    write.abort();
    assert!(write.await.is_err_and(|e| e.is_cancelled()));
    wait_for_tasks(tasks).await?;
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    assert_eq!(pool.reserved(), 0);

    // The task is canceled while it writes the sorted rows, with staged files
    // and with a file whose completion waits for the object store.
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let store = FaultStore::new();
    let gate = store.hold_at("PART", "p=1000/");
    let mut task = sorted_key_task(Arc::clone(&store) as _, Arc::clone(&pool))?;
    task.publisher = store.publisher(Mode::Multipart);
    let mut stream = Box::pin(write_stream(task, test_stream(&schema, batches)));
    tokio::select! {
        _ = stream.next() => return Err(internal_datafusion_err!("the write must wait")),
        _ = gate.wait_for(1) => {}
    }
    // The files of the ten open directories and of some sorted keys are staged.
    let staged = store.open_uploads().len();
    assert!(staged > 10, "{staged}");
    drop(stream);
    gate.open();
    wait_for_tasks(tasks).await?;
    store.wait_for(&[]).await?;
    assert_eq!(store.count("COMPLETE"), 0);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_partition_failed_file_fails_the_task() -> Result<()> {
    let tasks = alive_tasks();
    // The file of one directory fails when it is completed, which happens while
    // the task writes to other directories. The directory is one that is open
    // while the input is read, one whose rows are sorted, or one of a clustered input.
    let clustered = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new("p", 0)),
        SortOptions::new(false, false),
    )]);
    type Key = fn(i64) -> Option<i64>;
    let shuffled: Key = |i| Some(i * 7919 % 2000);
    let sorted: Key = |i| Some(i / 20);
    for (key, ordering, directory) in [
        (shuffled, None, "p=0/"),
        (shuffled, None, "p=1000/"),
        (sorted, clustered, "p=1000/"),
    ] {
        let batches = keyed_batches(40_000, 1000, key)?;
        let schema = batches[0].schema();
        let store = FaultStore::new();
        store.fail_at("PART", directory);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut task = sorted_key_task(Arc::clone(&store) as _, Arc::clone(&pool))?;
        task.publisher = store.publisher(Mode::Multipart);
        task.ordering = ordering;
        let mut stream = Box::pin(write_stream(task, test_stream(&schema, batches)));
        let result = stream.next().await;
        assert!(
            matches!(&result, Some(Err(e)) if e.to_string().contains("PART failure")),
            "{directory}: {result:?}"
        );
        assert!(stream.next().await.is_none());
        drop(stream);
        wait_for_tasks(tasks).await?;
        store.wait_for(&[]).await?;
        assert_eq!(store.count("COMPLETE"), 0);
        assert_eq!(pool.reserved(), 0);
    }
    Ok(())
}

struct WriteExecBuilder {
    input: Arc<dyn ExecutionPlan>,
    partition_columns: Vec<String>,
    options: TableParquetOptions,
    file_suffix: &'static str,
    ordering: Option<LexOrdering>,
    write_sorting_columns: bool,
    max_open_files: NonZeroUsize,
}

impl WriteExecBuilder {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            input,
            partition_columns: vec![],
            options: TableParquetOptions::default(),
            file_suffix: ".parquet",
            ordering: None,
            write_sorting_columns: false,
            max_open_files: NonZeroUsize::MIN,
        }
    }

    fn partition_columns(mut self, columns: &[&str]) -> Self {
        self.partition_columns = columns.iter().map(|c| (*c).to_string()).collect();
        self
    }

    fn options(mut self, options: TableParquetOptions) -> Self {
        self.options = options;
        self
    }

    fn file_suffix(mut self, suffix: &'static str) -> Self {
        self.file_suffix = suffix;
        self
    }

    fn ordering(mut self, ordering: Option<LexOrdering>, write_sorting_columns: bool) -> Self {
        self.ordering = ordering;
        self.write_sorting_columns = write_sorting_columns;
        self
    }

    fn max_open_files(mut self, max_open_files: NonZeroUsize) -> Self {
        self.max_open_files = max_open_files;
        self
    }

    fn build(self) -> Result<ParquetWriteExec> {
        ParquetWriteExec::try_new(
            self.input,
            ObjectStoreUrl::parse("memory://")?,
            Path::from("table"),
            WRITE_ID,
            self.partition_columns,
            self.options,
            self.file_suffix.to_string(),
            self.ordering,
            self.write_sorting_columns,
            self.max_open_files,
        )
    }
}

/// Returns the plan that writes the input with the partition column `p`,
/// with its rows distributed by the column unless the partitions of the input are kept.
fn partitioned_write_plan(
    input: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
    keeps_input_partitions: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input: Arc<dyn ExecutionPlan> = if keeps_input_partitions {
        input
    } else {
        let keys: Vec<Arc<dyn PhysicalExpr>> =
            vec![Arc::new(Column::new("p", input.schema().index_of("p")?))];
        Arc::new(KeyDistributionExec::new(input, keys, target_partitions))
    };
    let max_open = NonZeroUsize::new(100).ok_or_else(|| internal_datafusion_err!("zero"))?;
    let writer = WriteExecBuilder::new(input)
        .partition_columns(&["p"])
        .max_open_files(max_open)
        .build()?;
    let mut config = ConfigOptions::default();
    config.execution.target_partitions = target_partitions;
    let plan = EnsureRequirements::new().optimize(commit_exec(Arc::new(writer))?, &config)?;
    check_plan_tree_sanity(&plan, &config.optimizer)?;
    Ok(plan)
}

/// Returns the input of the writer in the plan.
fn writer_input(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plan = plan;
    loop {
        if let Some(writer) = plan.downcast_ref::<ParquetWriteExec>() {
            return Ok(Arc::clone(writer.input()));
        }
        match plan.children().as_slice() {
            [child] => plan = child,
            _ => return Err(internal_datafusion_err!("missing writer in the plan")),
        }
    }
}

#[test]
fn test_write_plan_keeps_distribution_by_partition_columns() -> Result<()> {
    let schema = keyed_batch(&[], 0)?.schema();
    let source = |partitions: usize| -> Result<Arc<dyn ExecutionPlan>> {
        let partitions = vec![vec![]; partitions];
        Ok(MemorySourceConfig::try_new_exec(
            &partitions,
            Arc::clone(&schema),
            None,
        )?)
    };
    // The writer does not repartition its input, and the optimizer adds
    // no other repartition between the writer and the distribution.
    for partitions in [1, 4, 32] {
        let input = writer_input(&partitioned_write_plan(source(partitions)?, 8, false)?)?;
        assert!(input.is::<KeyDistributionExec>());
        assert_eq!(input.output_partitioning().partition_count(), 8);
        let input = writer_input(&partitioned_write_plan(source(partitions)?, 8, true)?)?;
        assert!(input.is::<DataSourceExec>());
    }
    // A write without partition columns keeps the partitions of its input.
    let writer = write_exec(&[vec![], vec![], vec![]], &schema, None, false)?;
    let mut config = ConfigOptions::default();
    config.execution.target_partitions = 8;
    let plan = EnsureRequirements::new().optimize(commit_exec(Arc::new(writer))?, &config)?;
    assert!(writer_input(&plan)?.is::<DataSourceExec>());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_write_plan_writes_one_file_per_key() -> Result<()> {
    let rows = 40_000;
    let batches = keyed_batches(rows, 1000, |i| match i * 7919 % 1001 {
        1000 => None,
        key => Some(key),
    })?;
    let schema = batches[0].schema();
    for partitions in [1, 4, 32] {
        let (ctx, store) = memory_context()?;
        // Every input partition has rows of every key.
        let mut input = vec![vec![]; partitions];
        for (i, batch) in batches.iter().enumerate() {
            input[i % partitions].push(batch.clone());
        }
        let source = MemorySourceConfig::try_new_exec(&input, Arc::clone(&schema), None)?;
        let plan = partitioned_write_plan(source, 8, false)?;
        let output = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(count_value(&output)?, vec![rows as u64]);
        check_one_file_per_key(store.as_ref(), &batches).await?;
    }

    // The rows of a key are divided among the partitions that are kept.
    let (ctx, store) = memory_context()?;
    let source = MemorySourceConfig::try_new_exec(
        std::slice::from_ref(&batches),
        Arc::clone(&schema),
        None,
    )?;
    let explicit = Arc::new(ExplicitRepartitionExec::new(
        source,
        Partitioning::RoundRobinBatch(3),
    ));
    let plan = partitioned_write_plan(explicit, 8, true)?;
    collect(plan, ctx.task_ctx()).await?;
    let files = list_files(store.as_ref()).await?;
    assert_eq!(files.len() - 1, 3 * 1001);
    Ok(())
}

#[tokio::test]
async fn test_partition_row_limit_starts_new_file() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let mut task = partition_task(Arc::clone(&store), 0, &["a"]);
    task.max_records_per_file = 2;
    task.options.global.max_row_group_size = 2;
    let batches = vec![
        partitioned_batch(&[(1, 1, "x"), (2, 1, "x"), (3, 2, "x")])?,
        partitioned_batch(&[(4, 1, "x"), (5, 2, "x")])?,
    ];
    run_task(task, &schema, batches).await?;
    let files = list_files(store.as_ref()).await?;
    assert_eq!(
        files.iter().map(|x| x.0.clone()).collect::<Vec<_>>(),
        vec![
            format!("table/a=1/part-00000-{WRITE_ID}.c000.parquet"),
            format!("table/a=1/part-00000-{WRITE_ID}.c001.parquet"),
            format!("table/a=2/part-00000-{WRITE_ID}.c000.parquet"),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_partition_empty_input_writes_no_file() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let task = partition_task(Arc::clone(&store), 0, &["a"]);
    let staged = run_task(task, &schema, vec![partitioned_batch(&[])?]).await?;
    assert_eq!(file_rows(&staged), vec![]);
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    Ok(())
}

#[tokio::test]
async fn test_partition_column_missing() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let task = partition_task(Arc::clone(&store), 0, &["missing"]);
    let result = run_task(task, &schema, vec![]).await;
    assert!(
        matches!(&result, Err(e) if e.to_string().contains("partition column missing does not exist")),
        "{result:?}"
    );
    Ok(())
}

#[tokio::test]
async fn test_partition_sorting_columns() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(Arc::new(Column::new("a", 1))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("w", 2))),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    let mut task = partition_task(Arc::clone(&store), 0, &["a"]);
    task.ordering = Some(ordering);
    task.write_sorting_columns = true;
    run_task(task, &schema, vec![partitioned_batch(&[(1, 1, "x")])?]).await?;
    let files = list_files(store.as_ref()).await?;
    let (metadata, _) = read_parquet(read_bytes(store.as_ref(), &files[0].0).await?)?;
    // The partition column is not in the file,
    // and the index of the other column is the index in the file.
    assert_eq!(
        metadata.row_group(0).sorting_columns(),
        Some(&vec![SortingColumn {
            column_idx: 1,
            descending: false,
            nulls_first: true,
        }])
    );
    Ok(())
}

#[test]
fn test_sorting_columns_use_leaf_indices_and_truncate_prefix() -> Result<()> {
    use datafusion::datasource::physical_plan::parquet::metadata::ordering_from_parquet_metadata;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::BinaryExpr;

    use crate::formats::parquet::writer::sorting::lex_ordering_to_sorting_columns;

    // Schema:
    //   0: p (Int32, partition column — removed from writer_schema)
    //   1: s (Struct<a: Int32, d: Int32>, 2 Parquet leaves: 0, 1)
    //   2: m (Map<Int32, Int32>, 2 Parquet leaves: 2, 3)
    //   3: single (Struct<d: Int32>, 1 Parquet leaf: 4, leaf name "d")
    //   4: d (Int64, Parquet leaf 5)
    //   5: x (Int64, Parquet leaf 6)
    let map_entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Int32, true),
            ]
            .into(),
        ),
        false,
    );
    let file_fields = vec![
        Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("d", DataType::Int32, true),
                ]
                .into(),
            ),
            true,
        ),
        Field::new("m", DataType::Map(Arc::new(map_entries), false), true),
        Field::new(
            "single",
            DataType::Struct(vec![Field::new("d", DataType::Int32, true)].into()),
            true,
        ),
        Field::new("d", DataType::Int64, true),
        Field::new("x", DataType::Int64, true),
    ];
    let mut input_fields = vec![Field::new("p", DataType::Int32, true)];
    input_fields.extend(file_fields.clone());
    let input_schema = Schema::new(input_fields);
    let writer_schema = Arc::new(Schema::new(file_fields));

    // Partition column `p` is skipped when clustered; `x` resolves to Parquet leaf 6 (not top-level index 4!).
    let ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(Arc::new(Column::new("p", 0))),
        PhysicalSortExpr::new(Arc::new(Column::new("x", 5)), SortOptions::new(true, false)),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    assert_eq!(
        lex_ordering_to_sorting_columns(&ordering, &input_schema, &writer_schema, false)?,
        vec![]
    );
    let sorting = lex_ordering_to_sorting_columns(&ordering, &input_schema, &writer_schema, true)?;
    assert_eq!(
        sorting,
        vec![SortingColumn {
            column_idx: 6,
            descending: true,
            nulls_first: false,
        }]
    );

    // Verify round-trip through `ArrowWriter` + `ordering_from_parquet_metadata` resolves `x`, not `d`!
    let props = WriterProperties::builder()
        .set_sorting_columns(Some(sorting))
        .build();
    let batch = RecordBatch::try_new(
        Arc::clone(&writer_schema),
        writer_schema
            .fields()
            .iter()
            .map(|f| new_null_array(f.data_type(), 2))
            .collect(),
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, Arc::clone(&writer_schema), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    let metadata = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?
        .metadata()
        .clone();
    let recovered = ordering_from_parquet_metadata(&metadata, &writer_schema)?
        .ok_or_else(|| internal_datafusion_err!("missing recovered ordering"))?;
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].expr.to_string(), "x@4");

    // Nested columns (`s`, `single`) cannot be represented as Parquet leaf sorting columns,
    // and secondary sort keys after an unrepresentable key must NOT be promoted to primary!
    for bad_first in [
        PhysicalSortExpr::new_default(Arc::new(Column::new("s", 1))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("single", 3))),
    ] {
        let ordering = LexOrdering::new([
            bad_first,
            PhysicalSortExpr::new_default(Arc::new(Column::new("d", 4))),
        ])
        .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        assert_eq!(
            lex_ordering_to_sorting_columns(&ordering, &input_schema, &writer_schema, true)?,
            vec![]
        );
    }

    // Valid prefix before a nested column, computed expression, or unclustered partition column is preserved.
    let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("d", 4)),
        Operator::Plus,
        Arc::new(Column::new("x", 5)),
    ));
    let ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(Arc::new(Column::new("d", 4))),
        PhysicalSortExpr::new_default(expr),
        PhysicalSortExpr::new_default(Arc::new(Column::new("x", 5))),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    assert_eq!(
        lex_ordering_to_sorting_columns(&ordering, &input_schema, &writer_schema, true)?,
        vec![SortingColumn {
            column_idx: 5,
            descending: false,
            nulls_first: true,
        }]
    );
    let prefix = LexOrdering::new([
        PhysicalSortExpr::new_default(Arc::new(Column::new("d", 4))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("p", 0))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("x", 5))),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    let actual = lex_ordering_to_sorting_columns(&prefix, &input_schema, &writer_schema, false)?;
    assert_eq!(
        actual,
        vec![SortingColumn {
            column_idx: 5,
            descending: false,
            nulls_first: true,
        }]
    );
    Ok(())
}

fn write_exec(
    partitions: &[Vec<RecordBatch>],
    schema: &SchemaRef,
    ordering: Option<LexOrdering>,
    write_sorting_columns: bool,
) -> Result<ParquetWriteExec> {
    let input = MemorySourceConfig::try_new_exec(partitions, Arc::clone(schema), None)?;
    WriteExecBuilder::new(input)
        .file_suffix(".zstd.parquet")
        .ordering(ordering, write_sorting_columns)
        .build()
}

fn commit_exec(writer: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(FileWriteCommitExec::new(
        Arc::new(CoalescePartitionsExec::new(writer)),
        ObjectStoreUrl::parse("memory://")?,
        Path::from("table"),
        WRITE_ID,
    )))
}

fn memory_context() -> Result<(SessionContext, Arc<dyn ObjectStore>)> {
    let ctx = SessionContext::new_with_config(SessionConfig::new());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    ctx.register_object_store(
        ObjectStoreUrl::parse("memory://")?.as_ref(),
        Arc::clone(&store),
    );
    Ok((ctx, store))
}

fn count_value(batches: &[RecordBatch]) -> Result<Vec<u64>> {
    let mut values = vec![];
    for batch in batches {
        let count = datafusion_common::cast::as_uint64_array(batch.column(0))?;
        values.extend(count.values().iter().copied());
    }
    Ok(values)
}

#[tokio::test]
#[expect(deprecated)]
async fn test_write_and_commit_plan() -> Result<()> {
    let (ctx, store) = memory_context()?;
    let schema = int_schema();
    let partitions = vec![
        vec![int_batch(&schema, 0..5)?],
        vec![],
        vec![int_batch(&schema, 5..7)?, int_batch(&schema, 7..12)?],
    ];
    let writer = Arc::new(write_exec(&partitions, &schema, None, false)?);
    assert_eq!(
        writer.properties().output_partitioning().partition_count(),
        3
    );
    assert_eq!(writer.schema(), writer_output_schema());
    assert_eq!(writer.benefits_from_input_partitioning(), vec![false]);
    assert_eq!(writer.required_input_ordering(), vec![None]);
    assert!(matches!(
        writer.required_input_distribution().as_slice(),
        [Distribution::UnspecifiedDistribution]
    ));

    let plan = commit_exec(writer.clone())?;
    assert!(matches!(
        plan.required_input_distribution().as_slice(),
        [Distribution::SinglePartition]
    ));
    assert_eq!(plan.output_partitioning().partition_count(), 1);
    let output = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    assert_eq!(output[0].schema().field(0).name(), "count");
    assert_eq!(count_value(&output)?, vec![12]);

    let files = list_files(store.as_ref()).await?;
    assert_eq!(
        files,
        vec![
            ("table/_SUCCESS".to_string(), 0),
            (file_name(0, 0, ".zstd.parquet"), files[1].1),
            (file_name(2, 0, ".zstd.parquet"), files[2].1),
        ]
    );
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &files[2].0).await?)?;
    assert_eq!(data, int_batch(&schema, 5..12)?);

    let metrics = writer
        .metrics()
        .ok_or_else(|| internal_datafusion_err!("missing metrics"))?;
    assert_eq!(
        metrics.sum_by_name("rows_written").map(|x| x.as_usize()),
        Some(12)
    );
    assert_eq!(
        metrics.sum_by_name("files_written").map(|x| x.as_usize()),
        Some(2)
    );

    assert!(plan.execute(1, ctx.task_ctx()).is_err());
    Ok(())
}

#[tokio::test]
async fn test_write_and_commit_plan_with_empty_input() -> Result<()> {
    let (ctx, store) = memory_context()?;
    let schema = int_schema();
    let writer = Arc::new(write_exec(&[vec![], vec![]], &schema, None, false)?);
    let output = collect(commit_exec(writer)?, ctx.task_ctx()).await?;
    assert_eq!(count_value(&output)?, vec![0]);
    let files = list_files(store.as_ref()).await?;
    assert_eq!(
        files.iter().map(|x| x.0.clone()).collect::<Vec<_>>(),
        vec![
            "table/_SUCCESS".to_string(),
            file_name(0, 0, ".zstd.parquet")
        ]
    );
    let (_, data) = read_parquet(read_bytes(store.as_ref(), &files[1].0).await?)?;
    assert_eq!(data.num_rows(), 0);
    assert_eq!(data.schema().fields(), schema.fields());
    Ok(())
}

/// A session with an object store that fails and holds requests, and with
/// the multipart upload interface of the object store if the files are
/// published with multipart uploads.
fn fault_context(
    mode: Mode,
    runtime: RuntimeEnvBuilder,
) -> Result<(SessionContext, Arc<FaultStore>)> {
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;

    let store = FaultStore::new();
    let mut config = SessionConfig::new();
    if mode == Mode::Multipart {
        let multipart = Arc::clone(&store);
        config = config.with_extension(Arc::new(MultipartStoreProvider::new(move |_| {
            Ok(Some(Arc::clone(&multipart) as _))
        })));
    }
    let ctx = SessionContext::new_with_config_rt(config, runtime.build_arc()?);
    ctx.register_object_store(
        ObjectStoreUrl::parse("memory://")?.as_ref(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    Ok((ctx, store))
}

#[tokio::test]
async fn test_write_and_commit_plan_stages_and_publishes_files() -> Result<()> {
    for mode in Mode::ALL {
        let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
        let schema = int_schema();
        let partitions = vec![
            vec![int_batch(&schema, 0..5)?],
            vec![int_batch(&schema, 5..12)?],
        ];
        let writer = Arc::new(write_exec(&partitions, &schema, None, false)?);
        // Nothing is visible when the writer tasks have ended.
        let gate = store.hold(mode.publish_request());
        let plan = commit_exec(writer)?;
        let commit = tokio::spawn(collect(plan, ctx.task_ctx()));
        gate.wait_for(2).await;
        let staged = match mode {
            Mode::Rename => vec!["table/_staged-*", "table/_staged-*"],
            Mode::Multipart => vec![],
        };
        assert_eq!(store.objects().await?, staged, "{mode:?}");
        gate.open();
        let output = commit
            .await
            .map_err(|e| internal_datafusion_err!("{e}"))??;
        assert_eq!(count_value(&output)?, vec![12]);
        let files = [
            "table/_SUCCESS".to_string(),
            file_name(0, 0, ".zstd.parquet"),
            file_name(1, 0, ".zstd.parquet"),
        ];
        assert_eq!(store.objects().await?, files, "{mode:?}");
        assert_eq!(store.open_uploads(), Vec::<String>::new());
        let (_, data) = read_parquet(read_bytes(store.inner().as_ref(), &files[2]).await?)?;
        assert_eq!(data, int_batch(&schema, 5..12)?);

        // A small file takes three requests with a multipart upload,
        // and the requests of a direct write and the rename otherwise.
        let requests: Vec<_> = store
            .requests()
            .into_iter()
            .filter(|x| x.contains("c000") && x.contains("part-00000"))
            .map(|x| x.split(' ').next().unwrap_or_default().to_string())
            .collect();
        let expected = match mode {
            Mode::Rename => vec!["RENAME"],
            Mode::Multipart => vec!["CREATE", "PART", "COMPLETE"],
        };
        assert_eq!(requests, expected, "{mode:?}");
        if mode == Mode::Rename {
            assert_eq!(store.count("PUT"), 3);
            assert_eq!(store.count("PUT_MULTIPART"), 0);
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_failed_writer_leaves_the_table_as_it_was() -> Result<()> {
    for mode in Mode::ALL {
        let runtime =
            RuntimeEnvBuilder::new().with_memory_pool(Arc::new(GreedyMemoryPool::new(16)));
        let (ctx, store) = fault_context(mode, runtime)?;
        let schema = int_schema();
        let old = ["table/_SUCCESS", "table/old.parquet"];
        for file in old {
            store.inner().put(&Path::from(file), "old".into()).await?;
        }
        // The second writer task fails, and the first one has no rows.
        let partitions = vec![vec![], vec![int_batch(&schema, 0..1000)?]];
        let writer = Arc::new(write_exec(&partitions, &schema, None, false)?);
        let commit = FileWriteCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            ObjectStoreUrl::parse("memory://")?,
            Path::from("table"),
            WRITE_ID,
        )
        .with_overwrite(true);
        let result = collect(Arc::new(commit), ctx.task_ctx()).await;
        assert!(matches!(
            result.map_err(|e| e.find_root().strip_backtrace()),
            Err(e) if e.contains("Resources exhausted")
        ));
        // The table has its old content and its `_SUCCESS` file, and the write
        // leaves nothing that it has staged.
        store.wait_for(&old).await?;
        assert_eq!(store.count(mode.publish_request()), 0);
        assert_eq!(store.count("LIST"), 0);
    }
    Ok(())
}

/// A write that is canceled while its files are published is reported as
/// canceled to its caller, and it is committed nevertheless.
#[tokio::test]
async fn test_write_that_is_canceled_while_it_publishes_is_committed() -> Result<()> {
    for mode in Mode::ALL {
        let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
        let schema = int_schema();
        let partitions = vec![
            vec![int_batch(&schema, 0..5)?],
            vec![int_batch(&schema, 5..12)?],
        ];
        let writer = Arc::new(write_exec(&partitions, &schema, None, false)?);
        let gate = store.hold(mode.publish_request());
        let commit = tokio::spawn(collect(commit_exec(writer)?, ctx.task_ctx()));
        // Both files are being published.
        gate.wait_for(2).await;
        let staged = match mode {
            Mode::Rename => vec!["table/_staged-*"; 2],
            Mode::Multipart => vec![],
        };
        assert_eq!(store.objects().await?, staged, "{mode:?}");
        commit.abort();
        assert!(matches!(commit.await, Err(e) if e.is_cancelled()));
        gate.open();
        let (first, second) = (
            file_name(0, 0, ".zstd.parquet"),
            file_name(1, 0, ".zstd.parquet"),
        );
        store
            .wait_for(&["table/_SUCCESS", first.as_str(), second.as_str()])
            .await?;
        let (_, data) = read_parquet(read_bytes(store.inner().as_ref(), &second).await?)?;
        assert_eq!(data, int_batch(&schema, 5..12)?);
    }
    Ok(())
}

/// The input of a writer task, which has one batch and which ends or not.
#[derive(Debug)]
struct TestInput {
    schema: SchemaRef,
    batch: RecordBatch,
    ends: bool,
}

impl datafusion::physical_plan::streaming::PartitionStream for TestInput {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        if self.ends {
            test_stream(&self.schema, vec![self.batch.clone()])
        } else {
            task_input(&self.schema, vec![self.batch.clone()], false)
        }
    }
}

fn multi_stream_commit_plan(
    schema: &SchemaRef,
    completed: usize,
    tail: Arc<dyn datafusion::physical_plan::streaming::PartitionStream>,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};

    let mut inputs: Vec<Arc<dyn PartitionStream>> = Vec::with_capacity(completed + 1);
    for i in 0..completed {
        let start = (i * 5) as i64;
        inputs.push(Arc::new(TestInput {
            schema: Arc::clone(schema),
            batch: int_batch(schema, start..start + 5)?,
            ends: true,
        }));
    }
    inputs.push(tail);
    let input = StreamingTableExec::try_new(Arc::clone(schema), inputs, None, [], false, None)?;
    let writer = WriteExecBuilder::new(Arc::new(input))
        .file_suffix(".zstd.parquet")
        .build()?;
    Ok(Arc::new(FileWriteCommitExec::new(
        Arc::new(CoalescePartitionsExec::new(Arc::new(writer))),
        ObjectStoreUrl::parse("memory://")?,
        Path::from("table"),
        WRITE_ID,
    )))
}

/// When several writer partitions finish and emit their staged files across
/// `CoalescePartitionsExec` (exceeding its internal channel buffer) while another
/// writer partition is still running, canceling the write stops the running writer
/// task and removes every staged file without leaking in-flight batches.
#[tokio::test]
async fn test_canceled_write_removes_the_files_of_all_writer_tasks() -> Result<()> {
    for mode in Mode::ALL {
        let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
        let schema = int_schema();
        // Five writer tasks finish and emit, while the sixth waits for its input.
        let tail = Arc::new(TestInput {
            schema: Arc::clone(&schema),
            batch: int_batch(&schema, 25..32)?,
            ends: false,
        });
        let plan = multi_stream_commit_plan(&schema, 5, tail)?;
        let commit = tokio::spawn(collect(plan, ctx.task_ctx()));
        wait_for_staged(&store, mode, 5).await?;
        assert!(!commit.is_finished());
        commit.abort();
        store.wait_for(&[]).await?;
        assert_eq!(store.open_uploads(), Vec::<String>::new());
        assert_eq!(store.count(mode.publish_request()), 0);
    }
    Ok(())
}

/// Reproduces the multi-thread race where `FileWriteCommitExec` drops/abandons
/// `in_process` BEFORE a sibling `ParquetWriteExec` task runs `TaskFiles::next_batch`:
/// the closed `InProcessWriteFiles` rejects `take_from_slots` without taking `state.staged`,
/// so `AbandonGuard::drop` aborts the late writer task's staged file and multipart upload.
#[tokio::test]
async fn test_late_writer_next_batch_after_commit_abandon_cleans_up_staged_files() -> Result<()> {
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};

    #[derive(Debug)]
    struct CaptureCtxStream {
        schema: SchemaRef,
        tx: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<Arc<TaskContext>>>>,
    }

    impl PartitionStream for CaptureCtxStream {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            if let Some(tx) = self
                .tx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                let _ = tx.send(ctx);
            }
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                futures::stream::pending(),
            ))
        }
    }

    for mode in Mode::ALL {
        let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
        let schema = int_schema();
        let writer = Arc::new(write_exec(
            &[vec![int_batch(&schema, 0..5)?]],
            &schema,
            None,
            false,
        )?);
        let out_schema = crate::listing::commit::writer_output_schema();
        let (ctx_tx, ctx_rx) = tokio::sync::oneshot::channel();
        let child = StreamingTableExec::try_new(
            Arc::clone(&out_schema),
            vec![Arc::new(CaptureCtxStream {
                schema: out_schema,
                tx: std::sync::Mutex::new(Some(ctx_tx)),
            })],
            None,
            [],
            false,
            None,
        )?;
        let commit_plan = FileWriteCommitExec::new(
            Arc::new(child),
            ObjectStoreUrl::parse("memory://")?,
            Path::from("table"),
            WRITE_ID,
        );
        let mut commit_stream = commit_plan.execute(0, ctx.task_ctx())?;
        let shared_writer_ctx = ctx_rx
            .await
            .map_err(|e| datafusion_common::internal_datafusion_err!("{e}"))?;
        assert!(futures::poll!(commit_stream.next()).is_pending());

        // Drop `commit_stream` BEFORE the sibling writer task calls `TaskFiles::next_batch()`.
        drop(commit_stream);

        let mut writer_stream = writer.execute(0, shared_writer_ctx)?;
        let item = writer_stream.next().await;
        assert!(
            matches!(item, Some(Err(ref e)) if e.to_string().contains("the write is canceled")),
            "unexpected writer item after commit abandon: {item:?}"
        );
        drop(writer_stream);

        store.wait_for(&[]).await?;
        assert_eq!(store.open_uploads(), Vec::<String>::new());
        assert_eq!(store.count(mode.publish_request()), 0);
    }
    Ok(())
}

/// An input partition that panics after sibling writer tasks have staged files
/// and emitted their output batches.
#[derive(Debug)]
struct PanickingInput {
    schema: SchemaRef,
    store: Arc<FaultStore>,
    mode: Mode,
    expected_staged: usize,
}

impl datafusion::physical_plan::streaming::PartitionStream for PanickingInput {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[expect(clippy::panic)]
    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let store = Arc::clone(&self.store);
        let mode = self.mode;
        let expected_staged = self.expected_staged;
        let panic = futures::stream::once(async move {
            let staged = wait_for_staged(&store, mode, expected_staged).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let result: Result<RecordBatch> = match staged {
                Ok(()) => std::panic::panic_any("input panic".to_string()),
                Err(e) => Err(e),
            };
            result
        });
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            panic,
        ))
    }
}

/// When several writer partitions finish and emit their staged files while another
/// writer partition panics, the panic fails the commit and all staged files
/// (including batches queued in `CoalescePartitionsExec`) are removed.
#[tokio::test]
async fn test_panic_of_a_writer_task_removes_the_files_of_all_writer_tasks() -> Result<()> {
    for mode in Mode::ALL {
        let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
        let schema = int_schema();
        let tail = Arc::new(PanickingInput {
            schema: Arc::clone(&schema),
            store: Arc::clone(&store),
            mode,
            expected_staged: 5,
        });
        let plan = multi_stream_commit_plan(&schema, 5, tail)?;
        let result = collect(plan, ctx.task_ctx()).await;
        assert!(
            matches!(
                result.as_ref().map_err(|e| e.find_root().strip_backtrace()),
                Err(e) if e.contains("a writer task of the write has panicked: input panic")
            ),
            "{result:?}"
        );
        store.wait_for(&[]).await?;
        assert_eq!(store.open_uploads(), Vec::<String>::new());
        assert_eq!(store.count(mode.publish_request()), 0);
    }
    Ok(())
}

/// An input partition of a partitioned write whose rows have one partition
/// key and never end. It counts the input partitions that are being read
/// and the batches that were read.
#[derive(Debug)]
struct EndlessInput {
    batch: RecordBatch,
    reading: Arc<AtomicUsize>,
    batches: Arc<AtomicUsize>,
}

impl datafusion::physical_plan::streaming::PartitionStream for EndlessInput {
    fn schema(&self) -> &SchemaRef {
        self.batch.schema_ref()
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        struct Reading(Arc<AtomicUsize>);

        impl Drop for Reading {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        self.reading.fetch_add(1, Ordering::SeqCst);
        let state = (
            Reading(Arc::clone(&self.reading)),
            self.batch.clone(),
            Arc::clone(&self.batches),
        );
        let batches = futures::stream::unfold(state, |(reading, batch, batches)| async move {
            tokio::task::yield_now().await;
            batches.fetch_add(1, Ordering::SeqCst);
            Some((Ok(batch.clone()), (reading, batch, batches)))
        });
        Box::pin(RecordBatchStreamAdapter::new(self.batch.schema(), batches))
    }
}

/// The rows of a partitioned write are distributed by keys among the writer
/// tasks by a plan that reads the input only as fast as the writer tasks read
/// their rows. When the write has failed or is canceled, the writer tasks
/// stop, also those that wait for rows or for the object store, the plan
/// stops reading the input with them, and the commit ends.
#[tokio::test]
async fn test_failed_or_canceled_write_stops_the_distribution_of_its_rows() -> Result<()> {
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};

    let tasks = alive_tasks();
    for mode in Mode::ALL {
        for fails in [true, false] {
            let case = format!("{mode:?} fails: {fails}");
            let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
            let request = small_file_request(mode);
            // The first file of the write fails, or no file is staged before the gate is opened.
            let gate = if fails {
                store.fail(request, 0);
                None
            } else {
                Some(store.hold(request))
            };
            let batch = keyed_batch(&vec![Some(0); 1000], 0)?;
            let schema = batch.schema();
            let reading = Arc::new(AtomicUsize::new(0));
            let batches = Arc::new(AtomicUsize::new(0));
            let inputs: Vec<Arc<dyn PartitionStream>> = (0..3)
                .map(|_| {
                    Arc::new(EndlessInput {
                        batch: batch.clone(),
                        reading: Arc::clone(&reading),
                        batches: Arc::clone(&batches),
                    }) as _
                })
                .collect();
            let source =
                StreamingTableExec::try_new(Arc::clone(&schema), inputs, None, [], false, None)?;
            // One of the four writer tasks has all rows, and the others wait for rows.
            let keys: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("p", 0))];
            let writer = WriteExecBuilder::new(Arc::new(KeyDistributionExec::new(
                Arc::new(source),
                keys,
                4,
            )))
            .partition_columns(&["p"])
            .build()?
            .with_max_records_per_file(1000);
            let commit = tokio::spawn(collect(commit_exec(Arc::new(writer))?, ctx.task_ctx()));
            match gate {
                None => {
                    let result = commit
                        .await
                        .map_err(|e| internal_datafusion_err!("{case} {e}"))?;
                    let message = format!("{request} failure");
                    assert!(
                        matches!(&result, Err(e) if e.to_string().contains(&message)),
                        "{case} {result:?}"
                    );
                }
                Some(gate) => {
                    gate.wait_for(1).await;
                    // The writer task waits for the object store, and the input
                    // is not read any longer when the rows for the task wait.
                    let mut read = usize::MAX;
                    for _ in 0..500 {
                        if read == batches.load(Ordering::SeqCst) {
                            break;
                        }
                        read = batches.load(Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                    assert_eq!(read, batches.load(Ordering::SeqCst), "{case}");
                    assert_eq!(reading.load(Ordering::SeqCst), 3, "{case}");
                    assert!(!commit.is_finished(), "{case}");
                    commit.abort();
                    assert!(matches!(commit.await, Err(e) if e.is_cancelled()), "{case}");
                    gate.open();
                }
            }
            wait_for_tasks(tasks).await?;
            assert_eq!(reading.load(Ordering::SeqCst), 0, "{case}");
            store.wait_for(&[]).await?;
            assert_eq!(store.count(mode.publish_request()), 0, "{case}");
        }
    }
    Ok(())
}

/// When writer tasks are retried, all attempts target the same file locations,
/// only the succeeding attempt is published, and on rename stores the retried
/// commit sweeps any unreported staged objects left by earlier attempts.
#[tokio::test]
async fn test_write_that_is_attempted_again_publishes_one_attempt() -> Result<()> {
    for mode in Mode::ALL {
        let (ctx, store) = fault_context(mode, RuntimeEnvBuilder::new())?;
        let schema = int_schema();
        let partitions = vec![
            vec![int_batch(&schema, 0..5)?],
            vec![int_batch(&schema, 5..12)?],
        ];
        let writer = Arc::new(write_exec(&partitions, &schema, None, false)?);
        let commit = FileWriteCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(Arc::clone(&writer) as _)),
            ObjectStoreUrl::parse("memory://")?,
            Path::from("table"),
            WRITE_ID,
        );

        // Simulate an earlier attempt (`attempt == 0`) whose writer tasks staged
        // their files before the attempt was abandoned without committing.
        let first_batches = collect(
            Arc::new(CoalescePartitionsExec::new(Arc::clone(&writer) as _)),
            task_context_with_extension(&ctx.task_ctx(), Arc::new(TaskAttemptNumber(0))),
        )
        .await?;
        let (first_outputs, first_files) = decode_writer_batches(&first_batches)?;
        assert_eq!(first_outputs.finish()?, (12, false));
        assert_eq!(first_files.len(), 2);
        let staged = match mode {
            Mode::Rename => vec!["table/_staged-*", "table/_staged-*"],
            Mode::Multipart => vec![],
        };
        assert_eq!(store.objects().await?, staged, "{mode:?}");

        // Run the retried attempt (`attempt == 1`) through `FileWriteCommitExec`.
        let retried_ctx =
            task_context_with_extension(&ctx.task_ctx(), Arc::new(TaskAttemptNumber(1)));
        let output = collect(Arc::new(commit), retried_ctx).await?;
        assert_eq!(count_value(&output)?, vec![12]);
        let files = vec![
            "table/_SUCCESS".to_string(),
            file_name(0, 0, ".zstd.parquet"),
            file_name(1, 0, ".zstd.parquet"),
        ];
        // On rename stores, `any_retried == true` sweeps the first attempt's
        // `_staged-*` objects while keeping the published files intact.
        assert_eq!(store.objects().await?, files, "{mode:?}");
        assert_eq!(store.count(mode.publish_request()), 2);
        if mode == Mode::Multipart {
            // Abort the simulated orphan uploads from the first attempt and verify
            // that aborting them does not touch the published files at the same paths.
            store
                .publisher(mode)
                .abort_all(&Path::from("table"), &WRITE_ID, &first_files)
                .await;
        }
        assert_eq!(store.objects().await?, files, "{mode:?}");
        assert_eq!(store.open_uploads(), Vec::<String>::new());
        let (_, data) = read_parquet(read_bytes(store.inner().as_ref(), &files[2]).await?)?;
        assert_eq!(data, int_batch(&schema, 5..12)?);
    }
    Ok(())
}

#[test]
fn test_write_plan_requires_input_ordering() -> Result<()> {
    let schema = int_schema();
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))])
        .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    let writer: Arc<dyn ExecutionPlan> = Arc::new(write_exec(
        &[vec![]],
        &schema,
        Some(ordering.clone()),
        true,
    )?);
    let required = vec![Some(ordering.into())];
    assert_eq!(writer.required_input_ordering(), required);
    assert!(writer.properties().output_ordering().is_none());
    assert_eq!(writer.maintains_input_order(), vec![false]);

    // The properties of the plan are kept when the input is replaced.
    let input = MemorySourceConfig::try_new_exec(&[vec![], vec![]], schema, None)?;
    let writer = writer.replace_children(
        vec![input],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    assert_eq!(writer.required_input_ordering(), required);
    assert_eq!(writer.output_partitioning().partition_count(), 2);
    let writer = writer
        .downcast_ref::<ParquetWriteExec>()
        .ok_or_else(|| internal_datafusion_err!("unexpected plan"))?;
    assert!(writer.write_sorting_columns());
    assert_eq!(writer.file_suffix(), ".zstd.parquet");
    assert_eq!(writer.write_id(), &WRITE_ID);
    Ok(())
}

#[test]
fn test_write_plan_validation() -> Result<()> {
    let schema = int_schema();
    let input = MemorySourceConfig::try_new_exec(&[vec![]], schema, None)?;
    let result = WriteExecBuilder::new(input)
        .partition_columns(&["missing"])
        .build();
    assert!(
        matches!(&result, Err(e) if e.to_string().contains("partition column missing does not exist"))
    );
    Ok(())
}

#[tokio::test]
async fn test_rows_require_column_in_files() -> Result<()> {
    // The files would have no columns, and a Parquet file without columns has no rows.
    // So the write fails when it has rows, and it writes no data file otherwise.
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let batch = |rows: std::ops::Range<i64>| -> Result<RecordBatch> {
        let b: StringArray = rows.clone().map(|x| Some(format!("b{}", x % 2))).collect();
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(rows)), Arc::new(b)],
        )?)
    };
    let empty = Arc::new(Schema::empty());
    let without_columns = |rows: usize| -> Result<RecordBatch> {
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&empty),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    };
    let all_partition_columns =
        "Parquet write does not support data whose columns are all partition columns";
    let no_columns = "Parquet write does not support data without columns";
    for (partitions, schema, partition_columns, error) in [
        (
            vec![vec![batch(0..1)?]],
            Arc::clone(&schema),
            vec!["a", "b"],
            Some(all_partition_columns),
        ),
        (
            vec![
                vec![batch(0..0)?, batch(0..4)?, batch(4..9)?],
                vec![],
                vec![batch(9..10)?],
            ],
            Arc::clone(&schema),
            vec!["b", "a"],
            Some(all_partition_columns),
        ),
        (
            vec![vec![], vec![batch(0..0)?]],
            Arc::clone(&schema),
            vec!["a", "b"],
            None,
        ),
        (
            vec![vec![without_columns(3)?]],
            Arc::clone(&empty),
            vec![],
            Some(no_columns),
        ),
        (
            vec![vec![without_columns(0)?], vec![]],
            Arc::clone(&empty),
            vec![],
            None,
        ),
    ] {
        let (ctx, store) = memory_context()?;
        let input = MemorySourceConfig::try_new_exec(&partitions, schema, None)?;
        let writer = Arc::new(
            WriteExecBuilder::new(input)
                .partition_columns(&partition_columns)
                .build()?,
        );
        let result = collect(commit_exec(writer)?, ctx.task_ctx()).await;
        let files = list_files(store.as_ref()).await?;
        let files: Vec<_> = files.iter().map(|(path, _)| path.as_str()).collect();
        match error {
            Some(error) => {
                assert!(
                    matches!(&result, Err(e) if e.to_string().contains(error)),
                    "{result:?}"
                );
                assert!(files.is_empty(), "{files:?}");
            }
            // A write without rows succeeds, and there is no file that has the schema.
            None => {
                assert_eq!(count_value(&result?)?, vec![0]);
                assert_eq!(files, vec!["table/_SUCCESS"]);
            }
        }
    }

    // One column that is not a partition column is enough.
    let (ctx, store) = memory_context()?;
    let input = MemorySourceConfig::try_new_exec(&[vec![batch(0..3)?]], Arc::clone(&schema), None)?;
    let writer = Arc::new(
        WriteExecBuilder::new(input)
            .partition_columns(&["a"])
            .build()?,
    );
    let output = collect(commit_exec(writer)?, ctx.task_ctx()).await?;
    assert_eq!(count_value(&output)?, vec![3]);
    let files = list_files(store.as_ref()).await?;
    let files: Vec<_> = files.iter().map(|(path, _)| path.as_str()).collect();
    let name = |a: i32| format!("table/a={a}/part-00000-{WRITE_ID}.c000.parquet");
    assert_eq!(files, vec!["table/_SUCCESS", &name(0), &name(1), &name(2)]);
    Ok(())
}

#[tokio::test]
async fn test_write_plan_writes_planned_schema() -> Result<()> {
    // The input of a plan that was decoded on a worker can have fields without
    // the metadata that the fields had when the write was planned.
    let input_schema = partitioned_schema();
    let extension = HashMap::from([(
        "ARROW:extension:name".to_string(),
        "arrow.parquet.variant".to_string(),
    )]);
    let planned = Arc::new(Schema::new_with_metadata(
        input_schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "w" => field.as_ref().clone().with_metadata(extension.clone()),
                _ => field.as_ref().clone(),
            })
            .collect::<Vec<_>>(),
        HashMap::from([("planned".to_string(), "true".to_string())]),
    ));
    let batch = partitioned_batch(&[(1, 1, "x"), (2, 2, "y"), (3, 1, "x")])?;
    // The second write uses the Arrow writer for the files.
    let mut chunked = TableParquetOptions::default();
    chunked.global.content_defined_chunking.enabled = true;
    for (partition_columns, files, options) in [
        (
            vec![],
            vec!["table/part-00000"],
            TableParquetOptions::default(),
        ),
        (vec![], vec!["table/part-00000"], chunked),
        (
            vec!["a"],
            vec!["table/a=1/part-00000", "table/a=2/part-00000"],
            TableParquetOptions::default(),
        ),
    ] {
        let (ctx, store) = memory_context()?;
        let writer = WriteExecBuilder::new(MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()]],
            Arc::clone(&input_schema),
            None,
        )?)
        .partition_columns(&partition_columns)
        .options(options)
        .max_open_files(NonZeroUsize::MAX)
        .build()?;
        assert_eq!(writer.data_schema(), &input_schema);
        let writer = Arc::new(writer.try_with_schema(Arc::clone(&planned))?);
        let output = collect(commit_exec(writer)?, ctx.task_ctx()).await?;
        assert_eq!(count_value(&output)?, vec![3]);
        let written: Vec<_> = list_files(store.as_ref())
            .await?
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| !path.ends_with("_SUCCESS"))
            .collect();
        assert_eq!(written.len(), files.len(), "{written:?}");
        for (path, prefix) in written.iter().zip(files) {
            assert!(path.starts_with(prefix), "{path}");
            let (_, data) = read_parquet(read_bytes(store.as_ref(), path).await?)?;
            let schema = data.schema();
            assert_eq!(schema.field_with_name("w")?.metadata(), &extension);
            assert_eq!(schema.metadata().get("planned"), Some(&"true".to_string()));
            assert_eq!(schema.fields().len(), 4 - partition_columns.len());
        }
    }
    Ok(())
}

#[test]
fn test_file_size_limit_of_upload() {
    use crate::formats::parquet::writer::exec::file_size_limit;

    // An object store that limits the parts of a file: a file has at most
    // nine tenths of the parts that an upload can have, which are 10 MiB each.
    assert_eq!(file_size_limit(true), 9000 * 10 * 1024 * 1024);
    // An object store that does not limit the parts of a file.
    assert_eq!(file_size_limit(false), 0);
}

#[test]
fn test_write_plan_validates_parquet_options_without_panicking() -> Result<()> {
    let schema = int_schema();
    let input: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
    let make_plan = |options: TableParquetOptions| {
        WriteExecBuilder::new(Arc::clone(&input))
            .options(options)
            .build()
    };

    let mut zero_rg = TableParquetOptions::default();
    zero_rg.global.max_row_group_size = 0;
    let mut zero_col_idx = TableParquetOptions::default();
    zero_col_idx.global.column_index_truncate_length = Some(0);
    let mut zero_stats = TableParquetOptions::default();
    zero_stats.global.statistics_truncate_length = Some(0);
    let mut bad_fpp = TableParquetOptions::default();
    bad_fpp.global.bloom_filter_on_write = true;
    bad_fpp.global.bloom_filter_fpp = Some(1.5);
    let mut zero_cdc_min = TableParquetOptions::default();
    zero_cdc_min.global.content_defined_chunking.enabled = true;
    zero_cdc_min.global.content_defined_chunking.min_chunk_size = 0;
    let mut bad_cdc_max = TableParquetOptions::default();
    bad_cdc_max.global.content_defined_chunking.enabled = true;
    bad_cdc_max.global.content_defined_chunking.min_chunk_size = 4096;
    bad_cdc_max.global.content_defined_chunking.max_chunk_size = 4096;
    let mut cdc_norm = TableParquetOptions::default();
    cdc_norm.global.content_defined_chunking.enabled = true;
    cdc_norm.global.content_defined_chunking.norm_level = 64;
    let mut cdc_norm_min = TableParquetOptions::default();
    cdc_norm_min.global.content_defined_chunking.enabled = true;
    cdc_norm_min.global.content_defined_chunking.norm_level = i32::MIN;
    let mut cdc_norm_max = TableParquetOptions::default();
    cdc_norm_max.global.content_defined_chunking.enabled = true;
    cdc_norm_max.global.content_defined_chunking.norm_level = i32::MAX;
    let mut cdc_mask = TableParquetOptions::default();
    cdc_mask.global.content_defined_chunking.enabled = true;
    cdc_mask.global.content_defined_chunking.min_chunk_size = 1;
    cdc_mask.global.content_defined_chunking.max_chunk_size = 2;
    let mut cdc_max_i64 = TableParquetOptions::default();
    cdc_max_i64.global.content_defined_chunking.enabled = true;
    cdc_max_i64.global.content_defined_chunking.min_chunk_size = 1;
    cdc_max_i64.global.content_defined_chunking.max_chunk_size = (i64::MAX as usize) + 1;
    let mut cdc_i64 = TableParquetOptions::default();
    cdc_i64.global.content_defined_chunking.enabled = true;
    cdc_i64.global.content_defined_chunking.min_chunk_size = (u64::MAX - 1) as usize;
    cdc_i64.global.content_defined_chunking.max_chunk_size = u64::MAX as usize;

    for (options, expected_substr) in [
        (zero_rg, "Cannot have a 0 max row group row count"),
        (zero_col_idx, "Cannot have a 0 column index truncate length"),
        (zero_stats, "Cannot have a 0 statistics truncate length"),
        (
            bad_fpp,
            "fpp must be between 0.0 and 1.0 exclusive, got 1.5",
        ),
        (zero_cdc_min, "min_chunk_size must be positive"),
        (
            bad_cdc_max,
            "max_chunk_size (4096) must be greater than min_chunk_size (4096)",
        ),
        (
            cdc_norm,
            "The number of bits in the CDC mask must be between 1 and 63",
        ),
        (
            cdc_norm_min,
            "The number of bits in the CDC mask must be between 1 and 63",
        ),
        (
            cdc_norm_max,
            "The number of bits in the CDC mask must be between 1 and 63",
        ),
        (
            cdc_mask,
            "The number of bits in the CDC mask must be between 1 and 63, got 0",
        ),
        (cdc_max_i64, "chunk sizes must fit in 64-bit signed integer"),
        (cdc_i64, "chunk sizes must fit in 64-bit signed integer"),
    ] {
        let result = make_plan(options);
        assert!(
            matches!(
                &result,
                Err(DataFusionError::Configuration(msg)) if msg.contains(expected_substr)
            ),
            "{expected_substr}: {result:?}"
        );
    }

    // Disabled CDC and `data_page_row_count_limit = 0` are accepted cleanly.
    let mut ok_options = TableParquetOptions::default();
    ok_options.global.data_page_row_count_limit = 0;
    ok_options.global.content_defined_chunking.enabled = false;
    ok_options.global.content_defined_chunking.min_chunk_size = 0;
    make_plan(ok_options)?;
    Ok(())
}

#[tokio::test]
async fn test_write_plan_passes_file_limits() -> Result<()> {
    let schema = int_schema();
    let partitions = vec![vec![int_batch(&schema, 0..5)?]];
    for (max_records_per_file, files) in [(0, 1), (2, 3)] {
        let (ctx, store) = memory_context()?;
        let writer = Arc::new(
            write_exec(&partitions, &schema, None, false)?
                .with_max_records_per_file(max_records_per_file),
        );
        // The limits are kept when the plan is rewritten.
        let input = Arc::clone(writer.input());
        let writer = writer.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let limits = writer
            .downcast_ref::<ParquetWriteExec>()
            .map(|x| x.max_records_per_file());
        assert_eq!(limits, Some(max_records_per_file));
        collect(commit_exec(writer)?, ctx.task_ctx()).await?;
        // The table has the files and the `_SUCCESS` file.
        assert_eq!(list_files(store.as_ref()).await?.len(), files + 1);
    }
    Ok(())
}

#[tokio::test]
async fn test_write_plan_passes_task_limits() -> Result<()> {
    let schema = partitioned_schema();
    let batches = vec![
        partitioned_batch(&[(1, 1, "x")])?,
        partitioned_batch(&[(2, 2, "x")])?,
        partitioned_batch(&[(3, 1, "x")])?,
    ];
    let name = |a: i32| format!("table/a={a}/part-00000-{WRITE_ID}.c000.parquet");
    let expected = vec![name(1), name(2)];
    // The row of `a=2` is sorted when one directory can be open.
    for (max_open_files, rows_sorted) in [(1, 1), (2, 0)] {
        let (ctx, store) = memory_context()?;
        let max_open_files = NonZeroUsize::new(max_open_files)
            .ok_or_else(|| internal_datafusion_err!("invalid number of open files"))?;
        let writer = Arc::new(
            WriteExecBuilder::new(MemorySourceConfig::try_new_exec(
                std::slice::from_ref(&batches),
                Arc::clone(&schema),
                None,
            )?)
            .partition_columns(&["a"])
            .max_open_files(max_open_files)
            .build()?,
        );
        // The limits are kept when the plan is rewritten.
        let input = Arc::clone(writer.input());
        let plan = writer.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let writer = plan
            .downcast_ref::<ParquetWriteExec>()
            .ok_or_else(|| internal_datafusion_err!("unexpected plan"))?;
        assert_eq!(writer.max_open_files_per_task(), max_open_files);

        let output = collect(commit_exec(Arc::clone(&plan))?, ctx.task_ctx()).await?;
        assert_eq!(count_value(&output)?, vec![3]);
        let files = list_files(store.as_ref()).await?;
        let files: Vec<_> = files
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| !path.ends_with("_SUCCESS"))
            .collect();
        assert_eq!(files, expected);
        let sorted = writer
            .metrics()
            .and_then(|x| x.sum_by_name("rows_sorted"))
            .map(|x| x.as_usize());
        assert_eq!(sorted, Some(rows_sorted));
    }
    Ok(())
}

#[tokio::test]
async fn test_union_column_is_rejected_without_rows() -> Result<()> {
    let fields = UnionFields::try_new(vec![0], vec![Field::new("i", DataType::Int64, true)])?;
    let union = DataType::Union(fields, UnionMode::Sparse);
    for data_type in [
        union.clone(),
        DataType::List(Arc::new(Field::new_list_field(union.clone(), true))),
        DataType::Struct(vec![Field::new("u", union, false)].into()),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("c", data_type, false),
        ]));
        for partition in [0, 1] {
            let task = test_task(Arc::clone(&store), partition);
            let Err(e) = run_task(task, &schema, vec![]).await else {
                return Err(internal_datafusion_err!("expected an error"));
            };
            assert!(
                e.to_string()
                    .contains("Parquet write does not support the data type Union"),
                "{e}"
            );
        }
        assert_eq!(list_files(store.as_ref()).await?, vec![]);
    }
    Ok(())
}

#[tokio::test]
async fn test_write_and_commit_plan_without_input_partitions() -> Result<()> {
    let (ctx, store) = memory_context()?;
    let schema = int_schema();
    let writer = Arc::new(write_exec(&[], &schema, None, false)?);
    assert_eq!(writer.input().output_partitioning().partition_count(), 0);
    assert_eq!(
        writer.properties().output_partitioning().partition_count(),
        1
    );
    let output = collect(commit_exec(writer)?, ctx.task_ctx()).await?;
    assert_eq!(count_value(&output)?, vec![0]);
    let files = list_files(store.as_ref()).await?;
    assert_eq!(
        files.iter().map(|x| x.0.clone()).collect::<Vec<_>>(),
        vec![
            "table/_SUCCESS".to_string(),
            file_name(0, 0, ".zstd.parquet")
        ]
    );
    Ok(())
}

/// A task whose first file is complete after the second batch.
fn two_file_task(store: Arc<dyn ObjectStore>) -> ParquetWriteTask {
    let mut task = test_task(store, 0);
    // The tests write batches of seven rows.
    task.max_records_per_file = 14;
    task.options.global.max_row_group_size = 5;
    task
}

fn write_stream(task: ParquetWriteTask, input: SendableRecordBatchStream) -> TaskStream {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    task_stream_with_pool(task, input, &pool).0
}

/// A task that stages its files in the way of the mode,
/// in an object store that fails and holds requests.
fn fault_task(store: &Arc<FaultStore>, mode: Mode) -> ParquetWriteTask {
    let mut task = two_file_task(Arc::clone(store) as Arc<dyn ObjectStore>);
    task.publisher = store.publisher(mode);
    task
}

/// The input of a task: the batches, and then an error or no end.
fn task_input(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    fails: bool,
) -> SendableRecordBatchStream {
    let batches = futures::stream::iter(batches.into_iter().map(Ok));
    let end: BoxStream<'static, Result<RecordBatch>> = if fails {
        futures::stream::once(async { Err(internal_datafusion_err!("input failure")) }).boxed()
    } else {
        futures::stream::pending().boxed()
    };
    Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(schema),
        batches.chain(end),
    ))
}

fn seven_row_batches(schema: &SchemaRef, batches: i64) -> Result<Vec<RecordBatch>> {
    (0..batches)
        .map(|i| int_batch(schema, 7 * i..7 * (i + 1)))
        .collect()
}

/// Waits until the task has staged the number of files and nothing else.
async fn wait_for_staged(store: &FaultStore, mode: Mode, files: usize) -> Result<()> {
    let objects = match mode {
        Mode::Rename => vec!["table/_staged-*"; files],
        Mode::Multipart => vec![],
    };
    let uploads = match mode {
        Mode::Rename => 0,
        Mode::Multipart => files,
    };
    for _ in 0..2000 {
        if store.objects().await? == objects && store.open_uploads().len() == uploads {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    Err(internal_datafusion_err!(
        "expected {files} staged files but found the objects {:?} and the uploads {:?}",
        store.objects().await?,
        store.open_uploads()
    ))
}

#[tokio::test]
async fn test_failed_task_removes_staged_files() -> Result<()> {
    for mode in Mode::ALL {
        let store = FaultStore::new();
        let schema = int_schema();
        // The first file is staged when the input fails,
        // and the second file has rows.
        let input = task_input(&schema, seven_row_batches(&schema, 3)?, true);
        let mut stream = Box::pin(write_stream(fault_task(&store, mode), input));
        let result = stream.next().await;
        assert!(matches!(result, Some(Err(e)) if e.to_string().contains("input failure")));
        assert!(stream.next().await.is_none());
        // The first file is completed by a task of its own. The task drops
        // the file if it has not started to upload the last data of the file,
        // and it removes the file when the file is staged otherwise.
        store.wait_for(&[]).await?;
        if store.requests().is_empty() {
            continue;
        }
        store.wait_for_requests(mode.abort_request(), 1).await?;
        let name = file_name(0, 0, ".parquet");
        let expected = match mode {
            Mode::Rename => vec![
                "PUT table/_staged-*".to_string(),
                "DELETE table/_staged-*".to_string(),
            ],
            Mode::Multipart => vec![
                format!("CREATE {name}"),
                format!("PART {name} 0"),
                format!("ABORT {name}"),
            ],
        };
        // The requests are compared without the size of the data.
        let requests: Vec<_> = store
            .requests()
            .iter()
            .zip(&expected)
            .map(|(request, expected)| request.chars().take(expected.len()).collect::<String>())
            .collect();
        assert_eq!(store.requests().len(), expected.len(), "{mode:?}");
        assert_eq!(requests, expected, "{mode:?}");
    }
    Ok(())
}

#[tokio::test]
async fn test_canceled_task_removes_staged_files() -> Result<()> {
    for mode in Mode::ALL {
        let store = FaultStore::new();
        let schema = int_schema();
        // The input does not end, so the task waits for more data
        // after it has staged its first file.
        let input = task_input(&schema, seven_row_batches(&schema, 3)?, false);
        let mut stream = Box::pin(write_stream(fault_task(&store, mode), input));
        let waiting = tokio::time::timeout(std::time::Duration::from_millis(200), stream.next());
        assert!(waiting.await.is_err());
        wait_for_staged(&store, mode, 1).await?;
        drop(stream);
        store.wait_for(&[]).await?;
    }
    Ok(())
}

/// A writer task owns what it has staged until it emits its output batch,
/// and leaves emitted files staged for the commit operator when dropped afterward.
#[tokio::test]
async fn test_task_emits_its_staged_files_and_keeps_them_after_emission() -> Result<()> {
    for mode in Mode::ALL {
        let schema = int_schema();
        let files = [file_name(0, 0, ".parquet"), file_name(0, 1, ".parquet")];
        let store = FaultStore::new();
        let input = test_stream(&schema, seven_row_batches(&schema, 3)?);
        let mut stream = write_stream(fault_task(&store, mode), input);
        let batch = stream
            .next()
            .await
            .transpose()?
            .ok_or_else(|| internal_datafusion_err!("missing writer output batch"))?;
        assert_eq!(batch.num_rows(), 2);
        // Dropping the stream after the batch is emitted leaves the emitted files
        // staged for `FileWriteCommitExec`.
        drop(stream);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        wait_for_staged(&store, mode, 2).await?;
        let (outputs, staged) = decode_writer_batches(std::slice::from_ref(&batch))?;
        assert_eq!(outputs.single_partition_summary()?, (21, false));
        assert_eq!(
            staged
                .iter()
                .map(|file| file.location.to_string())
                .collect::<Vec<_>>(),
            files
        );
        // No reader sees the files before they are published.
        publish_files(&store.publisher(mode), &staged).await?;
        assert_eq!(store.objects().await?, files);
        assert_eq!(store.open_uploads(), Vec::<String>::new());
    }
    Ok(())
}

/// A writer task that stages more than `WRITER_OUTPUT_BATCH_ROWS` files streams
/// them in bounded batches, and dropping the stream mid-emission aborts only
/// the unemitted tail while leaving already-emitted batches staged for commit.
#[tokio::test]
#[ignore = "slow test"]
async fn test_task_streams_multi_batch_staged_files_and_aborts_unemitted_tail_on_drop() -> Result<()>
{
    let total_files = WRITER_OUTPUT_BATCH_ROWS + 5;
    let schema = int_schema();
    let batch = int_batch(&schema, 0..total_files as i64)?;

    // 1. Reading to completion yields two batches (`8,192` rows + `5` rows).
    let store_full = FaultStore::new();
    let mut task_full = test_task(Arc::clone(&store_full) as Arc<dyn ObjectStore>, 0);
    task_full.publisher = store_full.publisher(Mode::Rename);
    task_full.max_records_per_file = 1;
    let batches: Vec<_> = write_stream(task_full, test_stream(&schema, vec![batch.clone()]))
        .try_collect()
        .await?;
    assert_eq!(
        batches
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        vec![WRITER_OUTPUT_BATCH_ROWS, 5]
    );
    let (outputs, decoded) = decode_writer_batches(&batches)?;
    assert_eq!(
        outputs.single_partition_summary()?,
        (total_files as u64, false)
    );
    assert_eq!(decoded.len(), total_files);

    // 2. Dropping after Batch 0 aborts the 5 unemitted files on the worker
    //    while keeping Batch 0's 8,192 files staged.
    for mode in Mode::ALL {
        let store = FaultStore::new();
        let mut task = test_task(Arc::clone(&store) as Arc<dyn ObjectStore>, 0);
        task.publisher = store.publisher(mode);
        task.max_records_per_file = 1;
        let mut stream = write_stream(task, test_stream(&schema, vec![batch.clone()]));
        let first = stream
            .next()
            .await
            .transpose()?
            .ok_or_else(|| internal_datafusion_err!("missing first batch"))?;
        assert_eq!(first.num_rows(), WRITER_OUTPUT_BATCH_ROWS);
        store.clear_requests();
        drop(stream);
        store.wait_for_requests(mode.abort_request(), 5).await?;
        wait_for_staged(&store, mode, WRITER_OUTPUT_BATCH_ROWS).await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_task_sets_retried_from_task_attempt() -> Result<()> {
    let schema = int_schema();
    for (attempt, expected_retried) in [(None, false), (Some(0), false), (Some(2), true)] {
        for rows in [0..0, 0..3] {
            let store = FaultStore::new();
            let mut task = fault_task(&store, Mode::Rename);
            if let Some(a) = attempt {
                task.context =
                    task_context_with_extension(&task.context, Arc::new(TaskAttemptNumber(a)));
            }
            let input = if rows.is_empty() {
                test_stream(&schema, vec![])
            } else {
                test_stream(&schema, vec![int_batch(&schema, rows.clone())?])
            };
            let batches: Vec<_> = write_stream(task, input).try_collect().await?;
            let (outputs, _files) = decode_writer_batches(&batches)?;
            assert_eq!(
                outputs.single_partition_summary()?,
                (rows.count() as u64, expected_retried)
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_canceled_task_removes_file_that_is_staged_later() -> Result<()> {
    let tasks = alive_tasks();
    // The request that the task is waiting for when it is canceled.
    for (mode, request) in [
        (Mode::Rename, "PUT"),
        (Mode::Multipart, "CREATE"),
        (Mode::Multipart, "PART"),
    ] {
        let store = FaultStore::new();
        let gate = store.hold(request);
        let schema = int_schema();
        let input = test_stream(
            &schema,
            vec![int_batch(&schema, 0..7)?, int_batch(&schema, 7..30)?],
        );
        let mut task = fault_task(&store, mode);
        task.max_records_per_file = 0;
        let mut stream = Box::pin(write_stream(task, input));
        tokio::select! {
            _ = stream.next() => return Err(internal_datafusion_err!("the write must wait")),
            _ = gate.wait_for(1) => {}
        }
        drop(stream);
        assert_eq!(store.objects().await?, Vec::<String>::new());

        // The request ends after the cancellation, and what it has stored is removed.
        gate.open();
        store.wait_for_requests(mode.abort_request(), 1).await?;
        assert_eq!(store.count(mode.abort_request()), 1, "{mode:?} {request}");
        store.wait_for(&[]).await?;
        wait_for_tasks(tasks).await?;
    }
    Ok(())
}

/// Batches of values that are not compressed well, so that the parts
/// of a file are uploaded while the file receives rows.
fn large_batches(schema: &SchemaRef, batches: usize) -> Result<Vec<RecordBatch>> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..batches)
        .map(|_| {
            let values = (0..20_000).map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as i64
            });
            let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
            Ok(RecordBatch::try_new(Arc::clone(schema), vec![column])?)
        })
        .collect()
}

/// A task that uploads its files in parts of 256 KiB.
fn large_file_task(store: &Arc<FaultStore>, mode: Mode) -> ParquetWriteTask {
    let mut task = test_task(Arc::clone(store) as Arc<dyn ObjectStore>, 0);
    task.publisher = store.publisher(mode);
    task.part_size = 256 * 1024;
    task.options.global.max_row_group_size = 20_000;
    task
}

/// The kind of the request that uploads a part of a file.
fn part_request(mode: Mode) -> &'static str {
    match mode {
        // The object store uploads the parts of the object itself.
        Mode::Rename => "PUT_MULTIPART",
        Mode::Multipart => "PART",
    }
}

#[tokio::test]
async fn test_task_that_fails_or_is_canceled_at_any_stage_leaves_nothing() -> Result<()> {
    let schema = int_schema();
    for mode in Mode::ALL {
        for fails in [true, false] {
            // (the batches of the input, the rows of a file, whether parts
            // are uploaded when the task ends, the files that are staged then)
            for (batches, max_records_per_file, parts, staged) in [
                // No part of the file is uploaded.
                (1, 0, false, 0),
                // Some parts of the file are uploaded.
                (12, 0, true, 0),
                // All parts of the first file are uploaded.
                (13, 240_000, true, 1),
            ] {
                let case = format!("{mode:?} fails={fails} batches={batches}");
                let store = FaultStore::new();
                let mut task = large_file_task(&store, mode);
                task.max_records_per_file = max_records_per_file;
                let input = task_input(&schema, large_batches(&schema, batches)?, fails);
                let mut stream = Box::pin(write_stream(task, input));
                if fails {
                    let result = stream.next().await;
                    assert!(
                        matches!(result, Some(Err(e)) if e.to_string().contains("input failure")),
                        "{case}"
                    );
                } else {
                    // The task is canceled when it has read its input, which is
                    // after it has started to upload the parts of its file.
                    for _ in 0..200 {
                        let waiting = tokio::time::timeout(
                            std::time::Duration::from_millis(50),
                            stream.next(),
                        );
                        assert!(waiting.await.is_err(), "{case}");
                        if !parts || store.count(part_request(mode)) > 0 {
                            break;
                        }
                    }
                    let files = match mode {
                        Mode::Rename => staged,
                        // The upload of the file that receives rows is open.
                        Mode::Multipart => usize::from(parts),
                    };
                    tokio::select! {
                        _ = stream.next() => {
                            return Err(internal_datafusion_err!("the task must wait"));
                        }
                        result = wait_for_staged(&store, mode, files) => result?,
                    }
                    drop(stream);
                }
                store.wait_for(&[]).await?;
                assert_eq!(store.count(part_request(mode)) > 0, parts, "{case}");
                if mode == Mode::Multipart {
                    assert_eq!(store.count("CREATE"), usize::from(parts), "{case}");
                    assert_eq!(store.count("ABORT"), usize::from(parts), "{case}");
                }
                assert_eq!(store.count("COMPLETE"), 0);
                assert_eq!(store.count("RENAME"), 0);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_task_removes_staged_files_when_a_request_fails() -> Result<()> {
    let schema = int_schema();
    // The request that fails is a request for the second file of the task,
    // or the first request of its kind.
    for (mode, request, second_file) in [
        (Mode::Rename, "PUT_MULTIPART", 1),
        (Mode::Multipart, "CREATE", 1),
        (Mode::Multipart, "PART", 9),
    ] {
        for skip in [0, second_file] {
            let store = FaultStore::new();
            store.fail(request, skip);
            let mut task = large_file_task(&store, mode);
            task.max_records_per_file = 240_000;
            let input = test_stream(&schema, large_batches(&schema, 30)?);
            let result = read_files(write_stream(task, input)).await;
            let message = format!("{request} failure");
            assert!(
                matches!(&result, Err(e) if e.to_string().contains(&message)),
                "{mode:?} {request} {skip} {result:?}"
            );
            store.wait_for(&[]).await?;
            assert_eq!(store.count("COMPLETE"), 0);
            assert_eq!(store.count("RENAME"), 0);
        }
    }
    Ok(())
}

/// The ways in which a task writes to partition directories: the name of the case,
/// the keys of the rows, the number of directories that can be open, and whether
/// the rows of each key are next to each other in the input.
type PartitionedCase = (&'static str, fn(i64) -> Option<i64>, usize, bool);

const PARTITIONED_CASES: [PartitionedCase; 3] = [
    // Every key has an open directory, and the files are completed when the input has ended.
    ("open directories", |i| Some(i * 7 % 40), 100, false),
    // The rows of most keys are sorted and written when the input has ended.
    (
        "sorted keys",
        |i| Some(i * 7 % 40).filter(|x| *x > 0),
        3,
        false,
    ),
    // The file of a key is completed while the rows of the next keys are written.
    (
        "clustered keys",
        |i| Some(i / 25).filter(|x| *x < 39),
        2,
        true,
    ),
];

/// A task that writes to partition directories and stages its files in the way
/// of the mode, in an object store that fails and holds requests.
fn fault_partition_task(
    store: &Arc<FaultStore>,
    mode: Mode,
    max_open_files: usize,
    clustered: bool,
) -> ParquetWriteTask {
    let mut task = partition_task(Arc::clone(store) as Arc<dyn ObjectStore>, 0, &["p"]);
    task.publisher = store.publisher(mode);
    task.max_open_files = max_open_files;
    // The task writes each batch when it receives it. With a larger batch size,
    // it combines batches of few rows before it writes them.
    let config = SessionConfig::new().with_batch_size(1);
    task.context = Arc::new(TaskContext::default().with_session_config(config));
    if clustered {
        task.ordering = LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("p", 0)),
            SortOptions::new(false, false),
        )]);
    }
    task
}

/// The kind of the request that stores the data of a small file.
fn small_file_request(mode: Mode) -> &'static str {
    match mode {
        Mode::Rename => "PUT",
        Mode::Multipart => "PART",
    }
}

#[tokio::test]
async fn test_partitioned_task_stages_the_files_of_all_directories() -> Result<()> {
    for mode in Mode::ALL {
        for (name, key, max_open_files, clustered) in PARTITIONED_CASES {
            let case = format!("{mode:?} {name}");
            let batches = keyed_batches(1000, 100, key)?;
            let schema = batches[0].schema();
            let store = FaultStore::new();
            let task = fault_partition_task(&store, mode, max_open_files, clustered);
            let input = test_stream(&schema, batches.clone());
            let staged = read_files(write_stream(task, input)).await?;
            // The task output has the files of all directories, including the files that
            // were completed while the task was writing other files, and none is visible.
            let rows = file_rows(&staged);
            assert_eq!(rows.len(), 40, "{case}");
            assert_eq!(rows.iter().map(|x| x.2).sum::<u64>(), 1000, "{case}");
            wait_for_staged(&store, mode, 40).await?;
            assert_eq!(store.count(mode.publish_request()), 0, "{case}");
            publish_files(&store.publisher(mode), &staged).await?;
            assert_eq!(store.open_uploads(), Vec::<String>::new(), "{case}");
            check_one_file_per_key(store.inner().as_ref(), &batches).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_partitioned_task_that_fails_or_is_canceled_leaves_nothing() -> Result<()> {
    // The tasks that complete or remove files in the background have ended
    // when the runtime has its tasks from before the write.
    let tasks = alive_tasks();
    for mode in Mode::ALL {
        for (name, key, max_open_files, clustered) in PARTITIONED_CASES {
            let batches = keyed_batches(1000, 100, key)?;
            let schema = batches[0].schema();
            let task = |store: &Arc<FaultStore>| {
                fault_partition_task(store, mode, max_open_files, clustered)
            };
            let request = small_file_request(mode);

            // The input fails after its last rows.
            let case = format!("{mode:?} {name} with an input that fails");
            let store = FaultStore::new();
            let input = task_input(&schema, batches.clone(), true);
            let result = read_files(write_stream(task(&store), input)).await;
            assert!(
                matches!(&result, Err(e) if e.to_string().contains("input failure")),
                "{case} {result:?}"
            );
            wait_for_tasks(tasks).await?;
            store.wait_for(&[]).await?;
            // The files of the keys whose rows have ended were staged before that.
            assert_eq!(store.count(request) > 0, clustered, "{case}");
            assert_eq!(store.count(mode.publish_request()), 0, "{case}");

            // A request for one of the files fails. The files that are being
            // completed at that time are removed when they are staged.
            for skip in [0, 5, 39] {
                let case = format!("{mode:?} {name} with a request that fails after {skip}");
                let store = FaultStore::new();
                store.fail(request, skip);
                let input = test_stream(&schema, batches.clone());
                let result = read_files(write_stream(task(&store), input)).await;
                let message = format!("{request} failure");
                assert!(
                    matches!(&result, Err(e) if e.to_string().contains(&message)),
                    "{case} {result:?}"
                );
                wait_for_tasks(tasks).await?;
                store.wait_for(&[]).await?;
                assert_eq!(store.count(mode.publish_request()), 0, "{case}");
            }

            // The task is canceled while it waits for the files that are being completed.
            let case = format!("{mode:?} {name} with a task that is canceled");
            let store = FaultStore::new();
            let gate = store.hold(request);
            let input = test_stream(&schema, batches.clone());
            let mut stream = Box::pin(write_stream(task(&store), input));
            tokio::select! {
                _ = stream.next() => return Err(internal_datafusion_err!("the write must wait")),
                _ = gate.wait_for(max_open_files.min(40)) => {}
            }
            drop(stream);
            assert_eq!(store.objects().await?, Vec::<String>::new(), "{case}");
            // The requests end after the cancellation, and what they have stored is removed.
            gate.open();
            wait_for_tasks(tasks).await?;
            store.wait_for(&[]).await?;
            store
                .wait_for_requests(mode.abort_request(), max_open_files.min(40))
                .await?;
            assert_eq!(store.count(mode.publish_request()), 0, "{case}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_partitioned_task_counts_the_memory_of_files_that_are_being_completed() -> Result<()> {
    // The memory that the task has reserved when it waits, for the input and
    // the task that the function returns for the object store.
    async fn reserved(
        input: impl FnOnce(&Arc<FaultStore>) -> (ParquetWriteTask, SendableRecordBatchStream),
    ) -> Result<usize> {
        let tasks = alive_tasks();
        let store = FaultStore::new();
        // The file of the first key is not staged before the gate is opened.
        let gate = store.hold_at("PART", "p=0/");
        let (mut task, input) = input(&store);
        task.publisher = store.publisher(Mode::Multipart);
        // The encoded data of a file that waits for the object store is counted,
        // and it has the size of the values when it is not compressed.
        task.options.global.dictionary_enabled = Some(false);
        task.options.global.compression = Some(DFParquetCompression::Uncompressed);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut stream = Box::pin(task_stream_with_pool(task, input, &pool).0);
        let waiting = tokio::time::timeout(std::time::Duration::from_millis(200), stream.next());
        assert!(waiting.await.is_err());
        let reserved = pool.reserved();
        drop(stream);
        gate.open();
        wait_for_tasks(tasks).await?;
        store.wait_for(&[]).await?;
        assert_eq!(pool.reserved(), 0);
        Ok(reserved)
    }

    let schema = keyed_batch(&[], 0)?.schema();
    // Half of the size of 2,000 values of the column of the files.
    let size = 1000 * size_of::<i64>();

    // The task has an open file with one row, and it waits for its input.
    let batch = keyed_batch(&[Some(1)], 0)?;
    let one_row = reserved(|store| {
        let task = fault_partition_task(store, Mode::Multipart, 2, true);
        let input = test_stream_with_end(&schema, vec![batch], futures::stream::pending());
        (task, input)
    })
    .await?;

    // With the batch size of a session, the task keeps the row until it has
    // more rows to write with it, and it has no file.
    let batch = keyed_batch(&[Some(1)], 0)?;
    let no_file = reserved(|store| {
        let mut task = fault_partition_task(store, Mode::Multipart, 2, true);
        task.context = Arc::new(TaskContext::default());
        let input = test_stream_with_end(&schema, vec![batch], futures::stream::pending());
        (task, input)
    })
    .await?;
    assert!(one_row > 0);
    assert_eq!(no_file, 0);

    // The file of the first key is being completed in addition to that.
    let batch = keyed_batch(&[vec![Some(0); 2000], vec![Some(1)]].concat(), 0)?;
    let completing = reserved(|store| {
        let task = fault_partition_task(store, Mode::Multipart, 2, true);
        let input = test_stream_with_end(&schema, vec![batch], futures::stream::pending());
        (task, input)
    })
    .await?;
    assert!(completing >= one_row + size, "{completing} {one_row}");

    // The rows of the first key are sorted, and the task waits for their file
    // when it has written the first rows of the next key after the end of its input.
    let keys = [vec![Some(9)], vec![Some(0); 2000], vec![Some(1); 3000]].concat();
    let batch = keyed_batch(&keys, 0)?;
    let sorted = reserved(|store| {
        let mut task = fault_partition_task(store, Mode::Multipart, 1, false);
        let config = SessionConfig::new().with_batch_size(1000);
        task.context = Arc::new(TaskContext::default().with_session_config(config));
        (task, test_stream(&schema, vec![batch]))
    })
    .await?;
    assert!(sorted >= one_row + size, "{sorted} {one_row}");
    Ok(())
}

/// The parts of a file have the same size, and the file is the file
/// that is written to an object store directly.
#[tokio::test]
async fn test_large_file_is_staged_and_published() -> Result<()> {
    let schema = int_schema();
    let batches = large_batches(&schema, 12)?;
    let mut contents = vec![];
    for mode in Mode::ALL {
        let store = FaultStore::new();
        let task = large_file_task(&store, mode);
        let staged = read_files(write_stream(task, test_stream(&schema, batches.clone()))).await?;
        let name = file_name(0, 0, ".parquet");
        // The file is not visible, and the upload is open.
        wait_for_staged(&store, mode, 1).await?;
        let rows = file_rows(&staged);
        assert_eq!(rows.len(), 1);
        let size = rows[0].1;
        if mode == Mode::Multipart {
            let parts: Vec<_> = store
                .requests()
                .into_iter()
                .filter(|x| x.starts_with("PART "))
                .collect();
            let count = size.div_ceil(256 * 1024) as usize;
            assert!(count > 4, "{count}");
            assert_eq!(parts.len(), count);
            let mut expected: Vec<_> = (0..count)
                .map(|i| {
                    let length = (256 * 1024).min(size - 256 * 1024 * i as u64);
                    format!("PART {name} {i} {length}")
                })
                .collect();
            let mut parts = parts;
            parts.sort();
            expected.sort();
            assert_eq!(parts, expected);
            assert_eq!(store.count("CREATE"), 1);
        }
        publish_files(&store.publisher(mode), &staged).await?;
        assert_eq!(store.objects().await?, vec![name.clone()]);
        assert_eq!(store.open_uploads(), Vec::<String>::new());
        let data = read_bytes(store.inner().as_ref(), &name).await?;
        assert_eq!(data.len() as u64, size);
        let (_, written) = read_parquet(data.clone())?;
        assert_eq!(written, concat_batches(&schema, &batches)?);
        contents.push(data);
    }
    assert!(contents[0] == contents[1]);
    Ok(())
}

/// A batch with one column for each type that the Parquet writer supports.
/// The four rows of each type are repeated.
fn all_types_batch(repeat: usize) -> Result<RecordBatch> {
    let mut fields = vec![];
    let mut columns = vec![];
    for values in type_cases()? {
        let values = match values.data_type() {
            DataType::Union(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => continue,
            // The other columns have four rows.
            DataType::Float16 | DataType::Float32 | DataType::Float64 => values.slice(1, 4),
            _ => values,
        };
        let name = format!("c{}", fields.len());
        fields.push(Field::new(name, values.data_type().clone(), true));
        columns.push(values);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    Ok(concat_batches(&schema, &vec![batch; repeat])?)
}

/// Writes the batches with the Arrow writer and the properties
/// that the writer task is expected to use.
fn reference_file_of_batches(
    options: &TableParquetOptions,
    batches: &[RecordBatch],
) -> Result<Vec<u8>> {
    let schema = file_schema(&batches[0].schema());
    let mut options = options.clone();
    options.arrow_schema(&schema);
    options.global.write_batch_size = options.global.data_page_row_count_limit.clamp(1, 1024);
    let props = WriterPropertiesBuilder::try_from(&options)?.build();
    let mut writer = ArrowWriter::try_new_with_options(
        vec![],
        schema,
        ArrowWriterOptions::new().with_properties(props),
    )?;
    let batches = match options.global.content_defined_chunking.enabled {
        true => batches.to_vec(),
        false => combined_batches(batches, options.global.max_row_group_size)?,
    };
    for batch in &batches {
        writer.write(batch)?;
    }
    Ok(writer.into_inner()?)
}

/// The batches as the file writer gives them to the column writers.
///
/// The batches are divided at the rows where the row groups end. The parts
/// with fewer than 1024 rows are combined with the parts after them, until
/// they have 1024 rows, a part with more rows follows, or their row group ends.
fn combined_batches(batches: &[RecordBatch], row_group_rows: usize) -> Result<Vec<RecordBatch>> {
    fn flush(small: &mut Vec<RecordBatch>, out: &mut Vec<RecordBatch>) -> Result<()> {
        if let Some(first) = small.first() {
            out.push(concat_batches(&first.schema(), small.iter())?);
            small.clear();
        }
        Ok(())
    }

    // Batches with dictionaries are not combined.
    if let Some(first) = batches.first()
        && first
            .schema()
            .fields()
            .iter()
            .any(|field| contains_dictionary(field.data_type()))
    {
        return Ok(batches.to_vec());
    }
    let mut out = vec![];
    let mut small = vec![];
    // The rows of the row group, and those of them that are in parts with few rows.
    let (mut rows, mut small_rows) = (0, 0);
    for batch in batches {
        let mut rest = batch.clone();
        while rest.num_rows() > 0 {
            let part = rest.slice(0, rest.num_rows().min(row_group_rows - rows));
            rest = rest.slice(part.num_rows(), rest.num_rows() - part.num_rows());
            rows += part.num_rows();
            if part.num_rows() < 1024 {
                small_rows += part.num_rows();
                small.push(part);
                if small_rows >= 1024 || rows == row_group_rows {
                    flush(&mut small, &mut out)?;
                    small_rows = 0;
                }
            } else {
                flush(&mut small, &mut out)?;
                small_rows = 0;
                out.push(part);
            }
            if rows == row_group_rows {
                rows = 0;
            }
        }
    }
    flush(&mut small, &mut out)?;
    Ok(out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_row_group_byte_limit_applies_to_first_batch() -> Result<()> {
    let mut options = TableParquetOptions::default();
    options.global.dictionary_enabled = Some(false);
    options.global.data_pagesize_limit = 512;
    options.global.data_page_row_count_limit = 16;
    options.global.max_row_group_bytes = Some("9000".parse()?);
    // The values of the first batch alone are larger than the limit.
    let batches = vec![all_types_batch(78)?, all_types_batch(25)?];
    let schema = batches[0].schema();
    let rows: usize = batches.iter().map(|x| x.num_rows()).sum();
    let name = file_name(0, 0, ".parquet");
    let mut files = vec![];
    for limits in slab_cases(&batches) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options = options.clone();
        task.limits = limits;
        run_task(task, &schema, batches.clone()).await?;
        files.push(read_bytes(store.as_ref(), &name).await?);
    }
    let (metadata, data) = read_parquet(files[0].clone())?;
    assert!(data == read_back(&batches)?);
    let row_groups: Vec<_> = metadata
        .row_groups()
        .iter()
        .map(|x| x.num_rows() as usize)
        .collect();
    assert_eq!(row_groups.iter().sum::<usize>(), rows);
    // A row group ends where its values reach the limit,
    // so the first row group ends inside the first batch.
    assert!(row_groups.len() > 2, "{row_groups:?}");
    assert!(row_groups[0] > 1, "{row_groups:?}");
    assert!(row_groups[0] < batches[0].num_rows() / 2, "{row_groups:?}");
    // The rows at which the row groups end do not depend on the size of a slab.
    for file in &files[1..] {
        assert!(file == &files[0]);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_row_group_byte_limit_is_the_size_of_the_values() -> Result<()> {
    // The rows have the same size, and the values are neither encoded in
    // fewer bytes nor compressed, so the size of a row group in the file
    // is about the size of its values, which the limit is for.
    let schema = three_int_schema();
    let source = three_int_batch(0..100_000)?;
    let batches: Vec<_> = (0..100).map(|i| source.slice(i * 1000, 1000)).collect();
    let mut sizes = vec![];
    for limit in [64 * 1024, 256 * 1024, 100 * 1024 * 1024] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options.global.dictionary_enabled = Some(false);
        task.options.global.compression = Some(DFParquetCompression::Uncompressed);
        task.options.global.data_pagesize_limit = 4096;
        task.options.global.max_row_group_bytes = Some(limit.to_string().parse()?);
        run_task(task, &schema, batches.clone()).await?;
        let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
        let (metadata, data) = read_parquet(data)?;
        assert_eq!(data, source);
        let row_groups: Vec<_> = metadata
            .row_groups()
            .iter()
            .map(|x| x.compressed_size() as usize)
            .collect();
        // Each row group but the last has about the size of the limit.
        if let Some((_, full)) = row_groups.split_last() {
            for size in full {
                assert!(*size >= limit * 9 / 10, "{limit} {row_groups:?}");
                assert!(*size <= limit * 11 / 10, "{limit} {row_groups:?}");
            }
        }
        sizes.push(row_groups);
    }
    // The values have 2.4 MB.
    assert!(sizes[0].len() > 30, "{sizes:?}");
    assert!(sizes[1].len() > 8 && sizes[1].len() < 12, "{sizes:?}");
    assert_eq!(sizes[2].len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_jobs_write_the_file_of_the_arrow_writer() -> Result<()> {
    // The batches have different sizes, so that row groups end inside batches.
    let batches = vec![
        all_types_batch(600)?,
        all_types_batch(1)?,
        all_types_batch(900)?,
        all_types_batch(300)?,
    ];
    let schema = batches[0].schema();
    let rows: usize = batches.iter().map(|x| x.num_rows()).sum();

    let mut by_rows = TableParquetOptions::default();
    by_rows.global.max_row_group_size = 3000;
    by_rows.global.data_pagesize_limit = 512;
    by_rows.global.data_page_row_count_limit = 64;
    let mut small = TableParquetOptions::default();
    small.global.max_row_group_size = 700;
    small.global.compression = Some(DFParquetCompression::Snappy);
    let mut plain = TableParquetOptions::default();
    plain.global.dictionary_enabled = Some(false);
    plain.global.writer_version = "2.0".parse()?;
    plain.global.bloom_filter_on_write = true;

    for (i, options) in [by_rows, small, plain].into_iter().enumerate() {
        let expected = reference_file_of_batches(&options, &batches)?;
        for limits in slab_cases(&batches) {
            let case = format!("options {i} {limits:?}");
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut task = test_task(Arc::clone(&store), 0);
            task.options = options.clone();
            task.limits = limits;
            // The upload part size is small, so that the file is uploaded in parts.
            task.part_size = 64 * 1024;
            let staged = run_task(task, &schema, batches.clone()).await?;
            let name = file_name(0, 0, ".parquet");
            assert_eq!(
                file_rows(&staged),
                vec![(name.clone(), expected.len() as u64, rows as u64)],
                "{case}"
            );
            let data = read_bytes(store.as_ref(), &name).await?;
            assert!(data == expected, "{case}");
            let (metadata, _) = read_parquet(data)?;
            if i == 0 {
                assert_eq!(metadata.num_row_groups(), rows.div_ceil(3000));
            } else if i == 1 {
                assert_eq!(metadata.num_row_groups(), rows.div_ceil(700));
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_jobs_with_row_limit_and_partitions() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = partitioned_schema();
    let rows: Vec<(i64, i32, &str)> = (0..5000).map(|i| (i, (i % 2) as i32, "x")).collect();
    let mut task = partition_task(Arc::clone(&store), 0, &["a"]);
    task.max_records_per_file = 2000;
    task.options.global.max_row_group_size = 1500;
    let staged = run_task(task, &schema, vec![partitioned_batch(&rows)?]).await?;
    let mut staged = file_rows(&staged);
    staged.sort();
    let files = list_files(store.as_ref()).await?;
    // Each directory has 2500 rows, and the row limit applies to
    // the files of each directory.
    let name =
        |a: i32, counter: usize| format!("table/a={a}/part-00000-{WRITE_ID}.c{counter:03}.parquet");
    assert_eq!(
        staged,
        vec![
            (name(0, 0), files[0].1, 2000),
            (name(0, 1), files[1].1, 500),
            (name(1, 0), files[2].1, 2000),
            (name(1, 1), files[3].1, 500),
        ]
    );
    let directories = read_directories(store.as_ref()).await?;
    assert_eq!(directories["table/a=0"].len(), 2500);
    assert_eq!(directories["table/a=1"].len(), 2500);
    Ok(())
}

/// The rows that are read from a file of the batches. The data types of some
/// columns of the batches are read as other data types.
fn read_back(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let file = reference_file_of_batches(&TableParquetOptions::default(), batches)?;
    Ok(read_parquet(Bytes::from(file))?.1)
}

/// Writes the batches to a file without a writer task, which rejects the data types
/// that cannot be encoded before it creates a file.
async fn write_file_without_task(
    store: &Arc<dyn ObjectStore>,
    options: &TableParquetOptions,
    limits: Arc<EncodeLimits>,
    batches: &[RecordBatch],
) -> Result<()> {
    let schema = batches[0].schema();
    let mut options = options.clone();
    options.arrow_schema(&schema);
    let mut writer = default_file_writer(
        Arc::clone(store),
        schema,
        WriterPropertiesBuilder::try_from(&options)?.build(),
        limits,
    )?;
    for batch in batches {
        writer.write(batch).await?;
    }
    writer.close().await?;
    Ok(())
}

/// A batch with a column in the middle that the Arrow writer cannot encode.
fn batch_with_column_that_is_not_encoded() -> Result<RecordBatch> {
    let intervals: ArrayRef = Arc::new(IntervalMonthDayNanoArray::from(vec![
            IntervalMonthDayNano::new(1, 2, 3);
            2000
        ]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", intervals.data_type().clone(), true),
        Field::new("c", DataType::Int64, true),
    ]));
    let integers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..2000));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::clone(&integers), intervals, integers],
    )?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_encoding_reports_error_of_job() -> Result<()> {
    let tasks = alive_tasks();
    let batch = batch_with_column_that_is_not_encoded()?;
    for byte_limit in [false, true] {
        let mut options = TableParquetOptions::default();
        options.global.max_row_group_size = 1500;
        if byte_limit {
            options.global.max_row_group_bytes = Some("65536".parse()?);
        }
        // The error is found when the row group is added to the file,
        // or when the file is completed.
        for batches in [1, 20] {
            let batches = vec![batch.clone(); batches];
            let Err(expected) = reference_file_of_batches(&options, &batches) else {
                return Err(internal_datafusion_err!("expected an error"));
            };
            for limits in slab_cases(&batches) {
                let case = format!("{limits:?}");
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let Err(actual) = write_file_without_task(&store, &options, limits, &batches).await
                else {
                    return Err(internal_datafusion_err!("expected an error"));
                };
                assert_eq!(
                    actual.strip_backtrace(),
                    expected.strip_backtrace(),
                    "{case}"
                );
                assert_eq!(list_files(store.as_ref()).await?, vec![]);
                // The jobs of the other columns end with the file.
                wait_for_tasks(tasks).await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_jobs_are_not_used_with_content_defined_chunking() -> Result<()> {
    // Content-defined chunking keeps state across the row groups of a column,
    // so the columns are encoded in order and the option keeps its effect.
    let batches = vec![all_types_batch(600)?, all_types_batch(600)?];
    let schema = batches[0].schema();
    let mut options = TableParquetOptions::default();
    options.global.content_defined_chunking.enabled = true;
    options.global.max_row_group_size = 1000;
    let expected = reference_file_of_batches(&options, &batches)?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = test_task(Arc::clone(&store), 0);
    task.options = options;
    run_task(task, &schema, batches).await?;
    let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
    assert!(data == expected);
    Ok(())
}

/// The data type with a list in place of each list view, at any depth,
/// and with dictionaries and run-end encodings unwrapped to their values.
fn list_type(data_type: &DataType) -> DataType {
    let list = |field: &Arc<Field>| {
        let mut nullable = field.is_nullable();
        let mut current = field.data_type();
        loop {
            match current {
                DataType::Dictionary(_, v) => current = v,
                DataType::RunEndEncoded(_, v) => {
                    nullable |= v.is_nullable();
                    current = v.data_type();
                }
                _ => break,
            }
        }
        let data_type = list_type(current);
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable),
        )
    };
    match data_type {
        DataType::RunEndEncoded(_, field) => list_type(field.data_type()),
        DataType::Dictionary(_, value) => list_type(value),
        DataType::ListView(field) | DataType::List(field) => DataType::List(list(field)),
        DataType::LargeListView(field) | DataType::LargeList(field) => {
            DataType::LargeList(list(field))
        }
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(list(field), *size),
        DataType::Map(field, sorted) => DataType::Map(list(field), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(list).collect()),
        other => other.clone(),
    }
}

/// Rows with list views at the top and in each nested data type. The rows
/// are in the reverse order of their lists in the arrays of the values,
/// as rows are after a sort.
fn reversed_list_view_batch(rows: usize) -> Result<RecordBatch> {
    let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..rows as i64).map(|i| match i % 7 {
            3 => None,
            5 => Some(vec![]),
            _ => Some(vec![Some(i), None, Some(i + 1)]),
        }),
    ));
    let item = Arc::new(Field::new_list_field(DataType::Int64, true));
    let views = cast(&lists, &DataType::ListView(Arc::clone(&item)))?;
    let large = cast(&lists, &DataType::LargeListView(item))?;
    let view = Arc::new(Field::new_list_field(views.data_type().clone(), true));
    let one_each = || OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(1, rows));
    let nested = StructArray::try_new(
        vec![Field::new("a", views.data_type().clone(), true)].into(),
        vec![Arc::clone(&views)],
        None,
    )?;
    let listed = ListArray::try_new(Arc::clone(&view), one_each(), Arc::clone(&views), None)?;
    let viewed = ListViewArray::try_new(
        Arc::clone(&view),
        (0..rows as i32).collect(),
        std::iter::repeat_n(1, rows).collect(),
        Arc::clone(&views),
        None,
    )?;
    let sized = FixedSizeListArray::try_new(Arc::clone(&view), 1, Arc::clone(&views), None)?;
    let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..rows).map(|i| format!("k{i}")),
    ));
    let entries = StructArray::try_new(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", views.data_type().clone(), true),
        ]
        .into(),
        vec![keys, Arc::clone(&views)],
        None,
    )?;
    let entries_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let map = MapArray::try_new(entries_field, one_each(), entries, None, false)?;
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("views", views),
        ("large", large),
        ("nested", Arc::new(nested)),
        ("listed", Arc::new(listed)),
        ("viewed", Arc::new(viewed)),
        ("sized", Arc::new(sized)),
        ("map", Arc::new(map)),
        ("id", Arc::new(Int64Array::from_iter_values(0..rows as i64))),
    ];
    let reversed = UInt32Array::from_iter_values((0..rows as u32).rev());
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
        .collect();
    let columns = columns
        .iter()
        .map(|(_, column)| Ok(take(column, &reversed, None)?))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// The Arrow writer panics with content-defined chunking for list views whose
/// lists are not in the order of the rows, so the file writer puts the lists
/// in that order. The ordering can be removed when the Arrow writer writes
/// the rows itself, which this test reports.
#[tokio::test]
async fn test_list_views_in_any_order_are_written_with_content_defined_chunking() -> Result<()> {
    let batch = reversed_list_view_batch(100)?;
    let schema = batch.schema();
    let mut options = TableParquetOptions::default();
    options.global.content_defined_chunking.enabled = true;
    let reference = {
        let (options, batch) = (options.clone(), batch.clone());
        tokio::task::spawn_blocking(move || reference_file_of_batches(&options, &[batch])).await
    };
    assert!(
        reference.is_err_and(|e| e.is_panic()),
        "the Arrow writer writes list views in any order"
    );
    for chunking in [true, false] {
        options.global.content_defined_chunking.enabled = chunking;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options = options.clone();
        // The rows arrive in several batches, with and without rows of their own order.
        let batches = vec![batch.slice(0, 40), batch.slice(40, 1), batch.slice(41, 59)];
        run_task(task, &schema, batches).await?;
        let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
        let (_, rows) = read_parquet(data)?;
        assert_eq!(rows.num_rows(), batch.num_rows());
        for (field, (expected, actual)) in schema
            .fields()
            .iter()
            .zip(batch.columns().iter().zip(rows.columns()))
        {
            let data_type = list_type(field.data_type());
            assert_eq!(
                &cast(actual, &data_type)?,
                &cast(expected, &data_type)?,
                "{}, chunking {chunking}",
                field.name()
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_encoded_list_views_are_written_with_content_defined_chunking() -> Result<()> {
    use datafusion::arrow::array::Int8Array;

    let item = Arc::new(Field::new_list_field(DataType::Int64, true));
    let base_lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(10), Some(20)]),
        Some(vec![Some(30)]),
        None,
    ]));
    let list_view = cast(&base_lists, &DataType::ListView(Arc::clone(&item)))?;
    let large_list_view = cast(&base_lists, &DataType::LargeListView(Arc::clone(&item)))?;

    // Repeated and descending keys/runs expand via `take` to non-monotonic ListView offsets,
    // which panics in `parquet` 60.2.0 `slice_for_chunk` unless expanded before `ordered`.
    let dict_keys = Int8Array::from(vec![Some(1), Some(0), Some(1), None, Some(0), Some(2)]);
    let dict_lv: ArrayRef = Arc::new(DictionaryArray::try_new(
        dict_keys.clone(),
        Arc::clone(&list_view),
    )?);
    let dict_llv: ArrayRef = Arc::new(DictionaryArray::try_new(
        dict_keys,
        Arc::clone(&large_list_view),
    )?);

    let run_ends = Int32Array::from(vec![2, 4, 6]);
    let ree_lv: ArrayRef = Arc::new(RunArray::try_new(&run_ends, list_view.as_ref())?);
    let ree_llv: ArrayRef = Arc::new(RunArray::try_new(&run_ends, large_list_view.as_ref())?);

    // Non-nullable Struct child field wrapping a RunEndEncoded array whose values field is nullable
    // (with logical nulls masked by the outer Struct null buffer).
    let nested_struct: ArrayRef = Arc::new(StructArray::try_new(
        vec![
            Field::new("ree_lv", ree_lv.data_type().clone(), false),
            Field::new("dict_lv", dict_lv.data_type().clone(), true),
        ]
        .into(),
        vec![Arc::clone(&ree_lv), Arc::clone(&dict_lv)],
        Some(NullBuffer::from(vec![true, true, true, true, false, false])),
    )?);

    let schema = Arc::new(Schema::new(vec![
        Field::new("dict_lv", dict_lv.data_type().clone(), true),
        Field::new("dict_llv", dict_llv.data_type().clone(), true),
        Field::new("ree_lv", ree_lv.data_type().clone(), false),
        Field::new("ree_llv", ree_llv.data_type().clone(), false),
        Field::new("nested", nested_struct.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![dict_lv, dict_llv, ree_lv, ree_llv, nested_struct],
    )?;

    let mut options = TableParquetOptions::default();
    options.global.content_defined_chunking.enabled = true;
    let reference = {
        let (options, batch) = (options.clone(), batch.clone());
        tokio::task::spawn_blocking(move || reference_file_of_batches(&options, &[batch])).await
    };
    assert!(
        reference.is_err_and(|e| e.is_panic()),
        "the Arrow writer writes encoded list views with repeated offsets"
    );

    for chunking in [true, false] {
        options.global.content_defined_chunking.enabled = chunking;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options = options.clone();
        run_task(task, &schema, vec![batch.clone()]).await?;
        let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
        let (_, rows) = read_parquet(data)?;
        assert_eq!(rows.num_rows(), batch.num_rows());
        for (field, (expected, actual)) in schema
            .fields()
            .iter()
            .zip(batch.columns().iter().zip(rows.columns()))
        {
            let data_type = list_type(field.data_type());
            assert_eq!(
                &cast(actual, &data_type)?,
                &cast(expected, &data_type)?,
                "{}, chunking {chunking}",
                field.name()
            );
        }
    }
    Ok(())
}

/// Verifies that content-defined chunking writes a Parquet v2 boolean column
/// cleanly when a chunk boundary coincides with a data-page boundary.
#[tokio::test]
async fn test_boolean_column_is_written_with_content_defined_chunking() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Boolean, false)]));
    let mut rng = TestRng(7);
    let values: BooleanArray = (0..500_000)
        .map(|_| Some(rng.next().is_multiple_of(2)))
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = test_task(Arc::clone(&store), 0);
    task.options.global.writer_version = "2.0".parse()?;
    task.options.global.data_pagesize_limit = 1024;
    task.options.global.content_defined_chunking.enabled = true;
    task.options.global.content_defined_chunking.min_chunk_size = 8 * 1024;
    task.options.global.content_defined_chunking.max_chunk_size = 16 * 1024;
    run_task(task, &schema, vec![batch.clone()]).await?;
    let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
    let (_, rows) = read_parquet(data)?;
    assert_eq!(rows.columns(), batch.columns());
    Ok(())
}

#[tokio::test]
#[ignore = "slow test"]
async fn test_row_groups_end_where_the_options_say() -> Result<()> {
    // The batches have 4, 100, 8, 0 and 200 rows, so that row groups end
    // before, at and inside the batches for the row limits below.
    let batches = vec![
        all_types_batch(1)?,
        all_types_batch(25)?,
        all_types_batch(2)?,
        all_types_batch(0)?,
        all_types_batch(50)?,
    ];
    let schema = batches[0].schema();
    let rows: usize = batches.iter().map(|x| x.num_rows()).sum();
    let input = read_back(&batches)?;

    let mut cases = vec![];
    for limit in [1, 4, 7, 100, 104, 312, 1024 * 1024] {
        let mut options = TableParquetOptions::default();
        options.global.max_row_group_size = limit;
        cases.push((options, Some(rows.div_ceil(limit))));
    }
    // The first two limits are below the size of the values of the batches,
    // so row groups end inside batches.
    for limit in ["9000", "24000", "1073741824"] {
        let mut options = TableParquetOptions::default();
        // The size of the encoded data follows the number of rows
        // without dictionaries and with small pages.
        options.global.dictionary_enabled = Some(false);
        options.global.data_pagesize_limit = 512;
        options.global.data_page_row_count_limit = 16;
        options.global.max_row_group_bytes = Some(limit.parse()?);
        cases.push((options, None));
    }
    let mut both = TableParquetOptions::default();
    both.global.max_row_group_size = 100;
    both.global.max_row_group_bytes = Some("65536".parse()?);
    both.global.writer_version = "2.0".parse()?;
    both.global.bloom_filter_on_write = true;
    cases.push((both, None));

    let mut row_groups = vec![];
    for (i, (options, expected_row_groups)) in cases.into_iter().enumerate() {
        let name = file_name(0, 0, ".parquet");
        let mut files = vec![];
        for limits in slab_cases(&batches) {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut task = test_task(Arc::clone(&store), 0);
            task.options = options.clone();
            task.limits = limits;
            let staged = run_task(task, &schema, batches.clone()).await?;
            let data = read_bytes(store.as_ref(), &name).await?;
            assert_eq!(
                file_rows(&staged),
                vec![(name.clone(), data.len() as u64, rows as u64)],
                "case {i}"
            );
            files.push(data);
        }
        // The file does not depend on the size of a slab.
        for file in &files[1..] {
            assert!(file == &files[0], "case {i}");
        }
        // The file is the file of the Arrow writer when the size
        // of a row group is not limited in bytes.
        if options.global.max_row_group_bytes.is_none() {
            let expected = reference_file_of_batches(&options, &batches)?;
            assert!(files[0] == expected, "case {i}");
        }
        let (metadata, data) = read_parquet(files[0].clone())?;
        assert!(data == input, "case {i}");
        if let Some(expected_row_groups) = expected_row_groups {
            assert_eq!(metadata.num_row_groups(), expected_row_groups, "case {i}");
        }
        row_groups.push(
            metadata
                .row_groups()
                .iter()
                .map(|x| x.num_rows() as usize)
                .collect::<Vec<_>>(),
        );
    }
    // The byte limits give fewer row groups as they increase.
    assert!(row_groups[7].len() > row_groups[8].len(), "{row_groups:?}");
    assert!(row_groups[8].len() > 1, "{row_groups:?}");
    assert_eq!(row_groups[9], vec![rows]);
    // Row groups end inside batches, which end at the rows 4, 104, 112 and 312.
    for case in [7, 8] {
        let mut end = 0;
        let ends: Vec<_> = row_groups[case]
            .iter()
            .map(|x| {
                end += x;
                end
            })
            .collect();
        assert!(
            ends.iter().any(|x| ![4, 104, 112, 312].contains(x)),
            "{row_groups:?}"
        );
    }
    // No row group has more rows than the row limit when both limits are set.
    assert!(row_groups[10].iter().all(|x| *x <= 100), "{row_groups:?}");
    Ok(())
}

#[tokio::test]
async fn test_file_without_rows_is_the_file_of_the_arrow_writer() -> Result<()> {
    let schema = all_types_batch(1)?.schema();
    let options = TableParquetOptions::default();
    let expected = reference_file_of_batches(&options, &[RecordBatch::new_empty(schema.clone())])?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    run_task(test_task(Arc::clone(&store), 0), &schema, vec![]).await?;
    let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
    assert!(data == expected);
    Ok(())
}

/// Waits until the row groups of the file that have all their rows are in the file.
async fn wait_for_row_groups(writer: &mut ParquetFileWriter, schema: &SchemaRef) -> Result<()> {
    for _ in 0..500 {
        // The row groups that are completed are added to the file when a batch is written.
        writer
            .write(&RecordBatch::new_empty(Arc::clone(schema)))
            .await?;
        if writer.row_groups_in_flight() == 0 {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Err(internal_datafusion_err!(
        "the row groups are not in the file"
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_file_writer_memory_size() -> Result<()> {
    const PART_SIZE: usize = 256 * 1024;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = int_schema();
    // A row group has 1.6 MB of values, which exceeds the size of the encoded data
    // that the writer keeps before the data is handed to the upload.
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_compression(Compression::UNCOMPRESSED)
        .set_max_row_group_row_count(Some(200_000))
        .build();
    let mut writer = file_writer(
        store,
        Path::from("file.parquet"),
        Arc::clone(&schema),
        props,
        false,
        PART_SIZE,
        test_resources(EncodeLimits::new()),
    )?;
    assert_eq!(writer.memory_size(), 0);
    // The rows of a row group are the memory of the file, whether they are
    // encoded or not: the values are not compressed.
    assert!(!writer.write(&int_batch(&schema, 0..199_999)?).await?);
    assert!(writer.memory_size() >= 199_999 * 8);
    assert!(writer.write(&int_batch(&schema, 0..1)?).await?);
    // After the row group is in the file, the file has the encoded data that
    // is not stored and the retained capacity of the file buffer (capped at
    // twice the 1 MiB upload threshold).
    wait_for_row_groups(&mut writer, &schema).await?;
    assert!(writer.memory_size() > 0);
    assert!(writer.memory_size() <= 2 * 1024 * 1024 + PART_SIZE);
    let file = writer.close().await?;
    assert_eq!(file.num_rows, 200_000);
    assert!(file.size > 1_600_000);

    // Even after appending a 6.4 MB uncompressed column chunk, the replacement
    // file buffer capacity is capped at 2 MiB instead of pinning the peak chunk size.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_compression(Compression::UNCOMPRESSED)
        .set_max_row_group_row_count(Some(800_000))
        .build();
    let mut writer = file_writer(
        store,
        Path::from("large-chunk.parquet"),
        Arc::clone(&schema),
        props,
        false,
        PART_SIZE,
        test_resources(EncodeLimits::new()),
    )?;
    assert!(writer.write(&int_batch(&schema, 0..800_000)?).await?);
    wait_for_row_groups(&mut writer, &schema).await?;
    assert!(writer.memory_size() <= 2 * 1024 * 1024 + PART_SIZE);
    let file = writer.close().await?;
    assert_eq!(file.num_rows, 800_000);
    Ok(())
}

/// A generator of numbers for tests that are reproducible from a seed.
struct TestRng(u64);

impl TestRng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit.max(1) as u64) as usize
    }

    fn choose<T: Copy>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())]
    }
}

/// Writes a file with batches, options and a size of a slab that are derived
/// from the seed. The file must be the file of the Arrow writer, or the file
/// of a writer with the default size of a slab when the size of a row group
/// is limited in bytes.
async fn check_encoding_with_random_settings(
    source: RecordBatch,
    seed: u64,
    shared: Arc<EncodeLimits>,
) -> Result<()> {
    let mut rng = TestRng(seed);
    // The batches are slices of one batch, as the batches of a query often are.
    let mut batches = vec![];
    let mut offset = 0;
    let largest = rng.choose(&[1, 7, 64, 300]);
    while offset < source.num_rows() {
        let rows = (1 + rng.below(largest)).min(source.num_rows() - offset);
        batches.push(source.slice(offset, rows));
        offset += rows;
    }
    let mut options = TableParquetOptions::default();
    options.global.max_row_group_size = rng.choose(&[5, 50, 257, 1024 * 1024]);
    if rng.below(4) == 0 {
        // The size of the encoded data follows the number of rows
        // without dictionaries and with small pages.
        options.global.dictionary_enabled = Some(false);
        options.global.data_pagesize_limit = 512;
        options.global.data_page_row_count_limit = 16;
        options.global.max_row_group_bytes = Some((5000 + rng.below(30000)).to_string().parse()?);
    }
    if rng.below(4) == 0 {
        options.global.writer_version = "2.0".parse()?;
        options.global.bloom_filter_on_write = true;
    }
    // A slab has at least the size of the largest batch, so that no batch is divided.
    let slab = largest_batch(&batches) * rng.choose(&[1, 3, 50]);
    let limits = if rng.below(3) == 0 {
        // The limits are shared with the other files of the test.
        shared
    } else {
        EncodeLimits::with_slab_bytes(slab)
    };
    let case = format!("seed {seed} {limits:?}");
    let name = file_name(0, 0, ".parquet");
    let expected = if options.global.max_row_group_bytes.is_none() {
        reference_file_of_batches(&options, &batches)?
    } else {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options = options.clone();
        run_task(task, &source.schema(), batches.clone()).await?;
        read_bytes(store.as_ref(), &name).await?.to_vec()
    };
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = test_task(Arc::clone(&store), 0);
    task.options = options;
    task.limits = limits;
    task.part_size = rng.choose(&[64 * 1024, 10 * 1024 * 1024]);
    run_task(task, &source.schema(), batches).await?;
    let data = read_bytes(store.as_ref(), &name).await?;
    assert!(data == expected, "{case}");
    let (_, data) = read_parquet(data)?;
    assert!(data == read_back(std::slice::from_ref(&source))?, "{case}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow test"]
async fn test_encoding_with_random_settings_writes_the_same_file() -> Result<()> {
    let source = all_types_batch(100)?;
    // The files are written at the same time, so that their jobs share the threads
    // of the runtime, and some of the files share their limits.
    let shared = EncodeLimits::with_slab_bytes(100_000);
    let tasks: Vec<_> = (0..200)
        .map(|seed| {
            tokio::spawn(check_encoding_with_random_settings(
                source.clone(),
                seed,
                Arc::clone(&shared),
            ))
        })
        .collect();
    for task in tasks {
        task.await
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_slab_size_does_not_change_the_files_of_a_file_row_limit() -> Result<()> {
    let batches = vec![all_types_batch(700)?, all_types_batch(550)?];
    let schema = batches[0].schema();
    let mut outputs = vec![];
    for limits in slab_cases(&batches) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.limits = limits;
        task.max_records_per_file = 1000;
        task.options.global.max_row_group_size = 300;
        let staged = run_task(task, &schema, batches.clone()).await?;
        let mut files = vec![];
        for (name, _) in list_files(store.as_ref()).await? {
            let data = read_bytes(store.as_ref(), &name).await?;
            files.push((name, data));
        }
        outputs.push((file_rows(&staged), files));
    }
    // A file is completed when it has 1000 rows,
    // and the next file receives rows while the file is completed.
    let rows: Vec<_> = outputs[0].0.iter().map(|x| x.2).collect();
    assert_eq!(rows, vec![1000; 5]);
    for output in &outputs[1..] {
        assert!(output == &outputs[0]);
    }
    Ok(())
}

fn three_int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("c", DataType::Int64, true),
    ]))
}

fn three_int_batch(values: std::ops::Range<i64>) -> Result<RecordBatch> {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    Ok(RecordBatch::try_new(
        three_int_schema(),
        vec![Arc::clone(&column), Arc::clone(&column), column],
    )?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_rows_are_counted_by_the_size_of_their_values() -> Result<()> {
    // The batches are slices of large arrays, and the strings are views of one buffer.
    let rows = 100_000;
    let integers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
    let strings: ArrayRef =
        Arc::new(StringViewArray::from_iter_values((0..rows).map(|i| {
            format!("a string that is not stored in the view {i:08}")
        })));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8View, true),
    ]));
    let source = RecordBatch::try_new(Arc::clone(&schema), vec![integers, strings])?;
    assert!(source.get_array_memory_size() > 4 * 1024 * 1024);
    let batches: Vec<_> = (0..50).map(|i| source.slice(i * 2000, 2000)).collect();

    let mut options = TableParquetOptions::default();
    options.global.max_row_group_size = 30_000;
    let expected = reference_file_of_batches(&options, &batches)?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The values of a batch have 16 KB of integers and 128 KB of strings,
    // and the buffers of a batch have more than 4 MB.
    let mut options = options.clone();
    options.arrow_schema(&schema);
    let mut writer = default_file_writer(
        Arc::clone(&store),
        Arc::clone(&schema),
        WriterPropertiesBuilder::try_from(&options)?.build(),
        EncodeLimits::with_slab_bytes(256 * 1024),
    )?;
    writer.write(&batches[0]).await?;
    assert_eq!(writer.memory_size(), 2000 * 8 + 2000 * 16 + 2000 * 48);
    for batch in &batches[1..] {
        writer.write(batch).await?;
    }
    writer.close().await?;
    let data = read_bytes(store.as_ref(), "file.parquet").await?;
    assert!(data == expected);
    Ok(())
}

#[test]
fn test_logical_size_of_arrays() -> Result<()> {
    let integers = Int64Array::from_iter_values(0..1000);
    assert_eq!(logical_size(&integers), 8000);
    assert_eq!(logical_size(&integers.slice(10, 20)), 160);

    let strings = StringArray::from_iter_values((0..1000).map(|i| format!("{i:010}")));
    assert_eq!(logical_size(&strings), 1001 * 4 + 10_000);
    assert_eq!(logical_size(&strings.slice(10, 20)), 21 * 4 + 200);

    // A view has 16 bytes. Values of up to 12 bytes are stored in the view.
    let views = StringViewArray::from_iter_values((0..1000).map(|i| {
        if i % 2 == 0 {
            format!("{i:030}")
        } else {
            format!("{i:05}")
        }
    }));
    assert_eq!(logical_size(&views), 1000 * 16 + 500 * 30);
    assert_eq!(logical_size(&views.slice(10, 20)), 20 * 16 + 10 * 30);
    assert!(views.slice(10, 20).get_array_memory_size() > 15_000);
    let binary_views = BinaryViewArray::from_iter_values((0..10).map(|_| [7u8; 100]));
    assert_eq!(logical_size(&binary_views.slice(2, 3)), 3 * 16 + 300);

    // The views of a column inside a struct are counted in the same way.
    let fields = vec![
        Arc::new(Field::new("x", DataType::Int64, true)),
        Arc::new(Field::new("y", DataType::Utf8View, true)),
    ];
    let nested = StructArray::try_new(
        fields.into(),
        vec![
            Arc::new(integers.clone()) as ArrayRef,
            Arc::new(views) as ArrayRef,
        ],
        None,
    )?;
    assert_eq!(logical_size(&nested.slice(10, 20)), 160 + 20 * 16 + 10 * 30);

    // The values of a list are counted for the rows of the array.
    // Each list has three values, and a list has an offset of 4 bytes.
    let field = Arc::new(Field::new_list_field(DataType::Int64, true));
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(3, 300));
    let values: ArrayRef = Arc::new(integers.slice(0, 900));
    let lists = ListArray::try_new(Arc::clone(&field), offsets, values, None)?;
    assert_eq!(logical_size(&lists), 301 * 4 + 900 * 8);
    assert_eq!(logical_size(&lists.slice(10, 20)), 21 * 4 + 60 * 8);
    // The lists of a list are counted for the rows of the array as well.
    let outer = Arc::new(Field::new_list_field(lists.data_type().clone(), true));
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(2, 150));
    let nested = ListArray::try_new(outer, offsets, Arc::new(lists), None)?;
    assert_eq!(
        logical_size(&nested.slice(10, 20)),
        21 * 4 + 41 * 4 + 120 * 8
    );

    // The entries of a map are counted for the rows of the array.
    let mut maps = MapBuilder::new(None, Int64Builder::new(), Int64Builder::new());
    for i in 0..100 {
        for j in 0..5 {
            maps.keys().append_value(i);
            maps.values().append_value(j);
        }
        maps.append(true)?;
    }
    let maps = maps.finish();
    assert_eq!(logical_size(&maps.slice(10, 20)), 21 * 4 + 100 * 16);

    // The values of a dictionary are counted in proportion to the rows.
    let values = Int64Array::from_iter_values(0..100);
    let keys = Int32Array::from_iter_values((0..1000).map(|i| i % 100));
    let dictionary = DictionaryArray::new(keys, Arc::new(values));
    assert_eq!(logical_size(&dictionary), 1000 * 4 + 100 * 8);
    assert_eq!(logical_size(&dictionary.slice(10, 20)), 20 * 4 + 20 * 8);

    // The values of a list of a fixed size are counted for the rows of the array.
    let field = Arc::new(Field::new_list_field(DataType::Int64, false));
    let values = Int64Array::from_iter_values(0..300);
    let fixed = FixedSizeListArray::try_new(field, 3, Arc::new(values), None)?;
    assert_eq!(logical_size(&fixed), 300 * 8);
    assert_eq!(logical_size(&fixed.slice(10, 20)), 60 * 8);
    Ok(())
}

#[test]
fn test_row_group_fit_enforces_row_group_and_per_column_limits() {
    const MB: usize = 1024 * 1024;
    // Zero-byte batches fit completely without dividing by zero.
    assert_eq!(
        row_group_fit(100, &[0, 0], 0, usize::MAX, 128 * MB, [0, 0]),
        100
    );
    // Batch 0 on a brand-new row group enforces `max_column_chunk_bytes` immediately.
    assert_eq!(
        row_group_fit(100, &[256 * MB, 0], 256 * MB, usize::MAX, 128 * MB, [0, 0]),
        50
    );
    // Wide batch where each of 10 columns is 64 MiB (<= 128 MiB) fits all 100 rows (640 MiB total).
    assert_eq!(
        row_group_fit(100, &[64 * MB; 10], 640 * MB, usize::MAX, 128 * MB, [0; 10]),
        100
    );
    // Whole-row-group `byte_room` caps rows when tighter than per-column room.
    assert_eq!(
        row_group_fit(100, &[64 * MB; 10], 640 * MB, 256 * MB, 128 * MB, [0; 10]),
        40
    );
    // Explicit `max_row_group_bytes` (`max_column_chunk_bytes == usize::MAX`) ignores per-column cap.
    assert_eq!(
        row_group_fit(100, &[256 * MB], 256 * MB, 64 * MB, usize::MAX, [0]),
        25
    );
    // Partially filled open row group limits by the tightest remaining column room.
    assert_eq!(
        row_group_fit(
            100,
            &[56 * MB, 56 * MB],
            112 * MB,
            usize::MAX,
            128 * MB,
            [100 * MB, 10 * MB]
        ),
        50
    );
    // Full column returns 0 rows so the caller seals the open row group first.
    assert_eq!(
        row_group_fit(100, &[1, 0], 1, usize::MAX, 128 * MB, [128 * MB, 0]),
        0
    );
}

#[test]
fn test_logical_size_of_a_slice_follows_its_rows() -> Result<()> {
    // The row groups of a file end by the size of their values, so a slice
    // of a few rows must not have the size of the array that it is a slice of.
    let batch = all_types_batch(100)?;
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let whole = logical_size(column.as_ref());
        let slice = logical_size(column.slice(200, 4).as_ref());
        assert!(
            slice * 20 <= whole.max(1) * 3,
            "{field}: {slice} of {whole}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_encoding_reports_batch_with_other_columns() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    let integers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::clone(&integers), Arc::clone(&integers)],
    )?;
    // The second batch does not have the columns of the schema of the input.
    let other = RecordBatch::try_new(int_schema(), vec![integers])?;
    for limits in slab_cases(std::slice::from_ref(&batch)) {
        let case = format!("{limits:?}");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.limits = limits;
        let result = run_task(task, &schema, vec![batch.clone(), other.clone()]).await;
        assert!(
            matches!(&result, Err(e) if e.to_string().contains(
                "Incompatible schema: writer has 2 top-level fields but batch has 1 columns"
            )),
            "{case} {result:?}"
        );
        assert_eq!(list_files(store.as_ref()).await?, vec![]);
    }
    Ok(())
}

/// Waits until the runtime has no more tasks than the given number.
async fn wait_for_tasks(tasks: usize) -> Result<()> {
    for _ in 0..500 {
        if alive_tasks() <= tasks {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Err(internal_datafusion_err!(
        "expected {tasks} tasks but found {}",
        alive_tasks()
    ))
}

async fn check_dropped_file_writer_ends_its_jobs() -> Result<()> {
    let tasks = alive_tasks();
    let schema = three_int_schema();
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1000));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::clone(&column),
            Arc::clone(&column),
            Arc::clone(&column),
        ],
    )?;
    for (byte_limit, slab) in [
        (false, 64 * 1024),
        (false, 64 * 1024 * 1024),
        (true, 64 * 1024),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut props = WriterProperties::builder().set_max_row_group_row_count(Some(10_000));
        if byte_limit {
            props = props.set_max_row_group_bytes(Some(1024 * 1024 * 1024));
        }
        let mut writer = default_file_writer(
            Arc::clone(&store),
            Arc::clone(&schema),
            props.build(),
            EncodeLimits::with_slab_bytes(slab),
        )?;
        // The third row group is receiving rows when the writer is dropped,
        // and it has rows that no job has received.
        for _ in 0..25 {
            writer.write(&batch).await?;
        }
        assert!(writer.row_groups_in_flight() > 0);
        drop(writer);
        for _ in 0..500 {
            if Arc::strong_count(&column) == 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // The batch has the remaining references.
        assert_eq!(Arc::strong_count(&column), 4);
        wait_for_tasks(tasks).await?;
        assert_eq!(list_files(store.as_ref()).await?, vec![]);
    }
    Ok(())
}

#[tokio::test]
async fn test_dropped_file_writer_ends_its_jobs() -> Result<()> {
    // The jobs do not run before the writer is dropped unless the writer waits,
    // since the runtime of the test has one thread.
    check_dropped_file_writer_ends_its_jobs().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_dropped_file_writer_ends_its_running_jobs() -> Result<()> {
    check_dropped_file_writer_ends_its_jobs().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_dropped_file_writer_stops_a_job_that_is_encoding() -> Result<()> {
    let tasks = alive_tasks();
    // The row group has 1.6 GB of values in 400 batches of the same arrays,
    // which take many seconds to encode. The job of the column is encoding
    // when the writer is dropped, and it stops at the next batch instead of
    // encoding the rest of its rows.
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, true)]));
    let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..20_000).map(|i| format!("{i:0200}")),
    ));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![strings])?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut writer = default_file_writer(
        Arc::clone(&store),
        Arc::clone(&schema),
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(100_000_000))
            .set_max_row_group_bytes(Some(usize::MAX))
            .set_compression(Compression::ZSTD(Default::default()))
            .build(),
        EncodeLimits::with_slab_bytes(usize::MAX),
    )?;
    for _ in 0..400 {
        writer.write(&batch).await?;
    }
    let closing = tokio::spawn(async move { writer.close().await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!closing.is_finished());
    let start = std::time::Instant::now();
    closing.abort();
    wait_for_tasks(tasks).await?;
    assert!(start.elapsed() < std::time::Duration::from_secs(2));
    assert_eq!(list_files(store.as_ref()).await?, vec![]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_canceled_task_with_jobs_removes_staged_files_and_ends_tasks() -> Result<()> {
    let tasks = alive_tasks();
    let schema = int_schema();
    // The input does not end, so the task waits for more data after it
    // has staged its first file, with row groups of the second file
    // that are not in the file yet.
    let mut batches = seven_row_batches(&schema, 3)?;
    batches.push(int_batch(&schema, 21..23)?);
    for limits in slab_cases(&batches) {
        let store = FaultStore::new();
        let input = task_input(&schema, batches.clone(), false);
        let mut task = fault_task(&store, Mode::Rename);
        task.limits = limits;
        let mut stream = Box::pin(write_stream(task, input));
        let waiting = tokio::time::timeout(std::time::Duration::from_millis(100), stream.next());
        assert!(waiting.await.is_err());
        wait_for_staged(&store, Mode::Rename, 1).await?;
        drop(stream);
        store.wait_for(&[]).await?;
        wait_for_tasks(tasks).await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_canceled_task_stops_the_file_that_is_being_completed() -> Result<()> {
    let tasks = alive_tasks();
    let schema = int_schema();
    let store = FaultStore::new();
    // The object store does not answer the requests for the parts of a file.
    let gate = store.hold("PART");
    let mut task = large_file_task(&store, Mode::Multipart);
    // The first file has 12 row groups of about 160 KiB when it has all its
    // rows, and it is completed while the second file receives rows: its row
    // groups are added to it until it has as many parts without an answer
    // as a file uploads at the same time.
    task.max_records_per_file = 240_000;
    let input = task_input(&schema, large_batches(&schema, 14)?, false);
    let mut stream = Box::pin(write_stream(task, input));
    tokio::select! {
        _ = stream.next() => return Err(internal_datafusion_err!("the write must wait")),
        _ = gate.wait_for(MAX_UPLOAD_CONCURRENCY) => {}
    }
    assert_eq!(store.count("CREATE"), 1);
    drop(stream);
    // The file that was being completed does not wait for the object store:
    // its jobs end, what they have encoded is released, and its upload is aborted.
    wait_for_tasks(tasks).await?;
    store.wait_for(&[]).await?;
    assert_eq!(store.count("ABORT"), 1);
    assert_eq!(store.count("COMPLETE"), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_slow_input_does_not_keep_completed_row_groups() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(directory.path())?);
    let resources = test_resources(EncodeLimits::new());
    // A row group has 2.4 MB of values, and the parts of the upload have 64 KiB.
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_compression(Compression::UNCOMPRESSED)
        .set_max_row_group_row_count(Some(100_000))
        .build();
    let mut writer = file_writer(
        Arc::clone(&store),
        Path::from("file.parquet"),
        three_int_schema(),
        props,
        false,
        64 * 1024,
        Arc::clone(&resources),
    )?;
    let uploaded = || -> Result<u64> {
        let mut size = 0;
        for entry in std::fs::read_dir(directory.path())? {
            size += entry?.metadata()?.len();
        }
        Ok(size)
    };
    // The first two row groups have all their rows, and the third row group has one row.
    writer.write(&three_int_batch(0..200_001)?).await?;
    // The input is slow from here on. A batch arrives after the jobs have
    // completed the row groups, and the row groups are added to the file
    // and uploaded when the batch is written, although the row group that
    // receives rows is far from complete.
    let mut batches = 0;
    while writer.row_groups_in_flight() > 1 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer.write(&three_int_batch(0..1)?).await?;
        batches += 1;
        assert!(batches < 100);
    }
    // The row groups that are in the file are not the memory of the file, which
    // has the rows of the third row group and the encoded data that is not stored.
    assert!(writer.memory_size() < 2_400_000);
    // The uploaded parts are complete when the next part is accepted, so wait for them.
    for _ in 0..500 {
        if uploaded()? > 4_000_000 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(uploaded()? > 4_000_000);
    let file = writer.close().await?;
    assert_eq!(file.num_rows as usize, 200_001 + batches);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_task_does_not_poll_slow_input_while_waiting() -> Result<()> {
    let batches = vec![all_types_batch(50)?; 20];
    let schema = batches[0].schema();
    let mut options = TableParquetOptions::default();
    options.global.max_row_group_size = 300;
    let expected = reference_file_of_batches(&options, &batches)?;
    for limits in slab_cases(&batches) {
        let case = format!("{limits:?}");
        let polls = Arc::new(AtomicUsize::new(0));
        let mut slow = Box::pin(futures::stream::iter(batches.clone()).then(|batch| async {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            Ok(batch)
        }));
        let counter = Arc::clone(&polls);
        let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::poll_fn(move |cx| {
                counter.fetch_add(1, Ordering::SeqCst);
                slow.poll_next_unpin(cx)
            }),
        ));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options = options.clone();
        task.limits = limits;
        let publisher = task.publisher.clone();
        let staged = read_files(write_stream(task, input)).await?;
        publish_files(&publisher, &staged).await?;
        let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
        assert!(data == expected, "{case}");
        // The input is polled when a batch is requested and when the batch is ready.
        let polls = polls.load(Ordering::SeqCst);
        assert!(polls <= 2 * batches.len() + 1, "{polls} polls {case}");
    }
    Ok(())
}

/// Writes the same rows to many files that share their limits, a batch
/// to each file in turn, as a task does for the directories of a partitioned table.
async fn check_many_files_share_limits(files: usize, limits: Arc<EncodeLimits>) -> Result<()> {
    let schema = three_int_schema();
    let batches = (0..20)
        .map(|i| three_int_batch(i * 37..(i + 1) * 37))
        .collect::<Result<Vec<_>>>()?;
    let mut options = TableParquetOptions::default();
    options.global.max_row_group_size = 300;
    let expected = reference_file_of_batches(&options, &batches)?;
    options.arrow_schema(&schema);
    let props = WriterPropertiesBuilder::try_from(&options)?.build();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let resources = test_resources(Arc::clone(&limits));
    let mut writers = vec![];
    for i in 0..files {
        writers.push(file_writer(
            Arc::clone(&store),
            Path::from(format!("file-{i}.parquet")),
            Arc::clone(&schema),
            props.clone(),
            false,
            10 * 1024 * 1024,
            Arc::clone(&resources),
        )?);
    }
    for batch in &batches {
        for writer in &mut writers {
            writer.write(batch).await?;
        }
    }
    for writer in writers {
        writer.close().await?;
    }
    for i in [0, files / 2, files - 1] {
        let data = read_bytes(store.as_ref(), &format!("file-{i}.parquet")).await?;
        assert!(data == expected, "file {i} {limits:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow test"]
async fn test_many_files_share_the_limits_of_their_jobs() -> Result<()> {
    // No file waits for another file to receive rows, so the files are written
    // whatever the files that received rows before them have started, and
    // whether they are written by one task or by several tasks at the same time.
    let limits = EncodeLimits::with_slab_bytes(4096);
    let write = check_many_files_share_limits(1000, Arc::clone(&limits));
    tokio::time::timeout(std::time::Duration::from_secs(120), write)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))??;
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            tokio::spawn(tokio::time::timeout(
                std::time::Duration::from_secs(120),
                check_many_files_share_limits(125, Arc::clone(&limits)),
            ))
        })
        .collect();
    for task in tasks {
        task.await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
    }
    assert_eq!(limits.waiting_jobs(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_batch_that_is_larger_than_a_slab_is_divided() -> Result<()> {
    let schema = three_int_schema();
    // The batch has 2.4 MB of values, which is more than a slab and more than a row group.
    let batch = three_int_batch(0..100_000)?;
    for (slab, row_group) in [(100_000, 1024 * 1024), (100_000, 30_000), (1000, 30_000)] {
        let case = format!("slab {slab} row group {row_group}");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut writer = default_file_writer(
            Arc::clone(&store),
            Arc::clone(&schema),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(row_group))
                .build(),
            EncodeLimits::with_slab_bytes(slab),
        )?;
        writer.write(&batch).await?;
        let file = writer.close().await?;
        assert_eq!(file.num_rows, 100_000, "{case}");
        let (metadata, data) = read_parquet(read_bytes(store.as_ref(), "file.parquet").await?)?;
        assert_eq!(data, batch, "{case}");
        let row_groups: Vec<_> = metadata.row_groups().iter().map(|x| x.num_rows()).collect();
        let expected = match row_group {
            30_000 => vec![30_000, 30_000, 30_000, 10_000],
            _ => vec![100_000],
        };
        assert_eq!(row_groups, expected, "{case}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_batches_of_few_rows_are_combined() -> Result<()> {
    let schema = three_int_schema();
    // The rows arrive in batches of two rows, as the rows of a directory of
    // a partitioned table do. The batches are combined to batches of 1024 rows,
    // and the last batch of a row group has the rows that remain.
    let source = three_int_batch(0..7000)?;
    let batches: Vec<_> = (0..3500).map(|i| source.slice(i * 2, 2)).collect();
    let mut options = TableParquetOptions::default();
    options.global.max_row_group_size = 3000;
    let combined = combined_batches(&batches, 3000)?;
    let rows: Vec<_> = combined.iter().map(|x| x.num_rows()).collect();
    assert_eq!(rows, vec![1024, 1024, 952, 1024, 1024, 952, 1000]);
    let expected = reference_file_of_batches(&options, &batches)?;
    options.arrow_schema(&schema);
    for limits in slab_cases(&combined) {
        let case = format!("{limits:?}");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut writer = default_file_writer(
            Arc::clone(&store),
            Arc::clone(&schema),
            WriterPropertiesBuilder::try_from(&options)?.build(),
            Arc::clone(&limits),
        )?;
        for batch in &batches {
            writer.write(batch).await?;
        }
        let file = writer.close().await?;
        assert_eq!(file.num_rows, 7000, "{case}");
        let data = read_bytes(store.as_ref(), "file.parquet").await?;
        assert!(data == expected, "{case}");
        let (metadata, data) = read_parquet(data)?;
        assert_eq!(data, source, "{case}");
        let row_groups: Vec<_> = metadata.row_groups().iter().map(|x| x.num_rows()).collect();
        assert_eq!(row_groups, vec![3000, 3000, 1000], "{case}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_file_size_limit_waits_for_the_first_row_group() -> Result<()> {
    // The values of a row group have 80 KB and are not compressed, so the size
    // of a row group in the file is known. The writer has many row groups
    // that are not in the file when it checks the size of the file, and it
    // waits for the first of them, so that no file is much larger than the limit.
    let schema = int_schema();
    let batches: Vec<_> = (0..40)
        .map(|i| int_batch(&schema, i * 10_000..(i + 1) * 10_000))
        .collect::<Result<_>>()?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = test_task(Arc::clone(&store), 0);
    task.options.global.max_row_group_size = 10_000;
    task.options.global.dictionary_enabled = Some(false);
    task.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task.max_file_size = 400_000;
    let files = file_rows(&run_task(task, &schema, batches).await?);
    let rows: Vec<_> = files.iter().map(|x| x.2).collect();
    assert_eq!(rows, vec![50_000; 8], "{files:?}");
    for file in &files {
        assert!(file.1 >= 400_000 && file.1 < 420_000, "{files:?}");
    }
    Ok(())
}

/// Data types that combine the leaf types with the types that have children.
fn nested_type_cases() -> Result<Vec<DataType>> {
    let item = |t: DataType| Arc::new(Field::new_list_field(t, true));
    let dict = |k: DataType, v: DataType| DataType::Dictionary(Box::new(k), Box::new(v));
    let ree = |k: DataType, v: DataType| {
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", k, false)),
            Arc::new(Field::new("values", v, true)),
        )
    };
    let st = |t: DataType| DataType::Struct(vec![Field::new("x", t, true)].into());
    let map = |k: DataType, v: DataType| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![Field::new("key", k, false), Field::new("value", v, true)].into(),
                ),
                false,
            )),
            false,
        )
    };
    let union = DataType::Union(
        UnionFields::try_new(vec![0], vec![Field::new("i", DataType::Int64, true)])?,
        UnionMode::Sparse,
    );
    let leaves = vec![
        DataType::Null,
        DataType::Boolean,
        DataType::Int64,
        DataType::UInt8,
        DataType::Float16,
        DataType::Float64,
        DataType::Decimal32(9, 2),
        DataType::Decimal32(1, 0),
        DataType::Decimal64(18, 2),
        DataType::Decimal128(38, 2),
        DataType::Decimal256(76, 2),
        DataType::Date32,
        DataType::Date64,
        DataType::Time32(TimeUnit::Second),
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        DataType::Duration(TimeUnit::Millisecond),
        DataType::Interval(IntervalUnit::YearMonth),
        DataType::Interval(IntervalUnit::DayTime),
        DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
        DataType::FixedSizeBinary(3),
        DataType::FixedSizeBinary(0),
        DataType::Decimal64(1, 0),
        DataType::Decimal64(5, 2),
        DataType::Decimal64(9, 2),
        DataType::Decimal128(1, 0),
        DataType::Decimal128(5, -2),
        DataType::Decimal128(18, 2),
        DataType::Decimal256(1, 0),
        DataType::Decimal256(9, 2),
        DataType::Decimal256(18, 2),
        DataType::Decimal32(2, 2),
        DataType::Decimal32(0, 0),
        DataType::Decimal32(4, 6),
        DataType::Decimal32(10, 2),
        DataType::Decimal32(19, 2),
        DataType::Decimal64(0, 0),
        DataType::Decimal64(4, 6),
        DataType::Decimal64(19, 2),
        DataType::Decimal128(0, 0),
        DataType::Decimal128(4, 6),
        DataType::Decimal128(39, 2),
        DataType::Decimal256(0, 0),
        DataType::Decimal256(4, 6),
        DataType::Decimal256(77, 2),
        DataType::Time32(TimeUnit::Millisecond),
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Timestamp(TimeUnit::Millisecond, None),
        DataType::Duration(TimeUnit::Second),
        DataType::UInt64,
        DataType::Float32,
        DataType::Int8,
    ];
    let mut types = vec![];
    for t in &leaves {
        types.push(dict(DataType::Int32, ree(DataType::Int32, t.clone())));
        types.push(ree(DataType::Int32, dict(DataType::Int32, t.clone())));
        types.push(dict(DataType::Int32, dict(DataType::Int8, t.clone())));
        types.push(ree(DataType::Int32, ree(DataType::Int16, t.clone())));
        types.push(DataType::List(item(DataType::List(item(t.clone())))));
        types.push(map(t.clone(), DataType::Int64));
        types.push(DataType::ListView(item(st(t.clone()))));
        types.push(DataType::LargeList(item(t.clone())));
        types.push(DataType::FixedSizeList(item(t.clone()), 0));
    }
    for t in &leaves {
        types.push(t.clone());
        for k in [DataType::Int8, DataType::UInt64, DataType::Int32] {
            types.push(dict(k, t.clone()));
        }
        for k in [DataType::Int16, DataType::Int32, DataType::Int64] {
            types.push(ree(k, t.clone()));
        }
        types.push(DataType::List(item(t.clone())));
        types.push(DataType::LargeListView(item(t.clone())));
        types.push(DataType::FixedSizeList(item(t.clone()), 2));
        types.push(st(t.clone()));
        types.push(map(DataType::Utf8, t.clone()));
        types.push(DataType::List(item(dict(DataType::Int32, t.clone()))));
        types.push(st(ree(DataType::Int32, t.clone())));
    }
    for t in [
        DataType::List(item(DataType::Int64)),
        st(DataType::Int64),
        map(DataType::Utf8, DataType::Int64),
        DataType::Struct(Vec::<Field>::new().into()),
        union.clone(),
        DataType::FixedSizeList(item(DataType::Int64), 0),
    ] {
        types.push(dict(DataType::Int32, t.clone()));
        types.push(ree(DataType::Int32, t.clone()));
        types.push(DataType::List(item(t.clone())));
        types.push(DataType::ListView(item(t.clone())));
        types.push(st(t.clone()));
        types.push(map(DataType::Utf8, t.clone()));
        types.push(map(t.clone(), DataType::Utf8));
        types.push(dict(DataType::Int32, dict(DataType::Int32, t.clone())));
        types.push(ree(DataType::Int32, ree(DataType::Int32, t.clone())));
        types.push(t);
    }
    // Map keys that are directly nullable or nullable through RunEndEncoded / Dictionary wrappers.
    let nullable_key_map = |key: Field| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(vec![key, Field::new("value", DataType::Int64, true)].into()),
                false,
            )),
            false,
        )
    };
    types.push(nullable_key_map(Field::new("key", DataType::Int32, true)));
    types.push(nullable_key_map(Field::new(
        "key",
        ree(DataType::Int32, DataType::Int32),
        false,
    )));
    types.push(nullable_key_map(Field::new(
        "key",
        dict(DataType::Int8, ree(DataType::Int32, DataType::Utf8)),
        false,
    )));
    types.push(nullable_key_map(Field::new(
        "key",
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        ),
        false,
    )));
    Ok(types)
}

/// The data types that the writer rejects are exactly the data types
/// that the Arrow writer fails or panics for, and a write of such a data
/// type fails before a file is created. The file of every other data type
/// is the file that the Arrow writer writes for the rows.
#[tokio::test]
async fn test_arrow_type_support() -> Result<()> {
    let base = StringArray::from(vec![Some("1"), None, Some("3"), Some("1")]);
    let mut types = nested_type_cases()?;
    types.extend(type_cases()?.iter().map(|x| x.data_type().clone()));
    let (mut supported, mut unsupported) = (0, 0);
    for data_type in types {
        let schema = Arc::new(Schema::new(vec![Field::new("c", data_type.clone(), true)]));
        let expected = {
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![new_null_array(&data_type, 4)])?;
            tokio::task::spawn_blocking(move || -> Result<_> {
                let bytes = reference_file(&TableParquetOptions::default(), &batch)?;
                read_parquet(Bytes::from(bytes))
            })
            .await
        };
        let is_supported = matches!(expected, Ok(Ok(_)));
        // The plan of a partitioned write replaces the dictionaries of
        // every data type that is written with their values.
        let plain = without_dictionaries(&data_type);
        assert!(
            !is_supported || can_cast_types(&data_type, &plain),
            "{data_type}"
        );
        let mut inputs = vec![vec![], vec![new_null_array(&data_type, 4)]];
        if can_cast_types(&DataType::Utf8, &data_type)
            && let Ok(values) = cast(&base, &data_type)
        {
            inputs.push(vec![values]);
        }
        for values in inputs {
            let batches = values
                .into_iter()
                .map(|x| RecordBatch::try_new(Arc::clone(&schema), vec![x]))
                .collect::<Result<Vec<_>, _>>()?;
            let rows: usize = batches.iter().map(|x| x.num_rows()).sum();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let task = test_task(Arc::clone(&store), 0);
            let reference = match (is_supported, batches.as_slice()) {
                (true, [batch]) => Some(reference_file(&task.options, batch)?),
                _ => None,
            };
            let actual = {
                let schema = Arc::clone(&schema);
                tokio::spawn(async move { run_task(task, &schema, batches).await })
                    .await
                    .map_err(|e| {
                        internal_datafusion_err!(
                            "panic for {data_type}: {}",
                            panic_message(e.into_panic().as_ref())
                        )
                    })?
            };
            match actual {
                Ok(staged) => {
                    assert!(is_supported, "{data_type}");
                    let name = file_name(0, 0, ".parquet");
                    let files = list_files(store.as_ref()).await?;
                    assert_eq!(files.len(), 1, "{data_type}");
                    assert_eq!(
                        file_rows(&staged),
                        vec![(name.clone(), files[0].1, rows as u64)],
                        "{data_type}"
                    );
                    if let Some(reference) = reference {
                        let data = read_bytes(store.as_ref(), &name).await?;
                        assert!(data == reference, "{data_type}");
                    }
                }
                Err(e) => {
                    assert!(!is_supported, "{data_type}: {e}");
                    let e = e.strip_backtrace();
                    assert!(
                        e.starts_with(
                            "This feature is not implemented: Parquet write does not support the data type"
                        ),
                        "{data_type}: {e}"
                    );
                    assert_eq!(list_files(store.as_ref()).await?, vec![], "{data_type}");
                }
            }
        }
        if is_supported {
            supported += 1;
        } else {
            unsupported += 1;
        }
    }
    assert!(supported > 500, "{supported}");
    assert!(unsupported > 80, "{unsupported}");
    Ok(())
}

#[test]
fn test_write_plan_rejects_unsupported_column_types() -> Result<()> {
    let fields = UnionFields::try_new(vec![0], vec![Field::new("i", DataType::Int64, true)])?;
    let union = DataType::Union(fields, UnionMode::Sparse);
    let unsupported = [
        (union, "Union(Sparse, 0: (\"i\": Int64))"),
        (
            DataType::Interval(IntervalUnit::MonthDayNano),
            "Interval(MonthDayNano)",
        ),
        (DataType::Decimal32(0, 0), "Decimal32(0, 0)"),
        (DataType::Decimal32(4, 6), "Decimal32(4, 6)"),
        (DataType::Decimal32(10, 2), "Decimal32(10, 2)"),
        (DataType::Decimal64(19, 2), "Decimal64(19, 2)"),
        (DataType::Decimal128(4, 6), "Decimal128(4, 6)"),
        (DataType::Decimal128(39, 2), "Decimal128(39, 2)"),
        (DataType::Decimal256(77, 2), "Decimal256(77, 2)"),
        (
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int64, true)), -1),
            "FixedSizeList(-1 x Int64)",
        ),
        (
            DataType::Dictionary(Box::new(DataType::Utf8), Box::new(DataType::Utf8)),
            "Dictionary(Utf8, Utf8)",
        ),
        (
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Utf8, false)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            "RunEndEncoded(non-null Utf8, Int64)",
        ),
        (
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, true)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            "RunEndEncoded(Int32, Int64)",
        ),
        (
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int64, true),
                        ]
                        .into(),
                    ),
                    true,
                )),
                false,
            ),
            "Map(\"entries\": Struct(\"key\": non-null Utf8, \"value\": Int64), unsorted)",
        ),
    ];
    for (bad_type, display) in &unsupported {
        for (data_type, prep) in [
            (bad_type.clone(), "of"),
            (
                DataType::List(Arc::new(Field::new_list_field(bad_type.clone(), true))),
                "in",
            ),
        ] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("c", data_type, true),
            ]));
            let Err(e) = write_exec(&[vec![]], &schema, None, false) else {
                return Err(internal_datafusion_err!(
                    "expected an error for {display} ({prep})"
                ));
            };
            assert_eq!(
                e.strip_backtrace(),
                format!(
                    "This feature is not implemented: Parquet write does not support the data type {display} {prep} column c"
                )
            );
        }
    }

    // Malformed Arrow IPC types are also rejected cleanly without panicking when used
    // as partition columns (`partitionBy("c")`).
    for (bad_type, display) in [
        (DataType::FixedSizeBinary(-1), "FixedSizeBinary(-1)"),
        (DataType::Time32(TimeUnit::Microsecond), "Time32(µs)"),
        (DataType::Time64(TimeUnit::Second), "Time64(s)"),
        (
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int64, true)), -1),
            "FixedSizeList(-1 x Int64)",
        ),
        (
            DataType::Dictionary(Box::new(DataType::Utf8), Box::new(DataType::Utf8)),
            "Dictionary(Utf8, Utf8)",
        ),
        (
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Utf8, false)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            "RunEndEncoded(non-null Utf8, Int64)",
        ),
        (
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, true)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            "RunEndEncoded(Int32, Int64)",
        ),
        (
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int64, true),
                        ]
                        .into(),
                    ),
                    true,
                )),
                false,
            ),
            "Map(\"entries\": Struct(\"key\": non-null Utf8, \"value\": Int64), unsorted)",
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("c", bad_type, true),
        ]));
        let input = MemorySourceConfig::try_new_exec(&[vec![]], schema, None)?;
        let Err(e) = WriteExecBuilder::new(input)
            .partition_columns(&["c"])
            .build()
        else {
            return Err(internal_datafusion_err!(
                "expected partition column error for {display}"
            ));
        };
        assert_eq!(
            e.strip_backtrace(),
            format!(
                "This feature is not implemented: Parquet write does not support the data type {display} of partition column c"
            )
        );
    }
    Ok(())
}

/// The key types of dictionaries.
const DICTIONARY_KEY_TYPES: [DataType; 8] = [
    DataType::Int8,
    DataType::Int16,
    DataType::Int32,
    DataType::Int64,
    DataType::UInt8,
    DataType::UInt16,
    DataType::UInt32,
    DataType::UInt64,
];

/// The data types of the values of dictionaries that the tests write.
fn dictionary_value_types() -> Vec<DataType> {
    let mut types = vec![
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float16,
        DataType::Float32,
        DataType::Float64,
        DataType::Decimal32(9, 2),
        DataType::Decimal64(18, 2),
        DataType::Decimal128(38, 2),
        DataType::Decimal256(76, 2),
        DataType::Date32,
        DataType::Date64,
        DataType::Time32(TimeUnit::Second),
        DataType::Time32(TimeUnit::Millisecond),
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Interval(IntervalUnit::YearMonth),
        DataType::Interval(IntervalUnit::DayTime),
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
        DataType::FixedSizeBinary(4),
    ];
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        types.push(DataType::Timestamp(unit, None));
        types.push(DataType::Timestamp(unit, Some("+08:00".into())));
        types.push(DataType::Duration(unit));
    }
    types
}

/// Returns distinct values of the data type for the numbers, as far as
/// the data type has that many values.
fn dictionary_values(data_type: &DataType, numbers: std::ops::Range<usize>) -> Result<ArrayRef> {
    let int32 = Int32Array::from_iter_values(numbers.clone().map(|x| x as i32));
    let values: ArrayRef = match data_type {
        DataType::Boolean => Arc::new(BooleanArray::from_iter(
            numbers.map(|x| Some(x.is_multiple_of(2))),
        )),
        DataType::Int8 | DataType::UInt8 => {
            let values = Int32Array::from_iter_values(numbers.map(|x| (x % 100) as i32));
            cast(&values, data_type)?
        }
        DataType::Date32 | DataType::Time32(_) => cast(&int32, data_type)?,
        // The Parquet type of a date has no time of day.
        DataType::Date64 => cast(&cast(&int32, &DataType::Date32)?, data_type)?,
        DataType::Interval(IntervalUnit::YearMonth) => Arc::new(IntervalYearMonthArray::from(
            numbers.map(|x| x as i32).collect::<Vec<_>>(),
        )),
        DataType::Interval(IntervalUnit::DayTime) => Arc::new(IntervalDayTimeArray::from(
            numbers
                .map(|x| IntervalDayTime::new(x as i32, -(x as i32)))
                .collect::<Vec<_>>(),
        )),
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => {
            // Some values are longer than the values that a view has inline.
            let values: StringArray = numbers
                .map(|x| Some(format!("value {x}{}", "-".repeat(x % 20))))
                .collect();
            cast(&values, data_type)?
        }
        DataType::FixedSizeBinary(_) => Arc::new(FixedSizeBinaryArray::try_from_iter(
            numbers.map(|x| (x as u32).to_be_bytes().to_vec()),
        )?),
        _ => cast(&cast(&int32, &DataType::Int64)?, data_type)?,
    };
    Ok(values)
}

/// Returns a dictionary with keys of the data type, whose rows refer to
/// the values in turn. Every eleventh row has no value if the rows can be without one.
fn dictionary_of(
    keys: &DataType,
    values: &ArrayRef,
    rows: usize,
    nullable: bool,
) -> Result<ArrayRef> {
    let indices: UInt32Array = (0..rows)
        .map(|x| (!nullable || x % 11 != 10).then_some((x % values.len()) as u32))
        .collect();
    let data_type =
        DataType::Dictionary(Box::new(keys.clone()), Box::new(values.data_type().clone()));
    let data = cast(&indices, keys)?
        .to_data()
        .into_builder()
        .data_type(data_type)
        .add_child_data(values.to_data())
        .build()?;
    Ok(make_array(data))
}

/// Returns the array with the values of each dictionary in place of
/// the dictionary, at any depth.
fn without_dictionary_arrays(array: &ArrayRef) -> Result<ArrayRef> {
    let data_type = array.data_type();
    if let DataType::Dictionary(_, _) = data_type {
        let dictionary = array.as_any_dictionary();
        let values = take(dictionary.values(), dictionary.keys(), None)?;
        return without_dictionary_arrays(&values);
    }
    if !contains_dictionary(data_type) {
        return Ok(Arc::clone(array));
    }
    let data = array.to_data();
    let children = data
        .child_data()
        .iter()
        .map(|x| Ok(without_dictionary_arrays(&make_array(x.clone()))?.to_data()))
        .collect::<Result<Vec<_>>>()?;
    let data = data
        .into_builder()
        .data_type(without_dictionaries(data_type))
        .child_data(children)
        .build()?;
    Ok(make_array(data))
}

/// Columns that have a dictionary with the keys and the values of the data types
/// at the top and inside each data type that has children. The columns have
/// `rows` rows, and each row refers to one or two of the values `numbers`.
fn dictionary_columns(
    keys: &DataType,
    values: &DataType,
    numbers: std::ops::Range<usize>,
    rows: usize,
) -> Result<Vec<(&'static str, ArrayRef)>> {
    let values = dictionary_values(values, numbers)?;
    let flat = dictionary_of(keys, &values, rows, true)?;
    let two = dictionary_of(keys, &values, 2 * rows, true)?;
    let required = dictionary_of(keys, &values, rows, false)?;
    let item = Arc::new(Field::new_list_field(two.data_type().clone(), true));
    let valid = NullBuffer::from((0..rows).map(|x| x % 7 != 3).collect::<Vec<_>>());
    let lists: ArrayRef = Arc::new(ListArray::try_new(
        Arc::clone(&item),
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, rows)),
        Arc::clone(&two),
        Some(valid.clone()),
    )?);
    let structs = |column: &ArrayRef| -> Result<ArrayRef> {
        let fields = vec![Field::new("x", column.data_type().clone(), true)];
        Ok(Arc::new(StructArray::try_new(
            fields.into(),
            vec![Arc::clone(column)],
            Some(NullBuffer::from(
                (0..column.len()).map(|x| x % 5 != 2).collect::<Vec<_>>(),
            )),
        )?))
    };
    let map = |keys: ArrayRef, values: ArrayRef| -> Result<ArrayRef> {
        let fields = vec![
            Field::new("key", keys.data_type().clone(), false),
            Field::new("value", values.data_type().clone(), true),
        ];
        let entries = StructArray::try_new(fields.into(), vec![keys, values], None)?;
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        Ok(Arc::new(MapArray::try_new(
            field,
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, rows)),
            entries,
            None,
            false,
        )?))
    };
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
    let nested = structs(&two)?;
    let nested_item = Arc::new(Field::new_list_field(nested.data_type().clone(), true));
    Ok(vec![
        ("flat", Arc::clone(&flat)),
        ("list", Arc::clone(&lists)),
        (
            "large_list",
            Arc::new(LargeListArray::try_new(
                Arc::clone(&item),
                OffsetBuffer::from_lengths(std::iter::repeat_n(2, rows)),
                Arc::clone(&two),
                Some(valid.clone()),
            )?) as ArrayRef,
        ),
        (
            "list_view",
            Arc::new(ListViewArray::try_new(
                Arc::clone(&item),
                (0..rows as i32).map(|x| 2 * x).collect(),
                std::iter::repeat_n(2, rows).collect(),
                Arc::clone(&two),
                Some(valid.clone()),
            )?) as ArrayRef,
        ),
        (
            "large_list_view",
            Arc::new(LargeListViewArray::try_new(
                Arc::clone(&item),
                (0..rows as i64).map(|x| 2 * x).collect(),
                std::iter::repeat_n(2, rows).collect(),
                Arc::clone(&two),
                Some(valid.clone()),
            )?) as ArrayRef,
        ),
        (
            "fixed_size_list",
            Arc::new(FixedSizeListArray::try_new(
                Arc::clone(&item),
                2,
                Arc::clone(&two),
                Some(valid),
            )?) as ArrayRef,
        ),
        ("struct", structs(&flat)?),
        ("map_value", map(Arc::clone(&numbers), Arc::clone(&flat))?),
        ("map_key", map(required, numbers)?),
        (
            "list_of_struct",
            Arc::new(ListArray::try_new(
                nested_item,
                OffsetBuffer::from_lengths(std::iter::repeat_n(2, rows)),
                nested,
                None,
            )?) as ArrayRef,
        ),
        ("struct_of_list", structs(&lists)?),
        (
            "dictionary_of_dictionary",
            dictionary_of(&DataType::Int32, &flat, rows, true)?,
        ),
        (
            "dictionary_of_list",
            dictionary_of(keys, &lists.slice(0, rows.min(100)), rows, true)?,
        ),
    ])
}

/// A batch of the columns.
fn batch_of_columns(columns: Vec<(&'static str, ArrayRef)>) -> Result<RecordBatch> {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
        .collect();
    let columns = columns.into_iter().map(|(_, column)| column).collect();
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// Batches with the columns of [`dictionary_columns`], where each batch has
/// dictionaries of its own with `count` values that no other batch has.
fn dictionary_batches(
    keys: &DataType,
    values: &DataType,
    batches: usize,
    count: usize,
    rows: usize,
) -> Result<Vec<RecordBatch>> {
    (0..batches)
        .map(|x| {
            batch_of_columns(dictionary_columns(
                keys,
                values,
                x * count..(x + 1) * count,
                rows,
            )?)
        })
        .collect()
}

/// The data type that a file records for the data type: a dictionary with keys of
/// at least 32 bits for strings and binary values, and the type of the values in
/// place of every other dictionary.
fn recorded_type(data_type: &DataType) -> DataType {
    map_dictionaries(data_type, &|keys, values| {
        let keys = match keys {
            DataType::Int8 | DataType::Int16 => DataType::Int32,
            DataType::UInt8 | DataType::UInt16 => DataType::UInt32,
            keys => keys.clone(),
        };
        match values {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView => DataType::Dictionary(Box::new(keys), Box::new(values)),
            values => values,
        }
    })
}

/// Reads the columns of a file that has rows of the schema, and returns them
/// with the values of dictionaries in place of the dictionaries.
///
/// The file must record the data types that files record for the schema, and
/// its Parquet schema must be the one that the Arrow writer creates for the
/// schema. The file is read with the data types that it records, and with the
/// values in place of dictionaries.
fn read_file_values(data: Bytes, schema: &Schema) -> Result<Vec<ArrayRef>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(data.clone())?;
    let reference = ArrowWriter::try_new(vec![], Arc::new(schema.clone()), None)?;
    let reference = Bytes::from(reference.into_inner()?);
    let reference = ParquetRecordBatchReaderBuilder::try_new(reference)?;
    assert_eq!(
        builder.parquet_schema().root_schema(),
        reference.parquet_schema().root_schema(),
        "{schema}"
    );
    for (actual, expected) in builder.schema().fields().iter().zip(schema.fields()) {
        let expected = recorded_type(expected.data_type());
        assert_eq!(actual.data_type(), &expected, "{schema}");
    }
    let plain: Vec<_> = schema
        .fields()
        .iter()
        .map(|x| {
            let data_type = without_dictionaries(x.data_type());
            x.as_ref().clone().with_data_type(data_type)
        })
        .collect();
    let options = ArrowReaderOptions::new().with_schema(Arc::new(Schema::new(plain)));
    let readers = [
        ParquetRecordBatchReaderBuilder::try_new_with_options(data, options)?,
        builder,
    ];
    let mut columns: Vec<Vec<ArrayRef>> = vec![];
    for reader in readers {
        let batches = reader.build()?.collect::<Result<Vec<_>, _>>()?;
        let read = (0..schema.fields().len())
            .map(|i| {
                let column: Vec<_> = batches.iter().map(|x| x.column(i).as_ref()).collect();
                without_dictionary_arrays(&concat(&column)?)
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(first) = columns.first() {
            assert_eq!(&read, first, "{schema}");
        }
        columns.push(read);
    }
    columns
        .pop()
        .ok_or_else(|| internal_datafusion_err!("the file is not read"))
}

/// Checks that the file has the rows of the batches with their values.
/// See [`read_file_values`].
fn check_file_has_values(data: Bytes, batches: &[RecordBatch]) -> Result<()> {
    let schema = batches[0].schema();
    let actual = read_file_values(data, &schema)?;
    for (i, (field, actual)) in schema.fields().iter().zip(&actual).enumerate() {
        let expected = batches
            .iter()
            .map(|x| without_dictionary_arrays(x.column(i)))
            .collect::<Result<Vec<_>>>()?;
        let expected: Vec<_> = expected.iter().map(|x| x.as_ref()).collect();
        assert_eq!(actual, &concat(&expected)?, "{} of {schema}", field.name());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow test"]
async fn test_dictionaries_of_all_types_are_written_with_their_values() -> Result<()> {
    // Each batch has dictionaries of its own with 100 values, so the rows of
    // a file refer to more values than keys of 8 bits can refer to.
    for values in dictionary_value_types() {
        for keys in &DICTIONARY_KEY_TYPES {
            let batches = dictionary_batches(keys, &values, 3, 100, 220)?;
            let schema = batches[0].schema();
            // The file is the file of the Arrow writer for the batches, however
            // the rows are divided among the jobs that encode them.
            let limits_of_case = match (&values, keys) {
                (DataType::Utf8, DataType::Int8) => slab_cases(&batches),
                _ => vec![EncodeLimits::new()],
            };
            // Content-defined chunking does not depend on the keys.
            let chunkings: &[bool] = match keys {
                DataType::Int8 => &[false, true],
                _ => &[false],
            };
            for &chunking in chunkings {
                for limits in &limits_of_case {
                    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                    let mut task = test_task(Arc::clone(&store), 0);
                    task.options.global.content_defined_chunking.enabled = chunking;
                    task.limits = Arc::clone(limits);
                    let expected = reference_file_of_batches(&task.options, &batches)?;
                    run_task(task, &schema, batches.clone()).await?;
                    let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
                    assert!(data == expected, "{schema}, chunking {chunking}");
                    check_file_has_values(data, &batches)?;
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_dictionaries_with_more_values_than_keys_of_16_bits_are_written() -> Result<()> {
    for values in [DataType::Utf8, DataType::Int64] {
        for keys in [DataType::Int16, DataType::UInt16] {
            // The columns with the dictionaries at the top and in a list.
            let batches = dictionary_batches(&keys, &values, 3, 22_000, 22_000)?
                .iter()
                .map(|x| Ok(x.project(&[0, 1])?))
                .collect::<Result<Vec<_>>>()?;
            let schema = batches[0].schema();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let task = test_task(Arc::clone(&store), 0);
            run_task(task, &schema, batches.clone()).await?;
            let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
            check_file_has_values(data, &batches)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_values_of_dictionaries_are_written_to_dictionary_columns() -> Result<()> {
    // The rows of a partitioned write arrive with the values of dictionaries
    // in place of the dictionaries, in batches of few rows that are combined.
    for values in dictionary_value_types() {
        let keys = DataType::Int8;
        let batches = dictionary_batches(&keys, &values, 3, 100, 220)?;
        let schema = batches[0].schema();
        let rows = batches
            .iter()
            .map(|batch| {
                let columns = batch
                    .columns()
                    .iter()
                    .map(without_dictionary_arrays)
                    .collect::<Result<Vec<_>>>()?;
                let fields: Vec<_> = schema
                    .fields()
                    .iter()
                    .zip(&columns)
                    .map(|(field, column)| {
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(column.data_type().clone())
                    })
                    .collect();
                Ok(RecordBatch::try_new(
                    Arc::new(Schema::new(fields)),
                    columns,
                )?)
            })
            .collect::<Result<Vec<_>>>()?;
        for chunking in [false, true] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut task = test_task(Arc::clone(&store), 0);
            task.options.global.content_defined_chunking.enabled = chunking;
            run_task(task, &schema, rows.clone()).await?;
            let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
            check_file_has_values(data, &batches)?;
        }
    }
    Ok(())
}

/// The rows of the columns as text, with the values of dictionaries in place
/// of the dictionaries.
fn row_lines(columns: &[ArrayRef]) -> Result<Vec<String>> {
    let columns = columns
        .iter()
        .map(without_dictionary_arrays)
        .collect::<Result<Vec<_>>>()?;
    let rows = columns.first().map_or(0, |x| x.len());
    (0..rows)
        .map(|row| {
            let values = columns
                .iter()
                .map(|x| array_value_to_string(x, row))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(values.join("|"))
        })
        .collect()
}

#[tokio::test]
#[ignore = "slow test"]
async fn test_partitioned_rows_with_dictionaries_of_their_own_are_written() -> Result<()> {
    // Each batch has dictionaries of its own with 100 values. The rows are
    // distributed by the partition column. They are sorted by it in the plan
    // when the write has an ordering, and otherwise the rows of the partition
    // keys that a task has no open file for are sorted in the task. Each key
    // has rows of all batches, which refer to more values than keys of 8 bits
    // can refer to.
    let key_count = 12;
    let rows = 240;
    for values in dictionary_value_types() {
        // The rows of all data types are sorted in the task, and the rows of
        // some data types are sorted in the plan and have other keys as well.
        let cases: &[(DataType, bool)] = match values {
            DataType::Utf8 | DataType::Int64 | DataType::Boolean => &[
                (DataType::Int8, false),
                (DataType::Int8, true),
                (DataType::UInt16, false),
                (DataType::Int64, true),
            ],
            _ => &[(DataType::Int8, false)],
        };
        for (keys, sorted) in cases {
            let sorted = *sorted;
            let batches = (0..6)
                .map(|batch| {
                    let mut columns =
                        dictionary_columns(keys, &values, batch * 100..(batch + 1) * 100, rows)?;
                    let p: StringArray = (0..key_count)
                        .map(|x| Some(format!("key {x:02}")))
                        .collect();
                    let p: ArrayRef = Arc::new(p);
                    let id =
                        Int64Array::from_iter_values((0..rows).map(|x| (batch * 1000 + x) as i64));
                    columns.insert(0, ("id", Arc::new(id)));
                    columns.insert(0, ("p", dictionary_of(keys, &p, rows, false)?));
                    batch_of_columns(columns)
                })
                .collect::<Result<Vec<_>>>()?;
            let schema = batches[0].schema();
            let files_columns: Vec<_> = (1..schema.fields().len()).collect();
            let mut expected = DirectoryRows::new();
            for batch in &batches {
                for (row, line) in row_lines(&batch.columns()[1..])?.into_iter().enumerate() {
                    let directory = format!("table/p=key {:02}", row % key_count);
                    expected.entry(directory).or_default().push(line);
                }
            }
            {
                let (ctx, store) = memory_context()?;
                let partitions: Vec<_> = batches.chunks(3).map(|x| x.to_vec()).collect();
                let input =
                    MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
                let resolved =
                    plan_writer_input(input, &["p".to_string()], 2, false, None)?.resolve()?;
                let input = resolved
                    .downcast_ref::<sail_physical_plan::writer_input::WriterInputExec>()
                    .map(|w| Arc::clone(w.input()))
                    .unwrap_or(resolved);
                // The distributed rows have no dictionaries, and the distribution is the input
                // of the plan that replaces them, so that the optimizer adds no repartition.
                assert!(input.children()[0].is::<KeyDistributionExec>());
                assert!(
                    !input
                        .schema()
                        .fields()
                        .iter()
                        .any(|x| contains_dictionary(x.data_type())),
                    "{schema}"
                );
                let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
                    Column::new("p", 0),
                ))])
                .filter(|_| sorted);
                let max_open =
                    NonZeroUsize::new(3).ok_or_else(|| internal_datafusion_err!("zero"))?;
                let writer = WriteExecBuilder::new(input)
                    .partition_columns(&["p"])
                    .ordering(ordering, false)
                    .max_open_files(max_open)
                    .build()?
                    .try_with_schema(Arc::clone(&schema))?;
                let mut config = ConfigOptions::default();
                config.execution.target_partitions = 2;
                let plan =
                    EnsureRequirements::new().optimize(commit_exec(Arc::new(writer))?, &config)?;
                check_plan_tree_sanity(&plan, &config.optimizer)?;
                let display = datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(true)
                    .to_string();
                assert_eq!(display.contains("SortExec"), sorted, "{display}");
                assert!(display.contains("KeyDistributionExec"), "{display}");
                let output = collect(plan, ctx.task_ctx()).await?;
                assert_eq!(count_value(&output)?, vec![(6 * rows) as u64]);
                let files = list_files(store.as_ref()).await?;
                let files: Vec<_> = files
                    .into_iter()
                    .filter(|(file, _)| !file.ends_with("_SUCCESS"))
                    .collect();
                assert_eq!(files.len(), key_count);
                let mut actual = DirectoryRows::new();
                for (file, _) in files {
                    let (directory, _) = file
                        .rsplit_once('/')
                        .ok_or_else(|| internal_datafusion_err!("invalid file path: {file}"))?;
                    let data = read_bytes(store.as_ref(), &file).await?;
                    let columns = read_file_values(data, &schema.project(&files_columns)?)?;
                    let rows = actual.entry(directory.to_string()).or_default();
                    rows.extend(row_lines(&columns)?);
                }
                for rows in actual.values_mut().chain(expected.values_mut()) {
                    rows.sort();
                }
                assert!(actual == expected, "{schema}, sorted {sorted}");
            }
        }
    }
    Ok(())
}

/// The Arrow writer writes the binary values of a dictionary to a Parquet
/// column of values of a fixed size, which a reader that does not take the data
/// types from the Arrow schema in the file reads as they were written.
#[tokio::test]
async fn test_dictionary_of_fixed_size_binary_is_read_without_arrow_schema() -> Result<()> {
    let values =
        FixedSizeBinaryArray::try_from_iter([b"abc".to_vec(), b"xyz".to_vec()].into_iter())?;
    let keys = Int32Array::from(vec![Some(0), None, Some(1), Some(0)]);
    let column: ArrayRef = Arc::new(DictionaryArray::new(keys, Arc::new(values)));
    let expected = cast(&column, &DataType::FixedSizeBinary(3))?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "c",
        column.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    run_task(test_task(Arc::clone(&store), 0), &schema, vec![batch]).await?;
    let data = read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?;
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(data, options)?;
    let batches = reader.build()?.collect::<Result<Vec<_>, _>>()?;
    let actual = concat_batches(&batches[0].schema(), &batches)?;
    assert_eq!(actual.column(0).data_type(), &DataType::FixedSizeBinary(3));
    assert_eq!(actual.column(0).to_data(), expected.to_data());
    Ok(())
}

#[tokio::test]
async fn test_jobs_are_counted_as_waiting_when_they_are_created() -> Result<()> {
    // The files start no more jobs while the jobs that wait for their turn are
    // as many as the queue allows. A job is counted before its task has run,
    // since many files would otherwise start jobs at the same time, each with
    // the column writers of a row group. The test has one thread, so no task
    // of a job runs before the writer task waits.
    // The batch has more rows than the batches that are combined before they are encoded.
    let batch = three_int_batch(0..2000)?;
    let limits = EncodeLimits::with_slab_bytes(largest_batch(std::slice::from_ref(&batch)));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut writer = file_writer(
        Arc::clone(&store),
        Path::from("table/file.parquet"),
        three_int_schema(),
        WriterProperties::builder().build(),
        true,
        1024 * 1024,
        test_resources(Arc::clone(&limits)),
    )?;
    assert_eq!(limits.waiting_jobs(), 0);
    // The batch has the size of a slab, so the file starts a job for each column.
    writer.write(&batch).await?;
    assert_eq!(limits.waiting_jobs(), 3);
    // The queue of the one thread has room for one job, so the file starts
    // the jobs of the next slab only when the jobs that waited have had their
    // turn. The jobs of the next slab continue with the column writers of
    // the jobs before them, which have ended, and they are counted when
    // their tasks run and they wait for a turn.
    writer.write(&batch).await?;
    assert_eq!(limits.waiting_jobs(), 0);
    writer.close().await?;
    assert_eq!(limits.waiting_jobs(), 0);
    let data = read_bytes(store.as_ref(), "table/file.parquet").await?;
    assert_eq!(read_parquet(data)?.1.num_rows(), 4000);
    Ok(())
}

/// A sorted local write funnels multiple sorted partitions through
/// `SortPreservingMergeExec` into one writer task. Narrow `Int8` dictionary keys
/// must be unpacked beforehand so merging >127 distinct values across partitions
/// does not fail with `DictionaryKeyOverflowError`.
#[tokio::test]
async fn test_sorted_single_writer_merges_narrow_dictionary_partitions_without_overflow()
-> Result<()> {
    use datafusion::arrow::array::Int8Array;
    use datafusion::physical_plan::sorts::sort::SortExec;

    let dict_type = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", dict_type, false),
    ]));
    // 8 partitions x 30 unique strings per partition = 240 unique strings (> i8::MAX = 127).
    let mut partitions = Vec::with_capacity(8);
    let mut expected_rows = Vec::with_capacity(240);
    for p in 0..8_i64 {
        let ids: Vec<i64> = (0..30_i64).map(|i| i * 8 + p).collect();
        let dict_values: Vec<String> = (0..30).map(|i| format!("part-{p}-val-{i:02}")).collect();
        for (&id, val) in ids.iter().zip(&dict_values) {
            expected_rows.push((id, val.clone()));
        }
        let keys = Int8Array::from_iter_values(0..30_i8);
        let values = StringArray::from(dict_values);
        let dict: ArrayRef = Arc::new(DictionaryArray::try_new(keys, Arc::new(values))?);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(ids)), dict],
        )?;
        partitions.push(vec![batch]);
    }
    expected_rows.sort_by_key(|(id, _)| *id);

    let (ctx, store) = memory_context()?;
    let source = MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new(
        "id", 0,
    )))])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    let sorted_input: Arc<dyn ExecutionPlan> =
        Arc::new(SortExec::new(ordering.clone(), source).with_preserve_partitioning(true));
    let resolved_input =
        plan_writer_input(sorted_input, &[], 8, true, Some(ordering.clone()))?.resolve()?;
    let writer = WriteExecBuilder::new(resolved_input)
        .ordering(Some(ordering), true)
        .build()?
        .try_with_schema(Arc::clone(&schema))?;

    let mut config = ConfigOptions::default();
    config.execution.target_partitions = 8;
    let plan = EnsureRequirements::new().optimize(commit_exec(Arc::new(writer))?, &config)?;
    let display = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(display.contains("SortPreservingMergeExec"), "{display}");

    let output = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(count_value(&output)?, vec![240]);
    let files: Vec<_> = list_files(store.as_ref())
        .await?
        .into_iter()
        .filter(|(file, _)| !file.ends_with("_SUCCESS"))
        .collect();
    assert_eq!(files.len(), 1, "{files:?}");
    let data = read_bytes(store.as_ref(), &files[0].0).await?;
    let columns = read_file_values(data, &schema)?;
    let ids = columns[0].as_primitive::<Int64Type>();
    let tags = cast(&columns[1], &DataType::Utf8)?;
    let tags = tags.as_string::<i32>();
    let actual: Vec<(i64, String)> = (0..ids.len())
        .map(|i| (ids.value(i), tags.value(i).to_string()))
        .collect();
    assert_eq!(actual, expected_rows);
    Ok(())
}

#[test]
fn test_pressure_gated_row_group_budget_and_active_files() {
    // 3 GiB container -> row_group_budget = 256 MiB, pressure gate = 128 MiB,
    // reclaim_ceiling = 384 MiB.
    let limits = EncodeLimits::with_available_memory(Some(3 << 30));
    let resources = test_resources(Arc::clone(&limits));
    let mut guards: Vec<_> = (0..5000).map(|_| resources.enter_file()).collect();
    assert_eq!(limits.active_files(), 5000);

    // Below half of row_group_budget (128 MiB), file_row_group_bytes() returns usize::MAX
    // even when thousands of partition files are open simultaneously.
    resources.record_memory(128 * 1024 * 1024 - 1);
    assert_eq!(resources.file_row_group_bytes(), usize::MAX);
    assert!(!resources.is_over_ceiling());

    // At or above 128 MiB, file_row_group_bytes() clamps per-file row-group bytes
    // with a 4 MiB floor.
    resources.record_memory(128 * 1024 * 1024);
    assert_eq!(resources.file_row_group_bytes(), 4 * 1024 * 1024);

    guards.truncate(24);
    assert_eq!(limits.active_files(), 24);
    assert_eq!(resources.file_row_group_bytes(), (256 * 1024 * 1024) / 24);

    // Reclaim ceiling triggers strictly above 384 MiB.
    resources.record_memory(384 * 1024 * 1024);
    assert!(!resources.is_over_ceiling());
    resources.record_memory(384 * 1024 * 1024 + 1);
    assert!(resources.is_over_ceiling());

    drop(guards);
    assert_eq!(limits.active_files(), 0);
    drop(resources);
    assert_eq!(limits.used_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_process_memory_ceiling_ends_row_groups_early_with_unbounded_pool() -> Result<()> {
    let schema = int_schema();
    let batches = large_batches(&schema, 60)?;
    let expected = concat_batches(&schema, &batches)?;
    let store = FaultStore::new();
    // 48 MiB simulated container -> row_group_budget = 4 MiB, reclaim_ceiling = 6 MiB,
    // while the DataFusion pool itself is unbounded.
    let limits = EncodeLimits::with_available_memory(Some(48 * 1024 * 1024));
    let mut task = large_file_task(&store, Mode::Multipart);
    task.limits = Arc::clone(&limits);
    task.options.global.max_row_group_size = 2 * 1024 * 1024;
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    run_task_with_pool(task, &schema, batches, &pool).await?;
    assert_eq!(limits.used_bytes(), 0);
    assert_eq!(limits.active_files(), 0);
    assert_eq!(pool.reserved(), 0);

    let name = file_name(0, 0, ".parquet");
    let data = read_bytes(store.inner().as_ref(), &name).await?;
    let (metadata, written) = read_parquet(data)?;
    assert_eq!(written, expected);
    assert!(metadata.num_row_groups() > 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_zstd_open_column_writer_memory_accounting() -> Result<()> {
    let schema = int_schema();
    let batch = int_batch(&schema, 0..20_000)?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_data_page_row_count_limit(1024)
        .set_max_row_group_row_count(Some(100_000))
        .build();
    let limits = EncodeLimits::new();
    let mut writer = file_writer(
        store,
        Path::from("zstd.parquet"),
        Arc::clone(&schema),
        props,
        true,
        10 * 1024 * 1024,
        test_resources(Arc::clone(&limits)),
    )?;
    writer.write(&batch).await?;
    assert_eq!(limits.active_files(), 1);
    writer.wait_for_jobs().await?;
    // Buffered compressed pages in `ZstdPageStore` are tracked without per-column `ZSTD_CCtx` inflation.
    assert!(writer.flushable_size() > 0);
    assert!(writer.flushable_size() < 768 * 1024);
    writer.flush().await?;
    assert_eq!(limits.active_files(), 0);
    assert_eq!(writer.flushable_size(), 0);
    writer.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_admit_wakes_all_parked_callers_when_queue_drops_below_limit() -> Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let limits = EncodeLimits::new();
        let queue = limits.queue_limit();
        assert_eq!(queue, 2);
        let guards: Vec<_> = (0..queue)
            .map(|_| test_resources(Arc::clone(&limits)).waiting())
            .collect();
        assert_eq!(limits.waiting_jobs(), queue);

        // Park M = 8 > Q concurrent admit() callers deterministically while waiting == Q,
        // and verify all 8 wake and complete when the Q guards drop even though none of
        // the woken callers creates a new Waiting guard.
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        let mut parked = Vec::with_capacity(8);
        for _ in 0..8 {
            let resources = test_resources(Arc::clone(&limits));
            let mut fut = Box::pin(async move {
                resources.admit().await;
            });
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            parked.push(fut);
        }

        let handles: Vec<_> = parked.into_iter().map(tokio::spawn).collect();
        tokio::task::yield_now().await;
        drop(guards);
        assert_eq!(limits.waiting_jobs(), 0);

        for handle in handles {
            handle
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        assert_eq!(limits.waiting_jobs(), 0);
        Ok::<(), DataFusionError>(())
    })
    .await
    .map_err(|e| DataFusionError::External(Box::new(e)))?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_admit_and_waiting_concurrent_stress_no_lost_wakeups() -> Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let limits = EncodeLimits::new();
        assert_eq!(limits.queue_limit(), 4);
        let completed = Arc::new(AtomicUsize::new(0));
        let tasks = 16;
        let iterations = 400;

        let handles: Vec<_> = (0..tasks)
            .map(|task_idx| {
                let resources = test_resources(Arc::clone(&limits));
                let completed = Arc::clone(&completed);
                tokio::spawn(async move {
                    for iter in 0..iterations {
                        resources.admit().await;
                        // Half the admissions create Waiting guards and half simulate
                        // direct permit hand-off on already-running column jobs.
                        if (task_idx + iter) % 2 == 0 {
                            let _guard = resources.waiting();
                            tokio::task::yield_now().await;
                        } else {
                            tokio::task::yield_now().await;
                        }
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();

        for handle in handles {
            handle
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        assert_eq!(completed.load(Ordering::Relaxed), tasks * iterations);
        assert_eq!(limits.waiting_jobs(), 0);
        Ok::<(), DataFusionError>(())
    })
    .await
    .map_err(|e| DataFusionError::External(Box::new(e)))?
}

#[tokio::test]
async fn test_partition_colliding_directory_values_keep_input_ordering() -> Result<()> {
    async fn read_dir_values(store: &dyn ObjectStore) -> Result<Vec<(String, Vec<i64>)>> {
        let mut by_file = Vec::new();
        for (file, _) in list_files(store).await? {
            let (_, data) = read_parquet(read_bytes(store, &file).await?)?;
            let values = data.column(0).as_primitive::<Int64Type>().values().to_vec();
            by_file.push((file, values));
        }
        Ok(by_file)
    }
    let v_order = |schema: &SchemaRef| {
        LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("v", 1)),
            SortOptions::new(false, true),
        )])
        .filter(|_| schema.fields().len() == 2)
    };
    let file_name = |directory: &str, counter: usize| {
        format!("table/p={directory}/part-00000-{WRITE_ID}.c{counter:03}.parquet")
    };

    // Non-clustered writes (`!clustered`): colliding raw values written to the same
    // directory keep `[1, 2, 3, 4]` at both `max_open_files = 100` and `max_open_files = 1`.
    let non_clustered_cases = vec![
        (
            Arc::new(StringArray::from(vec![
                Some("other"),
                Some("__HIVE_DEFAULT_PARTITION__"),
                None,
                Some("__HIVE_DEFAULT_PARTITION__"),
                None,
            ])) as ArrayRef,
            vec![
                (file_name("__HIVE_DEFAULT_PARTITION__", 0), vec![1, 2, 3, 4]),
                (file_name("other", 0), vec![0]),
            ],
        ),
        (
            Arc::new(StringArray::from(vec![
                Some("__HIVE_DEFAULT_PARTITION__"),
                None,
                Some("__HIVE_DEFAULT_PARTITION__"),
                None,
            ])),
            vec![(file_name("__HIVE_DEFAULT_PARTITION__", 0), vec![1, 2, 3, 4])],
        ),
        (
            Arc::new(Float32Array::from(vec![
                Some(1.0_f32),
                Some(f32::NAN),
                Some(-f32::NAN),
                Some(f32::NAN),
                Some(-f32::NAN),
            ])),
            vec![
                (file_name("1.0", 0), vec![0]),
                (file_name("NaN", 0), vec![1, 2, 3, 4]),
            ],
        ),
        (
            Arc::new(Float64Array::from(vec![
                Some(1.0_f64),
                Some(f64::NAN),
                Some(-f64::NAN),
                Some(f64::NAN),
                Some(-f64::NAN),
            ])),
            vec![
                (file_name("1.0", 0), vec![0]),
                (file_name("NaN", 0), vec![1, 2, 3, 4]),
            ],
        ),
    ];

    for (p_col, expected) in non_clustered_cases {
        let n = p_col.len() as i64;
        let start = if n == 4 { 1_i64 } else { 0_i64 };
        let v_col: ArrayRef = Arc::new(Int64Array::from_iter_values(start..start + n));
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", p_col.data_type().clone(), true),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![p_col, v_col])?;
        for max_open_files in [100, 1] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
            task.max_open_files = max_open_files;
            task.ordering = v_order(&schema);
            run_task(task, &schema, vec![batch.clone()]).await?;
            assert_eq!(
                read_dir_values(store.as_ref()).await?,
                expected,
                "max_open_files={max_open_files}, schema={schema}"
            );
        }
    }

    // Clustered writes (`orderBy("p", "v")`): separate runs of `NULL`, `"a"`, and
    // `"__HIVE_DEFAULT_PARTITION__"` write separate sorted files `.c000`, `.c001`, `.c002`
    // whether `NULL` sorts first (adjacent to `"__HIVE_DEFAULT_PARTITION__"`) or last.
    let clustered_schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]));
    for (nulls_first, p_vals, v_vals, expected) in [
        (
            true,
            vec![
                None,
                None,
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("a"),
            ],
            vec![10_i64, 20, 5, 15, 1],
            vec![
                (file_name("__HIVE_DEFAULT_PARTITION__", 0), vec![10, 20]),
                (file_name("__HIVE_DEFAULT_PARTITION__", 1), vec![5, 15]),
                (file_name("a", 2), vec![1]),
            ],
        ),
        (
            false,
            vec![
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("a"),
                None,
                None,
            ],
            vec![5_i64, 15, 1, 10, 20],
            vec![
                (file_name("__HIVE_DEFAULT_PARTITION__", 0), vec![5, 15]),
                (file_name("__HIVE_DEFAULT_PARTITION__", 2), vec![10, 20]),
                (file_name("a", 1), vec![1]),
            ],
        ),
    ] {
        let batch = RecordBatch::try_new(
            Arc::clone(&clustered_schema),
            vec![
                Arc::new(StringArray::from(p_vals)),
                Arc::new(Int64Array::from(v_vals)),
            ],
        )?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
        task.ordering = LexOrdering::new([
            PhysicalSortExpr::new(
                Arc::new(Column::new("p", 0)),
                SortOptions::new(false, nulls_first),
            ),
            PhysicalSortExpr::new(
                Arc::new(Column::new("v", 1)),
                SortOptions::new(false, nulls_first),
            ),
        ]);
        run_task(task, &clustered_schema, vec![batch]).await?;
        assert_eq!(
            read_dir_values(store.as_ref()).await?,
            expected,
            "nulls_first={nulls_first}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_partition_finite_pool_releases_open_files_before_overflow_merge() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int32, false),
        Field::new("payload", DataType::Binary, false),
    ]));
    let make_payload = |seed: u64, len: usize| -> Vec<u8> {
        let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state & 0xff) as u8
            })
            .collect()
    };
    let make_batch = |keys: Vec<i32>, row_bytes: usize, seed_base: u64| -> Result<RecordBatch> {
        let payloads: Vec<Vec<u8>> = keys
            .iter()
            .enumerate()
            .map(|(i, _)| make_payload(seed_base + i as u64, row_bytes))
            .collect();
        let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(keys)),
                Arc::new(BinaryArray::from_vec(refs)),
            ],
        )?)
    };

    // 1. Open 4 slots (`p = 0..4`) with tiny rows.
    let open_init = make_batch(vec![0, 1, 2, 3], 16, 1)?;
    // 2. Feed two batches of overflow keys (`p = 4..12`) so `SortExec` spills multiple
    //    runs to temporary files while the pool still has free headroom.
    let overflow_keys_1: Vec<i32> = (0..128).map(|i| 4 + (i % 8)).collect();
    let overflow_keys_2: Vec<i32> = (0..128).map(|i| 4 + ((i + 3) % 8)).collect();
    let overflow_1 = make_batch(overflow_keys_1, 1024, 1_000)?;
    let overflow_2 = make_batch(overflow_keys_2, 1024, 2_000)?;
    // 3. Fill the 4 open files' staging buffers to ~1.8 MiB inside a 2 MiB GreedyMemoryPool
    //    (leaving < 512 KiB free, so `ExternalSorterMerge`'s 512 KiB reservation succeeds
    //    only when `PartitionedWriter::close` releases the closed open files first).
    let heavy_open_keys: Vec<i32> = (0..1800).map(|i| i % 4).collect();
    let heavy_open = make_batch(heavy_open_keys, 1024, 10_000)?;

    let limit = 2 * 1024 * 1024;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;
    let config = SessionConfig::new()
        .with_batch_size(64)
        .with_sort_spill_reservation_bytes(512 * 1024)
        .with_sort_in_place_threshold_bytes(0);
    let context = TaskContext::default()
        .with_session_config(config)
        .with_runtime(Arc::clone(&runtime));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
    task.max_open_files = 4;
    task.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task.context = Arc::new(context);

    let (files, _) = run_task_and_metrics(
        task,
        &schema,
        vec![open_init, overflow_1, overflow_2, heavy_open],
        &pool,
    )
    .await?;
    assert_eq!(files.len(), 12);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn test_small_batches_variable_width_skew_respects_finite_memory_pool() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]));
    let make_payload = |seed: u64, len: usize| -> Vec<u8> {
        let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state & 0xff) as u8
            })
            .collect()
    };
    let make_batch = |start: i64, rows: usize, row_bytes: usize| -> Result<RecordBatch> {
        let ids: Vec<i64> = (start..start + rows as i64).collect();
        let payloads: Vec<Vec<u8>> = (0..rows)
            .map(|i| make_payload(start as u64 + i as u64, row_bytes))
            .collect();
        let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(BinaryArray::from_vec(refs)),
            ],
        )?)
    };

    // Establish a tiny ~8 B/row baseline with 2,000 rows, then send `< 1024`-row batches
    // of 32 KiB/row (~8 MiB per 256-row batch).
    let mut batches = vec![make_batch(0, 2_000, 8)?];
    for b in 0..4 {
        batches.push(make_batch(2_000 + b * 256, 256, 32 * 1024)?);
    }

    // Under a 4 MiB GreedyMemoryPool with 32 MiB slab_bytes, an 8 MiB small-row batch
    // cannot hide inside `SmallBatches` as 2 KiB and must be rejected by the pool.
    let small_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    let small_runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&small_pool))
        .build_arc()?;
    let small_ctx = TaskContext::default().with_runtime(small_runtime);
    let store_small: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_small = test_task(Arc::clone(&store_small), 0);
    task_small.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task_small.context = Arc::new(small_ctx);
    let err = run_task_and_metrics(task_small, &schema, batches.clone(), &small_pool).await;
    assert!(
        matches!(err, Err(DataFusionError::ResourcesExhausted(_))),
        "expected ResourcesExhausted, got {err:?}"
    );
    assert_eq!(small_pool.reserved(), 0);

    // Under a 24 MiB GreedyMemoryPool with 4 MiB slab_bytes, large `< 1024`-row batches
    // route through slab splitting and complete cleanly within pool limits.
    let ok_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(24 * 1024 * 1024));
    let ok_runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&ok_pool))
        .build_arc()?;
    let ok_ctx = TaskContext::default().with_runtime(ok_runtime);
    let store_ok: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_ok = test_task(Arc::clone(&store_ok), 0);
    task_ok.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task_ok.limits = EncodeLimits::with_slab_bytes(4 * 1024 * 1024);
    task_ok.context = Arc::new(ok_ctx);
    let (files, _) = run_task_and_metrics(task_ok, &schema, batches, &ok_pool).await?;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].num_rows, 3_024);
    assert_eq!(ok_pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn test_partitioned_write_run_end_encoded_int16_with_large_batch_size() -> Result<()> {
    use datafusion::arrow::array::Int16Array;
    use datafusion::arrow::datatypes::Int16Type;

    // 1. Top-level and Struct-nested RunEndEncoded(Int16, Int32): three 20,000-row batches
    //    (60,000 rows total; > 32,767 rows enter Overflow when max_open_files = 1) with both
    //    default batch_size = 8,192 and batch_size = 50,000.
    let ree_field = Field::new(
        "r",
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        ),
        false,
    );
    let struct_field = Field::new("s", DataType::Struct(vec![ree_field.clone()].into()), false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        ree_field,
        struct_field,
        Field::new("p", DataType::Int32, false),
    ]));
    let mut batches = Vec::with_capacity(3);
    for b in 0..3_i32 {
        let ree_arr: ArrayRef = Arc::new(RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![10_000_i16, 20_000_i16]),
            &Int32Array::from(vec![b * 10 + 1, b * 10 + 2]),
        )?);
        let struct_arr: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("r", ree_arr.data_type().clone(), false)].into(),
            vec![Arc::clone(&ree_arr)],
            None,
        )?);
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(
            i64::from(b) * 20_000..(i64::from(b) + 1) * 20_000,
        ));
        let p_vals: Vec<i32> = (0..20_000).map(|i| i % 3).collect();
        batches.push(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![ids, ree_arr, struct_arr, Arc::new(Int32Array::from(p_vals))],
        )?);
    }
    for (batch_size, max_open_files) in [(8_192, 1), (50_000, 100), (50_000, 1)] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
        task.max_open_files = max_open_files;
        task.context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size)),
        );
        let files = run_task(task, &schema, batches.clone()).await?;
        assert_eq!(files.len(), 3, "bs={batch_size} mof={max_open_files}");
        assert_eq!(
            files.iter().map(|f| f.num_rows).sum::<u64>(),
            60_000,
            "bs={batch_size} mof={max_open_files}"
        );
    }

    // 2. List<RunEndEncoded(Int16, Int32)>: 200 rows x 100 items = 20,000 child elements
    //    per batch (3 batches = 60,000 child elements; 40,000 > i16::MAX enter Overflow).
    let list_item = Arc::new(Field::new(
        "item",
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        ),
        true,
    ));
    let list_schema = Arc::new(Schema::new(vec![
        Field::new("l", DataType::List(Arc::clone(&list_item)), false),
        Field::new("p", DataType::Int32, false),
    ]));
    let mut list_batches = Vec::with_capacity(3);
    for b in 0..3_i32 {
        let child_ree: ArrayRef = Arc::new(RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![10_000_i16, 20_000_i16]),
            &Int32Array::from(vec![b + 1, b + 2]),
        )?);
        let offsets = OffsetBuffer::from_lengths(vec![100_usize; 200]);
        let list_arr: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&list_item),
            offsets,
            child_ree,
            None,
        )?);
        let p_vals: Vec<i32> = (0..200).map(|i| i % 3).collect();
        list_batches.push(RecordBatch::try_new(
            Arc::clone(&list_schema),
            vec![list_arr, Arc::new(Int32Array::from(p_vals))],
        )?);
    }
    for (batch_size, max_open_files) in [(8_192, 1), (50_000, 100), (50_000, 1)] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = partition_task(Arc::clone(&store), 0, &["p"]);
        task.max_open_files = max_open_files;
        task.context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size)),
        );
        let files = run_task(task, &list_schema, list_batches.clone()).await?;
        assert_eq!(files.len(), 3, "bs={batch_size} mof={max_open_files}");
        assert_eq!(
            files.iter().map(|f| f.num_rows).sum::<u64>(),
            600,
            "bs={batch_size} mof={max_open_files}"
        );
    }
    Ok(())
}

#[test]
fn test_parquet_write_exec_validates_fallback_encoding_at_plan_time() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_common::config::ParquetColumnOptions;
    use datafusion_common::parquet_config::DFParquetEncoding;

    let build_with = |schema: SchemaRef,
                      partition_cols: &[&str],
                      options: TableParquetOptions|
     -> Result<ParquetWriteExec> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let mut builder = WriteExecBuilder::new(input).options(options);
        if !partition_cols.is_empty() {
            builder = builder.partition_columns(partition_cols);
        }
        builder.build()
    };

    let int_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let str_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let f64_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Float64, true)]));
    let f16_schema = Arc::new(Schema::new(vec![Field::new("h", DataType::Float16, true)]));

    for bad_global in [
        DFParquetEncoding::PlainDictionary,
        DFParquetEncoding::RleDictionary,
        DFParquetEncoding::BitPacked,
    ] {
        let mut opts = TableParquetOptions::default();
        opts.global.encoding = Some(bad_global);
        assert!(
            matches!(
                build_with(Arc::clone(&int_schema), &[], opts),
                Err(DataFusionError::Configuration(_))
            ),
            "{bad_global:?}"
        );
    }

    for (schema, bad_enc) in [
        (
            Arc::clone(&str_schema),
            DFParquetEncoding::DeltaBinaryPacked,
        ),
        (Arc::clone(&int_schema), DFParquetEncoding::Alp),
        (Arc::clone(&f16_schema), DFParquetEncoding::Alp),
        (Arc::clone(&int_schema), DFParquetEncoding::Rle),
    ] {
        let mut opts = TableParquetOptions::default();
        opts.global.encoding = Some(bad_enc);
        assert!(
            matches!(
                build_with(schema, &[], opts),
                Err(DataFusionError::Configuration(_))
            ),
            "{bad_enc:?}"
        );
    }

    let mut bad_col_opts = TableParquetOptions::default();
    bad_col_opts.column_specific_options.insert(
        "x".to_string(),
        ParquetColumnOptions {
            encoding: Some("not_a_real_encoding".to_string()),
            ..Default::default()
        },
    );
    assert!(matches!(
        build_with(Arc::clone(&int_schema), &[], bad_col_opts),
        Err(DataFusionError::Configuration(_))
    ));

    for (schema, ok_enc) in [
        (
            Arc::clone(&int_schema),
            DFParquetEncoding::DeltaBinaryPacked,
        ),
        (Arc::clone(&f64_schema), DFParquetEncoding::ByteStreamSplit),
        (Arc::clone(&f64_schema), DFParquetEncoding::Alp),
        (Arc::clone(&str_schema), DFParquetEncoding::DeltaByteArray),
    ] {
        let mut opts = TableParquetOptions::default();
        opts.global.encoding = Some(ok_enc);
        assert!(build_with(schema, &[], opts).is_ok(), "{ok_enc:?}");
    }

    // Partition columns are stored in directory names rather than Parquet leaf columns,
    // so `DeltaBinaryPacked` succeeds when `p: Utf8` is a partition column and `x: Int64`
    // is a file column.
    let part_schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("p", DataType::Utf8, true),
    ]));
    let mut part_opts = TableParquetOptions::default();
    part_opts.global.encoding = Some(DFParquetEncoding::DeltaBinaryPacked);
    assert!(build_with(part_schema, &["p"], part_opts).is_ok());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_rows_larger_than_slab_pack_into_multi_row_row_groups() -> Result<()> {
    const MB: usize = 1024 * 1024;

    // 1. Default `EncodeLimits::new()` on a 2-column schema (`slab_bytes = 2 MiB`) with
    //    12 rows of 2.5 MiB each (30 MiB < 128 MiB): all 12 rows must pack into 1 row group
    //    via `submit(false)` slabs instead of sealing 12 separate 1-row row groups.
    let two_col_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]));
    let payloads: Vec<Vec<u8>> = (0..12_u8).map(|i| vec![i; 2 * MB + MB / 2]).collect();
    let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
    let batch_2col = RecordBatch::try_new(
        Arc::clone(&two_col_schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..12)),
            Arc::new(BinaryArray::from_vec(refs)),
        ],
    )?;
    let store_2col: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_2col = test_task(Arc::clone(&store_2col), 0);
    task_2col.options.global.compression = Some(DFParquetCompression::Uncompressed);
    task_2col.options.global.dictionary_enabled = Some(false);
    run_task(task_2col, &two_col_schema, vec![batch_2col.clone()]).await?;
    let (meta_2col, actual_2col) =
        read_parquet(read_bytes(store_2col.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    assert_eq!(actual_2col, batch_2col);
    assert_eq!(meta_2col.num_row_groups(), 1);
    assert_eq!(meta_2col.row_group(0).num_rows(), 12);

    // 2. 1-column `Utf8View` schema (`slab_bytes = 1 MiB`) with explicit `max_row_group_bytes = 6 MiB`
    //    and 10 rows of `1.5 MiB + 16 B` view header each, sent both as one 10-row batch and as two
    //    5-row batches: 4 rows exceed `6 MiB` by `64 B`, so each full row group packs 3 rows (`[3, 3, 3, 1]`)
    //    rather than sealing 10 1-row row groups.
    let one_col_schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::Utf8View,
        false,
    )]));
    let strings: Vec<String> = (0..10)
        .map(|i| char::from(b'a' + i).to_string().repeat(MB + MB / 2))
        .collect();
    let full_batch = RecordBatch::try_new(
        Arc::clone(&one_col_schema),
        vec![Arc::new(StringViewArray::from(strings))],
    )?;
    for input in [
        vec![full_batch.clone()],
        vec![full_batch.slice(0, 5), full_batch.slice(5, 5)],
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options.global.compression = Some(DFParquetCompression::Uncompressed);
        task.options.global.dictionary_enabled = Some(false);
        task.options.global.max_row_group_bytes = Some((6 * MB).to_string().parse()?);
        run_task(task, &one_col_schema, input).await?;
        let (meta, actual) =
            read_parquet(read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
        assert_eq!(actual, full_batch);
        let rg_rows: Vec<i64> = meta.row_groups().iter().map(|rg| rg.num_rows()).collect();
        assert_eq!(rg_rows, vec![3, 3, 3, 1]);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "slow test"]
async fn test_per_column_chunk_limit_tracks_open_row_group_and_skew() -> Result<()> {
    const KB: usize = 1024;
    const MB: usize = 1024 * 1024;

    // 1. Batch 0 single-column cap: a single 2,000-row batch (~195.3 MiB in `c0`) on a brand-new file
    //    must split around 128 MiB (~1,310 rows) rather than putting all 2,000 rows in Row Group 0.
    let one_schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Binary, false)]));
    let row_100k = vec![0x5a_u8; 100 * KB];
    let make_bin = |rows: usize, fill: &[u8]| -> ArrayRef {
        Arc::new(BinaryArray::from_vec(vec![fill; rows]))
    };
    let batch0 = RecordBatch::try_new(Arc::clone(&one_schema), vec![make_bin(2_000, &row_100k)])?;
    let store0: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task0 = test_task(Arc::clone(&store0), 0);
    task0.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task0.options.global.dictionary_enabled = Some(false);
    run_task(task0, &one_schema, vec![batch0]).await?;
    let (meta0, _) =
        read_parquet(read_bytes(store0.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    let rg0_rows: Vec<i64> = meta0.row_groups().iter().map(|rg| rg.num_rows()).collect();
    assert_eq!(rg0_rows.len(), 2, "{rg0_rows:?}");
    assert!(rg0_rows[0] >= 1_300 && rg0_rows[0] <= 1_320, "{rg0_rows:?}");
    assert_eq!(rg0_rows.iter().sum::<i64>(), 2_000);

    // 2. Shifting column skew across row groups:
    //    Phase 1 (1,400 rows): `c1..c3` each hold 100 KiB/row (~136.7 MiB/col), `c0` holds 0 B.
    //    Phase 2 (2,800 rows): `c0` holds 100 KiB/row (~273.4 MiB), `c1..c3` hold 0 B.
    //    `seal()` must reset `row_group_column_bytes` so `c0` in Phase 2 is capped near 128 MiB
    //    (~1,310 rows per row group) instead of growing to ~384 MiB under file-wide skew ratios.
    let four_schema = Arc::new(Schema::new(vec![
        Field::new("c0", DataType::Binary, false),
        Field::new("c1", DataType::Binary, false),
        Field::new("c2", DataType::Binary, false),
        Field::new("c3", DataType::Binary, false),
    ]));
    let phase1 = RecordBatch::try_new(
        Arc::clone(&four_schema),
        vec![
            make_bin(1_400, &[]),
            make_bin(1_400, &row_100k),
            make_bin(1_400, &row_100k),
            make_bin(1_400, &row_100k),
        ],
    )?;
    let phase2 = RecordBatch::try_new(
        Arc::clone(&four_schema),
        vec![
            make_bin(2_800, &row_100k),
            make_bin(2_800, &[]),
            make_bin(2_800, &[]),
            make_bin(2_800, &[]),
        ],
    )?;
    let store_skew: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_skew = test_task(Arc::clone(&store_skew), 0);
    task_skew.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_skew.options.global.dictionary_enabled = Some(false);
    run_task(task_skew, &four_schema, vec![phase1, phase2]).await?;
    let (meta_skew, _) =
        read_parquet(read_bytes(store_skew.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    let skew_rows: Vec<i64> = meta_skew
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    assert_eq!(skew_rows.len(), 4, "{skew_rows:?}");
    assert!(skew_rows.iter().all(|&r| r <= 1_400), "{skew_rows:?}");
    assert_eq!(skew_rows.iter().sum::<i64>(), 4_200);

    // 3. Within-batch front-loaded skew: open row group has 3.5 MiB under a 4 MiB limit,
    //    followed by a 2,000-row `Utf8View` batch where Row 0 is 2 MiB and Rows 1..2,000 are empty.
    //    Row Group 0 must seal at 35 rows *before* Row 0 rather than letting Row 0 overshoot to 5.5 MiB.
    let view_schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Utf8View,
        false,
    )]));
    let s_100k = "x".repeat(100 * KB);
    let warm_batch = RecordBatch::try_new(
        Arc::clone(&view_schema),
        vec![Arc::new(StringViewArray::from(vec![s_100k.as_str(); 35]))],
    )?;
    let big_first = "y".repeat(2 * MB);
    let mut front_vals = Vec::with_capacity(2_000);
    front_vals.push(big_first.as_str());
    front_vals.resize(2_000, "");
    let front_batch = RecordBatch::try_new(
        Arc::clone(&view_schema),
        vec![Arc::new(StringViewArray::from(front_vals))],
    )?;
    let store_front: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_front = test_task(Arc::clone(&store_front), 0);
    task_front.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_front.options.global.dictionary_enabled = Some(false);
    task_front.options.global.max_row_group_bytes = Some((4 * MB).to_string().parse()?);
    run_task(task_front, &view_schema, vec![warm_batch, front_batch]).await?;
    let (meta_front, _) =
        read_parquet(read_bytes(store_front.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    let front_rg_rows: Vec<i64> = meta_front
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    assert_eq!(front_rg_rows, vec![35, 2_000]);

    Ok(())
}

#[tokio::test]
async fn test_partition_sorting_columns_guarded_by_clustering() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("p0", DataType::Utf8, true),
        Field::new("p1", DataType::Int32, false),
        Field::new("val", DataType::Int64, false),
    ]));
    // Sorted by `(p0 ASC NULLS FIRST, val ASC)` (and also `(p0 ASC NULLS FIRST, p1 ASC, val ASC)`):
    // `None` and `Some("__HIVE_DEFAULT_PARTITION__")` collide on directory `p0=__HIVE_DEFAULT_PARTITION__/p1=1`.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                None,
                None,
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("__HIVE_DEFAULT_PARTITION__"),
                Some("other"),
            ])),
            Arc::new(Int32Array::from(vec![1, 1, 1, 1, 2])),
            Arc::new(Int64Array::from(vec![100, 200, 1, 2, 50])),
        ],
    )?;

    // 1. Unclustered (`ordering = [p0 ASC, val ASC]`, missing `p1`): both colliding `p0` runs merge
    //    into one file with `val = [100, 200, 1, 2]`, so `sorting_columns` MUST be `None`
    //    (tested for both direct open files and `Overflow` with `max_open_files = 1`).
    let unclustered_ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(Arc::new(Column::new("p0", 0))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("val", 2))),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    for max_open_files in [100, 1] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = partition_task(Arc::clone(&store), 0, &["p0", "p1"]);
        task.max_open_files = max_open_files;
        task.ordering = Some(unclustered_ordering.clone());
        task.write_sorting_columns = true;
        // Put `"other"` first when testing `Overflow` (`max_open_files = 1`) so the colliding
        // partition spills through `Overflow` and merges into one file.
        let input_batch = if max_open_files == 1 {
            concat_batches(&schema, &[batch.slice(4, 1), batch.slice(0, 4)])?
        } else {
            batch.clone()
        };
        run_task(task, &schema, vec![input_batch]).await?;
        let files = list_files(store.as_ref()).await?;
        let hive_files: Vec<_> = files
            .iter()
            .filter(|(name, _)| name.contains("p0=__HIVE_DEFAULT_PARTITION__/p1=1/"))
            .collect();
        assert_eq!(hive_files.len(), 1, "mof={max_open_files} {files:?}");
        let (meta, data) = read_parquet(read_bytes(store.as_ref(), &hive_files[0].0).await?)?;
        let vals: Vec<i64> = data.column(0).as_primitive::<Int64Type>().values().to_vec();
        assert_eq!(vals, vec![100, 200, 1, 2]);
        assert_eq!(meta.row_group(0).sorting_columns(), None);
    }

    // 2. Clustered (`ordering = [p0 ASC, p1 ASC, val ASC]`): separate raw keys split into
    //    2 files (`[100, 200]` and `[1, 2]`), and both files record `SortingColumn(0)`.
    let clustered_ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(Arc::new(Column::new("p0", 0))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("p1", 1))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("val", 2))),
    ])
    .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
    let store_clustered: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_clustered = partition_task(Arc::clone(&store_clustered), 0, &["p0", "p1"]);
    task_clustered.ordering = Some(clustered_ordering);
    task_clustered.write_sorting_columns = true;
    run_task(task_clustered, &schema, vec![batch]).await?;
    let files_clustered = list_files(store_clustered.as_ref()).await?;
    let hive_clustered: Vec<_> = files_clustered
        .iter()
        .filter(|(name, _)| name.contains("p0=__HIVE_DEFAULT_PARTITION__/p1=1/"))
        .collect();
    assert_eq!(hive_clustered.len(), 2, "{files_clustered:?}");
    let mut per_file_vals = Vec::new();
    for (path, _) in hive_clustered {
        let (meta, data) = read_parquet(read_bytes(store_clustered.as_ref(), path).await?)?;
        assert_eq!(
            meta.row_group(0).sorting_columns(),
            Some(&vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: true,
            }])
        );
        let vals: Vec<i64> = data.column(0).as_primitive::<Int64Type>().values().to_vec();
        assert!(vals.is_sorted(), "{vals:?}");
        per_file_vals.push(vals);
    }
    assert_eq!(per_file_vals, vec![vec![100, 200], vec![1, 2]]);

    Ok(())
}

#[tokio::test]
#[ignore = "slow test"]
async fn test_sub_additive_shared_backing_slab_and_row_group_sizing() -> Result<()> {
    const KB: usize = 1024;
    const MB: usize = 1024 * KB;

    let read_meta_and_count = |bytes: Bytes| -> Result<(Arc<ParquetMetaData>, usize)> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?.with_batch_size(256);
        let metadata = Arc::clone(builder.metadata());
        let mut total_rows = 0usize;
        for batch in builder.build()? {
            total_rows += batch?.num_rows();
        }
        Ok((metadata, total_rows))
    };

    // 1. `RunEndEncoded(Int32, Utf8)` (100 runs x 300 KiB = 30 MiB, 8,192 rows = 2.46 GiB > i32::MAX,
    //    default RG limits): must slice uniformly without draining `rem_bytes` into a mega-slab
    //    that overflows Arrow `StringArray` i32 offsets.
    let ree_run_ends =
        Int32Array::from_iter_values((0..100).map(|i| if i < 99 { (i + 1) * 82 } else { 8_192 }));
    let ree_vals = StringArray::from_iter_values(
        (0..100).map(|i| format!("{i:04}-{}", "R".repeat(300 * KB - 5))),
    );
    let ree_arr: ArrayRef = Arc::new(RunArray::try_new(&ree_run_ends, &ree_vals)?);
    let ree_schema = Arc::new(Schema::new(vec![Field::new(
        "r",
        ree_arr.data_type().clone(),
        false,
    )]));
    let ree_batch = RecordBatch::try_new(Arc::clone(&ree_schema), vec![ree_arr])?;
    let store_ree: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_ree = test_task(Arc::clone(&store_ree), 0);
    task_ree.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    run_task(task_ree, &ree_schema, vec![ree_batch]).await?;
    let (meta_ree, rows_ree) =
        read_meta_and_count(read_bytes(store_ree.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    assert_eq!(meta_ree.file_metadata().num_rows(), 8_192);
    assert_eq!(rows_ree, 8_192);
    assert!(
        (4..=25).contains(&meta_ree.num_row_groups()),
        "unexpected REE RG count: {}",
        meta_ree.num_row_groups()
    );

    // 3. `Dictionary(Int32, Utf8)`:
    //    (a) Default RG limits on 32,768 rows (4 x 8,192-row batches, 10 MiB dict) must fan out
    //        across multiple bounded RGs instead of packing all rows into 1 mega-RG.
    //    (b) Small `max_row_group_bytes` (4 MiB and 3 MiB) on 20,000 rows (5 MiB dict > 2 * slab_bytes)
    //        must NOT shatter into 200+ tiny row groups.
    let dict10_vals = StringArray::from_iter_values(
        (0..100).map(|i| format!("{i:04}-{}", "D".repeat(100 * KB - 5))),
    );
    let dict10_keys = Int32Array::from_iter_values((0..32_768).map(|i| i % 100));
    let dict10_arr: ArrayRef = Arc::new(DictionaryArray::try_new(
        dict10_keys,
        Arc::new(dict10_vals),
    )?);
    let dict_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        dict10_arr.data_type().clone(),
        false,
    )]));
    let dict_batches_32k: Vec<RecordBatch> = (0..32_768)
        .step_by(8_192)
        .map(|off| {
            RecordBatch::try_new(Arc::clone(&dict_schema), vec![dict10_arr.slice(off, 8_192)])
        })
        .collect::<std::result::Result<_, _>>()?;
    let store_dict_def: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_dict_def = test_task(Arc::clone(&store_dict_def), 0);
    task_dict_def.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    run_task(task_dict_def, &dict_schema, dict_batches_32k).await?;
    let (meta_dict_def, rows_dict_def) = read_meta_and_count(
        read_bytes(store_dict_def.as_ref(), &file_name(0, 0, ".parquet")).await?,
    )?;
    assert_eq!(meta_dict_def.file_metadata().num_rows(), 32_768);
    assert_eq!(rows_dict_def, 32_768);
    assert!(
        (4..=20).contains(&meta_dict_def.num_row_groups()),
        "unexpected default Dict RG count: {}",
        meta_dict_def.num_row_groups()
    );

    let dict5_vals = StringArray::from_iter_values(
        (0..100).map(|i| format!("{i:04}-{}", "D".repeat(50 * KB - 5))),
    );
    let dict5_keys = Int32Array::from_iter_values((0..20_000).map(|i| i % 100));
    let dict5_arr: ArrayRef = Arc::new(DictionaryArray::try_new(dict5_keys, Arc::new(dict5_vals))?);
    let dict5_batch = RecordBatch::try_new(Arc::clone(&dict_schema), vec![dict5_arr])?;
    for rg_mb in [4usize, 3] {
        let store_dict_rg: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task_dict_rg = test_task(Arc::clone(&store_dict_rg), 0);
        task_dict_rg.options.global.compression = Some(DFParquetCompression::Lz4Raw);
        task_dict_rg.options.global.max_row_group_bytes = Some((rg_mb * MB).to_string().parse()?);
        run_task(task_dict_rg, &dict_schema, vec![dict5_batch.clone()]).await?;
        let (meta_dict_rg, rows_dict_rg) = read_meta_and_count(
            read_bytes(store_dict_rg.as_ref(), &file_name(0, 0, ".parquet")).await?,
        )?;
        assert_eq!(meta_dict_rg.file_metadata().num_rows(), 20_000);
        assert_eq!(rows_dict_rg, 20_000);
        assert!(
            meta_dict_rg.num_row_groups() <= 40,
            "Dict rg={rg_mb} MiB shattered into {} RGs",
            meta_dict_rg.num_row_groups()
        );
    }

    // 4. `RunEndEncoded` (10 MiB, `rg = 4 MiB`) and `ListView(Utf8)` (5 MiB, `rg = 2 MiB`):
    //    must stay within bounded RG counts without shattering.
    let ree10_run_ends = Int32Array::from_iter_values((0..250).map(|i| (i + 1) * 80));
    let ree10_vals = StringArray::from_iter_values(
        (0..250).map(|i| format!("{i:04}-{}", "E".repeat(40 * KB - 5))),
    );
    let ree10_arr: ArrayRef = Arc::new(RunArray::try_new(&ree10_run_ends, &ree10_vals)?);
    let ree10_batch = RecordBatch::try_new(Arc::clone(&ree_schema), vec![ree10_arr])?;
    let store_ree10: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_ree10 = test_task(Arc::clone(&store_ree10), 0);
    task_ree10.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_ree10.options.global.max_row_group_bytes = Some((4 * MB).to_string().parse()?);
    run_task(task_ree10, &ree_schema, vec![ree10_batch]).await?;
    let (meta_ree10, rows_ree10) =
        read_meta_and_count(read_bytes(store_ree10.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    assert_eq!(meta_ree10.file_metadata().num_rows(), 20_000);
    assert_eq!(rows_ree10, 20_000);
    assert!(
        meta_ree10.num_row_groups() <= 60,
        "REE 10 MiB rg=4 MiB shattered into {} RGs",
        meta_ree10.num_row_groups()
    );

    let lv_vals = StringArray::from_iter_values(
        (0..500).map(|i| format!("{i:04}-{}", "L".repeat(10 * KB - 5))),
    );
    let lv_offsets = ScalarBuffer::from_iter((0..1_000i32).map(|i| (i * 7) % 480));
    let lv_sizes = ScalarBuffer::from_iter(std::iter::repeat_n(20i32, 1_000));
    let lv_field = Arc::new(Field::new("item", DataType::Utf8, true));
    let lv_arr: ArrayRef = Arc::new(ListViewArray::try_new(
        Arc::clone(&lv_field),
        lv_offsets,
        lv_sizes,
        Arc::new(lv_vals),
        None,
    )?);
    let lv_schema = Arc::new(Schema::new(vec![Field::new(
        "lv",
        lv_arr.data_type().clone(),
        false,
    )]));
    let lv_batch = RecordBatch::try_new(Arc::clone(&lv_schema), vec![lv_arr])?;
    let store_lv: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_lv = test_task(Arc::clone(&store_lv), 0);
    task_lv.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_lv.options.global.max_row_group_bytes = Some((2 * MB).to_string().parse()?);
    run_task(task_lv, &lv_schema, vec![lv_batch]).await?;
    let (meta_lv, rows_lv) =
        read_meta_and_count(read_bytes(store_lv.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    assert_eq!(meta_lv.file_metadata().num_rows(), 1_000);
    assert_eq!(rows_lv, 1_000);
    assert!(
        meta_lv.num_row_groups() <= 40,
        "ListView 5 MiB rg=2 MiB shattered into {} RGs",
        meta_lv.num_row_groups()
    );

    // 5. Mixed schema (`Dictionary` + front-loaded skewed `Utf8` `[100K, 5M, 48 x 100K]` under
    //    `rg = 2 MiB`): additive-only refinement still seals cleanly around the 5 MiB row.
    let small_dict_vals = StringArray::from(vec!["alpha", "beta", "gamma", "delta"]);
    let small_dict_keys = Int32Array::from_iter_values((0..50).map(|i| i % 4));
    let small_dict: ArrayRef = Arc::new(DictionaryArray::try_new(
        small_dict_keys,
        Arc::new(small_dict_vals),
    )?);
    let s100k = "a".repeat(100 * KB);
    let s5m = "b".repeat(5 * MB);
    let mut skewed_vals = Vec::with_capacity(50);
    skewed_vals.push(s100k.as_str());
    skewed_vals.push(s5m.as_str());
    skewed_vals.resize(50, s100k.as_str());
    let skewed_utf8: ArrayRef = Arc::new(StringArray::from(skewed_vals));
    let mixed_schema = Arc::new(Schema::new(vec![
        Field::new("d", small_dict.data_type().clone(), false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let mixed_batch =
        RecordBatch::try_new(Arc::clone(&mixed_schema), vec![small_dict, skewed_utf8])?;
    let store_mixed: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_mixed = test_task(Arc::clone(&store_mixed), 0);
    task_mixed.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_mixed.options.global.dictionary_enabled = Some(false);
    task_mixed.options.global.max_row_group_bytes = Some((2 * MB).to_string().parse()?);
    run_task(task_mixed, &mixed_schema, vec![mixed_batch]).await?;
    let (meta_mixed, data_mixed) =
        read_parquet(read_bytes(store_mixed.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    let mixed_rg_rows: Vec<i64> = meta_mixed
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    assert_eq!(data_mixed.num_rows(), 50);
    assert_eq!(mixed_rg_rows, vec![1, 1, 20, 20, 8], "{mixed_rg_rows:?}");

    Ok(())
}

#[test]
fn test_logical_size_parts_decomposition() -> Result<()> {
    use datafusion::arrow::array::{Decimal128Array, Int8Array, LargeStringArray};

    let assert_additive = |name: &str, array: &dyn Array| {
        let (additive, shared) = logical_size_parts(array);
        assert_eq!(shared, 0, "{name}: expected shared == 0, got {shared}");
        assert_eq!(
            additive,
            logical_size(array),
            "{name}: expected additive == logical_size"
        );
    };
    let assert_shared = |name: &str, array: &dyn Array| {
        let (additive, shared) = logical_size_parts(array);
        assert!(shared > 0, "{name}: expected shared > 0");
        assert_eq!(
            additive + shared,
            logical_size(array),
            "{name}: expected additive + shared == logical_size"
        );
    };

    // 1. Pure additive Arrow types (`shared == 0`, `additive == logical_size`).
    let null_arr = NullArray::new(10);
    assert_additive("Null", &null_arr);
    let bool_arr = BooleanArray::from(vec![true, false, true, false]);
    assert_additive("Boolean", &bool_arr);
    let i64_arr = Int64Array::from_iter_values(0..16);
    assert_additive("Int64", &i64_arr);
    let dec_arr = Decimal128Array::from_iter_values(0..8).with_precision_and_scale(18, 2)?;
    assert_additive("Decimal128", &dec_arr);
    let fsb_arr = FixedSizeBinaryArray::try_from_iter((0..8).map(|i| vec![i as u8; 16]))?;
    assert_additive("FixedSizeBinary", &fsb_arr);
    let utf8_arr = StringArray::from_iter_values((0..16).map(|i| format!("str-{i:04}")));
    assert_additive("Utf8", &utf8_arr);
    let large_utf8_arr =
        LargeStringArray::from_iter_values((0..16).map(|i| format!("large-{i:04}")));
    assert_additive("LargeUtf8", &large_utf8_arr);
    let utf8_view_arr =
        StringViewArray::from_iter_values((0..16).map(|i| format!("view-payload-{i:016}")));
    assert_additive("Utf8View", &utf8_view_arr);
    let bin_view_arr = BinaryViewArray::from_iter_values((0..8).map(|i| vec![i as u8; 32]));
    assert_additive("BinaryView", &bin_view_arr);

    let list_utf8 = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, 8)),
        Arc::new(utf8_arr.clone()),
        None,
    )?;
    assert_additive("List(Utf8)", &list_utf8);
    let large_list_utf8 = LargeListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, 8)),
        Arc::new(utf8_arr.clone()),
        None,
    )?;
    assert_additive("LargeList(Utf8)", &large_list_utf8);
    let fsl_i64 = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Int64, false)),
        4,
        Arc::new(i64_arr.clone()),
        None,
    )?;
    assert_additive("FixedSizeList(Int64, 4)", &fsl_i64);
    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for i in 0..4 {
        map_builder.keys().append_value(format!("k{i}"));
        map_builder.values().append_value(i);
        map_builder.append(true)?;
    }
    let map_utf8_i64 = map_builder.finish();
    assert_additive("Map(Utf8, Int64)", &map_utf8_i64);
    let struct_add = StructArray::try_new(
        vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, false),
        ]
        .into(),
        vec![Arc::new(i64_arr.clone()), Arc::new(utf8_view_arr.clone())],
        None,
    )?;
    assert_additive("Struct<Int64, Utf8View>", &struct_add);

    let union_fields = UnionFields::try_new(
        vec![0, 1],
        vec![
            Field::new("i", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ],
    )?;
    let sparse_union = UnionArray::try_new(
        union_fields.clone(),
        ScalarBuffer::from(vec![0_i8, 1, 0, 1, 0, 1, 0, 1]),
        None,
        vec![
            Arc::new(Int32Array::from_iter_values(0..8)),
            Arc::new(StringArray::from_iter_values(
                (0..8).map(|i| format!("u-{i:04}")),
            )),
        ],
    )?;
    assert_additive("Union(Sparse)", &sparse_union);
    assert_additive("Union(Sparse) slice", &sparse_union.slice(2, 4));
    assert!(logical_size(&sparse_union.slice(2, 4)) < logical_size(&sparse_union));

    // 2. Shared-backing Arrow types (`shared > 0`, `additive + shared == logical_size`).
    let keys_i32 = Int32Array::from_iter_values((0..32).map(|i| i % 4));
    let small_vals_utf8: ArrayRef = Arc::new(StringArray::from(vec!["aa", "bb", "cc", "dd"]));
    let dict_utf8 = DictionaryArray::try_new(keys_i32.clone(), Arc::clone(&small_vals_utf8))?;
    assert_shared("Dictionary(Int32, Utf8)", &dict_utf8);

    let struct_dict_vals: ArrayRef = Arc::new(StructArray::try_new(
        vec![Field::new("s", DataType::Utf8, false)].into(),
        vec![Arc::clone(&small_vals_utf8)],
        None,
    )?);
    let dict_struct = DictionaryArray::try_new(keys_i32.clone(), Arc::clone(&struct_dict_vals))?;
    assert_shared("Dictionary(Int32, Struct<s: Utf8>)", &dict_struct);

    let list_dict_vals: ArrayRef = Arc::new(ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(1, 4)),
        Arc::clone(&small_vals_utf8),
        None,
    )?);
    let dict_list = DictionaryArray::try_new(keys_i32.clone(), list_dict_vals)?;
    assert_shared("Dictionary(Int32, List<Utf8>)", &dict_list);

    let mut d_map_builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for i in 0..4 {
        d_map_builder.keys().append_value(format!("k{i}"));
        d_map_builder.values().append_value(format!("v{i}"));
        d_map_builder.append(true)?;
    }
    let dict_map = DictionaryArray::try_new(keys_i32.clone(), Arc::new(d_map_builder.finish()))?;
    assert_shared("Dictionary(Int32, Map<Utf8, Utf8>)", &dict_map);

    let fsl_dict_vals: ArrayRef = Arc::new(FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        2,
        Arc::new(StringArray::from_iter_values(
            (0..8).map(|i| format!("f{i}")),
        )),
        None,
    )?);
    let dict_fsl = DictionaryArray::try_new(keys_i32.clone(), fsl_dict_vals)?;
    assert_shared("Dictionary(Int32, FixedSizeList(Utf8, 2))", &dict_fsl);

    let fsb1k_vals: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(
        (0..4).map(|i| vec![i as u8; 1024]),
    )?);
    let dict_fsb = DictionaryArray::try_new(keys_i32.clone(), Arc::clone(&fsb1k_vals))?;
    assert_shared("Dictionary(Int32, FixedSizeBinary(1024))", &dict_fsb);

    let dict_i8_i64 = DictionaryArray::try_new(
        Int8Array::from_iter_values((0..32).map(|i| (i % 4) as i8)),
        Arc::new(Int64Array::from_iter_values(0..4)),
    )?;
    assert_shared("Dictionary(Int8, Int64)", &dict_i8_i64);

    let ree_utf8 = RunArray::try_new(
        &Int32Array::from(vec![8, 16, 24, 32]),
        small_vals_utf8.as_ref(),
    )?;
    assert_shared("RunEndEncoded(Int32, Utf8)", &ree_utf8);
    let ree_struct = RunArray::try_new(
        &Int32Array::from(vec![8, 16, 24, 32]),
        struct_dict_vals.as_ref(),
    )?;
    assert_shared("RunEndEncoded(Int32, Struct<s: Utf8>)", &ree_struct);

    let lv_utf8 = ListViewArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        ScalarBuffer::from(vec![0_i32, 1, 0, 2]),
        ScalarBuffer::from(vec![2_i32, 2, 2, 2]),
        Arc::clone(&small_vals_utf8),
        None,
    )?;
    assert_shared("ListView(Utf8)", &lv_utf8);
    let llv_utf8 = LargeListViewArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        ScalarBuffer::from(vec![0_i64, 1, 0, 2]),
        ScalarBuffer::from(vec![2_i64, 2, 2, 2]),
        Arc::clone(&small_vals_utf8),
        None,
    )?;
    assert_shared("LargeListView(Utf8)", &llv_utf8);

    let dense_union = UnionArray::try_new(
        union_fields,
        ScalarBuffer::from(vec![0_i8, 1, 0, 1]),
        Some(ScalarBuffer::from(vec![0_i32, 0, 1, 1])),
        vec![
            Arc::new(Int32Array::from(vec![10, 20])),
            Arc::new(StringArray::from(vec!["dense-a", "dense-b"])),
        ],
    )?;
    assert_shared("Union(Dense)", &dense_union);
    assert_shared("Union(Dense) slice", &dense_union.slice(1, 2));
    assert_eq!(logical_size_parts(&dense_union.slice(0, 0)), (0, 0));

    // 3. Nested containers holding stripped non-byte-array dictionaries split additive vs. shared.
    let s32 = StringArray::from_iter_values((0..32).map(|i| format!("row-{i:04}")));
    let struct_mixed = StructArray::try_new(
        vec![
            Field::new("d", dict_fsb.data_type().clone(), false),
            Field::new("s", DataType::Utf8, false),
        ]
        .into(),
        vec![Arc::new(dict_fsb.clone()), Arc::new(s32.clone())],
        None,
    )?;
    let (st_add, st_shared) = logical_size_parts(&struct_mixed);
    assert_eq!(st_add, logical_size(dict_fsb.keys()) + logical_size(&s32));
    assert_eq!(st_shared, logical_size(fsb1k_vals.as_ref()));
    assert_eq!(st_add + st_shared, logical_size(&struct_mixed));

    let list_of_dict_struct = ListArray::try_new(
        Arc::new(Field::new("item", dict_struct.data_type().clone(), false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, 16)),
        Arc::new(dict_struct.clone()),
        None,
    )?;
    assert_shared(
        "List<Dictionary(Int32, Struct<s: Utf8>)>",
        &list_of_dict_struct,
    );

    let map_entries = StructArray::try_new(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", dict_struct.data_type().clone(), false),
        ]
        .into(),
        vec![Arc::new(s32), Arc::new(dict_struct)],
        None,
    )?;
    let map_of_dict_struct = MapArray::try_new(
        Arc::new(Field::new(
            "entries",
            map_entries.data_type().clone(),
            false,
        )),
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, 16)),
        map_entries,
        None,
        false,
    )?;
    assert_shared(
        "Map<Utf8, Dictionary(Int32, Struct<s: Utf8>)>",
        &map_of_dict_struct,
    );

    let fsl_of_dict_fsb = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", dict_fsb.data_type().clone(), false)),
        2,
        Arc::new(dict_fsb),
        None,
    )?;
    assert_shared(
        "FixedSizeList<Dictionary(Int32, FixedSizeBinary(1024)), 2>",
        &fsl_of_dict_fsb,
    );

    Ok(())
}

#[tokio::test]
#[ignore = "slow test"]
async fn test_non_byte_array_dictionary_default_settings_no_offset_overflow() -> Result<()> {
    const KB: usize = 1024;
    // 4,800 rows x 500 KiB = 2.4 GiB > i32::MAX (2.147 GiB), so an unsplit mega-slab
    // overflows Arrow's 32-bit `StringArray` offsets inside `parquet-rs`.
    const ROWS: usize = 4_800;
    const UNIQ: usize = 20;

    let read_meta_and_spot_check = |bytes: Bytes| -> Result<Arc<ParquetMetaData>> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        let metadata = Arc::clone(builder.metadata());
        let mut first_rows = 0usize;
        for batch in builder.with_limit(2).build()? {
            first_rows += batch?.num_rows();
        }
        assert_eq!(first_rows, 2);
        Ok(metadata)
    };

    let keys = Int32Array::from_iter_values((0..ROWS).map(|i| (i % UNIQ) as i32));
    let u_vals: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..UNIQ).map(|i| format!("{i:04}-{}", "S".repeat(500 * KB - 5))),
    ));

    // 1. Dictionary(Int32, Struct<s: Utf8>)
    let d_struct: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys.clone(),
        Arc::new(StructArray::try_new(
            vec![Field::new("s", DataType::Utf8, false)].into(),
            vec![Arc::clone(&u_vals)],
            None,
        )?),
    )?);

    // 2. Dictionary(Int32, List<Utf8>)
    let d_list: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys.clone(),
        Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, UNIQ)),
            Arc::clone(&u_vals),
            None,
        )?),
    )?);

    // 3. Dictionary(Int32, Map<Utf8, Utf8>)
    let map_keys: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..UNIQ).map(|i| format!("k{i:02}")),
    ));
    let map_entries = StructArray::try_new(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]
        .into(),
        vec![map_keys, Arc::clone(&u_vals)],
        None,
    )?;
    let d_map: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys.clone(),
        Arc::new(MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                map_entries.data_type().clone(),
                false,
            )),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, UNIQ)),
            map_entries,
            None,
            false,
        )?),
    )?);

    // 4. Dictionary(Int32, FixedSizeList(Utf8, 2))
    let fsl_inner: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..UNIQ * 2).map(|i| format!("{i:04}-{}", "F".repeat(250 * KB - 5))),
    ));
    let d_fsl: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys,
        Arc::new(FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, false)),
            2,
            fsl_inner,
            None,
        )?),
    )?);

    for (name, col) in [
        ("dict_struct", d_struct),
        ("dict_list", d_list),
        ("dict_map", d_map),
        ("dict_fsl", d_fsl),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            col.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![col])?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.options.global.compression = Some(DFParquetCompression::Lz4Raw);
        run_task(task, &schema, vec![batch]).await?;
        let meta = read_meta_and_spot_check(
            read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?,
        )?;
        assert_eq!(meta.file_metadata().num_rows(), ROWS as i64, "{name}");
        assert!(
            (1..=10).contains(&meta.num_row_groups()),
            "{name}: unexpected RG count {}",
            meta.num_row_groups()
        );
    }

    Ok(())
}

#[tokio::test]
#[ignore = "slow test"]
async fn test_non_byte_array_dictionary_explicit_max_row_group_bytes_no_shattering() -> Result<()> {
    const KB: usize = 1024;
    const ROWS: usize = 2_000;
    const SLAB: usize = 64 * KB;

    let read_meta_and_count = |bytes: Bytes| -> Result<(Arc<ParquetMetaData>, usize)> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?.with_batch_size(128);
        let metadata = Arc::clone(builder.metadata());
        let mut total_rows = 0usize;
        for batch in builder.build()? {
            total_rows += batch?.num_rows();
        }
        Ok((metadata, total_rows))
    };

    // 1. `Dictionary(Int32, FixedSizeBinary(64 KiB))` (10 x 64 KiB = 640 KiB dict, 2,000 rows,
    //    `slab_bytes = 64 KiB`): tests `rg = 128 KiB`, `rg = 256 KiB`, and `rg = 32 KiB < slab`.
    //    Without runtime decomposition these collapse to 2,000 / 600+ tiny row groups.
    let fsb_vals: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(
        (0..10).map(|i| vec![65 + i as u8; 64 * KB]),
    )?);
    let fsb_keys = Int32Array::from_iter_values((0..ROWS).map(|i| (i % 10) as i32));
    let d_fsb: ArrayRef = Arc::new(DictionaryArray::try_new(fsb_keys, fsb_vals)?);
    let fsb_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        d_fsb.data_type().clone(),
        false,
    )]));
    let fsb_batch = RecordBatch::try_new(Arc::clone(&fsb_schema), vec![d_fsb])?;
    for (rg_bytes, max_rgs, min_first_rg) in [
        (128 * KB, 70usize, 150i64),
        (256 * KB, 70usize, 150i64),
        (32 * KB, 160usize, 80i64),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.limits = EncodeLimits::with_slab_bytes(SLAB);
        task.options.global.compression = Some(DFParquetCompression::Lz4Raw);
        task.options.global.max_row_group_bytes = Some(rg_bytes.to_string().parse()?);
        run_task(task, &fsb_schema, vec![fsb_batch.clone()]).await?;
        let (meta, total_rows) =
            read_meta_and_count(read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
        assert_eq!(meta.file_metadata().num_rows(), ROWS as i64);
        assert_eq!(total_rows, ROWS);
        assert!(
            meta.num_row_groups() <= max_rgs,
            "FSB rg={rg_bytes} shattered into {} RGs",
            meta.num_row_groups()
        );
        assert!(
            meta.row_group(0).num_rows() >= min_first_rg,
            "FSB rg={rg_bytes} collapsed first RG to {} rows",
            meta.row_group(0).num_rows()
        );
    }

    // 2. `Dictionary(Int32, Struct/List/Map/FixedSizeList)` (20 x 32 KiB = 640 KiB dict,
    //    2,000 rows, `rg = 128 KiB`, `slab_bytes = 64 KiB`).
    let keys20 = Int32Array::from_iter_values((0..ROWS).map(|i| (i % 20) as i32));
    let u20_vals: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..20).map(|i| format!("{i:04}-{}", "M".repeat(32 * KB - 5))),
    ));
    let d_struct: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys20.clone(),
        Arc::new(StructArray::try_new(
            vec![Field::new("s", DataType::Utf8, false)].into(),
            vec![Arc::clone(&u20_vals)],
            None,
        )?),
    )?);
    let d_list: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys20.clone(),
        Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 20)),
            Arc::clone(&u20_vals),
            None,
        )?),
    )?);
    let map_entries = StructArray::try_new(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]
        .into(),
        vec![
            Arc::new(StringArray::from_iter_values(
                (0..20).map(|i| format!("k{i:02}")),
            )),
            Arc::clone(&u20_vals),
        ],
        None,
    )?;
    let d_map: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys20.clone(),
        Arc::new(MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                map_entries.data_type().clone(),
                false,
            )),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 20)),
            map_entries,
            None,
            false,
        )?),
    )?);
    let d_fsl: ArrayRef = Arc::new(DictionaryArray::try_new(
        keys20,
        Arc::new(FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, false)),
            2,
            Arc::new(StringArray::from_iter_values(
                (0..40).map(|i| format!("{i:04}-{}", "G".repeat(16 * KB - 5))),
            )),
            None,
        )?),
    )?);

    // 3. Nested `Struct<inner: Dictionary(Int32, FixedSizeBinary(12 KiB))>` and
    //    `List<Dictionary(Int32, FixedSizeBinary(12 KiB))>` (50 x 12 KiB = 600 KiB dict,
    //    2,000 rows, `rg = 128 KiB`, `slab_bytes = 64 KiB`).
    let fsb12k_vals: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(
        (0..50).map(|i| vec![65 + (i % 26) as u8; 12 * KB]),
    )?);
    let fsb12k_keys = Int32Array::from_iter_values((0..ROWS).map(|i| (i % 50) as i32));
    let d_fsb12k: ArrayRef = Arc::new(DictionaryArray::try_new(fsb12k_keys, fsb12k_vals)?);
    let struct_of_dict: ArrayRef = Arc::new(StructArray::try_new(
        vec![Field::new("inner", d_fsb12k.data_type().clone(), false)].into(),
        vec![Arc::clone(&d_fsb12k)],
        None,
    )?);
    let list_of_dict: ArrayRef = Arc::new(ListArray::try_new(
        Arc::new(Field::new("item", d_fsb12k.data_type().clone(), false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(1, ROWS)),
        d_fsb12k,
        None,
    )?);

    for (name, col) in [
        ("dict_struct", d_struct),
        ("dict_list", d_list),
        ("dict_map", d_map),
        ("dict_fsl", d_fsl),
        ("struct_of_dict_fsb", struct_of_dict),
        ("list_of_dict_fsb", list_of_dict),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            col.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![col])?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut task = test_task(Arc::clone(&store), 0);
        task.limits = EncodeLimits::with_slab_bytes(SLAB);
        task.options.global.compression = Some(DFParquetCompression::Lz4Raw);
        task.options.global.max_row_group_bytes = Some((128 * KB).to_string().parse()?);
        run_task(task, &schema, vec![batch]).await?;
        let (meta, total_rows) =
            read_meta_and_count(read_bytes(store.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
        assert_eq!(meta.file_metadata().num_rows(), ROWS as i64, "{name}");
        assert_eq!(total_rows, ROWS, "{name}");
        assert!(
            meta.num_row_groups() <= 70,
            "{name} rg=128 KiB shattered into {} RGs",
            meta.num_row_groups()
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_mixed_intra_column_skew_and_tiny_slab_reanchor() -> Result<()> {
    const KB: usize = 1024;
    const MB: usize = 1024 * KB;

    let s100k = "a".repeat(100 * KB);
    let s5m = "b".repeat(5 * MB);
    let mut skewed_vals = Vec::with_capacity(50);
    skewed_vals.push(s100k.as_str());
    skewed_vals.push(s5m.as_str());
    skewed_vals.resize(50, s100k.as_str());
    let skewed_utf8: ArrayRef = Arc::new(StringArray::from(skewed_vals));

    let small_dict_keys = Int32Array::from_iter_values((0..50).map(|i| i % 4));
    let small_dict_utf8: ArrayRef = Arc::new(DictionaryArray::try_new(
        small_dict_keys.clone(),
        Arc::new(StringArray::from(vec!["alpha", "beta", "gamma", "delta"])),
    )?);

    // 1. Intra-column mixed `Struct<d: Dictionary(Int32, Utf8), s: Utf8>` refines `s` cleanly
    //    into `[1, 1, 20, 20, 8]` without being blinded by the sibling dictionary field `d`.
    let intra_struct: ArrayRef = Arc::new(StructArray::try_new(
        vec![
            Field::new("d", small_dict_utf8.data_type().clone(), false),
            Field::new("s", DataType::Utf8, false),
        ]
        .into(),
        vec![Arc::clone(&small_dict_utf8), Arc::clone(&skewed_utf8)],
        None,
    )?);
    let intra_schema = Arc::new(Schema::new(vec![Field::new(
        "st",
        intra_struct.data_type().clone(),
        false,
    )]));
    let intra_batch = RecordBatch::try_new(Arc::clone(&intra_schema), vec![intra_struct])?;
    let store_intra: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_intra = test_task(Arc::clone(&store_intra), 0);
    task_intra.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_intra.options.global.dictionary_enabled = Some(false);
    task_intra.options.global.max_row_group_bytes = Some((2 * MB).to_string().parse()?);
    run_task(task_intra, &intra_schema, vec![intra_batch]).await?;
    let (meta_intra, data_intra) =
        read_parquet(read_bytes(store_intra.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    let intra_rgs: Vec<i64> = meta_intra
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    assert_eq!(data_intra.num_rows(), 50);
    assert_eq!(intra_rgs, vec![1, 1, 20, 20, 8], "{intra_rgs:?}");

    // 2. Cross-column mixed stripped `Dictionary(Int32, Struct<s: Utf8>)` + skewed `Utf8`
    //    refines cleanly into `[1, 1, 20, 20, 8]`.
    let stripped_dict_struct: ArrayRef = Arc::new(DictionaryArray::try_new(
        small_dict_keys,
        Arc::new(StructArray::try_new(
            vec![Field::new("s", DataType::Utf8, false)].into(),
            vec![Arc::new(StringArray::from(vec!["a", "b", "c", "d"]))],
            None,
        )?),
    )?);
    let cross_schema = Arc::new(Schema::new(vec![
        Field::new("d", stripped_dict_struct.data_type().clone(), false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let cross_batch = RecordBatch::try_new(
        Arc::clone(&cross_schema),
        vec![stripped_dict_struct, Arc::clone(&skewed_utf8)],
    )?;
    let store_cross: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_cross = test_task(Arc::clone(&store_cross), 0);
    task_cross.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    task_cross.options.global.dictionary_enabled = Some(false);
    task_cross.options.global.max_row_group_bytes = Some((2 * MB).to_string().parse()?);
    run_task(task_cross, &cross_schema, vec![cross_batch]).await?;
    let (meta_cross, data_cross) =
        read_parquet(read_bytes(store_cross.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    let cross_rgs: Vec<i64> = meta_cross
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    assert_eq!(data_cross.num_rows(), 50);
    assert_eq!(cross_rgs, vec![1, 1, 20, 20, 8], "{cross_rgs:?}");

    // 3. Tiny 4-byte `Dictionary` + front-loaded skewed `Utf8` in `add_slabs` (default
    //    `max_row_group_bytes` unset, tight `slab_bytes`) refines additive slabs cleanly.
    let s2m = "x".repeat(2 * MB);
    let s10k = "y".repeat(10 * KB);
    let mut slab_skew_vals = Vec::with_capacity(50);
    slab_skew_vals.push(s2m.as_str());
    slab_skew_vals.resize(50, s10k.as_str());
    let slab_skew_schema = Arc::new(Schema::new(vec![
        Field::new("d", small_dict_utf8.data_type().clone(), false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let slab_skew_batch = RecordBatch::try_new(
        Arc::clone(&slab_skew_schema),
        vec![small_dict_utf8, Arc::new(StringArray::from(slab_skew_vals))],
    )?;
    let store_slab_skew: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_slab_skew = test_task(Arc::clone(&store_slab_skew), 0);
    task_slab_skew.limits = EncodeLimits::with_slab_bytes(256 * KB);
    task_slab_skew.options.global.compression = Some(DFParquetCompression::Lz4Raw);
    run_task(task_slab_skew, &slab_skew_schema, vec![slab_skew_batch]).await?;
    let (meta_slab_skew, data_slab_skew) =
        read_parquet(read_bytes(store_slab_skew.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    assert_eq!(meta_slab_skew.file_metadata().num_rows(), 50);
    assert_eq!(data_slab_skew.num_rows(), 50);
    assert_eq!(
        data_slab_skew.column(1).as_string::<i32>().value(0).len(),
        2 * MB
    );
    assert_eq!(
        data_slab_skew.column(1).as_string::<i32>().value(49).len(),
        10 * KB
    );

    // 4. Re-anchor safeguard on tiny `slab_bytes = 16`: 1,000 empty strings `""` (4,004 B,
    //    `+4 B` boundary offset overhead per slice causes `rem_add_bytes` to underflow early)
    //    must re-anchor cleanly with zero mega-slab dump and exact readback.
    let empty_strings: ArrayRef = Arc::new(StringArray::from(vec![""; 1_000]));
    let empty_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let empty_batch = RecordBatch::try_new(Arc::clone(&empty_schema), vec![empty_strings])?;
    let store_reanchor: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut task_reanchor = test_task(Arc::clone(&store_reanchor), 0);
    task_reanchor.limits = EncodeLimits::with_slab_bytes(16);
    run_task(task_reanchor, &empty_schema, vec![empty_batch]).await?;
    let (meta_reanchor, data_reanchor) =
        read_parquet(read_bytes(store_reanchor.as_ref(), &file_name(0, 0, ".parquet")).await?)?;
    assert_eq!(meta_reanchor.file_metadata().num_rows(), 1_000);
    assert_eq!(data_reanchor.num_rows(), 1_000);
    assert!(
        data_reanchor
            .column(0)
            .as_string::<i32>()
            .iter()
            .all(|v| v == Some(""))
    );

    Ok(())
}

#[tokio::test]
async fn test_write_and_commit_honor_per_path_multipart_store_resolution() -> Result<()> {
    use object_store::multipart::MultipartStore;
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;

    let url = ObjectStoreUrl::parse("memory://")?;
    let store = FaultStore::new();
    let multipart_store = Arc::clone(&store);
    let config = SessionConfig::new().with_extension(Arc::new(
        MultipartStoreProvider::new_for_path(move |_, path| {
            let enabled = path.prefix_matches(&Path::from("table_multipart"));
            Ok(enabled.then(|| Arc::clone(&multipart_store) as Arc<dyn MultipartStore>))
        }),
    ));
    let context = Arc::new(TaskContext::default().with_session_config(config));
    context
        .runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);

    let schema = int_schema();
    let batch = int_batch(&schema, 0..5)?;

    for (prefix, expect_multipart) in [("table_multipart", true), ("table_rename", false)] {
        store.clear_requests();
        let table_path = Path::from(prefix);
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], Arc::clone(&schema), None)?;
        let writer = Arc::new(ParquetWriteExec::try_new(
            input,
            url.clone(),
            table_path.clone(),
            WRITE_ID,
            vec![],
            TableParquetOptions::default(),
            ".parquet".to_string(),
            None,
            false,
            NonZeroUsize::MIN,
        )?);
        let commit: Arc<dyn ExecutionPlan> = Arc::new(FileWriteCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            url.clone(),
            table_path,
            WRITE_ID,
        ));
        let batches = collect(commit, Arc::clone(&context)).await?;
        assert_eq!(count_value(&batches)?, vec![5]);

        let requests = store.requests();
        if expect_multipart {
            assert!(
                requests.iter().any(|r| r.starts_with("CREATE ")),
                "{requests:?}"
            );
            assert!(
                requests.iter().any(|r| r.starts_with("COMPLETE ")),
                "{requests:?}"
            );
            assert!(
                !requests.iter().any(|r| r.starts_with("RENAME ")),
                "{requests:?}"
            );
        } else {
            assert!(
                requests.iter().any(|r| r.starts_with("RENAME ")),
                "{requests:?}"
            );
            assert!(
                !requests.iter().any(|r| r.starts_with("CREATE ")),
                "{requests:?}"
            );
            assert!(
                !requests.iter().any(|r| r.starts_with("COMPLETE ")),
                "{requests:?}"
            );
        }

        let name = format!("{prefix}/part-00000-{WRITE_ID}-c000.parquet");
        let (_, written) = read_parquet(read_bytes(store.inner().as_ref(), &name).await?)?;
        assert_eq!(written, batch);
    }

    Ok(())
}
