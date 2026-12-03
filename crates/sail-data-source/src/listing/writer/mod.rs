// SPDX-License-Identifier: Apache-2.0

pub mod exec;
pub(crate) mod partition;
pub(crate) mod stream;
pub(crate) mod task;

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::Time;
use datafusion_common::{Result, plan_err};
use object_store::path::Path;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::parquet::ParquetWriteConfig;
use sail_physical_plan::writer_input::WriterInputExec;

use crate::error::DataSourceResult;
use crate::listing::commit::FileWriteCommitExec;
use crate::listing::source::ListingSinkInput;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::exec::{FileWriteExec, FileWriteSink};

const DEFAULT_MAX_OPEN_FILES_PER_TASK: NonZeroUsize = match NonZeroUsize::new(100) {
    Some(n) => n,
    None => NonZeroUsize::MIN,
};

/// Format-specific writer for a single staged part file.
///
/// Uses native `impl Future` (monomorphized per format, zero vtable or boxed-future overhead).
pub(crate) trait FormatFileWriter: Send + 'static {
    /// Number of rows written to this file so far.
    fn rows(&self) -> u64;

    /// Total in-memory bytes held by this writer (including buffered upload bytes).
    fn memory_size(&self) -> usize;

    /// Flushable in-memory row-group bytes (non-zero for Parquet; 0 for streaming formats).
    fn flushable_size(&self) -> usize {
        0
    }

    /// Writes a non-empty batch, returning `true` if data was flushed to the upload
    /// such that `reaches_size(max_file_size)` should be checked.
    fn write(&mut self, batch: &RecordBatch) -> impl Future<Output = Result<bool>> + Send;

    /// Returns whether the file's uploaded/encoded size has reached `limit` bytes.
    fn reaches_size(&mut self, limit: u64) -> impl Future<Output = Result<bool>> + Send;

    /// Waits for background encoding jobs without forcing an early row-group seal.
    fn wait_for_jobs(&mut self) -> impl Future<Output = Result<()>> + Send {
        futures::future::ready(Ok(()))
    }

    /// Flushes buffered data to the underlying `StagedUpload`.
    fn flush(&mut self) -> impl Future<Output = Result<()>> + Send {
        futures::future::ready(Ok(()))
    }

    /// Finalizes format footers/trailers and finishes the `StagedUpload` into a `StagedFile`.
    fn close(self) -> impl Future<Output = Result<StagedFile>> + Send;
}

/// Per-task factory creating [`FormatFileWriter`] instances for one format.
pub(crate) trait FormatFileFactory: Send + Sync + 'static {
    type Writer: FormatFileWriter;

    /// Creates a new open file writer for `location` backed by `upload`.
    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer>;

    /// Elapsed compute timer recorded during partition routing and encoding.
    fn elapsed_compute(&self) -> &Time;

    /// Records current aggregate open-file memory in process-wide resource trackers (Parquet).
    fn record_memory(&self, _bytes: usize) {}

    /// Returns whether process-wide memory pressure requires flushing open buffers (Parquet).
    fn is_over_ceiling(&self) -> bool {
        false
    }

    /// Minimum `flushable_size` above which `is_over_ceiling` triggers an early flush.
    fn min_flushable_bytes(&self) -> usize {
        0
    }

    /// Upload concurrency passed to `Publisher::upload`.
    fn upload_concurrency(&self) -> usize {
        8
    }

    /// Message returned if non-empty batches arrive when `file_schema` has 0 columns,
    /// or `None` if the format writes 0-column rows or already rejected 0 columns at plan time.
    fn empty_file_schema_error(&self, partitioned: bool) -> Option<&'static str>;
}

/// Shared session and write-level file layout settings resolved across all listing formats.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CommonWriteSettings {
    pub max_open_files_per_task: NonZeroUsize,
    pub max_records_per_file: i64,
    pub write_success_file: bool,
}

impl CommonWriteSettings {
    /// Reads session-level defaults from [`ParquetWriteConfig`] (if registered) and
    /// `spark.sql.files.maxRecordsPerFile`.
    pub(crate) fn from_session(ctx: &dyn Session) -> DataSourceResult<Self> {
        let (max_open_files_per_task, mut max_records_per_file, write_success_file) =
            match ctx.extension::<ParquetWriteConfig>() {
                Ok(config) => (
                    config.max_open_files_per_task(),
                    config.max_records_per_file(),
                    config.write_success_file(),
                ),
                Err(_) => (DEFAULT_MAX_OPEN_FILES_PER_TASK, 0, true),
            };
        let key = "spark.sql.files.maxRecordsPerFile";
        if let Some(service) = ctx.config().get_extension::<SessionConfigService>()
            && let Some(value) = service.get_options_with_prefix(key)?.get(key)
        {
            max_records_per_file = crate::options::parsers::parse_i64(key, value)?;
        }
        Ok(Self {
            max_open_files_per_task,
            max_records_per_file,
            write_success_file,
        })
    }

    fn apply_key(
        &mut self,
        key: &str,
        lookup: &str,
        value: &str,
        allow_max_open_files: bool,
    ) -> DataSourceResult<()> {
        if allow_max_open_files
            && (lookup.eq_ignore_ascii_case("max_open_files_per_task")
                || lookup.eq_ignore_ascii_case("maxOpenFilesPerTask"))
        {
            self.max_open_files_per_task =
                crate::options::parsers::parse_non_zero_usize(key, value)?;
        } else if lookup.eq_ignore_ascii_case("write_success_file")
            || lookup.eq_ignore_ascii_case("writeSuccessFile")
            || lookup.eq_ignore_ascii_case("mapreduce.fileoutputcommitter.marksuccessfuljobs")
        {
            self.write_success_file = crate::options::parsers::parse_bool(key, value)?;
        } else if lookup.eq_ignore_ascii_case("max_records_per_file")
            || lookup.eq_ignore_ascii_case("maxRecordsPerFile")
        {
            self.max_records_per_file = crate::options::parsers::parse_i64(key, value)?;
        }
        Ok(())
    }

    /// Resolves common write settings from session configuration plus explicit `OptionLayer`s
    /// (used by formats such as Arrow and Avro that do not have a YAML options file).
    pub(crate) fn resolve_layers(
        ctx: &dyn Session,
        options: Vec<OptionLayer>,
    ) -> DataSourceResult<Self> {
        let mut settings = Self::from_session(ctx)?;
        for layer in options {
            match layer {
                OptionLayer::OptionList { items } => {
                    for (key, value) in items {
                        settings.apply_key(&key, &key, &value, true)?;
                    }
                }
                OptionLayer::TablePropertyList { items } => {
                    for (key, value) in items {
                        if let Some((prefix, rest)) = key.split_at_checked(7)
                            && prefix.eq_ignore_ascii_case("option.")
                        {
                            settings.apply_key(&key, rest, &value, false)?;
                        }
                    }
                }
                OptionLayer::TableLocation { .. }
                | OptionLayer::AsOfTimestamp { .. }
                | OptionLayer::AsOfIntegerVersion { .. }
                | OptionLayer::AsOfStringVersion { .. } => {}
            }
        }
        Ok(settings)
    }

    pub(crate) fn single_writer_task(ctx: &dyn Session) -> bool {
        ctx.extension::<ParquetWriteConfig>()
            .map(|c| c.single_writer_task())
            .unwrap_or(false)
    }
}

/// Casts `batch` columns to match `target_schema` when needed (e.g., stripping
/// dictionary or run-end encodings for Arrow IPC and Avro writers).
pub(crate) fn coerce_batch_to_schema(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let needs_cast = batch
        .columns()
        .iter()
        .zip(target_schema.fields())
        .any(|(col, field)| col.data_type() != field.data_type());
    if !needs_cast {
        if batch.schema().as_ref() == target_schema.as_ref() {
            return Ok(batch.clone());
        }
        return Ok(RecordBatch::try_new_with_options(
            Arc::clone(target_schema),
            batch.columns().to_vec(),
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )?);
    }
    let columns = batch
        .columns()
        .iter()
        .zip(target_schema.fields())
        .map(|(col, field)| {
            if col.data_type() == field.data_type() {
                Ok(Arc::clone(col))
            } else {
                Ok(cast(col, field.data_type())?)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(target_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

/// Wraps the input of the writer in [`WriterInputExec`] so `ResolveWriterInputs`
/// decides how the rows are divided among tasks after join selection and filter
/// pushdown, and right before `EnsureRequirements`.
pub(crate) fn plan_writer_input(
    input: Arc<dyn ExecutionPlan>,
    partition_columns: &[String],
    partitions: usize,
    single_writer_task: bool,
    ordering: Option<LexOrdering>,
) -> Result<Arc<WriterInputExec>> {
    let schema = input.schema();
    let keys = partition_columns
        .iter()
        .map(|column| match schema.index_of(column) {
            Ok(index) => Ok(Arc::new(Column::new(column, index)) as Arc<dyn PhysicalExpr>),
            Err(_) => plan_err!("partition column {column} does not exist in schema {schema}"),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(WriterInputExec::unresolved(
        input,
        keys,
        partitions,
        single_writer_task,
        ordering,
    )))
}

/// Builds the full staged listing write plan (`WriterInputExec -> FileWriteExec ->
/// CoalescePartitionsExec -> FileWriteCommitExec`) for any [`FileWriteSink`] format.
pub(crate) fn plan_listing_write(
    ctx: &dyn Session,
    sink_input: ListingSinkInput,
    sink: FileWriteSink,
    file_suffix: String,
    settings: CommonWriteSettings,
) -> Result<Arc<dyn ExecutionPlan>> {
    let ListingSinkInput {
        input,
        object_store_url,
        table_path,
        partition_columns,
        sort_order,
        write_id,
        overwrite,
    } = sink_input;
    let max_records_per_file = u64::try_from(settings.max_records_per_file).unwrap_or(0);
    let (explicit_ordering, has_explicit_ordering) = match sort_order {
        Some(sort_order) => (Some(LexOrdering::from(sort_order)), true),
        None => (None, false),
    };
    let schema = input.schema();
    let single_writer_task = CommonWriteSettings::single_writer_task(ctx);
    let writer_input = plan_writer_input(
        input,
        &partition_columns,
        ctx.config().target_partitions(),
        single_writer_task,
        explicit_ordering,
    )?;
    let ordering = writer_input.file_ordering().cloned();
    let writer = Arc::new(
        FileWriteExec::try_new_sink(
            writer_input,
            object_store_url.clone(),
            table_path.clone(),
            write_id,
            partition_columns,
            sink,
            file_suffix,
            ordering,
            has_explicit_ordering,
            settings.max_open_files_per_task,
        )?
        .try_with_schema(schema)?
        .with_max_records_per_file(max_records_per_file),
    );
    Ok(Arc::new(
        FileWriteCommitExec::new(writer, object_store_url, table_path, write_id)
            .with_overwrite(overwrite)
            .with_success_file(settings.write_success_file),
    ))
}

#[cfg(test)]
mod tests {
    use std::io::{BufReader, Cursor};

    use bytes::Bytes;
    use datafusion::arrow::array::{
        Array, BinaryArray, DictionaryArray, FixedSizeBinaryArray, Int8Array, Int16Array,
        Int32Array, LargeBinaryArray, LargeStringArray, ListArray, NullArray, RunArray,
        StringArray, StringViewArray, StructArray, UInt64Array,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{
        DataType, Field, Fields, Int8Type, Int16Type, Schema, SchemaRef,
    };
    use datafusion::arrow::ipc::reader::FileReader as ArrowIpcReader;
    use datafusion::arrow_avro::reader::ReaderBuilder as AvroReaderBuilder;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::TaskContext;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::prelude::SessionConfig;
    use datafusion_common::config::CsvOptions;
    use datafusion_common::parsers::CompressionTypeVariant;
    use futures::{StreamExt, TryStreamExt};
    use object_store::ObjectStoreExt;
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;
    use uuid::Uuid;

    use super::*;
    use crate::listing::testing::{FaultStore, Mode};

    const WRITE_ID: Uuid = Uuid::from_u128(0x1234_5678);

    fn task_context_for(store: &Arc<FaultStore>, mode: Mode) -> Arc<TaskContext> {
        let url = ObjectStoreUrl::parse("memory://")
            .unwrap_or_else(|_| ObjectStoreUrl::local_filesystem());
        let mut config = SessionConfig::new();
        let store_clone = Arc::clone(store);
        config = config.with_extension(Arc::new(MultipartStoreProvider::new(move |_| {
            Ok((mode == Mode::Multipart).then(|| {
                Arc::clone(&store_clone) as Arc<dyn object_store::multipart::MultipartStore>
            }))
        })));
        let ctx = TaskContext::default().with_session_config(config);
        ctx.runtime_env().register_object_store(
            url.as_ref(),
            Arc::clone(store) as Arc<dyn object_store::ObjectStore>,
        );
        Arc::new(ctx)
    }

    struct WriteTestOptions {
        partition_columns: Vec<String>,
        max_records_per_file: u64,
        max_open_files: usize,
        overwrite: bool,
        write_success_file: bool,
    }

    impl Default for WriteTestOptions {
        fn default() -> Self {
            Self {
                partition_columns: Vec::new(),
                max_records_per_file: 0,
                max_open_files: 10,
                overwrite: false,
                write_success_file: false,
            }
        }
    }

    async fn run_write(
        store: &Arc<FaultStore>,
        mode: Mode,
        input: Arc<dyn ExecutionPlan>,
        sink: FileWriteSink,
        suffix: &str,
        opts: WriteTestOptions,
    ) -> Result<u64> {
        let url = ObjectStoreUrl::parse("memory://")?;
        let table_path = Path::from("table");
        let max_open = NonZeroUsize::new(opts.max_open_files).unwrap_or(NonZeroUsize::MIN);
        let writer = Arc::new(
            FileWriteExec::try_new_sink(
                input,
                url.clone(),
                table_path.clone(),
                WRITE_ID,
                opts.partition_columns,
                sink,
                suffix.to_string(),
                None,
                false,
                max_open,
            )?
            .with_max_records_per_file(opts.max_records_per_file),
        );
        let commit: Arc<dyn ExecutionPlan> = Arc::new(
            FileWriteCommitExec::new(writer, url, table_path, WRITE_ID)
                .with_overwrite(opts.overwrite)
                .with_success_file(opts.write_success_file),
        );
        let batches = collect(commit, task_context_for(store, mode)).await?;
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map_or(0, |a| a.value(0));
        Ok(count)
    }

    #[tokio::test]
    async fn test_zero_row_writes_all_formats_and_modes() -> Result<()> {
        let two_col = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let one_col = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));

        for mode in Mode::ALL {
            // 1. Uncompressed 0-row header=false CSV -> 0-byte part file.
            let store = FaultStore::new();
            let csv_no_hdr = CsvOptions {
                has_header: Some(false),
                ..CsvOptions::default()
            };
            let count = run_write(
                &store,
                mode,
                Arc::new(EmptyExec::new(Arc::clone(&two_col))),
                FileWriteSink::Csv {
                    options: Box::new(csv_no_hdr),
                },
                ".csv",
                WriteTestOptions {
                    write_success_file: true,
                    ..WriteTestOptions::default()
                },
            )
            .await?;
            assert_eq!(count, 0);
            assert_eq!(store.open_uploads(), Vec::<String>::new());
            let objs = store.objects().await?;
            assert_eq!(objs.len(), 2, "{mode:?}: {objs:?}");
            assert_eq!(objs[0], "table/_SUCCESS");
            let meta = store.inner().head(&Path::from(objs[1].as_str())).await?;
            assert_eq!(meta.size, 0, "{mode:?}");

            // 2. Uncompressed 0-row header=true CSV -> header row written!
            let store = FaultStore::new();
            let csv_hdr = CsvOptions {
                has_header: Some(true),
                ..CsvOptions::default()
            };
            run_write(
                &store,
                mode,
                Arc::new(EmptyExec::new(Arc::clone(&two_col))),
                FileWriteSink::Csv {
                    options: Box::new(csv_hdr),
                },
                ".csv",
                WriteTestOptions::default(),
            )
            .await?;
            let objs = store.objects().await?;
            assert_eq!(objs.len(), 1);
            let bytes = store
                .inner()
                .get(&Path::from(objs[0].as_str()))
                .await?
                .bytes()
                .await?;
            assert_eq!(bytes.as_ref(), b"id,name\n");

            // 3. Compressed 0-row CSV (GZIP, ZSTD, BZIP2, XZ) -> valid compressed trailer (> 0 bytes).
            for (comp, ext) in [
                (CompressionTypeVariant::GZIP, ".csv.gz"),
                (CompressionTypeVariant::ZSTD, ".csv.zst"),
                (CompressionTypeVariant::BZIP2, ".csv.bz2"),
                (CompressionTypeVariant::XZ, ".csv.xz"),
            ] {
                let store = FaultStore::new();
                let opts = CsvOptions {
                    has_header: Some(false),
                    compression: comp,
                    ..CsvOptions::default()
                };
                run_write(
                    &store,
                    mode,
                    Arc::new(EmptyExec::new(Arc::clone(&two_col))),
                    FileWriteSink::Csv {
                        options: Box::new(opts),
                    },
                    ext,
                    WriteTestOptions::default(),
                )
                .await?;
                let objs = store.objects().await?;
                assert_eq!(objs.len(), 1);
                assert!(objs[0].ends_with(ext));
                let raw = store
                    .inner()
                    .get(&Path::from(objs[0].as_str()))
                    .await?
                    .bytes()
                    .await?;
                assert!(!raw.is_empty(), "{comp:?}");
                let decompressed: Vec<Bytes> =
                    datafusion_datasource::file_compression_type::FileCompressionType::from(comp)
                        .convert_stream(futures::stream::once(async move { Ok(raw) }).boxed())?
                        .try_collect()
                        .await?;
                let total: usize = decompressed.iter().map(Bytes::len).sum();
                assert_eq!(total, 0, "{comp:?}");
            }

            // 4. Uncompressed 0-row JSON & Text -> 0-byte part files.
            for (schema, sink, suffix) in [
                (
                    Arc::clone(&two_col),
                    FileWriteSink::Json {
                        compression: CompressionTypeVariant::UNCOMPRESSED,
                    },
                    ".json",
                ),
                (
                    Arc::clone(&one_col),
                    FileWriteSink::Text {
                        line_sep: b'\n',
                        compression: CompressionTypeVariant::UNCOMPRESSED,
                    },
                    ".txt",
                ),
            ] {
                let store = FaultStore::new();
                run_write(
                    &store,
                    mode,
                    Arc::new(EmptyExec::new(schema)),
                    sink,
                    suffix,
                    WriteTestOptions::default(),
                )
                .await?;
                let objs = store.objects().await?;
                assert_eq!(objs.len(), 1);
                let meta = store.inner().head(&Path::from(objs[0].as_str())).await?;
                assert_eq!(meta.size, 0, "{mode:?} {suffix}");
            }

            // 5. 0-row Arrow IPC -> valid V5 IPC file with 0 rows and exact schema.
            let store = FaultStore::new();
            run_write(
                &store,
                mode,
                Arc::new(EmptyExec::new(Arc::clone(&two_col))),
                FileWriteSink::Arrow,
                ".arrow",
                WriteTestOptions::default(),
            )
            .await?;
            let objs = store.objects().await?;
            let raw = store
                .inner()
                .get(&Path::from(objs[0].as_str()))
                .await?
                .bytes()
                .await?;
            let reader = ArrowIpcReader::try_new(Cursor::new(raw), None)?;
            assert_eq!(reader.schema(), two_col);
            assert_eq!(reader.count(), 0);

            // 6. 0-row Avro OCF -> valid Avro OCF file with 0 rows.
            let store = FaultStore::new();
            run_write(
                &store,
                mode,
                Arc::new(EmptyExec::new(Arc::clone(&two_col))),
                FileWriteSink::Avro,
                ".avro",
                WriteTestOptions::default(),
            )
            .await?;
            let objs = store.objects().await?;
            let raw = store
                .inner()
                .get(&Path::from(objs[0].as_str()))
                .await?
                .bytes()
                .await?;
            let reader = AvroReaderBuilder::new().build(BufReader::new(Cursor::new(raw)))?;
            assert_eq!(reader.schema().fields().len(), 2);
            assert_eq!(reader.count(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_csv_rolling_headers_and_overflow_spill() -> Result<()> {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            ],
        )?;
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![3, 4])),
                Arc::new(StringArray::from(vec![Some("c"), None])),
            ],
        )?;
        let b3 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![5, 6, 7])),
                Arc::new(StringArray::from(vec![Some("e"), Some("f"), Some("g")])),
            ],
        )?;
        let source =
            MemorySourceConfig::try_new_exec(&[vec![b1, b2, b3]], Arc::clone(&schema), None)?;
        let store = FaultStore::new();
        let opts = CsvOptions {
            has_header: Some(true),
            ..CsvOptions::default()
        };
        let count = run_write(
            &store,
            Mode::Multipart,
            source,
            FileWriteSink::Csv {
                options: Box::new(opts),
            },
            ".csv",
            WriteTestOptions {
                max_records_per_file: 3,
                ..WriteTestOptions::default()
            },
        )
        .await?;
        assert_eq!(count, 7);
        let mut objs = store.objects().await?;
        objs.sort();
        assert_eq!(objs.len(), 3, "{objs:?}");
        let read_str = |idx: usize| {
            let store = Arc::clone(&store);
            let p = Path::from(objs[idx].as_str());
            async move {
                let bytes = store.inner().get(&p).await?.bytes().await?;
                Ok::<_, datafusion_common::DataFusionError>(
                    String::from_utf8(bytes.to_vec()).unwrap_or_default(),
                )
            }
        };
        // File 0 received rows from two batches (2 + 1) and must have exactly ONE header!
        assert_eq!(read_str(0).await?, "id,val\n1,a\n2,b\n3,c\n");
        // Rolled files 1 and 2 must each start with the header row!
        assert_eq!(read_str(1).await?, "id,val\n4,\n5,e\n6,f\n");
        assert_eq!(read_str(2).await?, "id,val\n7,g\n");

        // Partitioned overflow spill (max_open_files = 2 across 6 partition keys).
        let part_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Utf8, false),
            Field::new("p", DataType::Int32, false),
        ]));
        let part_batch = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(StringArray::from(vec!["r0", "r1", "r2", "r3", "r4", "r5"])),
                Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
            ],
        )?;
        for (sink, suffix) in [
            (
                FileWriteSink::Json {
                    compression: CompressionTypeVariant::UNCOMPRESSED,
                },
                ".json",
            ),
            (
                FileWriteSink::Text {
                    line_sep: b'\n',
                    compression: CompressionTypeVariant::UNCOMPRESSED,
                },
                ".txt",
            ),
            (FileWriteSink::Arrow, ".arrow"),
            (FileWriteSink::Avro, ".avro"),
        ] {
            let store = FaultStore::new();
            let src = MemorySourceConfig::try_new_exec(
                &[vec![part_batch.clone()]],
                Arc::clone(&part_schema),
                None,
            )?;
            let written = run_write(
                &store,
                Mode::Rename,
                src,
                sink,
                suffix,
                WriteTestOptions {
                    partition_columns: vec!["p".to_string()],
                    max_open_files: 2,
                    write_success_file: true,
                    ..WriteTestOptions::default()
                },
            )
            .await?;
            assert_eq!(written, 6, "{suffix}");
            let objs = store.objects().await?;
            // _SUCCESS + 6 partition files
            assert_eq!(objs.len(), 7, "{suffix}: {objs:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_text_arrow_avro_encoded_and_edge_arrow_types() -> Result<()> {
        // 1. Text across all string/binary/Null/Dictionary(all-null empty values!)/RunEndEncoded types.
        let all_null_dict = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![None, None]),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        )?;
        let ree = RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![2, 3]),
            &StringArray::from(vec![Some("hi"), None]),
        )?;
        for (arr, expected) in [
            (
                Arc::new(LargeStringArray::from(vec![Some("x"), None, Some("y")]))
                    as Arc<dyn Array>,
                b"x\n\ny\n".as_slice(),
            ),
            (
                Arc::new(StringViewArray::from(vec![Some("sv"), Some("")])),
                b"sv\n\n".as_slice(),
            ),
            (
                Arc::new(BinaryArray::from(vec![Some(b"ab".as_slice()), None])),
                b"ab\n\n".as_slice(),
            ),
            (
                Arc::new(LargeBinaryArray::from(vec![Some(b"lb".as_slice())])),
                b"lb\n".as_slice(),
            ),
            (
                Arc::new(FixedSizeBinaryArray::try_from_iter(
                    vec![b"xyz".as_slice(), b"123".as_slice()].into_iter(),
                )?),
                b"xyz\n123\n".as_slice(),
            ),
            (Arc::new(NullArray::new(2)), b"\n\n".as_slice()),
            (Arc::new(all_null_dict), b"\n\n".as_slice()),
            (Arc::new(ree), b"hi\nhi\n\n".as_slice()),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                arr.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![arr])?;
            let src = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
            let store = FaultStore::new();
            run_write(
                &store,
                Mode::Rename,
                src,
                FileWriteSink::Text {
                    line_sep: b'\n',
                    compression: CompressionTypeVariant::UNCOMPRESSED,
                },
                ".txt",
                WriteTestOptions::default(),
            )
            .await?;
            let objs = store.objects().await?;
            let got = store
                .inner()
                .get(&Path::from(objs[0].as_str()))
                .await?
                .bytes()
                .await?;
            assert_eq!(got.as_ref(), expected);
        }

        // 2. Arrow IPC: multi-batch distinct Dictionary(Int8, Utf8), non-nullable
        //    RunEndEncoded(Int16, Dictionary(Int8, Utf8)), List(Dictionary), and Struct(Dictionary).
        let dict_type = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let ree_dict_values_1 = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None]),
            Arc::new(StringArray::from(vec!["run_a"])),
        )?;
        let ree_dict_1 =
            RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1, 2]), &ree_dict_values_1)?;
        let ree_dict_values_2 = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0)]),
            Arc::new(StringArray::from(vec!["run_b"])),
        )?;
        let ree_dict_2 =
            RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &ree_dict_values_2)?;
        let list_item_field = Arc::new(Field::new("item", dict_type.clone(), true));
        let struct_fields: Fields = vec![Field::new("a", dict_type.clone(), true)].into();
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("d", dict_type.clone(), true),
            Field::new("r", ree_dict_1.data_type().clone(), false),
            Field::new("l", DataType::List(Arc::clone(&list_item_field)), true),
            Field::new("s", DataType::Struct(struct_fields.clone()), true),
        ]));
        let db1 = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(vec![Some(0), None]),
                    Arc::new(StringArray::from(vec!["first_dict"])),
                )?),
                Arc::new(ree_dict_1),
                Arc::new(ListArray::try_new(
                    Arc::clone(&list_item_field),
                    OffsetBuffer::from_lengths([1, 1]),
                    Arc::new(DictionaryArray::<Int8Type>::try_new(
                        Int8Array::from(vec![Some(0), None]),
                        Arc::new(StringArray::from(vec!["list_first"])),
                    )?),
                    None,
                )?),
                Arc::new(StructArray::try_new(
                    struct_fields.clone(),
                    vec![Arc::new(DictionaryArray::<Int8Type>::try_new(
                        Int8Array::from(vec![Some(0), None]),
                        Arc::new(StringArray::from(vec!["struct_first"])),
                    )?)],
                    None,
                )?),
            ],
        )?;
        let db2 = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(vec![Some(0)]),
                    Arc::new(StringArray::from(vec!["second_dict"])),
                )?),
                Arc::new(ree_dict_2),
                Arc::new(ListArray::try_new(
                    Arc::clone(&list_item_field),
                    OffsetBuffer::from_lengths([1]),
                    Arc::new(DictionaryArray::<Int8Type>::try_new(
                        Int8Array::from(vec![Some(0)]),
                        Arc::new(StringArray::from(vec!["list_second"])),
                    )?),
                    None,
                )?),
                Arc::new(StructArray::try_new(
                    struct_fields,
                    vec![Arc::new(DictionaryArray::<Int8Type>::try_new(
                        Int8Array::from(vec![Some(0)]),
                        Arc::new(StringArray::from(vec!["struct_second"])),
                    )?)],
                    None,
                )?),
            ],
        )?;
        let store = FaultStore::new();
        let src = MemorySourceConfig::try_new_exec(&[vec![db1, db2]], arrow_schema, None)?;
        run_write(
            &store,
            Mode::Multipart,
            src,
            FileWriteSink::Arrow,
            ".arrow",
            WriteTestOptions::default(),
        )
        .await?;
        let objs = store.objects().await?;
        let raw = store
            .inner()
            .get(&Path::from(objs[0].as_str()))
            .await?
            .bytes()
            .await?;
        let reader = ArrowIpcReader::try_new(Cursor::new(raw), None)?;
        // Outer RunEndEncoded field MUST remain non-nullable!
        assert!(!reader.schema().field(1).is_nullable());
        let batches: Vec<RecordBatch> = reader.collect::<std::result::Result<Vec<_>, _>>()?;
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        // 3. Avro OCF with non-nullable outer RunEndEncoded(Int16, nullable Utf8) read with batch_size = 65_536 (> i16::MAX).
        let ree_arr = RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![2, 3]),
            &StringArray::from(vec![Some("alpha"), None]),
        )?;
        let avro_schema = Arc::new(Schema::new(vec![Field::new(
            "r",
            ree_arr.data_type().clone(),
            false,
        )]));
        let avro_batch = RecordBatch::try_new(Arc::clone(&avro_schema), vec![Arc::new(ree_arr)])?;
        let store = FaultStore::new();
        let src = MemorySourceConfig::try_new_exec(&[vec![avro_batch]], avro_schema, None)?;
        run_write(
            &store,
            Mode::Multipart,
            src,
            FileWriteSink::Avro,
            ".avro",
            WriteTestOptions::default(),
        )
        .await?;
        let objs = store.objects().await?;
        let raw = store
            .inner()
            .get(&Path::from(objs[0].as_str()))
            .await?
            .bytes()
            .await?;
        let reader = AvroReaderBuilder::new()
            .with_batch_size(65_536)
            .build(BufReader::new(Cursor::new(raw)))?;
        let batches: Vec<RecordBatch> = reader.collect::<std::result::Result<Vec<_>, _>>()?;
        assert_eq!(batches[0].num_rows(), 3);
        assert_eq!(batches[0].column(0).null_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_failed_overwrite_preserves_existing_table_across_formats() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["new_row"]))],
        )?;
        for mode in Mode::ALL {
            for (sink, suffix) in [
                (
                    FileWriteSink::Csv {
                        options: Box::new(CsvOptions::default()),
                    },
                    ".csv",
                ),
                (
                    FileWriteSink::Json {
                        compression: CompressionTypeVariant::UNCOMPRESSED,
                    },
                    ".json",
                ),
                (
                    FileWriteSink::Text {
                        line_sep: b'\n',
                        compression: CompressionTypeVariant::UNCOMPRESSED,
                    },
                    ".txt",
                ),
                (FileWriteSink::Arrow, ".arrow"),
                (FileWriteSink::Avro, ".avro"),
            ] {
                let store = FaultStore::new();
                store
                    .inner()
                    .put(&Path::from("table/_SUCCESS"), Bytes::new().into())
                    .await?;
                store
                    .inner()
                    .put(
                        &Path::from(format!("table/existing{suffix}")),
                        Bytes::from_static(b"keep").into(),
                    )
                    .await?;
                let fail_op = match mode {
                    Mode::Rename => "PUT",
                    Mode::Multipart => "CREATE",
                };
                store.fail(fail_op, 0);
                let src = MemorySourceConfig::try_new_exec(
                    &[vec![batch.clone()]],
                    Arc::clone(&schema),
                    None,
                )?;
                let res = run_write(
                    &store,
                    mode,
                    src,
                    sink,
                    suffix,
                    WriteTestOptions {
                        overwrite: true,
                        write_success_file: true,
                        ..WriteTestOptions::default()
                    },
                )
                .await;
                assert!(res.is_err(), "{mode:?} {suffix}");
                store
                    .wait_for(&["table/_SUCCESS", &format!("table/existing{suffix}")])
                    .await?;
                assert_eq!(store.open_uploads(), Vec::<String>::new());
            }
        }
        Ok(())
    }
}
