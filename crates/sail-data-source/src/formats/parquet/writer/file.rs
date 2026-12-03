// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions;
use datafusion::parquet::arrow::{ArrowSchemaConverter, AsyncArrowWriter};
use datafusion::parquet::basic::{Encoding, Type as ParquetPhysicalType};
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::parquet::file::properties::{
    DEFAULT_WRITE_BATCH_SIZE, WriterProperties, WriterPropertiesBuilder,
};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::metrics::Time;
use datafusion_common::config::TableParquetOptions;
use datafusion_common::parquet_config::DFParquetEncoding;
use datafusion_common::{DataFusionError, Result};
use object_store::path::Path;

use crate::formats::parquet::writer::encoder::ColumnEncoder;
use crate::formats::parquet::writer::list_view::{contains_list_view, with_ordered_list_views};
use crate::formats::parquet::writer::resources::{
    EncodeLimits, EncodeResources, MIN_DYNAMIC_ROW_GROUP_BYTES,
};
use crate::formats::parquet::writer::schema::{check_file_columns, file_schema};
use crate::formats::parquet::writer::sorting::lex_ordering_to_sorting_columns;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::partition::check_partition_column;
use crate::listing::writer::task::{FileWriteMetrics, TaskFactoryBuilder};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter};

/// The maximum number of concurrent part uploads for one file.
/// Many files can be written at the same time, so this is lower than
/// the default of the object store writer.
pub(super) const MAX_UPLOAD_CONCURRENCY: usize = 4;

/// The limit on the rows of a data page that the Arrow writer is given when
/// the rows of a page are not limited. The header of a data page counts
/// the values of the page with a 32-bit signed integer, so a page cannot
/// have more rows than this.
const UNLIMITED_PAGE_ROWS: usize = i32::MAX as usize;

/// Builds a [`WriterPropertiesBuilder`] from `options`, validating every range
/// precondition that `parquet-rs` enforces with `assert!` or `panic!` so that
/// invalid options fail with [`DataFusionError::Configuration`] at plan time
/// instead of panicking.
pub(super) fn build_writer_properties_builder(
    options: &TableParquetOptions,
    schema: Option<&SchemaRef>,
) -> Result<WriterPropertiesBuilder> {
    let global = &options.global;
    if global.max_row_group_size == 0 {
        return Err(DataFusionError::Configuration(
            "Cannot have a 0 max row group row count".to_string(),
        ));
    }
    if global.column_index_truncate_length == Some(0) {
        return Err(DataFusionError::Configuration(
            "Cannot have a 0 column index truncate length".to_string(),
        ));
    }
    if global.statistics_truncate_length == Some(0) {
        return Err(DataFusionError::Configuration(
            "Cannot have a 0 statistics truncate length".to_string(),
        ));
    }
    let check_fpp = |fpp: f64| -> Result<()> {
        if !(fpp > 0.0 && fpp < 1.0) {
            return Err(DataFusionError::Configuration(format!(
                "fpp must be between 0.0 and 1.0 exclusive, got {fpp}"
            )));
        }
        Ok(())
    };
    if let Some(fpp) = global.bloom_filter_fpp {
        check_fpp(fpp)?;
    }
    if let Some(encoding) = global.encoding {
        check_fallback_encoding(encoding)?;
    }
    for col_options in options.column_specific_options.values() {
        if let Some(fpp) = col_options.bloom_filter_fpp {
            check_fpp(fpp)?;
        }
        if let Some(encoding) = &col_options.encoding {
            let parsed = encoding.parse::<DFParquetEncoding>()?;
            check_fallback_encoding(parsed)?;
        }
    }
    let cdc = &global.content_defined_chunking;
    if cdc.enabled {
        if cdc.min_chunk_size == 0 {
            return Err(DataFusionError::Configuration(
                "min_chunk_size must be positive".to_string(),
            ));
        }
        let (Ok(min_chunk_size), Ok(max_chunk_size)) = (
            i64::try_from(cdc.min_chunk_size),
            i64::try_from(cdc.max_chunk_size),
        ) else {
            return Err(DataFusionError::Configuration(
                "chunk sizes must fit in 64-bit signed integer".to_string(),
            ));
        };
        if cdc.max_chunk_size <= cdc.min_chunk_size {
            return Err(DataFusionError::Configuration(format!(
                "max_chunk_size ({}) must be greater than min_chunk_size ({})",
                cdc.max_chunk_size, cdc.min_chunk_size
            )));
        }
        let avg_chunk_size = min_chunk_size.midpoint(max_chunk_size);
        let target_size = (avg_chunk_size - min_chunk_size) / 8;
        let mask_bits = if target_size > 0 {
            63 - i64::from(target_size.leading_zeros())
        } else {
            0
        };
        let effective_bits = mask_bits - i64::from(cdc.norm_level);
        if !(1..=63).contains(&effective_bits) {
            return Err(DataFusionError::Configuration(format!(
                "The number of bits in the CDC mask must be between 1 and 63, got {effective_bits}"
            )));
        }
    }

    let mut options = options.clone();
    match schema {
        Some(schema) if !options.global.skip_arrow_metadata => options.arrow_schema(schema),
        None => options.global.skip_arrow_metadata = true,
        _ => {}
    }
    // A limit of zero means that the rows of a data page are not limited,
    // and the Arrow writer does not accept zero for either of the two values.
    // The limits of a data page are checked each time a number of rows has been
    // written to a column, which is the number of the Arrow writer for a column
    // that has values missing or repeated, and the limit on the rows of a page
    // otherwise. The number is at most the limit on the rows of a page, so that
    // a page does not get more rows than a small limit allows.
    let page_rows = match options.global.data_page_row_count_limit {
        0 => UNLIMITED_PAGE_ROWS,
        rows => rows,
    };
    options.global.data_page_row_count_limit = page_rows;
    options.global.write_batch_size = page_rows.min(DEFAULT_WRITE_BATCH_SIZE);
    WriterPropertiesBuilder::try_from(&options)
}

fn check_fallback_encoding(encoding: DFParquetEncoding) -> Result<()> {
    match encoding {
        DFParquetEncoding::PlainDictionary | DFParquetEncoding::RleDictionary => {
            Err(DataFusionError::Configuration(
                "Dictionary encoding can not be used as fallback encoding".to_string(),
            ))
        }
        DFParquetEncoding::BitPacked => Err(DataFusionError::Configuration(
            "Encoding BIT_PACKED is not supported".to_string(),
        )),
        _ => Ok(()),
    }
}

/// Validates that any explicit fallback encoding in `props` is supported by
/// `parquet-rs` for the Parquet physical type of every leaf column in `file_schema`.
pub(super) fn check_encoding_compatibility(
    props: &WriterProperties,
    file_schema: &SchemaRef,
) -> Result<()> {
    if file_schema.fields().is_empty() {
        return Ok(());
    }
    let parquet_schema = ArrowSchemaConverter::new()
        .with_coerce_types(props.coerce_types())
        .convert(file_schema)?;
    for col in parquet_schema.columns() {
        let Some(encoding) = props.encoding(col.path()) else {
            continue;
        };
        let supported = match encoding {
            Encoding::PLAIN => true,
            Encoding::RLE => matches!(col.physical_type(), ParquetPhysicalType::BOOLEAN),
            Encoding::DELTA_BINARY_PACKED => matches!(
                col.physical_type(),
                ParquetPhysicalType::INT32 | ParquetPhysicalType::INT64
            ),
            Encoding::DELTA_LENGTH_BYTE_ARRAY => {
                matches!(col.physical_type(), ParquetPhysicalType::BYTE_ARRAY)
            }
            Encoding::DELTA_BYTE_ARRAY => matches!(
                col.physical_type(),
                ParquetPhysicalType::BYTE_ARRAY | ParquetPhysicalType::FIXED_LEN_BYTE_ARRAY
            ),
            Encoding::BYTE_STREAM_SPLIT => matches!(
                col.physical_type(),
                ParquetPhysicalType::FIXED_LEN_BYTE_ARRAY
                    | ParquetPhysicalType::INT32
                    | ParquetPhysicalType::INT64
                    | ParquetPhysicalType::FLOAT
                    | ParquetPhysicalType::DOUBLE
            ),
            Encoding::ALP => matches!(
                col.physical_type(),
                ParquetPhysicalType::FLOAT | ParquetPhysicalType::DOUBLE
            ),
            _ => false,
        };
        if !supported {
            return Err(DataFusionError::Configuration(format!(
                "Encoding {encoding} is not supported for column '{}' with physical type {:?}",
                col.path().string(),
                col.physical_type()
            )));
        }
    }
    Ok(())
}

/// A Parquet file that is being written to an object store.
///
/// The file is not visible in the object store when [`Self::close`] succeeds.
/// It becomes visible when the staged file that is returned is published.
/// Dropping the writer before that abandons the upload.
pub(crate) struct ParquetFileWriter {
    inner: FileEncoder,
    /// The size of the data that is handed to the upload and not stored.
    uploading: Arc<AtomicUsize>,
    location: Path,
    rows: u64,
    resources: Arc<EncodeResources>,
}

enum FileEncoder {
    /// Encodes the file with content-defined chunking.
    Arrow {
        writer: Box<AsyncArrowWriter<StagedUpload>>,
        /// Whether a column is a list view or has a list view at any depth.
        has_list_views: bool,
    },
    /// Encodes the columns of the file in jobs.
    Columns(Box<ColumnEncoder>),
}

impl ParquetFileWriter {
    /// Creates the writer of the file at the location, with the upload
    /// that was started for it. The encoded data is handed to the upload
    /// in pieces of at most `part_size` bytes.
    pub(super) fn try_new(
        writer: StagedUpload,
        location: Path,
        schema: SchemaRef,
        props: WriterProperties,
        skip_arrow_metadata: bool,
        part_size: usize,
        resources: Arc<EncodeResources>,
    ) -> Result<Self> {
        let uploading = writer.buffered();
        // Content-defined chunking keeps state across the row groups of a column,
        // which is only available in the Arrow writer.
        let inner = if props.content_defined_chunking().is_none() {
            FileEncoder::Columns(Box::new(ColumnEncoder::try_new(
                writer,
                part_size,
                schema,
                props,
                skip_arrow_metadata,
                Arc::clone(&resources),
            )?))
        } else {
            let options = ArrowWriterOptions::new()
                .with_properties(props)
                .with_skip_arrow_metadata(skip_arrow_metadata);
            let has_list_views = schema
                .fields()
                .iter()
                .any(|field| contains_list_view(field.data_type()));
            let writer = AsyncArrowWriter::try_new_with_options(writer, schema, options)?;
            FileEncoder::Arrow {
                writer: Box::new(writer),
                has_list_views,
            }
        };
        Ok(Self {
            inner,
            uploading,
            location,
            rows: 0,
            resources,
        })
    }

    /// The number of row groups that have rows and are not in the file.
    #[cfg(test)]
    pub(super) fn row_groups_in_flight(&self) -> usize {
        match &self.inner {
            FileEncoder::Arrow { writer, .. } => usize::from(writer.in_progress_rows() > 0),
            FileEncoder::Columns(writer) => writer.row_groups_in_flight(),
        }
    }
}

impl FormatFileWriter for ParquetFileWriter {
    /// The number of rows written to the file so far.
    fn rows(&self) -> u64 {
        self.rows
    }

    /// The memory of the file, which the writer task reserves in the memory
    /// pool: the rows that are not encoded, the column writers, the row groups
    /// that are encoded and not in the file, and the encoded data that
    /// the object store has not stored.
    fn memory_size(&self) -> usize {
        match &self.inner {
            FileEncoder::Arrow { writer, .. } => {
                writer.memory_size() + self.uploading.load(Ordering::Relaxed)
            }
            FileEncoder::Columns(writer) => writer.memory_size(),
        }
    }

    /// The memory of the rows and row groups of the file that [`Self::flush`]
    /// adds to the file, excluding encoded data in the file buffer and upload.
    fn flushable_size(&self) -> usize {
        match &self.inner {
            FileEncoder::Arrow { writer, .. } => writer.memory_size(),
            FileEncoder::Columns(writer) => writer.flushable_size(),
        }
    }

    /// Writes a batch to the file.
    /// Returns whether a row group received its last row during the call.
    async fn write(&mut self, batch: &RecordBatch) -> Result<bool> {
        let flushed = match &mut self.inner {
            FileEncoder::Arrow {
                writer,
                has_list_views,
            } => {
                let _timer = self.resources.elapsed_compute().timer();
                let row_groups = writer.flushed_row_groups().len();
                if *has_list_views {
                    let batch = with_ordered_list_views(batch)?;
                    writer.write(&batch).await?;
                } else {
                    writer.write(batch).await?;
                }
                writer.flushed_row_groups().len() > row_groups
            }
            FileEncoder::Columns(writer) => {
                let row_groups = writer.row_groups();
                writer.write_batch(batch).await?;
                writer.row_groups() > row_groups
            }
        };
        self.rows += batch.num_rows() as u64;
        Ok(flushed)
    }

    /// Returns whether the file is expected to have at least the given size in bytes
    /// with the rows written to it so far.
    ///
    /// The rows that are not in a row group of the file are expected to have
    /// the same size for each row as the row groups that are in the file,
    /// so the result depends on how many row groups have been encoded when
    /// this is called. The size is not known before the file has a row group.
    /// This waits for the first row group once the rows that the file has
    /// received have the given size before they are encoded.
    async fn reaches_size(&mut self, size: u64) -> Result<bool> {
        let (bytes, rows) = match &mut self.inner {
            FileEncoder::Arrow { writer, .. } => (
                writer.bytes_written(),
                writer
                    .flushed_row_groups()
                    .iter()
                    .map(|x| x.num_rows())
                    .sum::<i64>(),
            ),
            FileEncoder::Columns(writer) => {
                if writer.input_bytes() >= size {
                    writer.wait_for_row_group().await?;
                }
                writer.written()
            }
        };
        let Some(rows) = u64::try_from(rows).ok().filter(|rows| *rows > 0) else {
            return Ok(false);
        };
        let expected = bytes as u128 * self.rows as u128 / rows as u128;
        Ok(expected >= size as u128)
    }

    /// Encodes the rows that the file keeps for its jobs, and adds the row
    /// groups that have all their rows to the file. No row group ends early.
    /// A file that is encoded with content-defined chunking keeps no such rows.
    async fn wait_for_jobs(&mut self) -> Result<()> {
        match &mut self.inner {
            FileEncoder::Arrow { .. } => Ok(()),
            FileEncoder::Columns(writer) => Ok(writer.wait_for_jobs().await?),
        }
    }

    /// Encodes the rows that the file has received and adds them to the file
    /// as row groups, so that the file keeps no rows and no row group in memory.
    /// The rows that the file receives after that are in another row group.
    async fn flush(&mut self) -> Result<()> {
        match &mut self.inner {
            FileEncoder::Arrow { writer, .. } => {
                let _timer = self.resources.elapsed_compute().timer();
                Ok(writer.flush().await?)
            }
            FileEncoder::Columns(writer) => Ok(writer.flush().await?),
        }
    }

    /// Writes the remaining data and the footer, and uploads what remains.
    async fn close(self) -> Result<StagedFile> {
        let (size, publish) = match self.inner {
            FileEncoder::Arrow { mut writer, .. } => {
                let _timer = self.resources.elapsed_compute().timer();
                writer.finish().await?;
                let size = writer.bytes_written();
                (size, writer.into_inner().finish().await?)
            }
            FileEncoder::Columns(mut writer) => writer.finish().await?,
        };
        Ok(StagedFile {
            location: self.location,
            size: size as u64,
            num_rows: self.rows,
            publish,
        })
    }
}

/// Checks that the columns of `schema` can be written to Parquet files,
/// and the partition columns among them in directory names.
pub(crate) fn check_parquet_columns(
    schema: &SchemaRef,
    partition_columns: &[String],
    options: &TableParquetOptions,
) -> Result<()> {
    let (partition, file): (Vec<_>, Vec<_>) = schema
        .fields()
        .iter()
        .map(|field| field.as_ref())
        .partition(|field| partition_columns.contains(field.name()));
    partition
        .into_iter()
        .try_for_each(|col| check_partition_column(col, "Parquet"))?;
    check_file_columns(file.iter().copied())?;
    let props = build_writer_properties_builder(options, None)?.build();
    if !file.is_empty()
        && (options.global.encoding.is_some()
            || options
                .column_specific_options
                .values()
                .any(|col| col.encoding.is_some()))
    {
        let file_only = file_schema(&Arc::new(Schema::new(
            file.into_iter().cloned().collect::<Vec<_>>(),
        )));
        check_encoding_compatibility(&props, &file_only)?;
    }
    Ok(())
}

fn sorting_columns(
    ordering: &LexOrdering,
    input_schema: &SchemaRef,
    schema: &SchemaRef,
    skip_partition_columns: bool,
) -> Option<Vec<SortingColumn>> {
    lex_ordering_to_sorting_columns(ordering, input_schema, schema, skip_partition_columns)
        .ok()
        .filter(|columns| !columns.is_empty())
}

pub(crate) struct ParquetFileFactory {
    schema: SchemaRef,
    props: WriterProperties,
    skip_arrow_metadata: bool,
    part_size: usize,
    resources: Arc<EncodeResources>,
}

impl FormatFileFactory for ParquetFileFactory {
    type Writer = ParquetFileWriter;

    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer> {
        ParquetFileWriter::try_new(
            upload,
            location,
            Arc::clone(&self.schema),
            self.props.clone(),
            self.skip_arrow_metadata,
            self.part_size,
            Arc::clone(&self.resources),
        )
    }

    fn elapsed_compute(&self) -> &Time {
        self.resources.elapsed_compute()
    }

    fn record_memory(&self, bytes: usize) {
        self.resources.record_memory(bytes);
    }

    fn is_over_ceiling(&self) -> bool {
        self.resources.is_over_ceiling()
    }

    fn min_flushable_bytes(&self) -> usize {
        MIN_DYNAMIC_ROW_GROUP_BYTES
    }

    fn upload_concurrency(&self) -> usize {
        MAX_UPLOAD_CONCURRENCY
    }

    fn empty_file_schema_error(&self, partitioned: bool) -> Option<&'static str> {
        if partitioned {
            Some("Parquet write does not support data whose columns are all partition columns")
        } else {
            Some("Parquet write does not support data without columns")
        }
    }
}

pub(crate) struct ParquetTaskBuilder {
    options: TableParquetOptions,
    ordering: Option<LexOrdering>,
    write_sorting_columns: bool,
    part_size: usize,
    pool: Arc<dyn MemoryPool>,
    limits: Arc<EncodeLimits>,
}

impl ParquetTaskBuilder {
    pub(crate) fn new(
        options: TableParquetOptions,
        ordering: Option<LexOrdering>,
        write_sorting_columns: bool,
        part_size: usize,
        pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self::with_limits(
            options,
            ordering,
            write_sorting_columns,
            part_size,
            pool,
            EncodeLimits::of_process(),
        )
    }

    pub(super) fn with_limits(
        options: TableParquetOptions,
        ordering: Option<LexOrdering>,
        write_sorting_columns: bool,
        part_size: usize,
        pool: Arc<dyn MemoryPool>,
        limits: Arc<EncodeLimits>,
    ) -> Self {
        Self {
            options,
            ordering,
            write_sorting_columns,
            part_size,
            pool,
            limits,
        }
    }
}

impl TaskFactoryBuilder for ParquetTaskBuilder {
    type Factory = ParquetFileFactory;

    fn format_name(&self) -> &'static str {
        "Parquet"
    }

    fn build(
        self,
        input_schema: &SchemaRef,
        schema: SchemaRef,
        skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory> {
        check_file_columns(schema.fields().iter().map(|field| field.as_ref()))?;
        let resources = Arc::new(EncodeResources::new(
            self.limits,
            self.pool,
            metrics.elapsed_compute.clone(),
        ));
        let schema = file_schema(&schema);
        let skip_arrow_metadata = self.options.global.skip_arrow_metadata;
        let mut builder = build_writer_properties_builder(&self.options, Some(&schema))?;
        if let Some(sorting) = self
            .ordering
            .as_ref()
            .filter(|_| self.write_sorting_columns)
            .and_then(|ordering| {
                sorting_columns(ordering, input_schema, &schema, skip_partition_columns)
            })
        {
            builder = builder.set_sorting_columns(Some(sorting));
        }
        Ok(ParquetFileFactory {
            schema,
            props: builder.build(),
            skip_arrow_metadata,
            part_size: self.part_size,
            resources,
        })
    }
}
