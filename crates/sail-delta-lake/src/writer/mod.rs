// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/operations/write/writer.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

mod object_sink;
mod partitioning;
pub(crate) mod stats;
pub(crate) mod variant_shredding;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, Float32Array, Float64Array, RecordBatch, StructArray, make_array,
    new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, FieldRef, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use datafusion::arrow::record_batch::RecordBatchOptions;
use datafusion::common::scalar::ScalarValue;
use indexmap::IndexMap;
use object_sink::ParquetObjectSink;
use object_store::ObjectStore;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use parquet::arrow::AsyncArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use partitioning::partition_ranges;
use rand::distr::{Alphanumeric, SampleString};
use sail_common::utils::hive_partition::escape_path_name;
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
use stats::{FloatStatBounds, StatsSelection, create_add_with_float_bounds};
use uuid::Uuid;
use variant_shredding::{
    VariantShreddingConfig, VariantShreddingPlan, apply_variant_shredding_plan,
    build_variant_shredding_plan,
};

use crate::conversion::ScalarExt;
use crate::conversion::scalar::{
    CANONICAL_F32_NAN_BITS, CANONICAL_F64_NAN_BITS, canonicalize_nan_f32, canonicalize_nan_f64,
};
use crate::spec::{
    Add, ColumnName, DataSkippingNumIndexedCols, DeltaError as DeltaTableError, DeltaResult,
    SelectedStatsColumn,
};

/// Trait for creating hive partition paths from partition values
pub trait PartitionsExt {
    fn hive_partition_segments(&self) -> Vec<String>;
}

impl PartitionsExt for IndexMap<String, ScalarValue> {
    fn hive_partition_segments(&self) -> Vec<String> {
        if self.is_empty() {
            return vec![];
        }

        self.iter()
            .map(|(k, v)| {
                let key_str = escape_path_name(k);
                let value_str = v.serialize_encoded();
                format!("{key_str}={value_str}")
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RandomPrefix {
    length: u32,
    max_length: u32,
}

impl RandomPrefix {
    pub(crate) fn new(scheme: &str, length: u32) -> Self {
        // The prefix is one ASCII path component. Bound allocations by NAME_MAX
        // on local filesystems and the http::Uri length limit for remote stores.
        // Individual stores can enforce tighter limits on the complete key.
        let max_length = match scheme {
            "file" => 255,
            _ => u32::from(u16::MAX) - 1,
        };
        Self { length, max_length }
    }

    pub(crate) fn generate(self) -> DeltaResult<String> {
        if self.length > self.max_length {
            return Err(DeltaTableError::generic(format!(
                "delta.randomPrefixLength {} exceeds the maximum path prefix length of {} bytes",
                self.length, self.max_length
            )));
        }
        Ok(Alphanumeric.sample_string(&mut rand::rng(), self.length as usize))
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FileLayout {
    pub random_prefix: RandomPrefix,
    pub change_data: bool,
}

impl FileLayout {
    // Generate the directory per file, including rollovers within the same partition.
    pub(crate) fn relative_path(
        self,
        partition_segments: &[String],
        file_name: String,
    ) -> DeltaResult<String> {
        if self.random_prefix.length > 0 {
            return Ok(format!("{}/{file_name}", self.random_prefix.generate()?));
        }
        let mut path = String::new();
        if self.change_data {
            path.push_str("_change_data/");
        }
        for segment in partition_segments {
            path.push_str(segment);
            path.push('/');
        }
        path.push_str(&file_name);
        Ok(path)
    }
}

/// Configuration for the DeltaWriter
#[derive(Debug, Clone)]
pub struct WriterConfig {
    pub(crate) layout: FileLayout,
    /// Schema of the delta table
    pub table_schema: ArrowSchemaRef,
    /// Logical column names the table is partitioned by (used for metadata/actions)
    pub partition_columns: Vec<String>,
    /// Physical column names for partition columns in the input batch/schema
    pub physical_partition_columns: Vec<String>,
    /// Store the partition values in Parquet as well as the Add action.
    pub materialize_partition_columns: bool,
    /// Properties passed to underlying parquet writer
    pub writer_properties: WriterProperties,
    /// Size above which we will write a buffered parquet file to disk
    pub target_file_size: u64,
    /// Maximum number of rows to write to a single parquet file (`None` = unlimited)
    pub max_records_per_file: Option<NonZeroU64>,
    /// Row chunks passed to parquet writer
    pub write_batch_size: usize,
    /// Number of indexed columns for statistics
    pub num_indexed_cols: DataSkippingNumIndexedCols,
    pub string_prefix_length: usize,
    /// Specific columns to collect stats from (overrides `num_indexed_cols`)
    pub stats_columns: Option<Vec<ColumnName>>,
    /// Pre-computed Delta-schema-level physical stats columns and min/max eligibility.
    pub selected_stats_columns: Option<Vec<SelectedStatsColumn>>,
    /// Top-level data columns that must not appear in Delta stats.
    pub stats_excluded_columns: HashSet<String>,
    /// Variant shredding behavior for data files written by this writer.
    pub variant_shredding: VariantShreddingConfig,
}

impl WriterConfig {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        table_schema: ArrowSchemaRef,
        partition_columns: Vec<String>,
        physical_partition_columns: Vec<String>,
        writer_properties: Option<WriterProperties>,
        target_file_size: u64,
        write_batch_size: usize,
        num_indexed_cols: DataSkippingNumIndexedCols,
        stats_columns: Option<Vec<ColumnName>>,
        stats_excluded_columns: HashSet<String>,
        variant_shredding: VariantShreddingConfig,
    ) -> Self {
        let writer_properties = writer_properties.unwrap_or_else(|| {
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .set_created_by(SAIL_PARQUET_CREATED_BY.to_string())
                .build()
        });

        Self {
            layout: FileLayout::default(),
            table_schema,
            partition_columns,
            physical_partition_columns,
            materialize_partition_columns: true,
            writer_properties,
            target_file_size,
            max_records_per_file: None,
            write_batch_size,
            num_indexed_cols,
            string_prefix_length: stats::DEFAULT_STRING_PREFIX_LENGTH,
            stats_columns,
            selected_stats_columns: None,
            stats_excluded_columns,
            variant_shredding,
        }
    }

    pub(crate) fn with_parquet_settings(
        mut self,
        version: WriterVersion,
        string_prefix_length: usize,
    ) -> Self {
        self.string_prefix_length = string_prefix_length;
        // Delta derives its bounds from the footer. Preserve up to two prefixes
        // of UTF-16 units (at most 3 UTF-8 bytes each) and a lookahead character.
        let limit = string_prefix_length.saturating_mul(6).saturating_add(4);
        let truncate = self
            .writer_properties
            .statistics_truncate_length()
            .map(|n| n.max(limit));
        self.writer_properties = self
            .writer_properties
            .into_builder()
            .set_writer_version(version)
            .set_statistics_truncate_length(truncate)
            .build();
        self
    }

    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.writer_properties = self
            .writer_properties
            .into_builder()
            .set_compression(compression)
            .build();
        self
    }

    pub fn with_max_records_per_file(mut self, max_records_per_file: Option<NonZeroU64>) -> Self {
        self.max_records_per_file = max_records_per_file;
        self
    }

    /// Configure pre-computed Delta physical statistics columns and min/max eligibility.
    pub fn with_selected_stats_columns(
        mut self,
        selected_stats_columns: Vec<SelectedStatsColumn>,
    ) -> Self {
        self.selected_stats_columns = Some(selected_stats_columns);
        self
    }

    pub fn with_materialized_partition_columns(mut self, enabled: bool) -> Self {
        self.materialize_partition_columns = enabled;
        self
    }
}

// Spark retains VOID leaves in the Delta schema and null counts, but omits
// them from Parquet. Array and map elements cannot lose fields this way.
pub(crate) fn contains_void(field: &FieldRef) -> bool {
    match field.data_type() {
        DataType::Null => true,
        DataType::Struct(fields) => fields.iter().any(contains_void),
        DataType::List(element) | DataType::Map(element, _) => contains_void(element),
        _ => false,
    }
}

fn parquet_field(field: &FieldRef) -> DeltaResult<FieldRef> {
    if !contains_void(field) {
        return Ok(Arc::clone(field));
    }
    let DataType::Struct(children) = field.data_type() else {
        return Err(DeltaTableError::schema(format!(
            "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Found nested NullType in column '{}'",
            field.name()
        )));
    };
    let fields = children
        .iter()
        .filter(|child| !child.data_type().is_null())
        .map(parquet_field)
        .collect::<DeltaResult<Vec<_>>>()?;
    if fields.is_empty() {
        return Err(DeltaTableError::schema(format!(
            "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA.STRUCT_ALL_VOID_FIELDS] All fields of '{}' are VOID",
            field.name()
        )));
    }
    Ok(Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(fields.into())),
    ))
}

fn project_parquet_column(array: ArrayRef, field: &FieldRef) -> DeltaResult<ArrayRef> {
    if array.data_type() == field.data_type() {
        return Ok(array);
    }
    let (Some(values), DataType::Struct(fields)) = (
        array.as_any().downcast_ref::<StructArray>(),
        field.data_type(),
    ) else {
        return Err(DeltaTableError::schema(format!(
            "Unexpected data type for '{}'",
            field.name()
        )));
    };
    let columns = fields
        .iter()
        .map(|child| {
            let column = values.column_by_name(child.name()).ok_or_else(|| {
                DeltaTableError::schema(format!("Missing nested field '{}'", child.name()))
            })?;
            project_parquet_column(Arc::clone(column), child)
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    Ok(Arc::new(
        StructArray::try_new(fields.clone(), columns, values.nulls().cloned())
            .map_err(DeltaTableError::generic_err)?,
    ))
}

/// Delta Spark places materialized partition columns after the data columns, in partition order.
pub(crate) fn parquet_file_schema(
    schema: &ArrowSchemaRef,
    partition_columns: &[String],
    materialize_partitions: bool,
) -> DeltaResult<ArrowSchemaRef> {
    if partition_columns.is_empty() && !schema.fields().iter().any(contains_void) {
        return Ok(schema.clone());
    }
    let mut fields = schema
        .fields()
        .iter()
        .filter(|field| !partition_columns.contains(field.name()) && !field.data_type().is_null())
        .map(parquet_field)
        .collect::<DeltaResult<Vec<_>>>()?;
    if fields.is_empty() && schema.fields().iter().any(contains_void) {
        return Err(DeltaTableError::schema(
            "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA.TABLE_ALL_VOID_COLUMNS] All data columns are VOID"
                .to_string(),
        ));
    }
    if materialize_partitions {
        for name in partition_columns {
            let index = schema
                .index_of(name)
                .map_err(DeltaTableError::generic_err)?;
            fields.push(schema.fields()[index].clone());
        }
    }
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// Main DeltaWriter for writing data to Delta tables
pub struct DeltaWriter {
    /// Object store for writing files
    object_store: Arc<dyn ObjectStore>,
    /// Table root path
    table_path: Path,
    /// Writer configuration
    config: WriterConfig,
    /// Current active partition values in schema order
    current_partition_key: Option<Vec<ScalarValue>>,
    /// Current active writer (at most one open writer per task)
    current_writer: Option<PartitionWriter>,
    /// Actions produced by completed partition writers
    completed_actions: Vec<Add>,
    /// Partition keys that have been closed (debug-only contract enforcement)
    #[cfg(debug_assertions)]
    closed_partition_keys: Option<HashSet<Vec<ScalarValue>>>,
}

impl DeltaWriter {
    /// Require input grouped by partition across all batches.
    pub fn new(object_store: Arc<dyn ObjectStore>, table_path: Path, config: WriterConfig) -> Self {
        Self {
            object_store,
            table_path,
            config,
            current_partition_key: None,
            current_writer: None,
            completed_actions: Vec::new(),
            #[cfg(debug_assertions)]
            closed_partition_keys: Some(HashSet::new()),
        }
    }

    /// Accept partition revisits, as required by interleaved CDC pre/postimages.
    /// Only one partition writer remains open: revisits create fresh files rather
    /// than retaining a writer per partition or buffering the entire input.
    pub fn new_unordered(
        object_store: Arc<dyn ObjectStore>,
        table_path: Path,
        config: WriterConfig,
    ) -> Self {
        let writer = Self::new(object_store, table_path, config);
        #[cfg(debug_assertions)]
        let writer = Self {
            closed_partition_keys: None,
            ..writer
        };
        writer
    }

    /// Write a record batch to the appropriate partition
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<(), DeltaTableError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        let file_schema = parquet_file_schema(
            &self.config.table_schema,
            &self.config.physical_partition_columns,
            self.config.materialize_partition_columns,
        )?;
        let data_indices: Vec<usize> = file_schema
            .fields()
            .iter()
            .map(|f| {
                batch.schema().index_of(f.name()).map_err(|_| {
                    DeltaTableError::schema(format!("Column {} not found in batch", f.name()))
                })
            })
            .collect::<Result<_, _>>()?;

        let ranges = partition_ranges(
            &self.config.partition_columns,
            &self.config.physical_partition_columns,
            batch,
        )?;

        for range in ranges {
            let len = range.end.saturating_sub(range.start);
            if len == 0 {
                continue;
            }

            let mut columns = data_indices
                .iter()
                .zip(file_schema.fields())
                .map(|(&index, field)| {
                    project_parquet_column(batch.column(index).slice(range.start, len), field)
                })
                .collect::<DeltaResult<Vec<_>>>()?;
            // The log represents empty partition strings as null. Normalize only after
            // grouping so that empty strings and nulls remain distinct sort keys.
            if self.config.materialize_partition_columns {
                for (name, value) in &range.partition_values {
                    if value.serialize().is_empty() {
                        let index = file_schema
                            .index_of(name)
                            .map_err(DeltaTableError::generic_err)?;
                        columns[index] = new_null_array(file_schema.field(index).data_type(), len);
                    }
                }
            }
            let record_batch = RecordBatch::try_new(file_schema.clone(), columns)
                .map_err(DeltaTableError::generic_err)?;

            // Different partition values can share a Hive directory, including NULL and its marker.
            let partition_key = range.partition_values.values().cloned().collect();
            self.switch_partition_if_needed(
                partition_key,
                range.partition_values,
                file_schema.clone(),
            )
            .await?;

            if let Some(writer) = self.current_writer.as_mut() {
                writer.write(&record_batch).await?;
            } else {
                return Err(DeltaTableError::generic(
                    "internal error: current writer not initialized".to_string(),
                ));
            }
        }

        Ok(())
    }

    async fn switch_partition_if_needed(
        &mut self,
        partition_key: Vec<ScalarValue>,
        partition_values: IndexMap<String, ScalarValue>,
        file_schema: ArrowSchemaRef,
    ) -> Result<(), DeltaTableError> {
        if self.current_partition_key.as_ref() == Some(&partition_key)
            && self.current_writer.is_some()
        {
            return Ok(());
        }

        // Close current writer if any
        if let Some(writer) = self.current_writer.take() {
            let actions = writer.close().await?;
            self.completed_actions.extend(actions);

            if let Some(old_key) = self.current_partition_key.take() {
                #[cfg(debug_assertions)]
                if let Some(keys) = self.closed_partition_keys.as_mut() {
                    keys.insert(old_key);
                }
                #[cfg(not(debug_assertions))]
                let _ = old_key;
            }
        }

        #[cfg(debug_assertions)]
        debug_assert!(
            self.config.partition_columns.is_empty()
                || self
                    .closed_partition_keys
                    .as_ref()
                    .is_none_or(|keys| !keys.contains(&partition_key)),
            "input violated partition grouping contract: partition key re-appeared after being closed: {partition_key:?}"
        );

        self.current_partition_key = Some(partition_key);

        let config = PartitionWriterConfig::new(
            self.table_path.clone(),
            self.config.layout,
            file_schema,
            partition_values,
            self.config.writer_properties.clone(),
            self.config.target_file_size,
            self.config.max_records_per_file,
            self.config.write_batch_size,
            self.config.variant_shredding.clone(),
        );

        let mut writer = PartitionWriter::try_with_config(
            self.object_store.clone(),
            config,
            self.config.num_indexed_cols,
            self.config.stats_columns.clone(),
            self.config.stats_excluded_columns.clone(),
        )?;
        writer.string_prefix_length = self.config.string_prefix_length;
        if let Some(selected_stats_columns) = self.config.selected_stats_columns.clone() {
            writer = writer.with_selected_stats_columns(selected_stats_columns);
        }

        self.current_writer = Some(writer);
        Ok(())
    }

    /// Close the writer and get the Add actions
    pub async fn close(mut self) -> Result<Vec<Add>, DeltaTableError> {
        if let Some(writer) = self.current_writer.take() {
            let actions = writer.close().await?;
            self.completed_actions.extend(actions);
        }

        Ok(self.completed_actions)
    }
}

/// Configuration for partition writers
#[derive(Debug, Clone)]
pub struct PartitionWriterConfig {
    layout: FileLayout,
    /// Table root path
    pub table_path: Path,
    /// Schema of the data written to disk
    pub file_schema: ArrowSchemaRef,
    /// Partition path segments
    pub partition_segments: Vec<String>,
    /// Values for all partition columns
    pub partition_values: IndexMap<String, ScalarValue>,
    /// Properties passed to underlying parquet writer
    pub writer_properties: WriterProperties,
    /// Size above which we will write a buffered parquet file to disk
    pub target_file_size: u64,
    /// Maximum number of rows to write to a single parquet file (`None` = unlimited)
    pub max_records_per_file: Option<NonZeroU64>,
    /// Row chunks passed to parquet writer
    pub write_batch_size: usize,
    /// Variant shredding behavior for this partition writer.
    pub variant_shredding: VariantShreddingConfig,
}

impl PartitionWriterConfig {
    #[expect(clippy::too_many_arguments)]
    fn new(
        table_path: Path,
        layout: FileLayout,
        file_schema: ArrowSchemaRef,
        partition_values: IndexMap<String, ScalarValue>,
        writer_properties: WriterProperties,
        target_file_size: u64,
        max_records_per_file: Option<NonZeroU64>,
        write_batch_size: usize,
        variant_shredding: VariantShreddingConfig,
    ) -> Self {
        let partition_segments = if layout.random_prefix.length == 0 {
            partition_values.hive_partition_segments()
        } else {
            vec![]
        };

        Self {
            table_path,
            layout,
            file_schema,
            partition_segments,
            partition_values,
            writer_properties,
            target_file_size,
            max_records_per_file,
            write_batch_size,
            variant_shredding,
        }
    }
}

pub struct PartitionWriter {
    object_store: Arc<dyn ObjectStore>,
    writer_id: Uuid,
    config: PartitionWriterConfig,
    current_path: Option<String>,
    arrow_writer: Option<AsyncArrowWriter<ParquetObjectSink>>,
    current_file_rows: u64,
    physical_file_schema: ArrowSchemaRef,
    pending_batches: Vec<RecordBatch>,
    pending_rows: usize,
    variant_shredding_initialized: bool,
    variant_shredding_plan: Option<VariantShreddingPlan>,
    part_counter: usize,
    files_written: Vec<Add>,
    num_indexed_cols: DataSkippingNumIndexedCols,
    string_prefix_length: usize,
    stats_columns: Option<Vec<ColumnName>>,
    selected_stats_columns: Option<Vec<SelectedStatsColumn>>,
    stats_excluded_columns: HashSet<String>,
    repeated_null_counts: HashMap<ColumnName, u64>,
    float_bounds: HashMap<ColumnName, FloatStatBounds>,
}

impl PartitionWriter {
    pub fn try_with_config(
        object_store: Arc<dyn ObjectStore>,
        config: PartitionWriterConfig,
        num_indexed_cols: DataSkippingNumIndexedCols,
        stats_columns: Option<Vec<ColumnName>>,
        stats_excluded_columns: HashSet<String>,
    ) -> Result<Self, DeltaTableError> {
        let physical_file_schema = config.file_schema.clone();
        let variant_shredding_initialized = !config.variant_shredding.enabled;
        Ok(Self {
            object_store,
            writer_id: Uuid::new_v4(),
            config,
            current_path: None,
            arrow_writer: None,
            current_file_rows: 0,
            physical_file_schema,
            pending_batches: Vec::new(),
            pending_rows: 0,
            variant_shredding_initialized,
            variant_shredding_plan: None,
            part_counter: 0,
            files_written: Vec::new(),
            num_indexed_cols,
            string_prefix_length: stats::DEFAULT_STRING_PREFIX_LENGTH,
            stats_columns,
            selected_stats_columns: None,
            stats_excluded_columns,
            repeated_null_counts: HashMap::new(),
            float_bounds: HashMap::new(),
        })
    }

    pub fn with_selected_stats_columns(
        mut self,
        selected_stats_columns: Vec<SelectedStatsColumn>,
    ) -> Self {
        self.selected_stats_columns = Some(selected_stats_columns);
        self
    }

    pub async fn write(&mut self, batch: &RecordBatch) -> Result<(), DeltaTableError> {
        if batch.schema() != self.config.file_schema {
            return Err(DeltaTableError::generic(format!(
                "Schema mismatch: expected {:?}, got {:?}",
                self.config.file_schema,
                batch.schema()
            )));
        }

        if self.config.variant_shredding.enabled && !self.variant_shredding_initialized {
            let inference_buffer_size = self.config.variant_shredding.inference_buffer_size.max(1);
            let rows_needed = inference_buffer_size.saturating_sub(self.pending_rows);

            if batch.num_rows() < rows_needed {
                self.pending_rows = self.pending_rows.saturating_add(batch.num_rows());
                self.pending_batches.push(batch.clone());
                return Ok(());
            }

            let mut inference_batches = self.pending_batches.clone();
            if rows_needed > 0 {
                inference_batches.push(batch.slice(0, rows_needed));
            }
            self.initialize_variant_shredding(&inference_batches)?;
            self.write_pending_batches().await?;

            let batch = self.apply_variant_shredding_plan(batch)?;
            return self.write_physical_batch(&batch).await;
        }

        let batch = self.apply_variant_shredding_plan(batch)?;
        self.write_physical_batch(&batch).await
    }

    async fn write_physical_batch(&mut self, batch: &RecordBatch) -> Result<(), DeltaTableError> {
        if self.variant_shredding_plan.is_some()
            && self.part_counter == 0
            && self.arrow_writer.is_none()
        {
            self.physical_file_schema = batch.schema();
        }
        let batch = canonicalize_batch_float_nans(batch)?;

        if batch.schema() != self.physical_file_schema {
            return Err(DeltaTableError::generic(format!(
                "Schema mismatch: expected {:?}, got {:?}",
                self.physical_file_schema,
                batch.schema()
            )));
        }

        let max_offset = batch.num_rows();
        let mut offset = 0;
        while offset < max_offset {
            if self.arrow_writer.is_none() {
                self.reset_writer()?;
            }
            let remaining_in_batch = max_offset - offset;
            let mut length = usize::min(self.config.write_batch_size, remaining_in_batch);
            if let Some(max_records) = self.config.max_records_per_file {
                let remaining_in_file = max_records.get().saturating_sub(self.current_file_rows);
                if remaining_in_file == 0 {
                    self.flush_open_writer().await?;
                    continue;
                }
                let cap = usize::try_from(remaining_in_file).unwrap_or(usize::MAX);
                length = usize::min(length, cap);
            }

            let slice = batch.slice(offset, length);
            if let Some(writer) = self.arrow_writer.as_mut() {
                writer.write(&slice).await.map_err(|e| {
                    DeltaTableError::generic(format!("Failed to write batch slice: {e}"))
                })?;
            }
            self.current_file_rows = self.current_file_rows.saturating_add(length as u64);
            self.accumulate_repeated_null_counts(&slice)?;
            self.accumulate_float_bounds(&slice)?;
            offset += length;

            let reached_record_limit = self
                .config
                .max_records_per_file
                .is_some_and(|limit| self.current_file_rows >= limit.get());
            let reached_size_limit = self.arrow_writer.as_ref().is_some_and(|writer| {
                writer.bytes_written() as u64 + writer.in_progress_size() as u64
                    >= self.config.target_file_size
            });

            if reached_record_limit || reached_size_limit {
                self.flush_open_writer().await?;
            }
        }

        Ok(())
    }

    fn accumulate_float_bounds(&mut self, batch: &RecordBatch) -> DeltaResult<()> {
        let mut path = Vec::new();
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if !data_type_has_float_leaf(field.data_type()) {
                continue;
            }
            let in_variant = self.stats_excluded_columns.contains(field.name());
            path.clear();
            path.push(field.name().clone());
            self.accumulate_column_float_bounds(
                field.data_type(),
                column,
                &mut path,
                None,
                in_variant,
            )?;
        }
        Ok(())
    }

    fn accumulate_column_float_bounds(
        &mut self,
        data_type: &DataType,
        column: &ArrayRef,
        path: &mut Vec<String>,
        ancestor_nulls: Option<&NullBuffer>,
        in_variant: bool,
    ) -> DeltaResult<()> {
        match data_type {
            DataType::Struct(fields) => {
                let values = column
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        DeltaTableError::generic(format!(
                            "expected struct data for float-bounds path {}",
                            path.join(".")
                        ))
                    })?;
                let effective_nulls = NullBuffer::union(ancestor_nulls, values.nulls());
                let variant_value_col = if in_variant {
                    values.column_by_name("value")
                } else {
                    None
                };
                for (index, field) in fields.iter().enumerate() {
                    if !data_type_has_float_leaf(field.data_type()) {
                        continue;
                    }
                    let child_nulls_for_typed_value;
                    let child_nulls = if in_variant
                        && field.name() == "typed_value"
                        && !matches!(field.data_type(), DataType::Struct(_))
                        && let Some(val_col) = variant_value_col
                    {
                        child_nulls_for_typed_value =
                            NullBuffer::from_iter((0..values.len()).map(|row| {
                                effective_nulls.as_ref().is_none_or(|n| n.is_valid(row))
                                    && val_col.is_null(row)
                            }));
                        Some(&child_nulls_for_typed_value)
                    } else {
                        effective_nulls.as_ref()
                    };
                    path.push(field.name().clone());
                    let Some(child_col) = values.columns().get(index) else {
                        return Err(DeltaTableError::generic(format!(
                            "missing struct child column at index {index} for float-bounds path {}",
                            path.join(".")
                        )));
                    };
                    self.accumulate_column_float_bounds(
                        field.data_type(),
                        child_col,
                        path,
                        child_nulls,
                        in_variant,
                    )?;
                    path.pop();
                }
            }
            DataType::Float32 | DataType::Float64 => {
                let col_name = ColumnName::new(path.iter().cloned());
                let mut slot = self.float_bounds.get(&col_name).copied();
                macro_rules! observe_float_array {
                    ($arr_ty:ty, $label:literal, $observe:ident) => {{
                        let arr = column.as_any().downcast_ref::<$arr_ty>().ok_or_else(|| {
                            DeltaTableError::generic(format!(
                                "expected {} for path {}",
                                $label,
                                path.join(".")
                            ))
                        })?;
                        if ancestor_nulls.is_none_or(|n| n.null_count() == 0)
                            && arr.null_count() == 0
                        {
                            for &raw in arr.values() {
                                FloatStatBounds::$observe(&mut slot, raw);
                            }
                        } else {
                            for row in 0..arr.len() {
                                if ancestor_nulls.is_none_or(|n| n.is_valid(row))
                                    && arr.is_valid(row)
                                {
                                    FloatStatBounds::$observe(&mut slot, arr.value(row));
                                }
                            }
                        }
                    }};
                }
                match data_type {
                    DataType::Float32 => {
                        observe_float_array!(Float32Array, "Float32Array", observe_f32);
                    }
                    DataType::Float64 => {
                        observe_float_array!(Float64Array, "Float64Array", observe_f64);
                    }
                    _ => {}
                }
                if let Some(bounds) = slot {
                    if let Some(existing) = self.float_bounds.get_mut(&col_name) {
                        *existing = bounds;
                    } else {
                        self.float_bounds.insert(col_name, bounds);
                    }
                }
            }
            DataType::Dictionary(_, value_type) => {
                if let Some(target_float) = unpacked_float_leaf_type(value_type) {
                    let unpacked = cast(column.as_ref(), &target_float)?;
                    self.accumulate_column_float_bounds(
                        &target_float,
                        &unpacked,
                        path,
                        ancestor_nulls,
                        in_variant,
                    )?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn accumulate_repeated_null_counts(&mut self, batch: &RecordBatch) -> DeltaResult<()> {
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            let mut path = vec![field.name().clone()];
            self.accumulate_repeated_column_null_counts(
                field.data_type(),
                column,
                &mut path,
                None,
            )?;
        }
        Ok(())
    }

    fn accumulate_repeated_column_null_counts(
        &mut self,
        data_type: &DataType,
        column: &ArrayRef,
        path: &mut Vec<String>,
        ancestor_nulls: Option<&[bool]>,
    ) -> DeltaResult<()> {
        match data_type {
            DataType::Struct(fields) => {
                let values = column
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        DeltaTableError::generic(format!(
                            "expected struct data for repeated-column path {}",
                            path.join(".")
                        ))
                    })?;
                let effective_nulls = (0..values.len())
                    .map(|index| {
                        ancestor_nulls.is_some_and(|nulls| nulls[index]) || values.is_null(index)
                    })
                    .collect::<Vec<_>>();
                for (index, field) in fields.iter().enumerate() {
                    path.push(field.name().clone());
                    self.accumulate_repeated_column_null_counts(
                        field.data_type(),
                        values.column(index),
                        path,
                        Some(&effective_nulls),
                    )?;
                    path.pop();
                }
            }
            DataType::List(_)
            | DataType::ListView(_)
            | DataType::LargeList(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _) => {
                let null_count = (0..column.len())
                    .filter(|index| {
                        ancestor_nulls.is_some_and(|nulls| nulls[*index]) || column.is_null(*index)
                    })
                    .count();
                let null_count = u64::try_from(null_count).map_err(|_| {
                    DeltaTableError::generic(format!(
                        "null count exceeds u64 for repeated column {}",
                        path.join(".")
                    ))
                })?;
                let total = self
                    .repeated_null_counts
                    .entry(ColumnName::new(path.iter().cloned()))
                    .or_default();
                *total = total.checked_add(null_count).ok_or_else(|| {
                    DeltaTableError::generic(format!(
                        "null count overflow for repeated column {}",
                        path.join(".")
                    ))
                })?;
            }
            _ => {}
        }
        Ok(())
    }

    fn apply_variant_shredding_plan(
        &self,
        batch: &RecordBatch,
    ) -> Result<RecordBatch, DeltaTableError> {
        if let Some(plan) = self.variant_shredding_plan.as_ref() {
            apply_variant_shredding_plan(batch, plan).map_err(DeltaTableError::generic)
        } else {
            Ok(batch.clone())
        }
    }

    fn initialize_variant_shredding(
        &mut self,
        inference_batches: &[RecordBatch],
    ) -> Result<(), DeltaTableError> {
        if self.variant_shredding_initialized {
            return Ok(());
        }

        let plan = build_variant_shredding_plan(
            &self.config.file_schema,
            inference_batches,
            self.config.variant_shredding.inference_buffer_size,
            self.config.variant_shredding.inference_node_budget,
        )
        .map_err(DeltaTableError::generic)?;
        let plan = (!plan.is_noop()).then_some(plan);
        self.variant_shredding_plan = plan;
        self.variant_shredding_initialized = true;

        if self.variant_shredding_plan.is_none() {
            self.physical_file_schema = self.config.file_schema.clone();
        }

        Ok(())
    }

    async fn write_pending_batches(&mut self) -> Result<(), DeltaTableError> {
        let batches = std::mem::take(&mut self.pending_batches);
        self.pending_rows = 0;

        for batch in batches {
            let batch = self.apply_variant_shredding_plan(&batch)?;
            self.write_physical_batch(&batch).await?;
        }

        Ok(())
    }

    async fn open_and_write_pending_batches(&mut self) -> Result<(), DeltaTableError> {
        if self.variant_shredding_initialized {
            return Ok(());
        }

        let inference_batches = self.pending_batches.clone();
        self.initialize_variant_shredding(&inference_batches)?;
        self.write_pending_batches().await
    }

    /// Flush the current writer and create a new file
    async fn flush_writer(&mut self) -> Result<(), DeltaTableError> {
        if self.config.variant_shredding.enabled && !self.variant_shredding_initialized {
            self.open_and_write_pending_batches().await?;
        }

        self.flush_open_writer().await
    }

    async fn flush_open_writer(&mut self) -> Result<(), DeltaTableError> {
        let Some(mut writer) = self.arrow_writer.take() else {
            return Ok(());
        };
        let relative_path = self
            .current_path
            .take()
            .ok_or_else(|| DeltaTableError::generic("File path not available".to_string()))?;
        let current_rows = std::mem::take(&mut self.current_file_rows);
        let repeated_null_counts = std::mem::take(&mut self.repeated_null_counts);
        let float_bounds = std::mem::take(&mut self.float_bounds);

        // Do not publish an empty object when closing a writer with no written rows.
        if current_rows == 0
            && writer.in_progress_rows() == 0
            && writer.flushed_row_groups().is_empty()
        {
            return Ok(());
        }

        let metadata = writer
            .finish()
            .await
            .map_err(|e| DeltaTableError::generic(format!("Failed to close arrow writer: {e}")))?;
        let file_size =
            i64::try_from(writer.bytes_written()).map_err(DeltaTableError::generic_err)?;

        // Create Add action with statistics
        let add_action = self.create_add_action(
            &relative_path,
            file_size,
            &metadata,
            &repeated_null_counts,
            &float_bounds,
        )?;
        self.files_written.push(add_action);

        Ok(())
    }

    /// Generate the next data file path, returning both relative and full paths
    fn next_data_path(&mut self) -> Result<(String, Path), DeltaTableError> {
        self.part_counter += 1;

        let column_path = ColumnPath::new(Vec::new());
        let compression_suffix = match self.config.writer_properties.compression(&column_path) {
            Compression::UNCOMPRESSED => "",
            Compression::SNAPPY => ".snappy",
            Compression::GZIP(_) => ".gz",
            Compression::LZO => ".lzo",
            Compression::BROTLI(_) => ".br",
            Compression::LZ4 => ".lz4hadoop",
            Compression::ZSTD(_) => ".zstd",
            Compression::LZ4_RAW => ".lz4raw",
        };

        let kind = if self.config.layout.change_data {
            "cdc"
        } else {
            "part"
        };
        let file_name = format!(
            "{kind}-{:05}-{}-c000{}.parquet",
            self.part_counter, self.writer_id, compression_suffix
        );

        let relative_path = self
            .config
            .layout
            .relative_path(&self.config.partition_segments, file_name)?;

        let table_root = self.config.table_path.as_ref();
        let full_str = if table_root.is_empty() {
            relative_path.clone()
        } else {
            format!("{table_root}/{relative_path}")
        };
        let full_path = Path::parse(full_str).map_err(|e| {
            DeltaTableError::generic(format!("Failed to construct data file path: {e}"))
        })?;

        Ok((relative_path, full_path))
    }

    /// Create Add action for the written file
    fn create_add_action(
        &self,
        path: &str,
        file_size: i64,
        metadata: &ParquetMetaData,
        repeated_null_counts: &HashMap<ColumnName, u64>,
        float_bounds: &HashMap<ColumnName, FloatStatBounds>,
    ) -> Result<Add, DeltaTableError> {
        let selection = StatsSelection {
            num_indexed_cols: self.num_indexed_cols,
            string_prefix_length: self.string_prefix_length,
            stats_columns: &self.stats_columns,
            selected_stats_columns: self.selected_stats_columns.as_deref(),
            stats_excluded_columns: &self.stats_excluded_columns,
        };
        create_add_with_float_bounds(
            &self.config.partition_values,
            path.to_string(),
            file_size,
            metadata,
            &selection,
            repeated_null_counts,
            float_bounds,
        )
    }

    /// Reset the writer for the next file
    fn reset_writer(&mut self) -> Result<(), DeltaTableError> {
        let (relative_path, full_path) = self.next_data_path()?;
        let output = ParquetObjectSink::new(BufWriter::new(self.object_store.clone(), full_path));
        let arrow_writer = AsyncArrowWriter::try_new(
            output,
            self.physical_file_schema.clone(),
            Some(self.config.writer_properties.clone()),
        )
        .map_err(|e| DeltaTableError::generic(format!("Failed to create new arrow writer: {e}")))?;
        self.current_path = Some(relative_path);
        self.arrow_writer = Some(arrow_writer);
        self.current_file_rows = 0;
        self.repeated_null_counts.clear();
        self.float_bounds.clear();
        Ok(())
    }

    /// Close the writer and return all Add actions
    pub async fn close(mut self) -> Result<Vec<Add>, DeltaTableError> {
        self.flush_writer().await?;
        Ok(self.files_written)
    }
}

fn data_type_contains_float_anywhere(dt: &DataType) -> bool {
    match dt {
        DataType::Float32 | DataType::Float64 => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_contains_float_anywhere(field.data_type())),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => data_type_contains_float_anywhere(field.data_type()),
        DataType::Dictionary(_, value_type) => data_type_contains_float_anywhere(value_type),
        DataType::RunEndEncoded(_, values_field) => {
            data_type_contains_float_anywhere(values_field.data_type())
        }
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| data_type_contains_float_anywhere(field.data_type())),
        _ => false,
    }
}

fn canonicalize_f32_array(arr: &Float32Array) -> Option<Float32Array> {
    let needs = if arr.null_count() == 0 {
        arr.values()
            .iter()
            .any(|&v| v.is_nan() && v.to_bits() != CANONICAL_F32_NAN_BITS)
    } else {
        arr.iter()
            .flatten()
            .any(|v| v.is_nan() && v.to_bits() != CANONICAL_F32_NAN_BITS)
    };
    needs.then(|| arr.unary(canonicalize_nan_f32))
}

fn canonicalize_f64_array(arr: &Float64Array) -> Option<Float64Array> {
    let needs = if arr.null_count() == 0 {
        arr.values()
            .iter()
            .any(|&v| v.is_nan() && v.to_bits() != CANONICAL_F64_NAN_BITS)
    } else {
        arr.iter()
            .flatten()
            .any(|v| v.is_nan() && v.to_bits() != CANONICAL_F64_NAN_BITS)
    };
    needs.then(|| arr.unary(canonicalize_nan_f64))
}

fn canonicalize_nan_in_array_data(data: &ArrayData) -> Result<Option<ArrayData>, DeltaTableError> {
    if data.is_empty() || !data_type_contains_float_anywhere(data.data_type()) {
        return Ok(None);
    }
    match data.data_type() {
        DataType::Float32 => {
            Ok(canonicalize_f32_array(&Float32Array::from(data.clone())).map(Array::into_data))
        }
        DataType::Float64 => {
            Ok(canonicalize_f64_array(&Float64Array::from(data.clone())).map(Array::into_data))
        }
        DataType::Struct(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Map(_, _)
        | DataType::Dictionary(_, _)
        | DataType::RunEndEncoded(_, _)
        | DataType::Union(_, _) => {
            let mut changed = false;
            let mut new_children = Vec::with_capacity(data.child_data().len());
            for child in data.child_data() {
                if let Some(updated_child) = canonicalize_nan_in_array_data(child)? {
                    changed = true;
                    new_children.push(updated_child);
                } else {
                    new_children.push(child.clone());
                }
            }
            if !changed {
                return Ok(None);
            }
            let rebuilt = data
                .clone()
                .into_builder()
                .child_data(new_children)
                .build()?;
            Ok(Some(rebuilt))
        }
        _ => Ok(None),
    }
}

fn canonicalize_nan_in_array(array: &ArrayRef) -> Result<Option<ArrayRef>, DeltaTableError> {
    if array.is_empty() || !data_type_contains_float_anywhere(array.data_type()) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Float32 => Ok(array
            .as_any()
            .downcast_ref::<Float32Array>()
            .and_then(canonicalize_f32_array)
            .map(|a| Arc::new(a) as ArrayRef)),
        DataType::Float64 => Ok(array
            .as_any()
            .downcast_ref::<Float64Array>()
            .and_then(canonicalize_f64_array)
            .map(|a| Arc::new(a) as ArrayRef)),
        _ => Ok(canonicalize_nan_in_array_data(&array.to_data())?.map(make_array)),
    }
}

fn canonicalize_batch_float_nans(
    batch: &RecordBatch,
) -> Result<Cow<'_, RecordBatch>, DeltaTableError> {
    if batch.num_rows() == 0
        || !batch
            .schema()
            .fields()
            .iter()
            .any(|field| data_type_contains_float_anywhere(field.data_type()))
    {
        return Ok(Cow::Borrowed(batch));
    }
    let mut updated_columns: Option<Vec<ArrayRef>> = None;
    for (idx, col) in batch.columns().iter().enumerate() {
        if let Some(fixed) = canonicalize_nan_in_array(col)? {
            let cols = updated_columns.get_or_insert_with(|| batch.columns().to_vec());
            if let Some(slot) = cols.get_mut(idx) {
                *slot = fixed;
            }
        }
    }
    match updated_columns {
        Some(columns) => {
            let rebuilt = RecordBatch::try_new_with_options(
                batch.schema(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )?;
            Ok(Cow::Owned(rebuilt))
        }
        None => Ok(Cow::Borrowed(batch)),
    }
}

fn data_type_has_float_leaf(dt: &DataType) -> bool {
    match dt {
        DataType::Float32 | DataType::Float64 => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_has_float_leaf(field.data_type())),
        DataType::Dictionary(_, inner) => unpacked_float_leaf_type(inner).is_some(),
        _ => false,
    }
}

fn unpacked_float_leaf_type(dt: &DataType) -> Option<DataType> {
    match dt {
        DataType::Float32 | DataType::Float64 => Some(dt.clone()),
        DataType::Dictionary(_, inner) => unpacked_float_leaf_type(inner),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use parquet_variant::{Variant, VariantMetadata};
    use parquet_variant_compute::json_to_variant;
    use parquet_variant_json::VariantToJson;

    use super::variant_shredding::VariantShreddingConfig;
    use super::{DeltaWriter, RandomPrefix, WriterConfig};
    use crate::deletion_vector::z85::z85_decode;
    use crate::spec::{DataSkippingNumIndexedCols, DeltaError as DeltaTableError};

    #[test]
    fn random_prefix_limits_follow_storage_scheme() -> Result<(), DeltaTableError> {
        assert_eq!(RandomPrefix::new("file", 255).generate()?.len(), 255);
        assert!(RandomPrefix::new("file", 256).generate().is_err());
        assert_eq!(RandomPrefix::new("memory", 512).generate()?.len(), 512);
        assert!(RandomPrefix::new("memory", 65_535).generate().is_err());
        Ok(())
    }

    fn make_batch(values: Vec<i32>, parts: Vec<&str>) -> Result<RecordBatch, DeltaTableError> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int32, false),
            Field::new("part", DataType::Utf8, false),
        ]));
        let value_arr: ArrayRef = Arc::new(Int32Array::from(values));
        let part_arr: ArrayRef = Arc::new(StringArray::from(parts));

        RecordBatch::try_new(schema, vec![value_arr, part_arr]).map_err(|e| {
            DeltaTableError::generic(format!("Failed to build test record batch: {e}"))
        })
    }

    fn make_variant_batch(values: Vec<Option<&str>>) -> Result<RecordBatch, DeltaTableError> {
        let json = Arc::new(StringArray::from(values.clone())) as ArrayRef;
        let variant = json_to_variant(&json).map_err(|e| {
            DeltaTableError::generic(format!("Failed to build test variant array: {e}"))
        })?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            variant.field("payload"),
        ]));
        let ids = (0..values.len())
            .map(|value| value as i32)
            .collect::<Vec<_>>();
        let id_arr: ArrayRef = Arc::new(Int32Array::from(ids));

        RecordBatch::try_new(schema, vec![id_arr, Arc::new(variant.into_inner())]).map_err(|e| {
            DeltaTableError::generic(format!("Failed to build test variant record batch: {e}"))
        })
    }

    fn decode_variant_stats_json(encoded: &str) -> Result<String, DeltaTableError> {
        let decoded = z85_decode(encoded)?;
        let metadata = VariantMetadata::try_new(&decoded).map_err(DeltaTableError::generic_err)?;
        let metadata_size = metadata.size();
        let value = decoded
            .get(metadata_size..)
            .ok_or_else(|| DeltaTableError::generic("invalid encoded Variant stats".to_string()))?;
        let variant = Variant::try_new_with_metadata(metadata, value)
            .map_err(DeltaTableError::generic_err)?;
        variant
            .to_json_string()
            .map_err(DeltaTableError::generic_err)
    }

    fn make_writer() -> Result<DeltaWriter, DeltaTableError> {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_path = Path::from("delta_table");

        let schema = make_batch(vec![1], vec!["a"])?.schema();
        let config = WriterConfig::new(
            schema,
            vec!["part".to_string()],
            vec!["part".to_string()],
            None,
            1024 * 1024,
            1024,
            DataSkippingNumIndexedCols::NumColumns(32),
            None,
            Default::default(),
            VariantShreddingConfig::default(),
        );
        Ok(DeltaWriter::new(object_store, table_path, config))
    }

    #[tokio::test]
    async fn unordered_writer_reopens_partitions_with_exact_rows() -> Result<(), DeltaTableError> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        for across_batches in [false, true] {
            let grouped = make_writer()?;
            let store = grouped.object_store.clone();
            let table_path = grouped.table_path.clone();
            let mut writer =
                DeltaWriter::new_unordered(store.clone(), table_path.clone(), grouped.config);
            let batch = make_batch(vec![1, 2, 3], vec!["a", "b", "a"])?;
            if across_batches {
                for i in 0..3 {
                    writer.write(&batch.slice(i, 1)).await?;
                }
            } else {
                writer.write(&batch).await?;
            }
            #[cfg(debug_assertions)]
            assert!(writer.closed_partition_keys.is_none());
            let adds = writer.close().await?;
            assert_eq!(adds.len(), 3);
            assert_eq!(
                adds.iter()
                    .map(|add| &add.path)
                    .collect::<HashSet<_>>()
                    .len(),
                3
            );
            let mut rows = Vec::new();
            for add in adds {
                let bytes = store
                    .get(
                        &Path::parse(format!("{table_path}/{}", add.path))
                            .map_err(DeltaTableError::generic_err)?,
                    )
                    .await
                    .map_err(DeltaTableError::generic_err)?
                    .bytes()
                    .await
                    .map_err(DeltaTableError::generic_err)?;
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .map_err(DeltaTableError::generic_err)?
                    .build()
                    .map_err(DeltaTableError::generic_err)?;
                for batch in reader {
                    let batch = batch.map_err(DeltaTableError::generic_err)?;
                    let values = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| DeltaTableError::generic("expected Int32 values"))?;
                    for value in values.values() {
                        rows.push((*value, add.partition_values["part"].clone()));
                    }
                }
            }
            rows.sort();
            assert_eq!(
                rows,
                vec![
                    (1, Some("a".into())),
                    (2, Some("b".into())),
                    (3, Some("a".into()))
                ]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn streaming_writer_splits_by_partition_ranges() -> Result<(), DeltaTableError> {
        let mut writer = make_writer()?;
        let batch = make_batch(vec![1, 2, 3, 4, 5], vec!["a", "a", "b", "b", "c"])?;
        writer.write(&batch).await?;

        let adds = writer.close().await?;
        assert_eq!(adds.len(), 3);

        let paths = adds.iter().map(|a| a.path.as_str()).collect::<Vec<_>>();
        assert!(paths.iter().any(|p| p.contains("part=a/")));
        assert!(paths.iter().any(|p| p.contains("part=b/")));
        assert!(paths.iter().any(|p| p.contains("part=c/")));
        Ok(())
    }

    #[tokio::test]
    async fn streaming_writer_keeps_partition_open_across_batches() -> Result<(), DeltaTableError> {
        let mut writer = make_writer()?;

        let batch1 = make_batch(vec![1, 2], vec!["a", "a"])?;
        writer.write(&batch1).await?;

        // batch2 starts with the same partition, then switches.
        let batch2 = make_batch(vec![3, 4], vec!["a", "b"])?;
        writer.write(&batch2).await?;

        let adds = writer.close().await?;
        assert_eq!(adds.len(), 2);

        let paths = adds.iter().map(|a| a.path.as_str()).collect::<Vec<_>>();
        assert!(paths.iter().any(|p| p.contains("part=a/")));
        assert!(paths.iter().any(|p| p.contains("part=b/")));
        Ok(())
    }

    #[tokio::test]
    async fn streaming_writer_separates_partition_values_sharing_a_directory()
    -> Result<(), DeltaTableError> {
        let marker = "__HIVE_DEFAULT_PARTITION__";
        let batch = RecordBatch::try_from_iter(vec![
            (
                "value",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "part",
                Arc::new(StringArray::from(vec![
                    None,
                    None,
                    Some(marker),
                    Some(marker),
                ])) as ArrayRef,
            ),
        ])
        .map_err(DeltaTableError::generic_err)?;
        let config = WriterConfig::new(
            batch.schema(),
            vec!["part".to_string()],
            vec!["part".to_string()],
            None,
            1024 * 1024,
            1024,
            DataSkippingNumIndexedCols::NumColumns(32),
            None,
            Default::default(),
            VariantShreddingConfig::default(),
        );
        let mut writer =
            DeltaWriter::new(Arc::new(InMemory::new()), Path::from("delta_table"), config);
        writer.write(&batch.slice(0, 2)).await?;
        writer.write(&batch.slice(2, 2)).await?;
        let adds = writer.close().await?;
        assert_eq!(adds.len(), 2);
        assert_eq!(adds[0].partition_values.get("part"), Some(&None));
        assert_eq!(
            adds[1].partition_values.get("part"),
            Some(&Some(marker.to_string()))
        );
        for add in adds {
            assert_eq!(
                add.get_stats()
                    .map_err(DeltaTableError::generic_err)?
                    .map(|stats| stats.num_records),
                Some(2)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn variant_shredding_writer_drains_pending_batches_sequentially()
    -> Result<(), DeltaTableError> {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_path = Path::from("delta_table");
        let batch1 = make_variant_batch(vec![Some(r#"{"a":1,"b":"delta","nested":{"c":7}}"#)])?;
        let batch2 = make_variant_batch(vec![
            Some(r#"{"a":2,"b":"lake","nested":{"c":9}}"#),
            Some(r#"{"a":3,"c":"fallback","nested":{"c":11}}"#),
        ])?;

        let config = WriterConfig::new(
            batch1.schema(),
            vec![],
            vec![],
            None,
            1024 * 1024,
            1024,
            DataSkippingNumIndexedCols::NumColumns(32),
            None,
            HashSet::from(["payload".to_string()]),
            VariantShreddingConfig {
                enabled: true,
                inference_buffer_size: 2,
                ..Default::default()
            },
        );
        let mut writer = DeltaWriter::new(object_store, table_path, config);

        writer.write(&batch1).await?;
        writer.write(&batch2).await?;
        let adds = writer.close().await?;

        assert_eq!(adds.len(), 1);
        let stats = adds[0].stats.as_deref().unwrap_or_default();
        assert!(stats.contains(r#""numRecords":3"#));
        assert!(!stats.contains("typed_value"));
        let stats: serde_json::Value =
            serde_json::from_str(stats).map_err(DeltaTableError::generic_err)?;
        assert_eq!(stats["nullCount"]["payload"], serde_json::json!(0));

        let min_payload = stats["minValues"]["payload"]
            .as_str()
            .ok_or_else(|| DeltaTableError::generic("missing min payload stats".to_string()))?;
        let max_payload = stats["maxValues"]["payload"]
            .as_str()
            .ok_or_else(|| DeltaTableError::generic("missing max payload stats".to_string()))?;
        assert_eq!(
            decode_variant_stats_json(min_payload)?,
            r#"{"$['a']":1,"$['b']":"delta","$['nested']['c']":7}"#
        );
        assert_eq!(
            decode_variant_stats_json(max_payload)?,
            r#"{"$['a']":3,"$['b']":"lake","$['nested']['c']":11}"#
        );
        Ok(())
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "input violated partition grouping contract")]
    async fn debug_contract_panics_on_partition_key_regression() {
        #[expect(clippy::unwrap_used)]
        let mut writer = make_writer().unwrap();

        // Key re-appears after switching away: a -> b -> a
        #[expect(clippy::unwrap_used)]
        let batch = make_batch(vec![1, 2, 3], vec!["a", "b", "a"]).unwrap();
        let _ = writer.write(&batch).await;
    }

    #[tokio::test]
    async fn partition_path_is_uri_encoded_once_at_action_creation() -> Result<(), DeltaTableError>
    {
        use datafusion::arrow::datatypes::TimeUnit;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_path = Path::from("delta_table");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let config = WriterConfig::new(
            schema.clone(),
            vec!["ts".to_string()],
            vec!["ts".to_string()],
            None,
            1024 * 1024,
            1024,
            DataSkippingNumIndexedCols::NumColumns(0),
            None,
            Default::default(),
            VariantShreddingConfig::default(),
        );
        let mut writer = DeltaWriter::new(Arc::clone(&object_store), table_path.clone(), config);

        use datafusion::arrow::array::{Int32Array, TimestampMicrosecondArray};
        let ts_us: i64 = 1_705_283_400_i64 * 1_000_000; // 2024-01-15 02:30:00 UTC
        let id_arr: ArrayRef = Arc::new(Int32Array::from(vec![1_i32]));
        let ts_arr: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![ts_us]).with_timezone(Arc::<str>::from("UTC")),
        );
        #[expect(clippy::unwrap_used)]
        let batch = RecordBatch::try_new(schema, vec![id_arr, ts_arr]).unwrap();
        writer.write(&batch).await?;
        let adds = writer.close().await?;

        assert_eq!(adds.len(), 1);
        let path = &adds[0].path;

        // Hive partition escaping is part of the physical filename. URI encoding
        // escapes its percent signs once more, but action serialization must not.
        assert!(path.contains("%2520"), "unexpected log URI: {path}");
        assert!(path.contains("%253A"), "unexpected log URI: {path}");
        let json = serde_json::to_value(&adds[0]).map_err(DeltaTableError::generic_err)?;
        assert_eq!(json["path"].as_str(), Some(path.as_str()));
        let decoded =
            crate::spec::utils::decode_path(path).map_err(DeltaTableError::generic_err)?;
        assert!(decoded.contains("%20"));
        assert!(!decoded.contains("%2520"));
        object_store
            .head(&Path::parse(format!("{table_path}/{decoded}"))?)
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn max_records_per_file_splits_single_and_multiple_batches_with_stats()
    -> Result<(), DeltaTableError> {
        use std::num::NonZeroU64;

        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        // Test both max_records_per_file < write_batch_size and > write_batch_size,
        // exact multiples, remainders, and cap = 1 across single and multi-batch writes.
        for (write_batch_size, limit, batch_sizes, expected_rows) in [
            (1024, 5, vec![12], vec![5, 5, 2]),
            (1024, 5, vec![10], vec![5, 5]),
            (1024, 1, vec![4], vec![1, 1, 1, 1]),
            (3, 5, vec![12], vec![5, 5, 2]),
            (1024, 5, vec![2, 2, 4, 3], vec![5, 5, 1]),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let table_path = Path::from("delta_table");
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let config = WriterConfig::new(
                schema.clone(),
                vec![],
                vec![],
                None,
                100 * 1024 * 1024,
                write_batch_size,
                DataSkippingNumIndexedCols::NumColumns(32),
                None,
                Default::default(),
                VariantShreddingConfig::default(),
            )
            .with_max_records_per_file(NonZeroU64::new(limit));
            let mut writer = DeltaWriter::new(Arc::clone(&store), table_path.clone(), config);

            let mut next_id = 0_i32;
            for count in batch_sizes {
                let ids: Vec<i32> = (next_id..next_id + count).collect();
                next_id += count;
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int32Array::from(ids)) as ArrayRef],
                )
                .map_err(DeltaTableError::generic_err)?;
                writer.write(&batch).await?;
            }
            let adds = writer.close().await?;
            assert_eq!(adds.len(), expected_rows.len());

            let mut actual_rows = Vec::new();
            let mut all_ids = Vec::new();
            let mut cursor = 0_i32;
            for (add, expected_count) in adds.iter().zip(&expected_rows) {
                let bytes = store
                    .get(
                        &Path::parse(format!("{table_path}/{}", add.path))
                            .map_err(DeltaTableError::generic_err)?,
                    )
                    .await
                    .map_err(DeltaTableError::generic_err)?
                    .bytes()
                    .await
                    .map_err(DeltaTableError::generic_err)?;
                let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .map_err(DeltaTableError::generic_err)?;
                let num_rows = builder.metadata().file_metadata().num_rows() as usize;
                actual_rows.push(num_rows);
                let stats_json: serde_json::Value =
                    serde_json::from_str(add.stats.as_deref().unwrap_or_default())
                        .map_err(DeltaTableError::generic_err)?;
                assert_eq!(stats_json["numRecords"], serde_json::json!(*expected_count));
                assert_eq!(stats_json["minValues"]["id"], serde_json::json!(cursor));
                assert_eq!(
                    stats_json["maxValues"]["id"],
                    serde_json::json!(cursor + (*expected_count as i32) - 1)
                );
                cursor += *expected_count as i32;
                for batch in builder.build().map_err(DeltaTableError::generic_err)? {
                    let batch = batch.map_err(DeltaTableError::generic_err)?;
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| DeltaTableError::generic("expected Int32Array"))?;
                    all_ids.extend(col.values().iter().copied());
                }
            }
            assert_eq!(actual_rows, expected_rows);
            assert_eq!(all_ids, (0..next_id).collect::<Vec<_>>());
        }
        Ok(())
    }

    #[tokio::test]
    async fn max_records_per_file_is_enforced_per_partition() -> Result<(), DeltaTableError> {
        use std::num::NonZeroU64;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_path = Path::from("delta_table");
        let batch = make_batch(
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            vec!["a", "a", "a", "a", "a", "a", "a", "b", "b", "b", "b", "b"],
        )?;
        let config = WriterConfig::new(
            batch.schema(),
            vec!["part".to_string()],
            vec!["part".to_string()],
            None,
            100 * 1024 * 1024,
            1024,
            DataSkippingNumIndexedCols::NumColumns(32),
            None,
            Default::default(),
            VariantShreddingConfig::default(),
        )
        .with_max_records_per_file(NonZeroU64::new(3));
        let mut writer = DeltaWriter::new(Arc::clone(&store), table_path, config);
        writer.write(&batch).await?;
        let adds = writer.close().await?;

        let mut counts_by_part: std::collections::HashMap<String, Vec<i64>> =
            std::collections::HashMap::new();
        for add in adds {
            let part = add.partition_values["part"].clone().unwrap_or_default();
            let num_records = add
                .get_stats()
                .map_err(DeltaTableError::generic_err)?
                .ok_or_else(|| DeltaTableError::generic("missing stats"))?
                .num_records;
            counts_by_part.entry(part).or_default().push(num_records);
        }
        assert_eq!(counts_by_part.get("a"), Some(&vec![3, 3, 1]));
        assert_eq!(counts_by_part.get("b"), Some(&vec![3, 2]));
        Ok(())
    }

    #[tokio::test]
    async fn writer_honors_all_supported_compression_codecs() -> Result<(), DeltaTableError> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma", "delta"])) as ArrayRef,
            ],
        )
        .map_err(DeltaTableError::generic_err)?;

        for (compression, expected_suffix) in [
            (Compression::UNCOMPRESSED, "-c000.parquet"),
            (Compression::SNAPPY, "-c000.snappy.parquet"),
            (Compression::GZIP(GzipLevel::default()), "-c000.gz.parquet"),
            (
                Compression::BROTLI(BrotliLevel::default()),
                "-c000.br.parquet",
            ),
            (Compression::LZ4, "-c000.lz4hadoop.parquet"),
            (Compression::LZ4_RAW, "-c000.lz4raw.parquet"),
            (
                Compression::ZSTD(ZstdLevel::default()),
                "-c000.zstd.parquet",
            ),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let table_path = Path::from("delta_table");
            let config = WriterConfig::new(
                schema.clone(),
                vec![],
                vec![],
                None,
                100 * 1024 * 1024,
                1024,
                DataSkippingNumIndexedCols::NumColumns(32),
                None,
                Default::default(),
                VariantShreddingConfig::default(),
            )
            .with_compression(compression);
            let mut writer = DeltaWriter::new(Arc::clone(&store), table_path.clone(), config);
            writer.write(&batch).await?;
            let adds = writer.close().await?;
            assert_eq!(adds.len(), 1);
            assert!(
                adds[0].path.ends_with(expected_suffix),
                "expected suffix {expected_suffix}, got {}",
                adds[0].path
            );

            let bytes = store
                .get(
                    &Path::parse(format!("{table_path}/{}", adds[0].path))
                        .map_err(DeltaTableError::generic_err)?,
                )
                .await
                .map_err(DeltaTableError::generic_err)?
                .bytes()
                .await
                .map_err(DeltaTableError::generic_err)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .map_err(DeltaTableError::generic_err)?;
            for rg in builder.metadata().row_groups() {
                for col in rg.columns() {
                    assert_eq!(col.compression(), compression);
                }
            }
            let read_rows: usize = builder
                .build()
                .map_err(DeltaTableError::generic_err)?
                .map(|b| b.map(|batch| batch.num_rows()))
                .collect::<Result<Vec<_>, _>>()
                .map_err(DeltaTableError::generic_err)?
                .into_iter()
                .sum();
            assert_eq!(read_rows, 4);
        }
        Ok(())
    }
}
