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
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, Float32Array, Float64Array, RecordBatch, StructArray, make_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, FieldRef, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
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
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use partitioning::partition_ranges;
use sail_common::utils::hive_partition::escape_path_name;
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
use stats::{FloatStatBounds, StatsSelection, create_add};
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

/// Configuration for the DeltaWriter
#[derive(Debug, Clone)]
pub struct WriterConfig {
    /// Schema of the delta table
    pub table_schema: ArrowSchemaRef,
    /// Logical column names the table is partitioned by (used for metadata/actions)
    pub partition_columns: Vec<String>,
    /// Physical column names for partition columns in the input batch/schema
    pub physical_partition_columns: Vec<String>,
    /// Properties passed to underlying parquet writer
    pub writer_properties: WriterProperties,
    /// Size above which we will write a buffered parquet file to disk
    pub target_file_size: u64,
    /// Row chunks passed to parquet writer
    pub write_batch_size: usize,
    /// Number of indexed columns for statistics
    pub num_indexed_cols: DataSkippingNumIndexedCols,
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
            table_schema,
            partition_columns,
            physical_partition_columns,
            writer_properties,
            target_file_size,
            write_batch_size,
            num_indexed_cols,
            stats_columns,
            selected_stats_columns: None,
            stats_excluded_columns,
            variant_shredding,
        }
    }

    /// Configure pre-computed Delta physical statistics columns and min/max eligibility.
    pub fn with_selected_stats_columns(
        mut self,
        selected_stats_columns: Vec<SelectedStatsColumn>,
    ) -> Self {
        self.selected_stats_columns = Some(selected_stats_columns);
        self
    }

    /// Schema of files written to disk (without partition columns)
    pub fn file_schema(&self) -> ArrowSchemaRef {
        arrow_schema_without_partitions(&self.table_schema, &self.physical_partition_columns)
    }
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

        let file_schema = self.config.file_schema();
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

            // Different partition values can share a Hive directory, including NULL and its marker.
            let partition_key = range.partition_values.values().cloned().collect();
            self.switch_partition_if_needed(partition_key, range.partition_values)
                .await?;

            let slice = batch.slice(range.start, len);
            let record_batch = record_batch_without_partitions_projected(
                &slice,
                file_schema.clone(),
                &data_indices,
            )?;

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
            self.config.file_schema(),
            partition_values,
            self.config.writer_properties.clone(),
            self.config.target_file_size,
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
    /// Row chunks passed to parquet writer
    pub write_batch_size: usize,
    /// Variant shredding behavior for this partition writer.
    pub variant_shredding: VariantShreddingConfig,
}

impl PartitionWriterConfig {
    pub fn new(
        table_path: Path,
        file_schema: ArrowSchemaRef,
        partition_values: IndexMap<String, ScalarValue>,
        writer_properties: WriterProperties,
        target_file_size: u64,
        write_batch_size: usize,
        variant_shredding: VariantShreddingConfig,
    ) -> Self {
        let partition_segments = partition_values.hive_partition_segments();

        Self {
            table_path,
            file_schema,
            partition_segments,
            partition_values,
            writer_properties,
            target_file_size,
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
    physical_file_schema: ArrowSchemaRef,
    pending_batches: Vec<RecordBatch>,
    pending_rows: usize,
    variant_shredding_initialized: bool,
    variant_shredding_plan: Option<VariantShreddingPlan>,
    part_counter: usize,
    files_written: Vec<Add>,
    num_indexed_cols: DataSkippingNumIndexedCols,
    stats_columns: Option<Vec<ColumnName>>,
    selected_stats_columns: Option<Vec<SelectedStatsColumn>>,
    stats_excluded_columns: HashSet<String>,
    repeated_null_counts: HashMap<ColumnName, u64>,
    float_bounds: HashMap<ColumnName, FloatStatBounds>,
    void_null_paths: Vec<ColumnName>,
}

impl PartitionWriter {
    pub fn try_with_config(
        object_store: Arc<dyn ObjectStore>,
        config: PartitionWriterConfig,
        num_indexed_cols: DataSkippingNumIndexedCols,
        stats_columns: Option<Vec<ColumnName>>,
        stats_excluded_columns: HashSet<String>,
    ) -> Result<Self, DeltaTableError> {
        let (physical_file_schema, void_null_paths) =
            strip_null_type_from_schema(&config.file_schema);
        let variant_shredding_initialized = !config.variant_shredding.enabled;
        let mut writer = Self {
            object_store,
            writer_id: Uuid::new_v4(),
            config,
            current_path: None,
            arrow_writer: None,
            physical_file_schema,
            pending_batches: Vec::new(),
            pending_rows: 0,
            variant_shredding_initialized,
            variant_shredding_plan: None,
            part_counter: 0,
            files_written: Vec::new(),
            num_indexed_cols,
            stats_columns,
            selected_stats_columns: None,
            stats_excluded_columns,
            repeated_null_counts: HashMap::new(),
            float_bounds: HashMap::new(),
            void_null_paths,
        };
        if variant_shredding_initialized {
            writer.reset_writer()?;
        }
        Ok(writer)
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
        let batch = canonicalize_batch_float_nans(batch)?;
        let batch: Cow<'_, RecordBatch> = if self.arrow_writer.is_some()
            && self.void_null_paths.is_empty()
            && !schema_has_null_type(batch.schema().as_ref())
        {
            batch
        } else {
            let (stripped, void_null_paths) = strip_null_type_from_batch(batch.as_ref())?;
            if self.arrow_writer.is_none() {
                self.physical_file_schema = stripped.schema();
                self.void_null_paths = void_null_paths;
                self.reset_writer()?;
            } else {
                self.void_null_paths = void_null_paths;
            }
            Cow::Owned(stripped)
        };

        if batch.schema() != self.physical_file_schema {
            return Err(DeltaTableError::generic(format!(
                "Schema mismatch: expected {:?}, got {:?}",
                self.physical_file_schema,
                batch.schema()
            )));
        }

        let max_offset = batch.num_rows();
        for offset in (0..max_offset).step_by(self.config.write_batch_size) {
            let length = usize::min(self.config.write_batch_size, max_offset - offset);
            let slice = batch.slice(offset, length);
            if let Some(writer) = self.arrow_writer.as_mut() {
                writer.write(&slice).await.map_err(|e| {
                    DeltaTableError::generic(format!("Failed to write batch slice: {e}"))
                })?;
            }
            self.accumulate_repeated_null_counts(&slice)?;
            self.accumulate_float_bounds(&slice)?;

            // Check if need to flush after writing the slice
            let estimated_size = self.arrow_writer.as_ref().map_or(0, |writer| {
                writer.bytes_written() as u64 + writer.in_progress_size() as u64
            });

            if estimated_size >= self.config.target_file_size {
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
                    self.accumulate_column_float_bounds(
                        field.data_type(),
                        values.column(index),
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
            let (stripped_schema, void_null_paths) =
                strip_null_type_from_schema(&self.config.file_schema);
            self.physical_file_schema = stripped_schema;
            self.void_null_paths = void_null_paths;
            self.reset_writer()?;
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
        if self.arrow_writer.is_none() {
            return Ok(());
        }

        let mut writer = self
            .arrow_writer
            .take()
            .ok_or_else(|| DeltaTableError::generic("Arrow writer not available".to_string()))?;
        let relative_path = self
            .current_path
            .take()
            .ok_or_else(|| DeltaTableError::generic("File path not available".to_string()))?;

        // Do not publish an empty object when closing a freshly reset writer.
        if writer.in_progress_rows() == 0 && writer.flushed_row_groups().is_empty() {
            self.reset_writer()?;
            return Ok(());
        }

        let metadata = writer
            .finish()
            .await
            .map_err(|e| DeltaTableError::generic(format!("Failed to close arrow writer: {e}")))?;
        let file_size =
            i64::try_from(writer.bytes_written()).map_err(DeltaTableError::generic_err)?;

        // Create Add action with statistics
        let add_action = self.create_add_action(&relative_path, file_size, &metadata)?;
        self.files_written.push(add_action);

        self.reset_writer()?;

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
            Compression::LZ4 => ".lz4",
            Compression::ZSTD(_) => ".zstd",
            Compression::LZ4_RAW => ".lz4raw",
        };

        let file_name = format!(
            "part-{:05}-{}-c000{}.parquet",
            self.part_counter, self.writer_id, compression_suffix
        );

        let relative_path = if self.config.partition_segments.is_empty() {
            file_name.clone()
        } else {
            format!("{}/{}", self.config.partition_segments.join("/"), file_name)
        };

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
    ) -> Result<Add, DeltaTableError> {
        let selection = StatsSelection {
            num_indexed_cols: self.num_indexed_cols,
            stats_columns: &self.stats_columns,
            selected_stats_columns: self.selected_stats_columns.as_deref(),
            stats_excluded_columns: &self.stats_excluded_columns,
        };
        create_add(
            &self.config.partition_values,
            path.to_string(),
            file_size,
            metadata,
            &selection,
            &self.repeated_null_counts,
            &self.float_bounds,
            &self.void_null_paths,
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

fn record_batch_without_partitions_projected(
    record_batch: &RecordBatch,
    file_schema: ArrowSchemaRef,
    data_indices: &[usize],
) -> Result<RecordBatch, DeltaTableError> {
    let projected = record_batch
        .project(data_indices)
        .map_err(|e| DeltaTableError::generic(format!("Failed to project record batch: {e}")))?;

    RecordBatch::try_new(file_schema, projected.columns().to_vec())
        .map_err(|e| DeltaTableError::generic(format!("Failed to build record batch: {e}")))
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

fn float32_array_has_non_canonical_nan(arr: &Float32Array) -> bool {
    if arr.null_count() == 0 {
        arr.values()
            .iter()
            .any(|&v| v.is_nan() && v.to_bits() != CANONICAL_F32_NAN_BITS)
    } else {
        (0..arr.len()).any(|i| {
            arr.is_valid(i) && {
                let v = arr.value(i);
                v.is_nan() && v.to_bits() != CANONICAL_F32_NAN_BITS
            }
        })
    }
}

fn float64_array_has_non_canonical_nan(arr: &Float64Array) -> bool {
    if arr.null_count() == 0 {
        arr.values()
            .iter()
            .any(|&v| v.is_nan() && v.to_bits() != CANONICAL_F64_NAN_BITS)
    } else {
        (0..arr.len()).any(|i| {
            arr.is_valid(i) && {
                let v = arr.value(i);
                v.is_nan() && v.to_bits() != CANONICAL_F64_NAN_BITS
            }
        })
    }
}

fn canonicalize_nan_in_array_data(data: &ArrayData) -> Result<Option<ArrayData>, DeltaTableError> {
    if data.is_empty() || !data_type_contains_float_anywhere(data.data_type()) {
        return Ok(None);
    }
    match data.data_type() {
        DataType::Float32 => {
            let arr = Float32Array::from(data.clone());
            if !float32_array_has_non_canonical_nan(&arr) {
                return Ok(None);
            }
            let canonical: Float32Array = arr.unary(canonicalize_nan_f32);
            Ok(Some(canonical.into_data()))
        }
        DataType::Float64 => {
            let arr = Float64Array::from(data.clone());
            if !float64_array_has_non_canonical_nan(&arr) {
                return Ok(None);
            }
            let canonical: Float64Array = arr.unary(canonicalize_nan_f64);
            Ok(Some(canonical.into_data()))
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
        DataType::Float32 => {
            let Some(arr) = array.as_any().downcast_ref::<Float32Array>() else {
                return Ok(None);
            };
            if !float32_array_has_non_canonical_nan(arr) {
                return Ok(None);
            }
            let canonical: Float32Array = arr.unary(canonicalize_nan_f32);
            Ok(Some(Arc::new(canonical) as ArrayRef))
        }
        DataType::Float64 => {
            let Some(arr) = array.as_any().downcast_ref::<Float64Array>() else {
                return Ok(None);
            };
            if !float64_array_has_non_canonical_nan(arr) {
                return Ok(None);
            }
            let canonical: Float64Array = arr.unary(canonicalize_nan_f64);
            Ok(Some(Arc::new(canonical) as ArrayRef))
        }
        _ => {
            let data = array.to_data();
            Ok(canonicalize_nan_in_array_data(&data)?.map(make_array))
        }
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

fn data_type_has_null_leaf(dt: &DataType) -> bool {
    match dt {
        DataType::Null => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_has_null_leaf(field.data_type())),
        _ => false,
    }
}

fn schema_has_null_type(schema: &ArrowSchema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| data_type_has_null_leaf(field.data_type()))
}

fn strip_null_type_from_field(
    field: &FieldRef,
    path: &mut Vec<String>,
    void_paths: &mut Vec<ColumnName>,
) -> Option<FieldRef> {
    match field.data_type() {
        DataType::Null => {
            void_paths.push(ColumnName::new(path.iter().cloned()));
            None
        }
        DataType::Struct(children) => {
            let mut kept = Vec::with_capacity(children.len());
            for child in children {
                path.push(child.name().clone());
                if let Some(stripped_child) = strip_null_type_from_field(child, path, void_paths) {
                    kept.push(stripped_child);
                }
                path.pop();
            }
            if kept.is_empty() {
                None
            } else {
                Some(Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(Fields::from(kept))),
                ))
            }
        }
        _ => Some(Arc::clone(field)),
    }
}

fn strip_null_type_from_schema(schema: &ArrowSchemaRef) -> (ArrowSchemaRef, Vec<ColumnName>) {
    if !schema_has_null_type(schema) {
        return (Arc::clone(schema), Vec::new());
    }
    let mut kept_fields = Vec::with_capacity(schema.fields().len());
    let mut void_paths = Vec::new();
    for field in schema.fields() {
        let mut path = vec![field.name().clone()];
        if let Some(stripped) = strip_null_type_from_field(field, &mut path, &mut void_paths) {
            kept_fields.push(stripped);
        }
    }
    (
        Arc::new(ArrowSchema::new_with_metadata(
            kept_fields,
            schema.metadata().clone(),
        )),
        void_paths,
    )
}

fn strip_null_type_from_array(
    field: &FieldRef,
    column: &ArrayRef,
    path: &mut Vec<String>,
    void_paths: &mut Vec<ColumnName>,
) -> DeltaResult<Option<(FieldRef, ArrayRef)>> {
    match field.data_type() {
        DataType::Null => {
            void_paths.push(ColumnName::new(path.iter().cloned()));
            Ok(None)
        }
        DataType::Struct(children) => {
            if !data_type_has_null_leaf(field.data_type()) {
                return Ok(Some((Arc::clone(field), Arc::clone(column))));
            }
            let struct_arr = column
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DeltaTableError::generic(format!(
                        "expected StructArray when stripping VOID fields at {}",
                        path.join(".")
                    ))
                })?;
            let mut kept_fields = Vec::with_capacity(children.len());
            let mut kept_cols = Vec::with_capacity(children.len());
            for (index, child) in children.iter().enumerate() {
                path.push(child.name().clone());
                let stripped =
                    strip_null_type_from_array(child, struct_arr.column(index), path, void_paths)?;
                path.pop();
                if let Some((kept_field, kept_col)) = stripped {
                    kept_fields.push(kept_field);
                    kept_cols.push(kept_col);
                }
            }
            if kept_fields.is_empty() {
                return Ok(None);
            }
            let new_struct = StructArray::try_new_with_length(
                Fields::from(kept_fields.clone()),
                kept_cols,
                struct_arr.nulls().cloned(),
                struct_arr.len(),
            )?;
            let updated_field = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(Fields::from(kept_fields))),
            );
            Ok(Some((updated_field, Arc::new(new_struct) as ArrayRef)))
        }
        _ => Ok(Some((Arc::clone(field), Arc::clone(column)))),
    }
}

fn strip_null_type_from_batch(batch: &RecordBatch) -> DeltaResult<(RecordBatch, Vec<ColumnName>)> {
    let schema = batch.schema();
    if !schema_has_null_type(&schema) {
        return Ok((batch.clone(), Vec::new()));
    }
    let mut kept_fields = Vec::with_capacity(schema.fields().len());
    let mut kept_cols = Vec::with_capacity(batch.num_columns());
    let mut void_paths = Vec::new();
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let mut path = vec![field.name().clone()];
        if let Some((kept_field, kept_col)) =
            strip_null_type_from_array(field, column, &mut path, &mut void_paths)?
        {
            kept_fields.push(kept_field);
            kept_cols.push(kept_col);
        }
    }
    let stripped_schema = Arc::new(ArrowSchema::new_with_metadata(
        kept_fields,
        schema.metadata().clone(),
    ));
    let stripped_batch = RecordBatch::try_new_with_options(
        stripped_schema,
        kept_cols,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?;
    Ok((stripped_batch, void_paths))
}

/// Create Arrow schema without partition columns
fn arrow_schema_without_partitions(
    arrow_schema: &ArrowSchemaRef,
    partition_columns: &[String],
) -> ArrowSchemaRef {
    Arc::new(ArrowSchema::new(
        arrow_schema
            .fields()
            .iter()
            .filter(|f| !partition_columns.contains(f.name()))
            .cloned()
            .collect::<Vec<_>>(),
    ))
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
    use super::{DeltaWriter, WriterConfig};
    use crate::deletion_vector::z85::z85_decode;
    use crate::spec::{DataSkippingNumIndexedCols, DeltaError as DeltaTableError};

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
}
