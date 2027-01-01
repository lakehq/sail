// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{FieldRef, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion_common::{DataFusionError, Result};
use object_store::buffered::BufWriter;
use object_store::path::Path as ObjectPath;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use sail_common_datafusion::schema_evolution::{
    StructFieldMatching, cast_array_with_schema_evolution_relaxed_tz,
};
use url::Url;

use crate::operations::write::arrow_parquet::{
    ArrowParquetWriter, ParquetObjectSink, parquet_upload_part_size,
};
use crate::operations::write::base_writer::DataFileWriter;
use crate::operations::write::config::WriterConfig;
use crate::operations::write::file_writer::location_generator::DefaultLocationGenerator;
use crate::operations::write::partition::{PartitionValues, split_record_batch_by_partition};
use crate::operations::write::variant_shredding::{
    VariantShreddingPlan, apply_variant_shredding_plan, build_variant_shredding_plan,
    unshred_shredded_variants_for_write,
};
use crate::procedure::stats::table::WriteTableStatsAccumulator;
use crate::spec::DataFile;
use crate::spec::schema::Schema as IcebergSchema;

/// Minimum memory size before proactively closing a sole active writer under soft-budget pressure.
const MIN_SOLE_WRITER_FLUSH_BYTES: usize = 16 * 1024 * 1024;
/// Minimum in-progress row-group buffer size before flushing a row group under memory pressure.
const MIN_ROW_GROUP_FLUSH_BYTES: usize = 1024 * 1024;

enum PartitionWriterState {
    Pending {
        batches: Vec<RecordBatch>,
        num_rows: usize,
        memory_bytes: usize,
    },
    Open {
        writer: Box<ArrowParquetWriter<ParquetObjectSink>>,
        file_path: String,
        variant_shredding_plan: Option<VariantShreddingPlan>,
    },
}

impl PartitionWriterState {
    fn memory_bytes(&self) -> usize {
        match self {
            Self::Pending { memory_bytes, .. } => *memory_bytes,
            Self::Open { writer, .. } => writer.memory_size(),
        }
    }

    fn in_progress_bytes(&self) -> usize {
        match self {
            Self::Pending { .. } => 0,
            Self::Open { writer, .. } => writer.in_progress_size(),
        }
    }

    async fn flush_row_group(&mut self) -> Result<(), String> {
        match self {
            Self::Pending { .. } => Ok(()),
            Self::Open { writer, .. } => writer.flush().await,
        }
    }

    fn estimated_file_size(&self) -> u64 {
        match self {
            Self::Pending { .. } => 0,
            Self::Open { writer, .. } => writer.estimated_size(),
        }
    }

    fn has_buffered_rows(&self) -> bool {
        match self {
            Self::Pending { num_rows, .. } => *num_rows > 0,
            Self::Open { writer, .. } => writer.estimated_size() > 0 || writer.memory_size() > 0,
        }
    }
}

struct PartitionWriter {
    partition_dir: String,
    state: PartitionWriterState,
    last_used: u64,
}

pub struct IcebergTableWriter {
    pub store: Arc<dyn object_store::ObjectStore>,
    pub config: WriterConfig,
    pub generator: DefaultLocationGenerator,
    pub data_url: Url,
    // Typed partition tuple -> writer.
    writers: HashMap<PartitionValues, PartitionWriter>,
    written: Vec<DataFile>,
    pub partition_spec_id: i32,
    memory_reservation: Option<MemoryReservation>,
    access_counter: u64,
    stats_accumulator: Option<WriteTableStatsAccumulator>,
}

impl IcebergTableWriter {
    pub fn new(
        store: Arc<dyn object_store::ObjectStore>,
        root: ObjectPath,
        config: WriterConfig,
        partition_spec_id: i32,
        data_url: Url,
    ) -> Self {
        Self {
            generator: DefaultLocationGenerator::new(root),
            store,
            config,
            data_url,
            writers: HashMap::new(),
            written: Vec::new(),
            partition_spec_id,
            memory_reservation: None,
            access_counter: 0,
            stats_accumulator: None,
        }
    }

    pub fn with_memory_reservation(mut self, reservation: MemoryReservation) -> Self {
        self.memory_reservation = Some(reservation);
        self
    }

    #[cfg(test)]
    pub(crate) fn open_writer_count(&self) -> usize {
        self.writers.len()
    }

    pub(crate) fn with_stats_accumulator(
        mut self,
        stats_accumulator: Option<WriteTableStatsAccumulator>,
    ) -> Self {
        self.stats_accumulator = stats_accumulator;
        self
    }

    pub async fn write(&mut self, batch: &RecordBatch) -> Result<(), String> {
        let spec = &self.config.partition_spec;
        let iceberg_schema = &self.config.iceberg_schema;
        let padded =
            Self::align_batch_with_table_schema(batch, &self.config.table_schema, iceberg_schema)
                .map_err(|e| e.to_string())?;
        let normalized = unshred_shredded_variants_for_write(&padded, &self.config.table_schema)?;
        let columns = normalized
            .columns()
            .iter()
            .zip(self.config.table_schema.fields())
            .map(|(column, field)| {
                cast_array_with_schema_evolution_relaxed_tz(
                    column,
                    field,
                    &Default::default(),
                    StructFieldMatching::Name,
                )
            })
            .collect::<Result<Vec<_>>>()
            .map_err(|e| e.to_string())?;
        let aligned = RecordBatch::try_new(self.config.table_schema.clone(), columns)
            .map_err(|e| e.to_string())?;
        if let Some(accumulator) = self.stats_accumulator.as_mut() {
            accumulator.update_batch(Some(&padded), &aligned);
        }
        let parts = split_record_batch_by_partition(&aligned, spec, iceberg_schema)?;
        for p in parts {
            self.write_aligned_batch(p.partition_values, p.partition_dir, p.record_batch)
                .await?;
        }

        Ok(())
    }

    async fn write_aligned_batch(
        &mut self,
        partition_values: PartitionValues,
        partition_dir: String,
        batch: RecordBatch,
    ) -> Result<(), String> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        // Extract the partition's active writer once per batch instead of removing/inserting
        // and cloning `partition_values` on every 1,000-row chunk.
        let mut state = self.writers.remove(&partition_values).map(|w| w.state);

        // In clustered mode, flush any previous partition writer before writing a new partition
        // so each writer task keeps at most one active Parquet file open.
        if self.config.clustered_by_partition && !self.writers.is_empty() {
            for (other_values, other_writer) in std::mem::take(&mut self.writers) {
                self.flush_partition(
                    other_writer.state,
                    &other_writer.partition_dir,
                    other_values,
                )
                .await?;
            }
        }

        let mut partition_values = Some(partition_values);

        // Check encoded size and memory pressure at a bounded row interval even for large input batches.
        for offset in (0..num_rows).step_by(1000) {
            let chunk_len = (num_rows - offset).min(1000);
            let has_more_chunks = offset + chunk_len < num_rows;
            let chunk = batch.slice(offset, chunk_len);

            let current_state = match state.take() {
                Some(existing) => existing,
                None => {
                    self.evict_lru_for_new_writer().await?;
                    self.new_partition_writer_state(&partition_dir)?
                }
            };
            let mut current_state = self
                .write_partition_state(current_state, chunk, &partition_dir)
                .await?;

            let should_close = if current_state.estimated_file_size()
                >= self.config.target_file_size_bytes
            {
                // Charge the final chunk when possible. If the pool is full, closing
                // this file already releases its buffers without evicting other writers.
                let _ = self.try_reserve_memory(current_state.memory_bytes());
                true
            } else {
                let mut should_flush_current = self
                    .enforce_memory_budget(current_state.memory_bytes())
                    .await?;
                if should_flush_current
                    && current_state.in_progress_bytes() >= MIN_ROW_GROUP_FLUSH_BYTES
                {
                    current_state.flush_row_group().await?;
                    should_flush_current = self.is_over_memory_budget(current_state.memory_bytes());
                }
                let active_bytes = current_state.memory_bytes();
                should_flush_current
                    && current_state.has_buffered_rows()
                    && (self.try_reserve_memory(active_bytes).is_err()
                        || active_bytes >= MIN_SOLE_WRITER_FLUSH_BYTES)
            };
            if should_close {
                let pv = if has_more_chunks {
                    partition_values.as_ref().cloned().unwrap_or_default()
                } else {
                    partition_values.take().unwrap_or_default()
                };
                self.flush_partition(current_state, &partition_dir, pv)
                    .await?;
                self.try_reserve_memory(0).map_err(|e| e.to_string())?;
            } else {
                state = Some(current_state);
            }
        }

        if let Some(state) = state {
            self.access_counter = self.access_counter.saturating_add(1);
            let pv = partition_values.unwrap_or_default();
            self.writers.insert(
                pv,
                PartitionWriter {
                    partition_dir,
                    state,
                    last_used: self.access_counter,
                },
            );
        }
        Ok(())
    }

    fn parked_writers_memory(&self) -> usize {
        self.writers
            .values()
            .fold(0usize, |acc, w| acc.saturating_add(w.state.memory_bytes()))
    }

    fn try_reserve_memory(&self, active_bytes: usize) -> Result<usize> {
        let total = self.parked_writers_memory().saturating_add(active_bytes);
        if let Some(reservation) = &self.memory_reservation {
            reservation.try_resize(total)?;
        }
        Ok(total)
    }

    fn is_over_memory_budget(&self, active_bytes: usize) -> bool {
        match self.try_reserve_memory(active_bytes) {
            Err(_) => true,
            Ok(total) => self
                .config
                .soft_memory_budget_bytes
                .is_some_and(|budget| total > budget),
        }
    }

    async fn evict_lru_for_new_writer(&mut self) -> Result<(), String> {
        let max_parked = self.config.max_open_writers.max(1).saturating_sub(1);
        while self.writers.len() > max_parked {
            let lru_key = self
                .writers
                .iter()
                .min_by_key(|(_, writer)| writer.last_used)
                .map(|(key, _)| key.clone());
            let Some(key) = lru_key else {
                break;
            };
            if let Some(writer) = self.writers.remove(&key) {
                self.flush_partition(writer.state, &writer.partition_dir, key)
                    .await?;
            }
        }
        Ok(())
    }

    /// Release memory from parked writers while total memory exceeds the pool or soft budget.
    /// First flushes the largest in-progress Parquet row group to reclaim column-encoder buffers
    /// without splitting files, then closes and evicts the largest parked writer if still over budget.
    /// Returns `true` if memory is still over budget after all parked writers have been flushed.
    async fn enforce_memory_budget(&mut self, active_bytes: usize) -> Result<bool, String> {
        while self.is_over_memory_budget(active_bytes) {
            let largest_rg_key = self
                .writers
                .iter()
                .filter(|(_, writer)| writer.state.in_progress_bytes() >= MIN_ROW_GROUP_FLUSH_BYTES)
                .max_by_key(|(_, writer)| writer.state.in_progress_bytes())
                .map(|(key, _)| key.clone());
            if let Some(key) = largest_rg_key
                && let Some(writer) = self.writers.get_mut(&key)
            {
                let before = writer.state.memory_bytes();
                writer.state.flush_row_group().await?;
                if writer.state.memory_bytes() < before {
                    continue;
                }
            }

            let largest_key = self
                .writers
                .iter()
                .max_by(|(_, left), (_, right)| {
                    left.state
                        .memory_bytes()
                        .cmp(&right.state.memory_bytes())
                        .then_with(|| right.last_used.cmp(&left.last_used))
                })
                .map(|(key, _)| key.clone());
            let Some(key) = largest_key else {
                return Ok(true);
            };
            if let Some(writer) = self.writers.remove(&key) {
                self.flush_partition(writer.state, &writer.partition_dir, key)
                    .await?;
            }
        }
        Ok(false)
    }

    fn new_partition_writer_state(
        &mut self,
        partition_dir: &str,
    ) -> Result<PartitionWriterState, String> {
        if self.config.variant_shredding.enabled {
            Ok(PartitionWriterState::Pending {
                batches: Vec::new(),
                num_rows: 0,
                memory_bytes: 0,
            })
        } else {
            let (writer, file_path) =
                self.new_arrow_writer(self.config.table_schema.clone(), partition_dir)?;
            Ok(PartitionWriterState::Open {
                writer: Box::new(writer),
                file_path,
                variant_shredding_plan: None,
            })
        }
    }

    async fn write_partition_state(
        &mut self,
        state: PartitionWriterState,
        batch: RecordBatch,
        partition_dir: &str,
    ) -> Result<PartitionWriterState, String> {
        match state {
            PartitionWriterState::Pending {
                mut batches,
                mut num_rows,
                mut memory_bytes,
            } => {
                num_rows += batch.num_rows();
                memory_bytes = memory_bytes.saturating_add(batch.get_array_memory_size());
                batches.push(batch);
                if num_rows >= self.config.variant_shredding.inference_buffer_size.max(1) {
                    self.open_and_write_pending_batches(batches, partition_dir)
                        .await
                } else {
                    Ok(PartitionWriterState::Pending {
                        batches,
                        num_rows,
                        memory_bytes,
                    })
                }
            }
            PartitionWriterState::Open {
                mut writer,
                file_path,
                variant_shredding_plan,
            } => {
                let batch = if let Some(plan) = variant_shredding_plan.as_ref() {
                    apply_variant_shredding_plan(&batch, plan)?
                } else {
                    batch
                };
                writer.write_batch(&batch).await?;
                Ok(PartitionWriterState::Open {
                    writer,
                    file_path,
                    variant_shredding_plan,
                })
            }
        }
    }

    async fn open_and_write_pending_batches(
        &mut self,
        batches: Vec<RecordBatch>,
        partition_dir: &str,
    ) -> Result<PartitionWriterState, String> {
        let plan = build_variant_shredding_plan(
            &self.config.table_schema,
            &batches,
            self.config.variant_shredding.inference_buffer_size,
            self.config.variant_shredding.inference_node_budget,
        )?;
        let plan = (!plan.is_noop()).then_some(plan);
        let physical_batches = batches
            .into_iter()
            .map(|batch| {
                if let Some(plan) = plan.as_ref() {
                    apply_variant_shredding_plan(&batch, plan)
                } else {
                    Ok(batch)
                }
            })
            .collect::<std::result::Result<Vec<_>, String>>()?;

        let schema = physical_batches
            .first()
            .map(|batch| batch.schema())
            .unwrap_or_else(|| self.config.table_schema.clone());
        let (mut writer, file_path) = self.new_arrow_writer(schema, partition_dir)?;
        for batch in physical_batches {
            writer.write_batch(&batch).await?;
        }
        Ok(PartitionWriterState::Open {
            writer: Box::new(writer),
            file_path,
            variant_shredding_plan: plan,
        })
    }

    fn new_arrow_writer(
        &mut self,
        schema: SchemaRef,
        partition_dir: &str,
    ) -> Result<(ArrowParquetWriter<ParquetObjectSink>, String), String> {
        for (i, f) in schema.fields().iter().enumerate() {
            log::trace!(
                "iceberg.table_writer.writer_schema: field[{}]='{}' type={:?} field_id_meta={:?}",
                i,
                f.name(),
                f.data_type(),
                f.metadata().get(PARQUET_FIELD_ID_META_KEY)
            );
        }
        let (relative, path) = self.generator.next_data_path(Some(partition_dir))?;
        let file_path = self
            .data_url
            .join(&format!("./{relative}"))
            .map_err(|error| error.to_string())?
            .to_string();
        let sink_buffered_bytes = Arc::new(AtomicUsize::new(0));
        let part_size = parquet_upload_part_size(self.config.target_file_size_bytes);
        let output = ParquetObjectSink::new(
            BufWriter::with_capacity(Arc::clone(&self.store), path, part_size),
            Arc::clone(&sink_buffered_bytes),
        );
        let writer = ArrowParquetWriter::try_new_with_sink_memory(
            schema.as_ref(),
            self.config.writer_properties.clone(),
            output,
            Some(sink_buffered_bytes),
        )?;
        Ok((writer, file_path))
    }

    async fn finish_partition_state(
        &mut self,
        state: PartitionWriterState,
        partition_dir: &str,
    ) -> Result<(ArrowParquetWriter<ParquetObjectSink>, String), String> {
        match state {
            PartitionWriterState::Pending { batches, .. } => {
                let PartitionWriterState::Open {
                    writer, file_path, ..
                } = self
                    .open_and_write_pending_batches(batches, partition_dir)
                    .await?
                else {
                    return Err("failed to open pending Iceberg partition writer".to_string());
                };
                Ok((*writer, file_path))
            }
            PartitionWriterState::Open {
                writer, file_path, ..
            } => Ok((*writer, file_path)),
        }
    }

    async fn flush_partition(
        &mut self,
        state: PartitionWriterState,
        partition_dir: &str,
        partition_values: PartitionValues,
    ) -> Result<(), String> {
        let (writer, file_path) = self.finish_partition_state(state, partition_dir).await?;
        let (_, meta) = writer.close().await?;
        let mut df = DataFileWriter::new(self.partition_spec_id, file_path, partition_values.0)
            .finish_with_schema(
                meta,
                self.config.iceberg_schema.as_ref(),
                &self.config.metrics,
            )?
            .data_file;
        df.sort_order_id = self.config.sort_order_id;
        self.written.push(df);
        Ok(())
    }

    pub async fn close(self) -> Result<Vec<DataFile>, String> {
        let (files, _) = self.close_with_stats().await?;
        Ok(files)
    }

    pub(crate) async fn close_with_stats(
        mut self,
    ) -> Result<(Vec<DataFile>, Vec<(i32, Option<Vec<u8>>)>), String> {
        // FIXME: Retain ownership of uploaded files across partial close failures and task cancellation.
        // Cleanup must wait for the job outcome so retries can safely reuse successful task output.
        for (partition_values, writer) in std::mem::take(&mut self.writers) {
            // The iterator still owns every other writer while this upload is pending.
            let bytes = writer.state.memory_bytes();
            self.flush_partition(writer.state, &writer.partition_dir, partition_values)
                .await?;
            if let Some(reservation) = &self.memory_reservation {
                reservation.shrink(bytes.min(reservation.size()));
            }
        }
        let stats = self
            .stats_accumulator
            .take()
            .map(WriteTableStatsAccumulator::finish)
            .unwrap_or_default();
        Ok((self.written, stats))
    }

    fn align_batch_with_table_schema(
        batch: &RecordBatch,
        table_schema: &SchemaRef,
        iceberg_schema: &IcebergSchema,
    ) -> Result<RecordBatch, DataFusionError> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(table_schema.fields().len());
        let mut schema_fields: Vec<FieldRef> = Vec::with_capacity(table_schema.fields().len());

        for field in table_schema.fields() {
            match batch.schema().index_of(field.name()) {
                Ok(idx) => {
                    columns.push(batch.column(idx).clone());
                    schema_fields.push(Arc::new(batch.schema().field(idx).clone()));
                }
                Err(_) => {
                    let array =
                        Self::build_missing_column_array(field, iceberg_schema, batch.num_rows())?;
                    schema_fields.push(Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(array.data_type().clone()),
                    ));
                    columns.push(array);
                }
            }
        }

        let aligned_schema = Arc::new(Schema::new(schema_fields));
        Ok(RecordBatch::try_new(aligned_schema, columns)?)
    }

    fn build_missing_column_array(
        field: &FieldRef,
        iceberg_schema: &IcebergSchema,
        num_rows: usize,
    ) -> Result<ArrayRef, DataFusionError> {
        let iceberg_field = iceberg_schema.field_by_name(field.name()).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Column '{}' missing from Iceberg schema during alignment",
                field.name()
            ))
        })?;

        crate::schema_defaults::missing_write_value(iceberg_field.as_ref(), num_rows)
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::file::properties::WriterProperties;
    use url::Url;

    use super::*;
    use crate::operations::write::config::DEFAULT_MAX_OPEN_WRITERS;
    use crate::operations::write::metrics::MetricsConfig;
    use crate::spec::partition::{UnboundPartitionField, UnboundPartitionSpec};
    use crate::spec::{NestedField, PrimitiveType, SortOrder, Transform, Type};

    fn wide_partitioned_test_setup(
        num_payload_cols: usize,
        max_open_writers: usize,
        clustered_by_partition: bool,
        soft_memory_budget_bytes: Option<usize>,
    ) -> (Arc<Schema>, WriterConfig) {
        let mut arrow_fields =
            vec![
                Field::new("p", DataType::Int32, false).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                )])),
            ];
        let mut iceberg_fields = vec![Arc::new(NestedField::required(
            1,
            "p",
            Type::Primitive(PrimitiveType::Int),
        ))];
        for i in 0..num_payload_cols {
            let id = (i + 2) as i32;
            let name = format!("c{i}");
            arrow_fields.push(Field::new(&name, DataType::Utf8, false).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
            ));
            iceberg_fields.push(Arc::new(NestedField::required(
                id,
                name,
                Type::Primitive(PrimitiveType::String),
            )));
        }
        let arrow_schema = Arc::new(Schema::new(arrow_fields));
        let iceberg_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(iceberg_fields)
                .build()
                .expect("iceberg schema"),
        );
        let partition_spec = UnboundPartitionSpec {
            spec_id: Some(0),
            fields: vec![UnboundPartitionField {
                field_id: Some(1000),
                source_id: 1,
                name: "p".to_string(),
                transform: Transform::Identity,
            }],
        };
        let metrics = MetricsConfig::from_properties(
            &iceberg_schema,
            &SortOrder::unsorted_order(),
            &HashMap::new(),
        )
        .expect("metrics config");
        let config = WriterConfig {
            table_schema: Arc::clone(&arrow_schema),
            writer_properties: WriterProperties::builder().build(),
            target_file_size_bytes: 512 * 1024 * 1024,
            sort_order_id: None,
            iceberg_schema,
            partition_spec,
            variant_shredding: Default::default(),
            metrics,
            max_open_writers,
            clustered_by_partition,
            soft_memory_budget_bytes,
        };
        (arrow_schema, config)
    }

    fn make_partition_batch(
        schema: &Arc<Schema>,
        partition: i32,
        rows: usize,
        payload_len: usize,
    ) -> RecordBatch {
        let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![partition; rows]))];
        let payload = "x".repeat(payload_len);
        for _ in 1..schema.fields().len() {
            columns.push(Arc::new(StringArray::from(vec![payload.as_str(); rows])));
        }
        RecordBatch::try_new(Arc::clone(schema), columns).expect("record batch")
    }

    #[tokio::test]
    async fn clustered_mode_flushes_previous_partition_keeping_one_open_writer() {
        let (schema, config) = wide_partitioned_test_setup(4, DEFAULT_MAX_OPEN_WRITERS, true, None);
        let store = Arc::new(InMemory::new());
        let data_url = Url::parse("memory:///table/data/").expect("url");
        let mut writer =
            IcebergTableWriter::new(store, ObjectPath::from("table/data"), config, 0, data_url);

        for part in 0..5 {
            let batch = make_partition_batch(&schema, part, 100, 16);
            writer.write(&batch).await.expect("write");
            assert_eq!(writer.open_writer_count(), 1);
            assert_eq!(writer.written.len(), part as usize);
        }
        let files = writer.close().await.expect("close");
        assert_eq!(files.len(), 5);
        assert_eq!(files.iter().map(|f| f.record_count).sum::<u64>(), 500);
    }

    #[tokio::test]
    async fn max_open_writers_evicts_lru_partition_writer() {
        let (schema, config) = wide_partitioned_test_setup(2, 2, false, None);
        let store = Arc::new(InMemory::new());
        let data_url = Url::parse("memory:///table/data/").expect("url");
        let mut writer =
            IcebergTableWriter::new(store, ObjectPath::from("table/data"), config, 0, data_url);

        for part in [0, 1, 0, 2, 3, 4] {
            let batch = make_partition_batch(&schema, part, 50, 16);
            writer.write(&batch).await.expect("write");
            assert!(
                writer.open_writer_count() <= 2,
                "open writers exceeded max_open_writers: {}",
                writer.open_writer_count()
            );
        }
        assert!(writer.written.len() >= 3);
        let files = writer.close().await.expect("close");
        assert_eq!(files.iter().map(|f| f.record_count).sum::<u64>(), 300);
    }

    #[tokio::test]
    async fn close_releases_only_completed_partition_writers() {
        use crate::io::test_store::{PutFault, TestStore};

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(32 * 1024 * 1024));
        let (schema, config) = wide_partitioned_test_setup(2, 3, false, None);
        let mut store = TestStore::new(Arc::new(InMemory::new()));
        store.fault = Some((".parquet".into(), PutFault::Pause));
        let store = Arc::new(store);
        let data_url = Url::parse("memory:///table/data/").expect("url");
        let mut writer = IcebergTableWriter::new(
            store.clone(),
            ObjectPath::from("table/data"),
            config,
            0,
            data_url,
        )
        .with_memory_reservation(MemoryConsumer::new("iceberg-close").register(&pool));
        for part in 0..3 {
            let batch = make_partition_batch(&schema, part, 50, 16);
            writer.write(&batch).await.expect("write");
        }
        let per_writer = writer.parked_writers_memory() / 3;
        assert!(per_writer > 0);
        let mut close = Box::pin(writer.close());
        for remaining in (1..=3).rev() {
            assert!(futures::poll!(&mut close).is_pending());
            assert_eq!(pool.reserved(), per_writer * remaining);
            store.resume.notify_one();
        }
        assert_eq!(close.await.expect("close").len(), 3);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn memory_reservation_flushes_largest_writer_and_frees_on_close() {
        // Tight memory pool forces proactive flushing of the largest open writers before close().
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(512 * 1024));
        let reservation = MemoryConsumer::new("iceberg-test-writer").register(&pool);
        let (schema, config) = wide_partitioned_test_setup(20, 32, false, None);
        let store = Arc::new(InMemory::new());
        let data_url = Url::parse("memory:///table/data/").expect("url");
        let mut writer =
            IcebergTableWriter::new(store, ObjectPath::from("table/data"), config, 0, data_url)
                .with_memory_reservation(reservation);

        for part in 0..8 {
            // Make payload unique enough per row so dictionary/page buffers grow noticeably.
            let rows = 400;
            let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![part; rows]))];
            for col_idx in 0..20 {
                let values: Vec<String> = (0..rows)
                    .map(|r| format!("p{part}-c{col_idx}-r{r}-{}", "a".repeat(48)))
                    .collect();
                columns.push(Arc::new(StringArray::from(values)));
            }
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).expect("batch");
            writer.write(&batch).await.expect("write under tight pool");
            assert_eq!(pool.reserved(), writer.parked_writers_memory());
            assert!(pool.reserved() <= 512 * 1024);
        }
        assert!(
            !writer.written.is_empty(),
            "expected memory pressure to flush at least one writer before close"
        );
        let files = writer.close().await.expect("close");
        assert_eq!(files.iter().map(|f| f.record_count).sum::<u64>(), 3200);
        assert_eq!(
            pool.reserved(),
            0,
            "all writer memory must be freed on close"
        );
    }

    #[tokio::test]
    async fn soft_budget_flushes_row_group_without_splitting_single_file() {
        // Soft budget of 2 MiB is exceeded by in-progress 20-column row group buffers,
        // so IcebergTableWriter flushes a row group to reclaim encoder memory without
        // prematurely closing/splitting the single partition file.
        let (schema, config) =
            wide_partitioned_test_setup(20, DEFAULT_MAX_OPEN_WRITERS, false, Some(2 * 1024 * 1024));
        let store = Arc::new(InMemory::new());
        let data_url = Url::parse("memory:///table/data/").expect("url");
        let mut writer =
            IcebergTableWriter::new(store, ObjectPath::from("table/data"), config, 0, data_url);

        for chunk_idx in 0..4 {
            let rows = 1000;
            let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![0; rows]))];
            for col_idx in 0..20 {
                let values: Vec<String> = (0..rows)
                    .map(|r| format!("b{chunk_idx}-c{col_idx}-r{r}-{}", "z".repeat(48)))
                    .collect();
                columns.push(Arc::new(StringArray::from(values)));
            }
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).expect("batch");
            writer.write(&batch).await.expect("write");
        }
        assert!(
            writer.written.is_empty(),
            "row-group flushing should avoid splitting a small single-partition file"
        );
        let files = writer.close().await.expect("close");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].record_count, 4000);
    }
}
