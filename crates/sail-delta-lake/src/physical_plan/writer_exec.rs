// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/operations/write/execution.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, BooleanBuilder, Int32Array, Int64Array, PrimitiveArray,
    UInt64Array,
};
use datafusion::arrow::compute::{SortOptions, filter_record_batch};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, OrderingRequirements, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use futures::stream::{StreamExt, once};
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
use sail_common_datafusion::array::record_batch::cast_array_recursively;
use sail_common_datafusion::catalog::{LakehouseExecutionContext, LakehouseOperation};
use sail_common_datafusion::datasource::{
    MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN, PhysicalSinkMode, RowLevelOperationType,
};
use url::Url;

use crate::conversion::DeltaTypeConverter;
use crate::delta_log::{StorageConfig, get_object_store_from_context};
use crate::physical_plan::writer_options::DeltaWriterExecOptions;
use crate::physical_plan::{
    DeltaWriteContext, ExecCommitMeta, delta_action_schema, encode_actions,
};
use crate::schema::{
    adapt_array_to_physical_field, column_mapping_metadata_only, column_mapping_mode,
    without_column_mapping_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    Action, ColumnMappingMode, DataSkippingNumIndexedCols, DeltaError, DeltaOperation, Metadata,
    Protocol, StructType, TableFeature, TableProperties, physical_data_skipping_columns,
};
use crate::table::{
    DeltaSnapshot, catalog_managed_commit_context, create_logstore_with_object_store,
};
use crate::transaction::OperationMetrics;
use crate::writer::variant_shredding::{VariantShreddingConfig, variant_top_level_columns};
use crate::writer::{DeltaWriter, WriterConfig};

/// Counts internal row intent tags before they are stripped from writer input.
///
/// These counters are derived from Sail metadata columns only. The metadata is
/// removed before data batches are validated against the persisted table schema.
#[derive(Debug, Default, Clone, Copy)]
struct MergeRowMetrics {
    copied: u64,
    inserted: u64,
    updated: u64,
    deleted: u64,
    noop: u64,
    source_metric: u64,
    matched_updated: u64,
    not_matched_by_source_updated: u64,
    matched_deleted: u64,
    not_matched_by_source_deleted: u64,
    saw_detailed_merge_op: bool,
    uses_source_metric: bool,
    uses_operation: bool,
}

enum SourceMetricColumn<'a> {
    UInt64(&'a UInt64Array),
    Int64(&'a Int64Array),
    None,
}

impl<'a> SourceMetricColumn<'a> {
    fn try_from_batch(batch: &'a RecordBatch) -> Result<Self> {
        let Some((index, _)) = batch.schema().column_with_name(MERGE_SOURCE_METRIC_COLUMN) else {
            return Ok(Self::None);
        };
        let column = batch.column(index);
        match column.data_type() {
            DataType::UInt64 => {
                let values = column
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "failed to downcast {MERGE_SOURCE_METRIC_COLUMN} as UInt64"
                        ))
                    })?;
                Ok(Self::UInt64(values))
            }
            DataType::Int64 => {
                let values = column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "failed to downcast {MERGE_SOURCE_METRIC_COLUMN} as Int64"
                        ))
                    })?;
                Ok(Self::Int64(values))
            }
            other => Err(DataFusionError::Plan(format!(
                "MERGE source metric column {MERGE_SOURCE_METRIC_COLUMN} must be UInt64 or Int64, got {other:?}"
            ))),
        }
    }

    fn value(&self, row: usize) -> Result<Option<u64>> {
        match self {
            Self::UInt64(values) => Ok(values.is_valid(row).then(|| values.value(row))),
            Self::Int64(values) => {
                if !values.is_valid(row) {
                    return Ok(None);
                }
                let value = values.value(row);
                let value = u64::try_from(value).map_err(|_| {
                    DataFusionError::Plan(format!(
                        "MERGE source metric column {MERGE_SOURCE_METRIC_COLUMN} must be non-negative, got {value}"
                    ))
                })?;
                Ok(Some(value))
            }
            Self::None => Ok(None),
        }
    }
}

impl MergeRowMetrics {
    fn try_new(schema: &Schema) -> Result<Self> {
        // An operation-tagged stream carries exact metrics even when it emits no batches.
        let uses_operation = match schema.column_with_name(OPERATION_COLUMN) {
            Some((_, field)) => match field.data_type() {
                DataType::Int32 | DataType::Int64 => true,
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "row-level operation column {OPERATION_COLUMN} must be Int32 or Int64, got {other:?}"
                    )));
                }
            },
            None => false,
        };
        Ok(Self {
            uses_operation,
            ..Default::default()
        })
    }

    fn add_operation_value(&mut self, value: i64, source_metric_count: Option<u64>) {
        match value {
            v if v == i64::from(RowLevelOperationType::Copy.as_i32()) => {
                self.copied = self.copied.saturating_add(1)
            }
            v if v == i64::from(RowLevelOperationType::Insert.as_i32()) => {
                self.inserted = self.inserted.saturating_add(1)
            }
            v if v == i64::from(RowLevelOperationType::Update.as_i32()) => {
                self.updated = self.updated.saturating_add(1)
            }
            v if v == i64::from(RowLevelOperationType::Delete.as_i32()) => {
                self.deleted = self.deleted.saturating_add(1)
            }
            v if v == i64::from(RowLevelOperationType::Noop.as_i32()) => {
                self.saw_detailed_merge_op = true;
                self.noop = self.noop.saturating_add(1)
            }
            v if v == i64::from(RowLevelOperationType::MatchedUpdate.as_i32()) => {
                self.saw_detailed_merge_op = true;
                self.updated = self.updated.saturating_add(1);
                self.matched_updated = self.matched_updated.saturating_add(1);
            }
            v if v == i64::from(RowLevelOperationType::NotMatchedBySourceUpdate.as_i32()) => {
                self.saw_detailed_merge_op = true;
                self.updated = self.updated.saturating_add(1);
                self.not_matched_by_source_updated =
                    self.not_matched_by_source_updated.saturating_add(1);
            }
            v if v == i64::from(RowLevelOperationType::MatchedDelete.as_i32()) => {
                self.saw_detailed_merge_op = true;
                self.deleted = self.deleted.saturating_add(1);
                self.matched_deleted = self.matched_deleted.saturating_add(1);
            }
            v if v == i64::from(RowLevelOperationType::NotMatchedBySourceDelete.as_i32()) => {
                self.saw_detailed_merge_op = true;
                self.deleted = self.deleted.saturating_add(1);
                self.not_matched_by_source_deleted =
                    self.not_matched_by_source_deleted.saturating_add(1);
            }
            v if v == i64::from(RowLevelOperationType::SourceMetric.as_i32()) => {
                self.source_metric = self
                    .source_metric
                    .saturating_add(source_metric_count.unwrap_or(1));
            }
            _ => {}
        }
    }

    fn source_rows(self) -> u64 {
        if self.uses_source_metric {
            return self.source_metric;
        }
        if self.source_metric > 0 {
            return self.source_metric;
        }
        let detailed_source_rows = self
            .inserted
            .saturating_add(self.matched_updated)
            .saturating_add(self.matched_deleted)
            .saturating_add(self.noop);
        if self.saw_detailed_merge_op {
            detailed_source_rows
        } else {
            self.inserted
                .saturating_add(self.updated)
                .saturating_add(self.deleted)
                .saturating_add(self.noop)
        }
    }

    fn accumulate_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.uses_source_metric |= batch
            .schema()
            .column_with_name(MERGE_SOURCE_METRIC_COLUMN)
            .is_some();
        let source_metric_column = SourceMetricColumn::try_from_batch(batch)?;
        let Some((index, _)) = batch.schema().column_with_name(OPERATION_COLUMN) else {
            return Ok(());
        };
        self.uses_operation = true;
        let column = batch.column(index);
        match column.data_type() {
            DataType::Int32 => {
                let values = column
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "failed to downcast {OPERATION_COLUMN} as Int32"
                        ))
                    })?;
                for row in 0..values.len() {
                    if values.is_valid(row) {
                        self.add_operation_value(
                            i64::from(values.value(row)),
                            source_metric_column.value(row)?,
                        );
                    }
                }
            }
            DataType::Int64 => {
                let values = column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "failed to downcast {OPERATION_COLUMN} as Int64"
                        ))
                    })?;
                for row in 0..values.len() {
                    if values.is_valid(row) {
                        self.add_operation_value(
                            values.value(row),
                            source_metric_column.value(row)?,
                        );
                    }
                }
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "row-level operation column {OPERATION_COLUMN} must be Int32 or Int64, got {other:?}"
                )));
            }
        }
        Ok(())
    }
}

/// Physical execution node for Delta Lake writing operations
#[derive(Debug)]
pub struct DeltaWriterExec {
    input: Arc<dyn ExecutionPlan>,
    input_ordering: Option<LexOrdering>,
    table_url: Url,
    options: DeltaWriterExecOptions,
    metadata_configuration: HashMap<String, String>,
    partition_columns: Vec<String>,
    sink_mode: PhysicalSinkMode,
    table_exists: bool,
    sink_schema: SchemaRef,
    write_context: DeltaWriteContext,
    lakehouse_table: Option<LakehouseExecutionContext>,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
}

fn matching_nested_types(source: &DataType, target: &DataType) -> bool {
    matches!(
        (source, target),
        (DataType::Struct(_), DataType::Struct(_))
            | (DataType::List(_), DataType::List(_))
            | (DataType::LargeList(_), DataType::LargeList(_))
            | (DataType::FixedSizeList(_, _), DataType::FixedSizeList(_, _))
            | (DataType::Map(_, _), DataType::Map(_, _))
    )
}

fn validate_cast_safety_recursively(
    source: &DataType,
    target: &DataType,
    path: &str,
) -> Result<()> {
    if source == target {
        return Ok(());
    }

    match (source, target) {
        (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
            for target_field in target_fields {
                if let Some(source_field) = source_fields
                    .iter()
                    .find(|field| field.name() == target_field.name())
                {
                    validate_cast_safety_recursively(
                        source_field.data_type(),
                        target_field.data_type(),
                        &format!("{path}.{}", target_field.name()),
                    )?;
                }
            }
            Ok(())
        }
        (DataType::List(source), DataType::List(target))
        | (DataType::LargeList(source), DataType::LargeList(target)) => {
            validate_cast_safety_recursively(
                source.data_type(),
                target.data_type(),
                &format!("{path}[]"),
            )
        }
        (
            DataType::FixedSizeList(source, source_len),
            DataType::FixedSizeList(target, target_len),
        ) if source_len == target_len => validate_cast_safety_recursively(
            source.data_type(),
            target.data_type(),
            &format!("{path}[]"),
        ),
        (DataType::Map(source, _), DataType::Map(target, _)) => validate_cast_safety_recursively(
            source.data_type(),
            target.data_type(),
            &format!("{path}{{}}"),
        ),
        _ => DeltaTypeConverter::validate_cast_safety(source, target, path),
    }
}

impl DeltaWriterExec {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        options: DeltaWriterExecOptions,
        metadata_configuration: HashMap<String, String>,
        partition_columns: Vec<String>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        sink_schema: SchemaRef,
        write_context: DeltaWriteContext,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<Self> {
        let schema = delta_action_schema()?;
        let output_partitions = input.output_partitioning().partition_count().max(1);
        let cache = Self::compute_properties(schema, output_partitions);
        let input_ordering = input.output_ordering().cloned();
        Ok(Self {
            input,
            input_ordering,
            table_url,
            options,
            metadata_configuration,
            partition_columns,
            sink_mode,
            table_exists,
            sink_schema,
            write_context,
            lakehouse_table,
            metrics: ExecutionPlanMetricsSet::new(),
            cache,
        })
    }

    fn compute_properties(schema: SchemaRef, output_partitions: usize) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(output_partitions.max(1)),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn options(&self) -> &DeltaWriterExecOptions {
        &self.options
    }

    pub fn metadata_configuration(&self) -> &HashMap<String, String> {
        &self.metadata_configuration
    }

    pub fn partition_columns(&self) -> &[String] {
        &self.partition_columns
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn sink_schema(&self) -> &SchemaRef {
        &self.sink_schema
    }

    pub fn sink_mode(&self) -> &PhysicalSinkMode {
        &self.sink_mode
    }

    pub fn table_exists(&self) -> bool {
        self.table_exists
    }

    pub fn write_context(&self) -> &DeltaWriteContext {
        &self.write_context
    }

    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(LakehouseExecutionContext::catalog_table)
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.lakehouse_table.as_ref()
    }

    fn effective_protocol_and_metadata(
        write_context: &DeltaWriteContext,
    ) -> (Option<&Protocol>, Option<&Metadata>) {
        let protocol = write_context
            .schema_actions
            .iter()
            .rev()
            .chain(write_context.initial_actions.iter().rev())
            .find_map(|action| match action {
                Action::Protocol(protocol) => Some(protocol),
                _ => None,
            })
            .or_else(|| {
                write_context
                    .commit_context
                    .base_snapshot
                    .as_ref()
                    .map(|snapshot| &snapshot.protocol)
            });

        let metadata = write_context
            .schema_actions
            .iter()
            .rev()
            .chain(write_context.initial_actions.iter().rev())
            .find_map(|action| match action {
                Action::Metadata(metadata) => Some(metadata),
                _ => None,
            })
            .or_else(|| {
                write_context
                    .commit_context
                    .base_snapshot
                    .as_ref()
                    .map(|snapshot| &snapshot.metadata)
            });

        (protocol, metadata)
    }

    fn protocol_supports_variant_shredding(protocol: &Protocol) -> bool {
        protocol.min_reader_version() >= 3
            && protocol.min_writer_version() >= 7
            && protocol
                .reader_features()
                .unwrap_or(&[])
                .iter()
                .any(TableFeature::is_variant_shredding_feature)
            && protocol
                .writer_features()
                .unwrap_or(&[])
                .iter()
                .any(TableFeature::is_variant_shredding_feature)
    }

    fn variant_shredding_config(
        write_context: &DeltaWriteContext,
        has_top_level_variant_columns: bool,
    ) -> Result<VariantShreddingConfig> {
        if !has_top_level_variant_columns {
            return Ok(VariantShreddingConfig::default());
        }

        let (protocol, metadata) = Self::effective_protocol_and_metadata(write_context);
        let Some(metadata) = metadata else {
            return Ok(VariantShreddingConfig::default());
        };
        let table_properties = TableProperties::from(metadata.configuration().iter());
        if !table_properties.enable_variant_shredding() {
            return Ok(VariantShreddingConfig::default());
        }

        let Some(protocol) = protocol else {
            return Err(DataFusionError::Plan(
                "Delta variant shredding write requires table protocol".to_string(),
            ));
        };
        if !Self::protocol_supports_variant_shredding(protocol) {
            return Err(DataFusionError::Plan(
                "Delta variant shredding write requires the variantShredding reader and writer table features".to_string(),
            ));
        }

        Ok(VariantShreddingConfig {
            enabled: true,
            ..Default::default()
        })
    }

    /// When a non-staged catalog create precondition (`AfterCatalogLakeSource`, e.g. legacy
    /// Unity Catalog) writes version 0 of a column-mapped table between planning and execution,
    /// its randomly assigned physical column names and IDs differ from those planned in
    /// `write_context`. Adopt the existing version 0 column mapping before writing Parquet files
    /// so written data files and commit bootstrap metadata match version 0 exactly.
    async fn adopt_existing_create_bootstrap_column_mapping(
        table_url: &Url,
        object_store: Arc<dyn ObjectStore>,
        partition_columns: &[String],
        write_context: &mut DeltaWriteContext,
    ) -> Result<()> {
        let log_store =
            create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let latest_version = match log_store.get_latest_version(-1).await {
            Ok(version) => version,
            Err(DeltaError::MissingVersion) => return Ok(()),
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        };
        if latest_version != 0 {
            return Ok(());
        }
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig {
                require_files: false,
                ..Default::default()
            },
            Some(0),
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let existing_metadata = snapshot.metadata();
        let existing_mode = column_mapping_mode(existing_metadata.configuration());
        if existing_mode != write_context.effective_column_mapping_mode
            || existing_metadata.partition_columns().as_slice() != partition_columns
        {
            return Ok(());
        }
        let Some(planned_metadata) =
            write_context
                .initial_actions
                .iter()
                .find_map(|action| match action {
                    Action::Metadata(metadata) => Some(metadata),
                    _ => None,
                })
        else {
            return Ok(());
        };
        let existing_schema = existing_metadata
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let planned_schema = planned_metadata
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let logical_structure = |schema: &StructType| -> Result<serde_json::Value> {
            serde_json::to_value(without_column_mapping_metadata(
                &column_mapping_metadata_only(schema),
            ))
            .map_err(|e| DataFusionError::External(Box::new(e)))
        };
        if logical_structure(&existing_schema)? != logical_structure(&planned_schema)? {
            return Ok(());
        }

        let resolved_partitions = partition_columns
            .iter()
            .map(|logical_name| {
                let field = existing_schema.field(logical_name).ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Partition column '{logical_name}' not found in logical schema"
                    ))
                })?;
                Ok(field.physical_name(existing_mode).to_string())
            })
            .collect::<Result<Vec<_>>>()?;
        let existing_id = existing_metadata.id().to_string();
        let max_column_id = existing_metadata
            .configuration()
            .get("delta.columnMapping.maxColumnId")
            .cloned();
        let update_metadata = |metadata: Metadata| -> Result<Metadata> {
            let mut updated = metadata
                .with_table_id(existing_id.clone())
                .with_schema(&existing_schema)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if let Some(max_id) = &max_column_id {
                updated = updated.add_config_key(
                    "delta.columnMapping.maxColumnId".to_string(),
                    max_id.clone(),
                );
            }
            Ok(updated)
        };

        for action in &mut write_context.initial_actions {
            if let Action::Metadata(metadata) = action {
                *metadata = update_metadata(metadata.clone())?;
            }
        }
        if let Some(DeltaOperation::Create { metadata, .. }) = &mut write_context.operation {
            **metadata = update_metadata((**metadata).clone())?;
        }
        write_context.logical_kernel_for_mapping = Some(existing_schema);
        write_context.physical_partition_columns = resolved_partitions;
        Ok(())
    }
}

#[async_trait]
impl ExecutionPlan for DeltaWriterExec {
    fn name(&self) -> &'static str {
        "DeltaWriterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // As with DataSinkExec, the files retain the order of the incoming rows.
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // Writer parallelism follows the input plan. Letting `EnforceDistribution` add a
        // round-robin repartition just for the writer would make the file layout and the
        // `operationMetrics` file/byte counters depend on batch arrival order. Operators that do
        // benefit from partitioning still get it, so upstream parallelism is unaffected.
        vec![false]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        if self.partition_columns.is_empty() {
            return vec![self.input_ordering.clone().map(Into::into)];
        }

        // TODO(optimizer): Reduce the cost of meeting this ordering requirement.
        // Goal: avoid unnecessary `SortExec` when we can prove the input is already ordered
        // (or sufficiently grouped) by the partition key.
        let mut sort_exprs: Vec<PhysicalSortExpr> =
            Vec::with_capacity(self.partition_columns.len());
        for name in &self.partition_columns {
            let idx = match self.input.schema().index_of(name) {
                Ok(i) => i,
                Err(_) => return vec![None],
            };
            sort_exprs.push(PhysicalSortExpr {
                expr: Arc::new(Column::new(name, idx)),
                options: SortOptions {
                    descending: false,
                    nulls_first: false,
                },
            });
        }

        // Retain the requested order within each table partition as well as grouping
        // rows by partition. The commit operator does not require ordered input.
        if let Some(ordering) = &self.input_ordering {
            for sort in ordering {
                if !sort_exprs
                    .iter()
                    .any(|existing| existing.expr.eq(&sort.expr))
                {
                    sort_exprs.push(sort.clone());
                }
            }
        }

        let Some(ordering) = LexOrdering::new(sort_exprs) else {
            return vec![None];
        };
        vec![Some(OrderingRequirements::from(ordering))]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("DeltaWriterExec requires exactly one child");
        }

        let mut writer = Self::new(
            Arc::clone(&children[0]),
            self.table_url.clone(),
            self.options.clone(),
            self.metadata_configuration.clone(),
            self.partition_columns.clone(),
            self.sink_mode.clone(),
            self.table_exists,
            self.sink_schema.clone(),
            self.write_context.clone(),
            self.lakehouse_table.clone(),
        )?;
        writer.input_ordering = self.input_ordering.clone();
        Ok(Arc::new(writer))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions == 0 {
            return internal_err!("DeltaWriterExec requires at least one input partition");
        }

        if partition >= input_partitions {
            return internal_err!(
                "DeltaWriterExec invalid partition {partition} (input partitions: {input_partitions})"
            );
        }
        let stream = self.input.execute(partition, Arc::clone(&context))?;
        self.execute_stream(stream, partition, context)
    }
}

impl DeltaWriterExec {
    fn execute_stream(
        &self,
        stream: SendableRecordBatchStream,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let output_rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let output_bytes = MetricBuilder::new(&self.metrics).output_bytes(partition);
        let elapsed_compute = MetricBuilder::new(&self.metrics).elapsed_compute(partition);

        let table_url = self.table_url.clone();
        let options = self.options.clone();
        let partition_columns = self.partition_columns.clone();
        let sink_mode = self.sink_mode.clone();
        let table_exists = self.table_exists;
        let lakehouse_table = self.lakehouse_table.clone();
        let mut write_context = self.write_context.clone();
        let session_timezone = context
            .session_config()
            .options()
            .execution
            .time_zone
            .clone();

        let future = async move {
            let _elapsed_compute_timer = elapsed_compute.timer();
            let exec_start = Instant::now();
            let DeltaWriterExecOptions {
                target_file_size,
                write_batch_size,
                ..
            } = &options;
            let timezone = session_timezone;

            let object_store = get_object_store_from_context(&context, &table_url)?;

            match &sink_mode {
                PhysicalSinkMode::Append
                | PhysicalSinkMode::Overwrite
                | PhysicalSinkMode::OverwriteIf { .. }
                | PhysicalSinkMode::OverwritePartitions => {}
                PhysicalSinkMode::ErrorIfExists => {
                    if table_exists {
                        return Err(DataFusionError::Plan(format!(
                            "Delta table already exists at path: {table_url}"
                        )));
                    }
                }
                PhysicalSinkMode::IgnoreIfExists => {
                    if table_exists {
                        // Table exists, ignore the write operation and return "no-op" output.
                        // Still update execution metrics so callers see a completed node.
                        output_rows.add(0);
                        output_bytes.add(0);
                        return encode_actions(vec![], Some(ExecCommitMeta::default()));
                    }
                }
            }

            if !table_exists
                && write_context.effective_column_mapping_mode != ColumnMappingMode::None
                && catalog_managed_commit_context(lakehouse_table.as_ref()).is_some_and(|context| {
                    !matches!(
                        context.operation,
                        LakehouseOperation::Create | LakehouseOperation::Register
                    )
                })
            {
                Self::adopt_existing_create_bootstrap_column_mapping(
                    &table_url,
                    object_store.clone(),
                    &partition_columns,
                    &mut write_context,
                )
                .await?;
            }

            let schema_actions = write_context.schema_actions.clone();
            let initial_actions = write_context.initial_actions.clone();
            let operation = write_context.operation.clone();
            let kernel_mode = write_context.effective_column_mapping_mode;
            let writer_schema = write_context.writer_schema()?;
            let writer_schema = if options.change_data {
                change_data_schema(&writer_schema)
            } else {
                writer_schema
            };
            let stats_excluded_columns = variant_top_level_columns(&writer_schema);
            let variant_shredding =
                Self::variant_shredding_config(&write_context, !stats_excluded_columns.is_empty())?;
            let physical_partition_columns = write_context.physical_partition_columns.clone();
            let logical_kernel_for_mapping = write_context.logical_kernel_for_mapping.clone();
            let (effective_protocol, effective_metadata) =
                Self::effective_protocol_and_metadata(&write_context);
            // The files of a clustered table have statistics for the clustering columns,
            // whatever the columns that the table collects statistics for.
            // `REPLACE TABLE` without `CLUSTER BY` resets clustering columns to empty, so old
            // clustering columns do not carry over to the replacement write.
            let is_replace_table = matches!(
                operation.as_ref(),
                Some(DeltaOperation::Create {
                    mode: crate::spec::SaveMode::Overwrite,
                    ..
                })
            );
            let clustering_columns = match (
                is_replace_table,
                effective_protocol,
                write_context.commit_context.base_snapshot.as_ref(),
            ) {
                (false, Some(protocol), Some(snapshot)) => {
                    crate::transaction::clustering::clustering_columns(
                        protocol,
                        &snapshot.domain_metadata,
                    )
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                }
                _ => vec![],
            };
            let table_properties = effective_metadata
                .map(|metadata| TableProperties::from(metadata.configuration().iter()))
                .unwrap_or_default();
            let logical_stats_schema = logical_kernel_for_mapping
                .as_ref()
                .unwrap_or(&write_context.final_schema);
            let stats_columns =
                table_properties
                    .data_skipping_stats_columns
                    .as_ref()
                    .map(|columns| {
                        physical_data_skipping_columns(logical_stats_schema, columns, kernel_mode)
                    });
            let num_indexed_cols = if stats_columns.is_some() {
                0
            } else {
                match table_properties
                    .data_skipping_num_indexed_cols
                    .unwrap_or(DataSkippingNumIndexedCols::NumColumns(32))
                {
                    DataSkippingNumIndexedCols::AllColumns => -1,
                    DataSkippingNumIndexedCols::NumColumns(count) => {
                        i32::try_from(count).map_err(|_| {
                            DataFusionError::Plan(format!(
                                "delta.dataSkippingNumIndexedCols exceeds i32: {count}"
                            ))
                        })?
                    }
                }
            };

            let writer_config = WriterConfig::new(
                writer_schema.clone(),
                partition_columns.clone(),
                physical_partition_columns.clone(),
                None,
                *target_file_size,
                write_batch_size.get(),
                num_indexed_cols,
                stats_columns,
                stats_excluded_columns,
                variant_shredding,
            )
            .with_required_stats_columns(
                clustering_columns,
                kernel_mode == ColumnMappingMode::None,
            );

            let writer_path = object_store::path::Path::from_url_path(table_url.path())?;
            let writer_path = if options.change_data {
                writer_path.join("_change_data")
            } else {
                writer_path
            };
            let integrated_change_data =
                options.change_data_row_tags || options.merge_change_data_preimage.is_some();
            let mut change_writer = integrated_change_data.then(|| {
                let mut config = writer_config.clone();
                config.table_schema = change_data_schema(&writer_schema);
                DeltaWriter::new_unordered(
                    object_store.clone(),
                    writer_path.clone().join("_change_data"),
                    config,
                )
            });
            let mut writer =
                DeltaWriter::new(object_store.clone(), writer_path.clone(), writer_config);

            let logical_schema_for_mapping = logical_kernel_for_mapping
                .as_ref()
                .map(Schema::try_from)
                .transpose()
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .map(Arc::new)
                .map(|schema| {
                    if options.change_data {
                        change_data_schema(&schema)
                    } else {
                        schema
                    }
                });

            let mut identity_candidates = write_context
                .commit_context
                .identity_columns_to_track
                .iter()
                .map(|name| (name.clone(), None))
                .collect::<HashMap<String, Option<i64>>>();
            let identity_steps = write_context
                .final_schema
                .fields()
                .filter_map(|field| {
                    let step = field
                        .metadata
                        .get(crate::spec::ColumnMetadataKey::IdentityStep.as_ref())?;
                    match step {
                        crate::spec::MetadataValue::Number(step) => {
                            Some((field.name.clone(), *step))
                        }
                        _ => None,
                    }
                })
                .collect::<HashMap<_, _>>();
            if identity_candidates
                .keys()
                .any(|name| !identity_steps.contains_key(name))
            {
                return internal_err!("tracked identity missing from Delta writer schema");
            }
            let mut total_rows = 0u64;
            let mut data = stream;
            let mut write_time_ms: u64 = 0;
            let mut merge_row_metrics = MergeRowMetrics::try_new(data.schema().as_ref())?;

            while let Some(batch_result) = data.next().await {
                let batch_start = Instant::now();
                let batch = batch_result?;
                let batch = if integrated_change_data {
                    let (main, changes) = super::merge_change_data::split_merge_change_data(
                        batch,
                        options.merge_change_data_preimage.as_deref(),
                        &write_context.final_schema_ref()?,
                        options.merge_on_read,
                    )?;
                    let change_writer = change_writer.as_mut().ok_or_else(|| {
                        DataFusionError::Internal("missing integrated CDC writer".into())
                    })?;
                    let logical_cdc_schema =
                        logical_schema_for_mapping.as_ref().map(change_data_schema);
                    for change in changes {
                        accumulate_identity_candidates(
                            &change,
                            &identity_steps,
                            &mut identity_candidates,
                        )?;
                        let change = Self::validate_and_adapt_batch(
                            change,
                            &change_data_schema(&writer_schema),
                            logical_cdc_schema.as_ref(),
                            kernel_mode,
                            timezone.as_ref().map(|tz| tz.as_str()),
                        )?;
                        change_writer
                            .write(&change)
                            .await
                            .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    }
                    main
                } else {
                    batch
                };
                merge_row_metrics.accumulate_batch(&batch)?;
                let batch = Self::filter_metric_only_operation_rows(batch)?;
                let batch = Self::strip_metric_columns(batch)?;
                let rows: u64 = u64::try_from(batch.num_rows()).unwrap_or_default();
                if rows == 0 {
                    continue;
                }
                total_rows += rows;
                accumulate_identity_candidates(&batch, &identity_steps, &mut identity_candidates)?;

                // Debug: input vs target schema field names for each batch
                let input_names: Vec<String> = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect();
                let target_names: Vec<String> = writer_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect();
                log::trace!(
                    "input_batch_fields: {:?}, target_fields: {:?}",
                    input_names,
                    target_names
                );

                let validated_batch = Self::validate_and_adapt_batch(
                    batch,
                    &writer_schema,
                    logical_schema_for_mapping.as_ref(),
                    kernel_mode,
                    timezone.as_ref().map(|tz| tz.as_str()),
                )?;

                writer
                    .write(&validated_batch)
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;

                write_time_ms =
                    write_time_ms.saturating_add(batch_start.elapsed().as_millis() as u64);
            }

            let close_start = Instant::now();
            let add_actions = writer
                .close()
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let close_time_ms = close_start.elapsed().as_millis() as u64;

            if options.change_data {
                let mut actions = add_actions
                    .into_iter()
                    .map(|add| {
                        Action::Cdc(crate::spec::AddCDCFile {
                            path: format!("_change_data/{}", add.path),
                            partition_values: add.partition_values,
                            size: add.size,
                            data_change: false,
                            tags: None,
                        })
                    })
                    .collect::<Vec<_>>();
                if actions.is_empty() {
                    // An empty CDC file also suppresses inferred changes from copied data files.
                    let file_name = format!("cdc-{}.parquet", uuid::Uuid::new_v4());
                    let properties = parquet::file::properties::WriterProperties::builder()
                        .set_created_by(SAIL_PARQUET_CREATED_BY.to_string())
                        .build();
                    let parquet = parquet::arrow::ArrowWriter::try_new(
                        Vec::new(),
                        writer_schema,
                        Some(properties),
                    )?;
                    let bytes = parquet.into_inner()?;
                    let size = i64::try_from(bytes.len())
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    object_store
                        .put(&writer_path.clone().join(file_name.as_str()), bytes.into())
                        .await?;
                    actions.push(Action::Cdc(crate::spec::AddCDCFile {
                        path: format!("_change_data/{file_name}"),
                        size,
                        data_change: false,
                        partition_values: physical_partition_columns
                            .iter()
                            .map(|name| (name.clone(), None))
                            .collect(),
                        tags: None,
                    }));
                }
                let operation_metrics = Self::change_data_metrics(&actions)?;
                return encode_actions(
                    actions,
                    Some(ExecCommitMeta {
                        row_count: 0,
                        operation: None,
                        operation_metrics,
                        identity_high_water_marks: None,
                    }),
                );
            }

            let mut cdc_actions = Vec::new();
            if let Some(change_writer) = change_writer {
                cdc_actions = change_writer
                    .close()
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                    .into_iter()
                    .map(|add| {
                        Action::Cdc(crate::spec::AddCDCFile {
                            path: format!("_change_data/{}", add.path),
                            partition_values: add.partition_values,
                            size: add.size,
                            data_change: false,
                            tags: None,
                        })
                    })
                    .collect();
                if cdc_actions.is_empty() {
                    // Suppress Add/Remove inference for a rewrite with no change events.
                    let file_name = format!("cdc-{}.parquet", uuid::Uuid::new_v4());
                    let properties = parquet::file::properties::WriterProperties::builder()
                        .set_created_by(SAIL_PARQUET_CREATED_BY.to_string())
                        .build();
                    let parquet = parquet::arrow::ArrowWriter::try_new(
                        Vec::new(),
                        change_data_schema(&writer_schema),
                        Some(properties),
                    )?;
                    let bytes = parquet.into_inner()?;
                    let size = i64::try_from(bytes.len())
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    object_store
                        .put(
                            &writer_path.join("_change_data").join(file_name.as_str()),
                            bytes.into(),
                        )
                        .await?;
                    cdc_actions.push(Action::Cdc(crate::spec::AddCDCFile {
                        path: format!("_change_data/{file_name}"),
                        size,
                        data_change: false,
                        partition_values: physical_partition_columns
                            .iter()
                            .map(|name| (name.clone(), None))
                            .collect(),
                        tags: None,
                    }));
                }
            }
            let num_added_files: u64 = add_actions.len() as u64;
            let num_added_bytes: u64 = add_actions
                .iter()
                .map(|a| u64::try_from(a.size).unwrap_or_default())
                .sum();

            // Combine add_actions and schema_actions into a single actions vector
            let mut actions: Vec<Action> = schema_actions;
            actions.extend(add_actions.into_iter().map(Action::Add));

            let mut operation_metrics = OperationMetrics {
                num_files: Some(num_added_files),
                num_output_rows: Some(total_rows),
                num_output_bytes: Some(num_added_bytes),
                execution_time_ms: Some(exec_start.elapsed().as_millis() as u64),
                num_added_files: Some(num_added_files),
                num_output_files: Some(num_added_files),
                num_added_bytes: Some(num_added_bytes),
                write_time_ms: Some(write_time_ms.saturating_add(close_time_ms)),
                ..Default::default()
            };
            if matches!(operation.as_ref(), Some(DeltaOperation::Merge { .. })) {
                operation_metrics.num_target_rows_inserted = Some(merge_row_metrics.inserted);
                operation_metrics.num_target_rows_updated = Some(merge_row_metrics.updated);
                if merge_row_metrics.deleted > 0 {
                    operation_metrics.num_target_rows_deleted = Some(merge_row_metrics.deleted);
                }
                operation_metrics.num_target_rows_copied = Some(merge_row_metrics.copied);
                operation_metrics.num_target_rows_matched_updated =
                    Some(merge_row_metrics.matched_updated);
                operation_metrics.num_target_rows_not_matched_by_source_updated =
                    Some(merge_row_metrics.not_matched_by_source_updated);
                operation_metrics.num_target_rows_matched_deleted =
                    Some(merge_row_metrics.matched_deleted);
                operation_metrics.num_target_rows_not_matched_by_source_deleted =
                    Some(merge_row_metrics.not_matched_by_source_deleted);
                let source_rows = merge_row_metrics.source_rows();
                if source_rows > 0
                    || merge_row_metrics.saw_detailed_merge_op
                    || merge_row_metrics.uses_source_metric
                {
                    operation_metrics.num_source_rows = Some(source_rows);
                }
            } else if matches!(operation.as_ref(), Some(DeltaOperation::Update { .. }))
                && merge_row_metrics.uses_operation
            {
                operation_metrics.num_updated_rows = Some(merge_row_metrics.updated);
                operation_metrics.num_copied_rows = Some(merge_row_metrics.copied);
            } else if matches!(operation.as_ref(), Some(DeltaOperation::Delete { .. }))
                && merge_row_metrics.uses_operation
            {
                operation_metrics.num_deleted_rows = Some(merge_row_metrics.deleted);
                operation_metrics.num_copied_rows = Some(merge_row_metrics.copied);
            }

            if integrated_change_data {
                operation_metrics.merge(Self::change_data_metrics(&cdc_actions)?);
                actions.extend(cdc_actions);
            }
            output_rows.add(usize::try_from(total_rows).unwrap_or(usize::MAX));
            output_bytes.add(usize::try_from(num_added_bytes).unwrap_or(usize::MAX));

            // Build row-per-action output:
            // - protocol/metadata "initial actions" (when present)
            // - schema evolution actions (metadata)
            // - Add actions (one row per file)
            // - CommitMeta row (row_count + operation + metrics)
            let mut output_actions: Vec<Action> = Vec::new();

            if partition == 0 {
                for ia in &initial_actions {
                    match ia {
                        Action::Protocol(_) | Action::Metadata(_) => {
                            output_actions.push(ia.clone())
                        }
                        _ => {}
                    }
                }

                for sa in &actions {
                    match sa {
                        Action::Metadata(_) | Action::Protocol(_) => {
                            output_actions.push(sa.clone())
                        }
                        _ => {}
                    }
                }
            }

            for action in actions {
                if matches!(action, Action::Add(_) | Action::Cdc(_)) {
                    output_actions.push(action);
                }
            }

            encode_actions(
                output_actions,
                Some(ExecCommitMeta {
                    row_count: total_rows,
                    operation,
                    operation_metrics,
                    identity_high_water_marks: (!identity_candidates.is_empty()).then_some(
                        crate::physical_plan::action_schema::IdentityHighWaterMarks {
                            partition,
                            candidates: identity_candidates,
                        },
                    ),
                }),
            )
        };

        let stream = once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

impl DeltaWriterExec {
    fn change_data_metrics(actions: &[Action]) -> Result<OperationMetrics> {
        let num_added_change_files = u64::try_from(actions.len())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let change_file_bytes = actions.iter().try_fold(0u64, |total, action| {
            let Action::Cdc(action) = action else {
                return internal_err!("expected only CDC actions in change data writer");
            };
            let size = u64::try_from(action.size)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            total.checked_add(size).ok_or_else(|| {
                DataFusionError::Execution("Delta CDC file byte count overflow".into())
            })
        })?;
        Ok(OperationMetrics {
            num_added_change_files: Some(num_added_change_files),
            change_file_bytes: Some(change_file_bytes),
            ..Default::default()
        })
    }

    fn is_writer_metric_column(name: &str) -> bool {
        name == OPERATION_COLUMN || name == MERGE_SOURCE_METRIC_COLUMN
    }

    fn strip_metric_columns(batch: RecordBatch) -> Result<RecordBatch> {
        if !batch
            .schema()
            .fields()
            .iter()
            .any(|field| Self::is_writer_metric_column(field.name()))
        {
            return Ok(batch);
        }
        let fields = batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| !Self::is_writer_metric_column(field.name()))
            .map(|(_, field)| field.as_ref().clone())
            .collect::<Vec<_>>();
        let columns = batch
            .columns()
            .iter()
            .enumerate()
            .filter(|(column_index, _)| {
                !Self::is_writer_metric_column(batch.schema().field(*column_index).name())
            })
            .map(|(_, column)| Arc::clone(column))
            .collect::<Vec<_>>();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
    }

    fn filter_metric_only_operation_rows(batch: RecordBatch) -> Result<RecordBatch> {
        let Some(mask) = Self::metric_only_filter_mask(&batch)? else {
            return Ok(batch);
        };
        filter_record_batch(&batch, &mask)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
    }

    // TODO: Move row-intent filtering/counting into a shared helper once another
    // row-level writer consumes `OPERATION_COLUMN`.
    fn metric_only_filter_mask(batch: &RecordBatch) -> Result<Option<BooleanArray>> {
        let Some((index, _)) = batch.schema().column_with_name(OPERATION_COLUMN) else {
            return Ok(None);
        };
        let column = batch.column(index);
        let mut has_metric_only_row = false;
        let mut builder = BooleanBuilder::with_capacity(column.len());

        let is_metric_only = |value| {
            matches!(
                value,
                v if v == i64::from(RowLevelOperationType::Noop.as_i32())
                    || v == i64::from(RowLevelOperationType::Delete.as_i32())
                    || v == i64::from(RowLevelOperationType::MatchedDelete.as_i32())
                    || v == i64::from(RowLevelOperationType::NotMatchedBySourceDelete.as_i32())
                    || v == i64::from(RowLevelOperationType::SourceMetric.as_i32())
            )
        };

        match column.data_type() {
            DataType::Int32 => {
                let values = column
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "failed to downcast {OPERATION_COLUMN} as Int32"
                        ))
                    })?;
                for row in 0..values.len() {
                    let keep = values.is_null(row) || !is_metric_only(i64::from(values.value(row)));
                    has_metric_only_row |= !keep;
                    builder.append_value(keep);
                }
            }
            DataType::Int64 => {
                let values = column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "failed to downcast {OPERATION_COLUMN} as Int64"
                        ))
                    })?;
                for row in 0..values.len() {
                    let keep = values.is_null(row) || !is_metric_only(values.value(row));
                    has_metric_only_row |= !keep;
                    builder.append_value(keep);
                }
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "row-level operation column {OPERATION_COLUMN} must be Int32 or Int64, got {other:?}"
                )));
            }
        }

        Ok(has_metric_only_row.then(|| builder.finish()))
    }

    /// Validate and adapt a batch to match the final schema
    fn validate_and_adapt_batch(
        batch: RecordBatch,
        final_schema: &SchemaRef,
        logical_schema: Option<&SchemaRef>,
        column_mapping_mode: ColumnMappingMode,
        timezone: Option<&str>,
    ) -> Result<RecordBatch> {
        let batch_schema = batch.schema();
        if column_mapping_mode != ColumnMappingMode::None {
            let logical_schema = logical_schema.ok_or_else(|| {
                DataFusionError::Internal(
                    "column-mapped Delta write is missing its logical schema".to_string(),
                )
            })?;
            if logical_schema.fields().len() != final_schema.fields().len() {
                return Err(DataFusionError::Plan(format!(
                    "logical writer schema field count {} differs from physical field count {}",
                    logical_schema.fields().len(),
                    final_schema.fields().len()
                )));
            }
        }

        // If schemas are identical, no adaptation needed
        if batch_schema.as_ref() == final_schema.as_ref()
            && batch
                .columns()
                .iter()
                .zip(final_schema.fields())
                .all(|(column, field)| column.data_type() == field.data_type())
        {
            return Ok(batch);
        }

        // Check if all required fields are present and types are compatible
        let mut adapted_columns = Vec::with_capacity(final_schema.fields().len());

        for (final_index, final_field) in final_schema.fields().iter().enumerate() {
            let logical_field = logical_schema.and_then(|schema| schema.fields().get(final_index));
            let lookup_name = logical_field
                .map(|field| field.name().as_str())
                .unwrap_or_else(|| final_field.name());

            match batch_schema.column_with_name(lookup_name) {
                Some((batch_index, _)) => {
                    let batch_column = batch.column(batch_index);
                    let validation_field = logical_field.unwrap_or(final_field);
                    validate_cast_safety_recursively(
                        batch_column.data_type(),
                        validation_field.data_type(),
                        validation_field.name(),
                    )?;

                    if column_mapping_mode != ColumnMappingMode::None
                        && let Some(logical_field) = logical_field
                        && matching_nested_types(logical_field.data_type(), final_field.data_type())
                    {
                        adapted_columns.push(adapt_array_to_physical_field(
                            batch_column,
                            logical_field,
                            final_field,
                        )?);
                    } else if batch_column.data_type() == final_field.data_type() {
                        adapted_columns.push(batch_column.clone());
                    } else {
                        let casted_column =
                            match (batch_column.data_type(), final_field.data_type(), timezone) {
                                (
                                    DataType::Timestamp(unit_from, Some(_)),
                                    DataType::Timestamp(unit_to, Some(target_tz)),
                                    _,
                                ) if unit_from == unit_to => reinterpret_timestamp_timezone(
                                    batch_column,
                                    *unit_to,
                                    Some(target_tz.clone()),
                                )?,
                                (
                                    DataType::Timestamp(unit_from, None),
                                    DataType::Timestamp(_unit_to, Some(_)),
                                    Some(session_tz),
                                ) => {
                                    // Interpret NTZ as local time in session timezone before converting
                                    let session_type = DataType::Timestamp(
                                        *unit_from,
                                        Some(Arc::<str>::from(session_tz)),
                                    );
                                    let with_session_tz = datafusion::arrow::compute::cast(
                                        batch_column,
                                        &session_type,
                                    )
                                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                                    datafusion::arrow::compute::cast(
                                        &with_session_tz,
                                        final_field.data_type(),
                                    )
                                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
                                }
                                (
                                    DataType::Timestamp(unit_from, Some(_)),
                                    DataType::Timestamp(_unit_to, None),
                                    Some(session_tz),
                                ) => {
                                    // Convert to session timezone before dropping timezone info
                                    let session_type = DataType::Timestamp(
                                        *unit_from,
                                        Some(Arc::<str>::from(session_tz)),
                                    );
                                    let session_aligned = datafusion::arrow::compute::cast(
                                        batch_column,
                                        &session_type,
                                    )
                                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                                    datafusion::arrow::compute::cast(
                                        &session_aligned,
                                        final_field.data_type(),
                                    )
                                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
                                }
                                _ => cast_array_recursively(batch_column, final_field.data_type())?,
                            };
                        adapted_columns.push(casted_column);
                    }
                }
                None => {
                    // Column missing from batch
                    if final_field.is_nullable() {
                        let null_array = datafusion::arrow::array::new_null_array(
                            final_field.data_type(),
                            batch.num_rows(),
                        );
                        adapted_columns.push(null_array);
                    } else {
                        return Err(DataFusionError::Plan(format!(
                            "Required non-nullable column '{}' is missing from input data",
                            final_field.name()
                        )));
                    }
                }
            }
        }

        // Create new RecordBatch with adapted columns
        RecordBatch::try_new(final_schema.clone(), adapted_columns)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
    }
}

fn reinterpret_timestamp_timezone(
    array: &ArrayRef,
    unit: TimeUnit,
    target_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    fn adjust<T: ArrowTimestampType>(
        array: &ArrayRef,
        target_tz: Option<Arc<str>>,
    ) -> Result<ArrayRef> {
        let ts_array = array
            .as_any()
            .downcast_ref::<PrimitiveArray<T>>()
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Failed to downcast timestamp array for timezone rewrite: {:?}",
                    array.data_type()
                ))
            })?;

        Ok(Arc::new(ts_array.clone().with_timezone_opt(target_tz)))
    }

    match unit {
        TimeUnit::Second => adjust::<TimestampSecondType>(array, target_tz),
        TimeUnit::Millisecond => adjust::<TimestampMillisecondType>(array, target_tz),
        TimeUnit::Microsecond => adjust::<TimestampMicrosecondType>(array, target_tz),
        TimeUnit::Nanosecond => adjust::<TimestampNanosecondType>(array, target_tz),
    }
}

impl DisplayAs for DeltaWriterExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "DeltaWriterExec(table_path={})", self.table_url)
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: delta")?;
                write!(f, "table_path={}", self.table_url)
            }
        }
    }
}

fn accumulate_identity_candidates(
    batch: &RecordBatch,
    steps: &HashMap<String, i64>,
    candidates: &mut HashMap<String, Option<i64>>,
) -> Result<()> {
    for (name, candidate) in candidates {
        let values = batch
            .column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "missing BIGINT identity column `{name}` in accepted batch"
                ))
            })?;
        for value in values.iter().flatten() {
            *candidate = Some(match *candidate {
                Some(current) if steps[name] > 0 => current.max(value),
                Some(current) => current.min(value),
                None => value,
            });
        }
    }
    Ok(())
}

pub(super) fn change_data_schema(schema: &SchemaRef) -> SchemaRef {
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(datafusion::arrow::datatypes::Field::new(
        crate::change_data_feed::CHANGE_TYPE_COLUMN,
        DataType::Utf8,
        true,
    )));
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
#[expect(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    #[test]
    fn change_data_metrics_count_files_without_data_rows() {
        let actions = |sizes: &[i64]| {
            sizes
                .iter()
                .map(|size| {
                    crate::spec::Action::Cdc(crate::spec::AddCDCFile {
                        path: "_change_data/test.parquet".into(),
                        partition_values: Default::default(),
                        size: *size,
                        data_change: false,
                        tags: None,
                    })
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            super::DeltaWriterExec::change_data_metrics(&actions(&[10, 20])).unwrap(),
            crate::transaction::OperationMetrics {
                num_added_change_files: Some(2),
                change_file_bytes: Some(30),
                ..Default::default()
            }
        );
        assert!(super::DeltaWriterExec::change_data_metrics(&actions(&[-1])).is_err());
        assert!(super::DeltaWriterExec::change_data_metrics(&actions(&[i64::MAX; 3])).is_err());
    }

    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, ArrayRef, Int32Array, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatchOptions;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    use super::*;

    fn field_with_id(name: &str, metadata_key: &str, id: i64) -> Arc<Field> {
        Arc::new(
            Field::new(name, DataType::Int32, true)
                .with_metadata(HashMap::from([(metadata_key.to_string(), id.to_string())])),
        )
    }

    #[test]
    fn empty_operation_tagged_streams_preserve_known_zero_metrics() -> Result<()> {
        for data_type in [DataType::Int32, DataType::Int64] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                OPERATION_COLUMN,
                data_type,
                false,
            )]));
            let mut metrics = MergeRowMetrics::try_new(&schema)?;
            assert!(metrics.uses_operation);
            assert_eq!(
                (metrics.updated, metrics.copied, metrics.deleted),
                (0, 0, 0)
            );
            metrics.accumulate_batch(&RecordBatch::new_empty(schema))?;
            assert!(metrics.uses_operation);
            assert_eq!(
                (metrics.updated, metrics.copied, metrics.deleted),
                (0, 0, 0)
            );
        }
        // Untagged metadata scans must retain unknown row counts, not exact zero.
        assert!(!MergeRowMetrics::try_new(&Schema::empty())?.uses_operation);
        let invalid = Schema::new(vec![Field::new(OPERATION_COLUMN, DataType::Utf8, false)]);
        assert!(MergeRowMetrics::try_new(&invalid).is_err());
        Ok(())
    }

    #[test]
    fn adapt_batch_replaces_nested_field_metadata() -> Result<()> {
        let source_fields = vec![
            field_with_id("rate", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("exponent", PARQUET_FIELD_ID_META_KEY, 2),
        ];
        let details = Arc::new(StructArray::new(
            source_fields.into(),
            vec![
                Arc::new(Int32Array::from(vec![Some(10)])),
                Arc::new(Int32Array::from(vec![Some(2)])),
            ],
            None,
        )) as ArrayRef;
        let logical_fields = vec![
            field_with_id("rate", "delta.columnMapping.id", 2),
            field_with_id("exponent", "delta.columnMapping.id", 3),
        ];
        let logical_schema = Arc::new(Schema::new(vec![Field::new(
            "details",
            DataType::Struct(logical_fields.into()),
            true,
        )]));
        let target_fields = vec![
            field_with_id("col-rate", PARQUET_FIELD_ID_META_KEY, 2),
            field_with_id("col-exponent", PARQUET_FIELD_ID_META_KEY, 3),
        ];
        let final_schema = Arc::new(Schema::new(vec![Field::new(
            "col-details",
            DataType::Struct(target_fields.clone().into()),
            true,
        )]));
        let batch = RecordBatch::try_new_with_options(
            logical_schema.clone(),
            vec![details],
            &RecordBatchOptions::new().with_match_field_names(false),
        )?;

        let adapted = DeltaWriterExec::validate_and_adapt_batch(
            batch,
            &final_schema,
            Some(&logical_schema),
            ColumnMappingMode::Name,
            None,
        )?;
        let details = adapted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();

        assert_eq!(adapted.schema(), final_schema);
        RecordBatch::try_new(adapted.schema(), adapted.columns().to_vec())?;
        assert!(details.fields().iter().eq(target_fields.iter()));
        assert_eq!(
            details
                .column_by_name("col-rate")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            10,
        );
        assert_eq!(
            details
                .column_by_name("col-exponent")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            2,
        );
        Ok(())
    }

    #[test]
    fn nested_cast_validation_rejects_unsafe_leaf_cast() {
        let source = DataType::Struct(
            vec![Field::new("value", DataType::Decimal128(20, 4), true)]
                .into_iter()
                .map(Arc::new)
                .collect(),
        );
        let target = DataType::Struct(
            vec![Field::new("value", DataType::Decimal128(10, 2), true)]
                .into_iter()
                .map(Arc::new)
                .collect(),
        );

        let error = validate_cast_safety_recursively(&source, &target, "details")
            .expect_err("narrowing nested cast must fail");

        assert!(error.to_string().contains("details.value"));
    }

    #[tokio::test]
    async fn adopt_existing_create_bootstrap_column_mapping_reuses_v0_physical_names() -> Result<()>
    {
        use object_store::memory::InMemory;

        use crate::physical_plan::prepare_delta_write_context;
        use crate::schema::{
            ColumnMappingBase, assign_column_mapping, metadata_for_create_with_struct_type,
            protocol_for_metadata,
        };
        use crate::spec::{CommitAction, DataType as DeltaDataType, StructField};
        use crate::transaction::{CommitBuilder, CommitProperties};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_url = Url::parse("memory:///mapped_table/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store =
            create_logstore_with_object_store(store.clone(), table_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new(
                "point",
                DataType::Struct(
                    vec![
                        Field::new("x", DataType::Int32, true),
                        Field::new("y", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                true,
            ),
            Field::new("grp", DataType::Utf8, true),
        ]));
        let logical_kernel = StructType::try_new(vec![
            StructField::nullable("id", DeltaDataType::INTEGER),
            StructField::nullable(
                "point",
                DeltaDataType::Struct(Box::new(
                    StructType::try_new(vec![
                        StructField::nullable("x", DeltaDataType::INTEGER),
                        StructField::nullable("y", DeltaDataType::STRING),
                    ])
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
                )),
            ),
            StructField::nullable("grp", DeltaDataType::STRING),
        ])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // Simulate CatalogCommand::CreateTable writing v0 with its own column mapping UUIDs.
        let mut v0_config =
            HashMap::from([("delta.columnMapping.mode".to_string(), "id".to_string())]);
        let v0_schema = assign_column_mapping(
            &logical_kernel,
            ColumnMappingMode::Id,
            ColumnMappingBase::After(0),
            &mut v0_config,
        );
        let v0_metadata = metadata_for_create_with_struct_type(
            v0_schema.clone(),
            vec!["grp".to_string()],
            0,
            v0_config,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v0_metadata_id = v0_metadata.id().to_string();
        let v0_protocol = protocol_for_metadata(&v0_metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::from(CommitProperties::default())
            .with_actions(vec![
                CommitAction::Protocol(v0_protocol.clone()),
                CommitAction::Metadata(v0_metadata.clone()),
            ])
            .build(
                None,
                log_store,
                DeltaOperation::Create {
                    mode: crate::spec::SaveMode::ErrorIfExists,
                    location: table_url.to_string(),
                    protocol: Box::new(v0_protocol),
                    metadata: Box::new(v0_metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // Simulate DeltaWrite planned before v0 existed (gets different random UUIDs).
        let planned_config =
            HashMap::from([("delta.columnMapping.mode".to_string(), "id".to_string())]);
        let options = DeltaWriterExecOptions {
            target_file_size: 1,
            write_batch_size: std::num::NonZeroUsize::MIN,
            merge_schema: false,
            change_data: false,
            merge_change_data_preimage: None,
            change_data_row_tags: false,
            merge_on_read: false,
            overwrite_schema: false,
            replace_where: None,
            generation_expressions: HashMap::new(),
            default_expressions: HashMap::new(),
            target_nullability: HashMap::new(),
            identity_columns: HashMap::new(),
        };
        let mut write_context = prepare_delta_write_context(
            &table_url,
            None,
            &options,
            &planned_config,
            &["grp".to_string()],
            &PhysicalSinkMode::ErrorIfExists,
            false,
            &arrow_schema,
            None,
            None,
        )?;
        assert_ne!(
            write_context.logical_kernel_for_mapping.as_ref(),
            Some(&v0_schema)
        );

        DeltaWriterExec::adopt_existing_create_bootstrap_column_mapping(
            &table_url,
            store,
            &["grp".to_string()],
            &mut write_context,
        )
        .await?;

        assert_eq!(
            write_context.logical_kernel_for_mapping.as_ref(),
            Some(&v0_schema)
        );
        let v0_grp_physical = v0_schema
            .field("grp")
            .unwrap()
            .physical_name(ColumnMappingMode::Id)
            .to_string();
        assert_eq!(
            write_context.physical_partition_columns,
            vec![v0_grp_physical]
        );
        let adopted_meta = write_context
            .initial_actions
            .iter()
            .find_map(|action| match action {
                Action::Metadata(meta) => Some(meta),
                _ => None,
            })
            .unwrap();
        assert_eq!(adopted_meta.id(), v0_metadata_id);
        assert_eq!(
            adopted_meta
                .parse_schema()
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            v0_schema
        );
        assert!(matches!(
            &write_context.operation,
            Some(DeltaOperation::Create { metadata, .. }) if metadata.id() == v0_metadata_id
        ));
        Ok(())
    }
}
