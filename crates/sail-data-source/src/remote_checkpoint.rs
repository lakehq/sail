// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Formatter;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::config::{ConfigOptions, TableParquetOptions};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::source::{DataSource, OpenArgs};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{
    Distribution, EquivalenceProperties, LexOrdering, OrderingRequirements, Partitioning,
    PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    SortOrderPushdownResult,
};
use datafusion_common::{
    DataFusionError, Result, Statistics, exec_err, internal_datafusion_err, internal_err,
};
use futures::{FutureExt, StreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_cache::remote_checkpoint::{
    RemoteCheckpointDescriptor, RemoteCheckpointFile, RemoteCheckpointPartition,
    RemoteCheckpointRegistry,
};
use sail_common_datafusion::error::{NonRetryableError, panic_message};
use sail_common_datafusion::extension::{
    EagerShuffleRead, SessionExtensionAccessor, TaskAttemptNumber, task_context_with_extension,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::formats::parquet::writer::file::{
    MAX_UPLOAD_CONCURRENCY, ParquetFileWriter, build_writer_properties_builder,
    check_encoding_compatibility,
};
use crate::formats::parquet::writer::resources::{
    EncodeLimits, EncodeResources, MIN_DYNAMIC_ROW_GROUP_BYTES, try_reserve,
};
use crate::formats::parquet::writer::schema::{check_file_columns, file_schema};
use crate::formats::parquet::writer::sorting::lex_ordering_to_sorting_columns;
use crate::listing::commit::{InProcessWriteFiles, WriteCommitGates, delete_files};
use crate::listing::staging::StagedUpload;
use crate::listing::writer::FormatFileWriter;
use crate::listing::writer::exec::UPLOAD_PART_SIZE;

const METADATA_COLUMN: &str = "metadata";

/// Deterministically derives an RFC 9562 v8 [`Uuid`] identifying the staged files
/// of a checkpoint relation `(object_store_url, prefix)` across driver and workers.
pub(crate) fn checkpoint_write_id(object_store_url: &ObjectStoreUrl, prefix: &Path) -> Uuid {
    const FNV_OFFSET_BASIS: u128 = 0x6c62272e07bb0142_62b821756295c58d;
    const FNV_PRIME: u128 = 0x0000000001000000_000000000000013b;

    let mut hash = FNV_OFFSET_BASIS;
    for chunk in [
        b"sail.remote_checkpoint".as_slice(),
        &[0x00],
        object_store_url.as_str().as_bytes(),
        &[0xff],
        prefix.as_ref().as_bytes(),
    ] {
        for &byte in chunk {
            hash ^= u128::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    }
    let mut bytes = hash.to_be_bytes();
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Exposes the partitioning recorded by a checkpoint instead of the layout-derived partitioning
/// reported by its underlying file or memory source.
///
/// Source rewrites remain wrapped so optimizer pushdowns cannot discard this property.
#[derive(Debug)]
pub struct CheckpointDataSource {
    source: Arc<dyn DataSource>,
    output_partitioning: Partitioning,
}

impl CheckpointDataSource {
    pub fn new(source: Arc<dyn DataSource>, output_partitioning: Partitioning) -> Self {
        Self {
            source,
            output_partitioning,
        }
    }

    pub fn source(&self) -> &Arc<dyn DataSource> {
        &self.source
    }

    pub fn checkpoint_partitioning(&self) -> &Partitioning {
        &self.output_partitioning
    }

    fn map_source(&self, source: Arc<dyn DataSource>) -> Arc<dyn DataSource> {
        Arc::new(Self::new(source, self.output_partitioning.clone()))
    }
}

impl DataSource for CheckpointDataSource {
    fn open(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.source.open(partition, context)
    }

    fn fmt_as(&self, display_type: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        self.source.fmt_as(display_type, f)
    }

    fn output_partitioning(&self) -> Partitioning {
        self.output_partitioning.clone()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.source.apply_expressions(f)
    }

    fn eq_properties(&self) -> EquivalenceProperties {
        self.source.eq_properties()
    }

    fn scheduling_type(&self) -> SchedulingType {
        self.source.scheduling_type()
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.source.partition_statistics(partition)
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn DataSource>> {
        self.source
            .with_fetch(limit)
            .map(|source| self.map_source(source))
    }

    fn fetch(&self) -> Option<usize> {
        self.source.fetch()
    }

    fn metrics(&self) -> ExecutionPlanMetricsSet {
        self.source.metrics()
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        Ok(None)
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn DataSource>>> {
        let result = self.source.try_pushdown_filters(filters, config)?;
        Ok(FilterPushdownPropagation {
            filters: result.filters,
            updated_node: result.updated_node.map(|source| self.map_source(source)),
        })
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn DataSource>>> {
        Ok(self
            .source
            .try_pushdown_sort(order)?
            .map(|source| self.map_source(source)))
    }

    fn with_new_state(&self, state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn DataSource>> {
        self.source
            .with_new_state(state)
            .map(|source| self.map_source(source))
    }

    fn create_sibling_state(&self, config: &ConfigOptions) -> Option<Arc<dyn Any + Send + Sync>> {
        self.source.create_sibling_state(config)
    }

    fn open_with_args(&self, args: OpenArgs) -> Result<SendableRecordBatchStream> {
        self.source.open_with_args(args)
    }
}

pub fn checkpoint_storage_schema(logical_schema: &SchemaRef) -> SchemaRef {
    let fields = logical_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| Arc::new(field.as_ref().clone().with_name(format!("_c{index}"))))
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(
        fields,
        logical_schema.metadata().clone(),
    ))
}

/// Unwraps `RunEndEncoded` wrappers in a `file_schema`-normalized field while
/// preserving logical nullability (`field.is_nullable() || value.is_nullable()`).
fn normalize_checkpoint_field(field: &Field) -> Field {
    match field.data_type() {
        DataType::RunEndEncoded(_, value_field) => {
            let value = normalize_checkpoint_field(value_field);
            field
                .clone()
                .with_data_type(value.data_type().clone())
                .with_nullable(field.is_nullable() || value.is_nullable())
        }
        DataType::Struct(fields) => field.clone().with_data_type(DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(normalize_checkpoint_field(f)))
                .collect(),
        )),
        DataType::List(item) => field
            .clone()
            .with_data_type(DataType::List(Arc::new(normalize_checkpoint_field(item)))),
        DataType::LargeList(item) => {
            field
                .clone()
                .with_data_type(DataType::LargeList(Arc::new(normalize_checkpoint_field(
                    item,
                ))))
        }
        DataType::ListView(item) => {
            field
                .clone()
                .with_data_type(DataType::ListView(Arc::new(normalize_checkpoint_field(
                    item,
                ))))
        }
        DataType::LargeListView(item) => {
            field
                .clone()
                .with_data_type(DataType::LargeListView(Arc::new(
                    normalize_checkpoint_field(item),
                )))
        }
        DataType::FixedSizeList(item, size) => field.clone().with_data_type(
            DataType::FixedSizeList(Arc::new(normalize_checkpoint_field(item)), *size),
        ),
        DataType::Map(entries, sorted) => field.clone().with_data_type(DataType::Map(
            Arc::new(normalize_checkpoint_field(entries)),
            *sorted,
        )),
        _ => field.clone(),
    }
}

fn normalize_checkpoint_schema(schema: &SchemaRef) -> SchemaRef {
    let normalized = file_schema(schema);
    let fields = normalized
        .fields()
        .iter()
        .map(|field| Arc::new(normalize_checkpoint_field(field)))
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(
        fields,
        normalized.metadata().clone(),
    ))
}

fn checkpoint_metadata_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        METADATA_COLUMN,
        DataType::Utf8,
        false,
    )]))
}

#[derive(Debug)]
struct InProcessCheckpointFiles(HashMap<Uuid, InProcessWriteFiles<Path>>);

impl InProcessCheckpointFiles {
    fn for_write(context: &TaskContext, write_id: &Uuid) -> Option<InProcessWriteFiles<Path>> {
        context
            .session_config()
            .get_extension::<Self>()
            .and_then(|ext| ext.0.get(write_id).cloned())
    }

    fn attach(
        context: &TaskContext,
        write_id: Uuid,
    ) -> (Arc<TaskContext>, InProcessWriteFiles<Path>) {
        let shared = InProcessWriteFiles::default();
        let mut map = context
            .session_config()
            .get_extension::<Self>()
            .map(|ext| ext.0.clone())
            .unwrap_or_default();
        map.insert(write_id, shared.clone());
        let context = task_context_with_extension(context, Arc::new(Self(map)));
        let context = task_context_with_extension(&context, Arc::new(EagerShuffleRead));
        (context, shared)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointPartitionMetadata {
    partition: u64,
    row_count: u64,
    retried: bool,
    path: Option<String>,
    size: u64,
}

fn checkpoint_command_schema() -> SchemaRef {
    Arc::new(Schema::empty())
}

#[derive(Debug)]
pub struct RemoteCheckpointCommitExec {
    input: Arc<dyn ExecutionPlan>,
    relation_id: String,
    object_store_url: ObjectStoreUrl,
    prefix: Path,
    logical_schema: SchemaRef,
    storage_schema: SchemaRef,
    output_partitioning: Partitioning,
    output_ordering: Option<LexOrdering>,
    properties: Arc<PlanProperties>,
}

impl RemoteCheckpointCommitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        relation_id: String,
        object_store_url: ObjectStoreUrl,
        prefix: Path,
        logical_schema: SchemaRef,
        storage_schema: SchemaRef,
        output_partitioning: Partitioning,
        output_ordering: Option<LexOrdering>,
    ) -> Self {
        let (logical_schema, storage_schema) =
            RemoteCheckpointWriteExec::normalize_checkpoint_schemas(
                &logical_schema,
                &storage_schema,
            );
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(checkpoint_command_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            input,
            relation_id,
            object_store_url,
            prefix,
            logical_schema,
            storage_schema,
            output_partitioning,
            output_ordering,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn relation_id(&self) -> &str {
        &self.relation_id
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    pub(crate) fn write_id(&self) -> Uuid {
        checkpoint_write_id(&self.object_store_url, &self.prefix)
    }

    pub fn logical_schema(&self) -> &SchemaRef {
        &self.logical_schema
    }

    pub fn storage_schema(&self) -> &SchemaRef {
        &self.storage_schema
    }

    pub fn checkpoint_partitioning(&self) -> &Partitioning {
        &self.output_partitioning
    }

    pub fn checkpoint_ordering(&self) -> Option<&LexOrdering> {
        self.output_ordering.as_ref()
    }
}

impl DisplayAs for RemoteCheckpointCommitExec {
    fn fmt_as(&self, _display_type: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "RemoteCheckpointCommitExec: relation_id={}",
            self.relation_id
        )
    }
}

impl ExecutionPlan for RemoteCheckpointCommitExec {
    fn name(&self) -> &str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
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
        let [input] = children.as_slice() else {
            return Err(internal_datafusion_err!(
                "RemoteCheckpointCommitExec must have exactly one child"
            ));
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.relation_id.clone(),
            self.object_store_url.clone(),
            self.prefix.clone(),
            Arc::clone(&self.logical_schema),
            Arc::clone(&self.storage_schema),
            self.output_partitioning.clone(),
            self.output_ordering.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(internal_datafusion_err!(
                "RemoteCheckpointCommitExec can only execute partition 0"
            ));
        }
        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions != 1 {
            return Err(internal_datafusion_err!(
                "RemoteCheckpointCommitExec requires one input partition, got {input_partitions}"
            ));
        }
        let store = context.runtime_env().object_store(&self.object_store_url)?;
        let write_id = self.write_id();
        let (input_context, in_process) = InProcessCheckpointFiles::attach(&context, write_id);
        let input = self.input.execute(0, input_context)?;
        let relation_id = self.relation_id.clone();
        let object_store_url = self.object_store_url.clone();
        let prefix = self.prefix.clone();
        let logical_schema = Arc::clone(&self.logical_schema);
        let storage_schema = Arc::clone(&self.storage_schema);
        let output_partitioning = self.output_partitioning.clone();
        let output_ordering = self.output_ordering.clone();
        let output_schema = self.schema();
        let stream_schema = Arc::clone(&output_schema);
        let output = stream::once(async move {
            commit_checkpoint(
                input,
                context,
                store,
                write_id,
                in_process,
                relation_id,
                object_store_url,
                prefix,
                logical_schema,
                storage_schema,
                output_partitioning,
                output_ordering,
                output_schema,
            )
            .await
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            output,
        )))
    }
}

#[derive(Debug)]
pub struct RemoteCheckpointWriteExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    prefix: Path,
    storage_schema: SchemaRef,
    input_ordering: Option<LexOrdering>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl RemoteCheckpointWriteExec {
    /// Normalizes `(logical_schema, storage_schema)` so checkpoint descriptors and
    /// read-back scans use the exact Arrow data types recorded in checkpoint Parquet files.
    pub fn normalize_checkpoint_schemas(
        logical_schema: &SchemaRef,
        storage_schema: &SchemaRef,
    ) -> (SchemaRef, SchemaRef) {
        (
            normalize_checkpoint_schema(logical_schema),
            normalize_checkpoint_schema(storage_schema),
        )
    }

    /// Validates session Parquet writer options and checkpoint column types at plan time
    /// (and before reading input rows), failing cleanly even on zero-row or zero-column checkpoints.
    pub fn validate_session_parquet_options(
        config_options: &ConfigOptions,
        storage_schema: &SchemaRef,
    ) -> Result<()> {
        build_checkpoint_writer_properties(config_options, storage_schema, None).map(|_| ())
    }

    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        prefix: Path,
        storage_schema: SchemaRef,
        input_ordering: Option<LexOrdering>,
    ) -> Result<Self> {
        if matches!(input.boundedness(), Boundedness::Unbounded { .. }) {
            return Err(DataFusionError::NotImplemented(
                "checkpoint does not support unbounded input".to_string(),
            ));
        }
        let input_schema = input.schema();
        check_file_columns(input_schema.fields().iter().map(|field| field.as_ref()))?;
        check_file_columns(storage_schema.fields().iter().map(|field| field.as_ref()))?;
        let normalized_input = normalize_checkpoint_schema(&input_schema);
        let storage_schema = normalize_checkpoint_schema(&storage_schema);
        let schema_matches = normalized_input.fields().len() == storage_schema.fields().len()
            && normalized_input
                .fields()
                .iter()
                .zip(storage_schema.fields())
                .all(|(input, storage)| input.data_type() == storage.data_type());
        if !schema_matches {
            return Err(DataFusionError::Plan(
                "checkpoint storage schema does not match the input schema by position".to_string(),
            ));
        }
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(checkpoint_metadata_schema()),
                Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Self {
            input,
            object_store_url,
            prefix,
            storage_schema,
            input_ordering,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    pub fn storage_schema(&self) -> &SchemaRef {
        &self.storage_schema
    }

    pub fn input_ordering(&self) -> Option<&LexOrdering> {
        self.input_ordering.as_ref()
    }
}

impl DisplayAs for RemoteCheckpointWriteExec {
    fn fmt_as(&self, _display_type: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "RemoteCheckpointWriteExec: object_store_url={}, prefix={}",
            self.object_store_url, self.prefix
        )
    }
}

impl ExecutionPlan for RemoteCheckpointWriteExec {
    fn name(&self) -> &str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        // The checkpoint descriptor promises this ordering for the saved rows.
        vec![self.input_ordering.clone().map(Into::into)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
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
        let [input] = children.as_slice() else {
            return Err(internal_datafusion_err!(
                "RemoteCheckpointWriteExec must have exactly one child"
            ));
        };
        Ok(Arc::new(Self::try_new(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.prefix.clone(),
            Arc::clone(&self.storage_schema),
            self.input_ordering.clone(),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (writer_props, skip_arrow_metadata) = build_checkpoint_writer_properties(
            context.session_config().options(),
            &self.storage_schema,
            self.input_ordering.as_ref(),
        )?;
        let store = context.runtime_env().object_store(&self.object_store_url)?;
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let object_store_url = self.object_store_url.clone();
        let prefix = self.prefix.clone();
        let storage_schema = Arc::clone(&self.storage_schema);
        let output_schema = self.schema();
        let stream_schema = Arc::clone(&output_schema);
        let metrics = self.metrics.clone();
        let output = stream::once(write_checkpoint_partition(
            partition,
            input,
            context,
            store,
            object_store_url,
            prefix,
            storage_schema,
            writer_props,
            skip_arrow_metadata,
            output_schema,
            metrics,
        ));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            output,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct CheckpointWriteState {
    abandoned: bool,
    written: Option<Path>,
}

struct CheckpointWriteAbandonGuard {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    write_id: Uuid,
    state: Arc<Mutex<CheckpointWriteState>>,
    cancelled: CancellationToken,
}

impl CheckpointWriteAbandonGuard {
    fn new(store: Arc<dyn ObjectStore>, prefix: Path, write_id: Uuid) -> Self {
        Self {
            store,
            prefix,
            write_id,
            state: Arc::new(Mutex::new(CheckpointWriteState {
                abandoned: false,
                written: None,
            })),
            cancelled: CancellationToken::new(),
        }
    }
}

impl Drop for CheckpointWriteAbandonGuard {
    fn drop(&mut self) {
        let written = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.abandoned = true;
            state.written.take()
        };
        self.cancelled.cancel();
        let Some(location) = written else {
            return;
        };
        let store = Arc::clone(&self.store);
        let prefix = self.prefix.clone();
        let write_id = self.write_id;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    if let Err(error) = store.delete(&location).await
                        && !matches!(error, object_store::Error::NotFound { .. })
                    {
                        log::warn!(
                            "failed to remove uncommitted checkpoint file {location} of write {write_id} to {prefix}: {error}"
                        );
                    }
                });
            }
            Err(error) => log::warn!(
                "uncommitted checkpoint file {location} of write {write_id} to {prefix} was not removed: {error}"
            ),
        }
    }
}

fn build_checkpoint_writer_properties(
    config_options: &ConfigOptions,
    storage_schema: &SchemaRef,
    input_ordering: Option<&LexOrdering>,
) -> Result<(WriterProperties, bool)> {
    check_file_columns(storage_schema.fields().iter().map(|field| field.as_ref()))?;
    let written_schema = normalize_checkpoint_schema(storage_schema);
    let parquet_options = TableParquetOptions {
        global: config_options.execution.parquet.clone(),
        ..Default::default()
    };
    let skip_arrow_metadata = parquet_options.global.skip_arrow_metadata;
    let mut builder = build_writer_properties_builder(&parquet_options, Some(&written_schema))?;
    if let Some(ordering) = input_ordering
        && let Some(sorting) =
            lex_ordering_to_sorting_columns(ordering, &written_schema, &written_schema, false)
                .ok()
                .filter(|columns| !columns.is_empty())
    {
        builder = builder.set_sorting_columns(Some(sorting));
    }
    let props = builder.build();
    check_encoding_compatibility(&props, &written_schema)?;
    Ok((props, skip_arrow_metadata))
}

fn add_checkpoint_rows(row_count: &mut u64, batch_rows: usize) -> Result<()> {
    let added = u64::try_from(batch_rows)
        .map_err(|_| internal_datafusion_err!("checkpoint partition row count is too large"))?;
    *row_count = row_count
        .checked_add(added)
        .ok_or_else(|| internal_datafusion_err!("checkpoint partition row count overflow"))?;
    Ok(())
}

fn checkpoint_metadata_batch(
    output_schema: SchemaRef,
    partition: u64,
    row_count: u64,
    retried: bool,
    path: Option<String>,
    size: u64,
) -> Result<RecordBatch> {
    let metadata = serde_json::to_string(&CheckpointPartitionMetadata {
        partition,
        row_count,
        retried,
        path,
        size,
    })
    .map_err(|error| internal_datafusion_err!("failed to encode checkpoint metadata: {error}"))?;
    let columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![metadata]))];
    Ok(RecordBatch::try_new(output_schema, columns)?)
}

fn rebind_batch_to_storage_names(
    batch: RecordBatch,
    storage_schema: &SchemaRef,
    cached_schema: &mut Option<(SchemaRef, SchemaRef)>,
) -> Result<RecordBatch> {
    if batch.num_columns() != storage_schema.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "checkpoint batch has {} columns, expected {}",
            batch.num_columns(),
            storage_schema.fields().len()
        )));
    }
    let batch_schema = batch.schema();
    if let Some((prev_input, rebound)) = cached_schema
        && Arc::ptr_eq(&batch_schema, prev_input)
    {
        let row_count = batch.num_rows();
        let (_, columns, _) = batch.into_parts();
        return Ok(RecordBatch::try_new_with_options(
            Arc::clone(rebound),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(row_count)),
        )?);
    }
    let names_match = batch_schema
        .fields()
        .iter()
        .zip(storage_schema.fields())
        .all(|(actual, storage)| actual.name() == storage.name());
    if names_match {
        return Ok(batch);
    }
    let row_count = batch.num_rows();
    let (_, columns, _) = batch.into_parts();
    let fields = batch_schema
        .fields()
        .iter()
        .zip(storage_schema.fields())
        .map(|(actual, storage)| {
            Arc::new(
                actual
                    .as_ref()
                    .clone()
                    .with_name(storage.name())
                    .with_nullable(actual.is_nullable() || storage.is_nullable()),
            )
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        storage_schema.metadata().clone(),
    ));
    *cached_schema = Some((batch_schema, Arc::clone(&schema)));
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

async fn write_checkpoint_batch(
    writer: &mut ParquetFileWriter,
    resources: &EncodeResources,
    batch: &RecordBatch,
    reservation: &MemoryReservation,
    pool: &Arc<dyn MemoryPool>,
) -> Result<()> {
    writer.write(batch).await?;
    let size = writer.memory_size();
    resources.record_memory(size);
    if try_reserve(reservation, pool, size)? && !resources.is_over_ceiling() {
        return Ok(());
    }
    writer.wait_for_jobs().await?;
    let size = writer.memory_size();
    resources.record_memory(size);
    if reservation.try_resize(size).is_ok()
        && (!resources.is_over_ceiling() || writer.flushable_size() <= MIN_DYNAMIC_ROW_GROUP_BYTES)
    {
        return Ok(());
    }
    writer.flush().await?;
    let size = writer.memory_size();
    resources.record_memory(size);
    reservation.resize(size);
    Ok(())
}

async fn close_checkpoint_writer(
    writer: ParquetFileWriter,
    guard: &CheckpointWriteAbandonGuard,
) -> Result<(Path, u64, u64)> {
    let store = Arc::clone(&guard.store);
    let state = Arc::clone(&guard.state);
    let cancelled = guard.cancelled.clone();
    tokio::spawn(async move {
        let mut writer = writer;
        tokio::select! {
            biased;
            () = cancelled.cancelled() => return exec_err!("the checkpoint write is canceled"),
            flushed = writer.flush() => flushed?,
        }
        let file = writer.close().await?;
        let abandoned = {
            let mut guard_state = state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard_state.abandoned {
                Some(file.location.clone())
            } else {
                guard_state.written = Some(file.location.clone());
                None
            }
        };
        if let Some(location) = abandoned {
            let _ = delete_files(&store, vec![location]).await;
            return exec_err!("the checkpoint write is canceled");
        }
        Ok((file.location, file.size, file.num_rows))
    })
    .await
    .map_err(|error| DataFusionError::External(Box::new(error)))?
}

#[expect(clippy::too_many_arguments)]
async fn write_checkpoint_partition(
    partition: usize,
    mut input: SendableRecordBatchStream,
    context: Arc<TaskContext>,
    store: Arc<dyn ObjectStore>,
    object_store_url: ObjectStoreUrl,
    prefix: Path,
    storage_schema: SchemaRef,
    writer_props: WriterProperties,
    skip_arrow_metadata: bool,
    output_schema: SchemaRef,
    metrics: ExecutionPlanMetricsSet,
) -> Result<RecordBatch> {
    let retried = TaskAttemptNumber::of(&context).is_some_and(|attempt| attempt > 0);
    let mut row_count = 0_u64;
    let first_batch = loop {
        let Some(batch) = input.next().await else {
            break None;
        };
        let batch = batch?;
        add_checkpoint_rows(&mut row_count, batch.num_rows())?;
        if storage_schema.fields().is_empty() || batch.num_rows() == 0 {
            continue;
        }
        break Some(batch);
    };

    let partition_u64 = u64::try_from(partition)
        .map_err(|_| internal_datafusion_err!("checkpoint partition index is too large"))?;

    // An empty or zero-column partition stays in the descriptor without allocating an object.
    let Some(first_batch) = first_batch else {
        return checkpoint_metadata_batch(
            output_schema,
            partition_u64,
            row_count,
            retried,
            None,
            0,
        );
    };

    let write_id = checkpoint_write_id(&object_store_url, &prefix);
    let guard = CheckpointWriteAbandonGuard::new(Arc::clone(&store), prefix.clone(), write_id);

    let write_result = AssertUnwindSafe(async {
        let location = prefix
            .clone()
            .join(format!("part-{partition:05}-{}.parquet", Uuid::new_v4()));
        let upload = StagedUpload::direct(
            store,
            location.clone(),
            UPLOAD_PART_SIZE,
            MAX_UPLOAD_CONCURRENCY,
        );

        let pool = Arc::clone(context.memory_pool());
        let reservation =
            MemoryConsumer::new(format!("RemoteCheckpointWriteExec[{partition}]")).register(&pool);
        let rows_written = MetricBuilder::new(&metrics).counter("rows_written", partition);
        let bytes_written = MetricBuilder::new(&metrics).counter("bytes_written", partition);
        let files_written = MetricBuilder::new(&metrics).counter("files_written", partition);
        let elapsed_compute = MetricBuilder::new(&metrics).elapsed_compute(partition);
        let resources = Arc::new(EncodeResources::new(
            EncodeLimits::of_process(),
            Arc::clone(&pool),
            elapsed_compute,
        ));
        let mut writer = ParquetFileWriter::try_new(
            upload,
            location,
            Arc::clone(&storage_schema),
            writer_props,
            skip_arrow_metadata,
            UPLOAD_PART_SIZE,
            Arc::clone(&resources),
        )?;

        let mut cached_schema = None;
        let first_batch =
            rebind_batch_to_storage_names(first_batch, &storage_schema, &mut cached_schema)?;
        write_checkpoint_batch(&mut writer, &resources, &first_batch, &reservation, &pool).await?;

        while let Some(batch) = input.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            add_checkpoint_rows(&mut row_count, batch.num_rows())?;
            let batch = rebind_batch_to_storage_names(batch, &storage_schema, &mut cached_schema)?;
            write_checkpoint_batch(&mut writer, &resources, &batch, &reservation, &pool).await?;
        }

        let (location, size, file_rows) = close_checkpoint_writer(writer, &guard).await?;
        resources.record_memory(0);
        reservation.free();

        if file_rows != row_count {
            return Err(internal_datafusion_err!(
                "checkpoint partition {partition} wrote {file_rows} rows, expected {row_count}"
            ));
        }
        rows_written.add(file_rows as usize);
        bytes_written.add(size as usize);
        files_written.add(1);

        checkpoint_metadata_batch(
            output_schema,
            partition_u64,
            row_count,
            retried,
            Some(location.to_string()),
            size,
        )
    })
    .catch_unwind()
    .await
    .unwrap_or_else(|panic| {
        internal_err!(
            "a checkpoint writer task has panicked: {}",
            panic_message(panic.as_ref())
        )
    })?;

    // Atomically transfer ownership of the written file to `InProcessCheckpointFiles`
    // while holding `guard.state`: if `RemoteCheckpointCommitExec` has already closed
    // the write, `take_from_slots` returns `Err` without taking `state.written`, leaving
    // `CheckpointWriteAbandonGuard::drop` armed to delete the file.
    {
        let mut state = guard.state.lock().unwrap_or_else(PoisonError::into_inner);
        match InProcessCheckpointFiles::for_write(&context, &write_id) {
            Some(shared) => {
                shared.take_from_slots(std::slice::from_mut(&mut state.written))?;
            }
            None => {
                state.written.take();
            }
        }
    }
    Ok(write_result)
}

struct CheckpointCommitAbandonGuard {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    write_id: Uuid,
    files: Vec<Path>,
    in_process: InProcessWriteFiles<Path>,
    delete_on_abandon: bool,
    armed: bool,
}

impl CheckpointCommitAbandonGuard {
    fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        write_id: Uuid,
        in_process: InProcessWriteFiles<Path>,
        delete_on_abandon: bool,
    ) -> Self {
        Self {
            store,
            prefix,
            write_id,
            files: Vec::new(),
            in_process,
            delete_on_abandon,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.in_process.close_and_clear();
        self.files.clear();
    }

    fn take_abandoned(&mut self) -> Vec<Path> {
        self.armed = false;
        let mut files = std::mem::take(&mut self.files);
        let shared = self.in_process.close_and_take();
        if !self.delete_on_abandon {
            return Vec::new();
        }
        if !shared.is_empty() {
            let mut seen: HashSet<Path> = files.iter().cloned().collect();
            for file in shared {
                if seen.insert(file.clone()) {
                    files.push(file);
                }
            }
        }
        files
    }

    async fn abort_abandoned(&mut self) {
        let files = self.take_abandoned();
        if files.is_empty() {
            return;
        }
        let store = Arc::clone(&self.store);
        let prefix = self.prefix.clone();
        let write_id = self.write_id;
        let _ = tokio::spawn(async move {
            if let Err(error) = delete_files(&store, files).await {
                log::warn!(
                    "failed to remove uncommitted checkpoint files of write {write_id} under {prefix}: {error}"
                );
            }
        })
        .await;
    }
}

impl Drop for CheckpointCommitAbandonGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let files = self.take_abandoned();
        if files.is_empty() {
            return;
        }
        let store = Arc::clone(&self.store);
        let prefix = self.prefix.clone();
        let write_id = self.write_id;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    if let Err(error) = delete_files(&store, files).await {
                        log::warn!(
                            "failed to remove uncommitted checkpoint files of write {write_id} under {prefix}: {error}"
                        );
                    }
                });
            }
            Err(error) => log::warn!(
                "{} uncommitted checkpoint files of write {write_id} under {prefix} were not removed: {error}",
                files.len()
            ),
        }
    }
}

async fn remove_stray_checkpoint_files(
    store: &Arc<dyn ObjectStore>,
    prefix: &Path,
    keep: &HashSet<Path>,
) {
    let mut stray = Vec::new();
    let mut objects = store.list(Some(prefix));
    while let Some(item) = objects.next().await {
        match item {
            Ok(meta) => {
                if !keep.contains(&meta.location) {
                    stray.push(meta.location);
                }
            }
            Err(object_store::Error::NotFound { .. }) => return,
            Err(error) => {
                log::warn!("failed to list stray checkpoint files under {prefix}: {error}");
                return;
            }
        }
    }
    if stray.is_empty() {
        return;
    }
    if let Err(error) = delete_files(store, stray).await {
        log::warn!("failed to remove stray checkpoint files under {prefix}: {error}");
    }
}

async fn cleanup_failed_checkpoint(
    registry: &RemoteCheckpointRegistry,
    runtime_env: &RuntimeEnv,
    object_store_url: &ObjectStoreUrl,
    prefix: &Path,
    error: DataFusionError,
) -> DataFusionError {
    match registry
        .cleanup_relation(runtime_env, object_store_url, prefix)
        .await
    {
        Ok(()) => error,
        Err(cleanup_error) => internal_datafusion_err!(
            "checkpoint failed: {error}; additionally failed to clean {prefix}: {cleanup_error}"
        ),
    }
}

#[expect(clippy::too_many_arguments)]
async fn commit_checkpoint(
    input: SendableRecordBatchStream,
    context: Arc<TaskContext>,
    store: Arc<dyn ObjectStore>,
    write_id: Uuid,
    in_process: InProcessWriteFiles<Path>,
    relation_id: String,
    object_store_url: ObjectStoreUrl,
    prefix: Path,
    logical_schema: SchemaRef,
    storage_schema: SchemaRef,
    output_partitioning: Partitioning,
    output_ordering: Option<LexOrdering>,
    output_schema: SchemaRef,
) -> Result<RecordBatch> {
    let registry = context.extension::<RemoteCheckpointRegistry>()?;
    let local_mode = TaskAttemptNumber::of(&context).is_none();
    // Declare `guard` before `input` so `input` drops first on cancellation or error,
    // stopping in-process writer tasks before `guard` closes `in_process` (and deletes
    // uncommitted files in local mode).
    let mut guard = CheckpointCommitAbandonGuard::new(
        Arc::clone(&store),
        prefix.clone(),
        write_id,
        in_process,
        local_mode,
    );
    let mut input = input;

    let collected =
        collect_checkpoint_partitions(&mut input, &prefix, &storage_schema, &mut guard.files).await;
    drop(input);

    let (partitions, seen_locations, any_retried) = match collected
        .and_then(|res| WriteCommitGates::begin_publish(&context, &write_id).map(|()| res))
    {
        Ok(res) => res,
        Err(error) => {
            guard.abort_abandoned().await;
            // In distributed mode (`!local_mode`), a failed Stage-1 attempt must NOT delete
            // Stage-0 files (reused by Storage-shuffle Stage-1 retries) or sweep `prefix`
            // (which can overlap with Flight retry attempts). Cleanup is handled by
            // `remove_stray_checkpoint_files` if a retry succeeds, or `AbortedWriteCleanup`
            // if the job permanently fails or is canceled.
            if !local_mode {
                return Err(error);
            }
            return Err(cleanup_failed_checkpoint(
                &registry,
                context.runtime_env().as_ref(),
                &object_store_url,
                &prefix,
                error,
            )
            .await);
        }
    };

    let any_retried =
        any_retried || TaskAttemptNumber::of(&context).is_some_and(|attempt| attempt > 0);
    guard.disarm();
    let runtime_env = context.runtime_env();
    let publish_task = tokio::spawn(async move {
        if any_retried {
            remove_stray_checkpoint_files(&store, &prefix, &seen_locations).await;
        }

        let output_partitioning =
            checkpoint_partitioning_with_count(output_partitioning, partitions.len());
        if let Err(error) = registry.insert(RemoteCheckpointDescriptor {
            relation_id,
            object_store_url: object_store_url.clone(),
            prefix: prefix.clone(),
            logical_schema,
            storage_schema,
            output_partitioning,
            output_ordering,
            partitions,
        }) {
            return Err(cleanup_failed_checkpoint(
                &registry,
                runtime_env.as_ref(),
                &object_store_url,
                &prefix,
                error,
            )
            .await);
        }

        Ok(RecordBatch::new_empty(output_schema))
    });

    match publish_task.await {
        Ok(result) => result.map_err(NonRetryableError::wrap),
        Err(join_error) => Err(NonRetryableError::wrap(DataFusionError::External(
            Box::new(join_error),
        ))),
    }
}

async fn collect_checkpoint_partitions(
    stream: &mut SendableRecordBatchStream,
    relation_prefix: &Path,
    storage_schema: &Schema,
    written_out: &mut Vec<Path>,
) -> Result<(Vec<RemoteCheckpointPartition>, HashSet<Path>, bool)> {
    let mut partitions = BTreeMap::new();
    let mut seen_locations = HashSet::new();
    let mut any_retried = false;

    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_columns() != 1 {
            return Err(internal_datafusion_err!(
                "checkpoint returned {} metadata columns instead of 1",
                batch.num_columns()
            ));
        }
        let metadata_values = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                internal_datafusion_err!("invalid checkpoint {METADATA_COLUMN} column")
            })?;
        for row in 0..batch.num_rows() {
            if metadata_values.is_null(row) {
                return Err(internal_datafusion_err!(
                    "checkpoint returned null metadata"
                ));
            }
            let CheckpointPartitionMetadata {
                partition,
                row_count,
                retried,
                path,
                size,
            } = serde_json::from_str(metadata_values.value(row)).map_err(|error| {
                internal_datafusion_err!("invalid checkpoint metadata JSON: {error}")
            })?;
            any_retried |= retried;
            let partition = usize::try_from(partition)
                .map_err(|_| internal_datafusion_err!("checkpoint partition index is too large"))?;
            let file = if let Some(raw_path) = path {
                let location = Path::parse(raw_path).map_err(|error| {
                    internal_datafusion_err!("invalid checkpoint object location: {error}")
                })?;
                // Record the written path immediately so `CheckpointCommitAbandonGuard`
                // deletes it if any subsequent validation check fails.
                written_out.push(location.clone());

                if storage_schema.fields().is_empty() {
                    return Err(internal_datafusion_err!(
                        "zero-column checkpoint partition {partition} returned a file"
                    ));
                }
                if size == 0 || row_count == 0 {
                    return Err(internal_datafusion_err!(
                        "checkpoint partition {partition} has invalid file size ({size}) or row count ({row_count})"
                    ));
                }
                validate_partition_location(relation_prefix, partition, &location)?;
                if !seen_locations.insert(location.clone()) {
                    return Err(internal_datafusion_err!(
                        "checkpoint returned duplicate file location {location}"
                    ));
                }
                Some(RemoteCheckpointFile { location, size })
            } else {
                if size != 0 {
                    return Err(internal_datafusion_err!(
                        "checkpoint partition {partition} without a file has non-zero size ({size})"
                    ));
                }
                if row_count != 0 && !storage_schema.fields().is_empty() {
                    return Err(internal_datafusion_err!(
                        "non-empty checkpoint partition {partition} is missing a file"
                    ));
                }
                None
            };
            if partitions
                .insert(
                    partition,
                    RemoteCheckpointPartition {
                        partition,
                        row_count,
                        file,
                    },
                )
                .is_some()
            {
                return Err(internal_datafusion_err!(
                    "checkpoint returned duplicate partition {partition}"
                ));
            }
        }
    }
    if partitions.is_empty() {
        return Err(internal_datafusion_err!(
            "checkpoint did not return partition 0"
        ));
    }
    let ordered = partitions
        .into_iter()
        .enumerate()
        .map(|(expected, (partition, value))| {
            if partition != expected {
                return Err(internal_datafusion_err!(
                    "checkpoint did not return partition {expected}"
                ));
            }
            Ok(value)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((ordered, seen_locations, any_retried))
}

fn checkpoint_partitioning_with_count(
    partitioning: Partitioning,
    partition_count: usize,
) -> Partitioning {
    match partitioning {
        Partitioning::RoundRobinBatch(_) => Partitioning::RoundRobinBatch(partition_count),
        Partitioning::Hash(expressions, expected) if expected == partition_count => {
            Partitioning::Hash(expressions, partition_count)
        }
        Partitioning::Hash(_, _) => Partitioning::UnknownPartitioning(partition_count),
        Partitioning::Range(range) if range.partition_count() == partition_count => {
            Partitioning::Range(range)
        }
        Partitioning::Range(_) => Partitioning::UnknownPartitioning(partition_count),
        Partitioning::UnknownPartitioning(_) => Partitioning::UnknownPartitioning(partition_count),
    }
}

fn validate_partition_location(
    relation_prefix: &Path,
    partition: usize,
    location: &Path,
) -> Result<()> {
    let Some(filename) = location.filename() else {
        return Err(internal_datafusion_err!(
            "checkpoint returned an invalid object for partition {partition}: {location}"
        ));
    };
    let prefix = format!("part-{partition:05}-");
    let file_id = filename.strip_circumfix(&prefix, ".parquet");
    let valid_file_id = file_id.is_some_and(|value| Uuid::parse_str(value).is_ok());
    if !location.prefix_matches(relation_prefix)
        || location.parts_count() != relation_prefix.parts_count() + 1
        || !valid_file_id
    {
        return Err(internal_datafusion_err!(
            "checkpoint returned unexpected object {location} for partition {partition}"
        ));
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{
        BooleanArray, DictionaryArray, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
        ListViewArray, RunArray, StructArray, UInt32Array,
    };
    use datafusion::arrow::compute::{SortOptions, cast, concat_batches, take};
    use datafusion::arrow::datatypes::{Int8Type, Int16Type, Int64Type, IntervalUnit};
    use datafusion::common::parquet_config::DFParquetEncoding;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::parquet::file::metadata::SortingColumn;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_datasource::source::DataSourceExec;
    use datafusion_datasource::{PartitionedFile, TableSchema};
    use object_store::PutPayload;
    use object_store::multipart::MultipartStore;
    use sail_common_datafusion::scan::with_parquet_options;
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;

    use super::*;
    use crate::listing::commit::AbortedWriteCleanup;
    use crate::listing::testing::{FaultStore, Mode};

    fn context_with_fault_store(
        mode: Mode,
        registry: Option<Arc<RemoteCheckpointRegistry>>,
    ) -> Result<(SessionContext, Arc<FaultStore>, ObjectStoreUrl)> {
        let store = FaultStore::new();
        let object_store_url = ObjectStoreUrl::parse("memory://")?;
        let mut config = SessionConfig::new();
        if let Some(registry) = registry {
            config = config.with_extension(registry);
        }
        if matches!(mode, Mode::Multipart) {
            let multipart: Arc<dyn MultipartStore> = Arc::clone(&store) as _;
            config = config.with_extension(Arc::new(MultipartStoreProvider::new(move |_| {
                Ok(Some(Arc::clone(&multipart)))
            })));
        }
        let context = SessionContext::new_with_config(config);
        context
            .runtime_env()
            .register_object_store(object_store_url.as_ref(), Arc::clone(&store) as _);
        Ok((context, store, object_store_url))
    }

    fn partition_metadata(batch: &RecordBatch) -> CheckpointPartitionMetadata {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("metadata column");
        serde_json::from_str(values.value(0)).expect("valid checkpoint metadata")
    }

    #[derive(Debug)]
    struct FailingPartitionExec {
        schema: SchemaRef,
        good_batches: Vec<RecordBatch>,
        properties: Arc<PlanProperties>,
    }

    impl FailingPartitionExec {
        fn new(schema: SchemaRef, good_batches: Vec<RecordBatch>) -> Self {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(2),
                EmissionType::Final,
                Boundedness::Bounded,
            ));
            Self {
                schema,
                good_batches,
                properties,
            }
        }
    }

    impl DisplayAs for FailingPartitionExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "FailingPartitionExec")
        }
    }

    impl ExecutionPlan for FailingPartitionExec {
        fn name(&self) -> &str {
            "FailingPartitionExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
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
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let schema = Arc::clone(&self.schema);
            if partition == 0 {
                let batches = self.good_batches.clone();
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    stream::iter(batches.into_iter().map(Ok)),
                )))
            } else {
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    stream::once(async {
                        tokio::task::yield_now().await;
                        exec_err!("injected upstream partition failure")
                    }),
                )))
            }
        }
    }

    #[test]
    fn storage_schema_uses_positional_names_and_preserves_metadata() {
        let logical = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("value", DataType::Int64, false)
                    .with_metadata([("field-key", "field-value")]),
                Field::new("value", DataType::Utf8, true),
            ],
            [("schema-key", "schema-value")],
        ));

        let storage = checkpoint_storage_schema(&logical);

        assert_eq!(storage.field(0).name(), "_c0");
        assert_eq!(storage.field(1).name(), "_c1");
        assert_eq!(storage.field(0).metadata(), logical.field(0).metadata());
        assert_eq!(storage.metadata(), logical.metadata());

        let empty = checkpoint_storage_schema(&Arc::new(Schema::empty()));
        assert!(empty.fields().is_empty());
    }

    #[tokio::test]
    async fn writes_a_partition_directly_without_head_or_rename() -> Result<()> {
        for mode in Mode::ALL {
            let logical_schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                false,
            )]));
            let storage_schema = checkpoint_storage_schema(&logical_schema);
            let batch = RecordBatch::try_new(
                Arc::clone(&logical_schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )?;
            let input = MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                Arc::clone(&logical_schema),
                None,
            )?;
            let (context, fault_store, object_store_url) = context_with_fault_store(mode, None)?;
            let prefix = Path::from("checkpoint");
            let checkpoint = RemoteCheckpointWriteExec::try_new(
                input,
                object_store_url,
                prefix,
                storage_schema,
                None,
            )?;

            let mut output = checkpoint.execute(0, context.task_ctx())?;
            let commit = output.next().await.expect("commit batch")?;
            let metadata = partition_metadata(&commit);
            assert_eq!(metadata.partition, 0);
            assert_eq!(metadata.row_count, 3);
            assert!(metadata.size > 0);
            assert_eq!(
                fault_store.count("HEAD"),
                0,
                "no extra HEAD RPC in {mode:?}"
            );
            assert_eq!(
                fault_store.count("RENAME"),
                0,
                "no RENAME/COPY RPC in {mode:?}"
            );
            assert!(fault_store.open_uploads().is_empty());

            let location = Path::parse(metadata.path.expect("checkpoint file path"))
                .expect("valid checkpoint path");
            assert!(
                location
                    .filename()
                    .is_some_and(|name| name.starts_with("part-00000-"))
            );

            let bytes = fault_store
                .inner()
                .get(&location)
                .await
                .map_err(|error| DataFusionError::ObjectStore(Box::new(error)))?
                .bytes()
                .await
                .map_err(|error| DataFusionError::ObjectStore(Box::new(error)))?;
            let rows = ParquetRecordBatchReaderBuilder::try_new(bytes)?
                .build()?
                .map(|batch| batch.map(|batch| batch.num_rows()))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            assert_eq!(rows, vec![3]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn empty_partition_does_not_create_an_object() -> Result<()> {
        for mode in Mode::ALL {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                false,
            )]));
            let input = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
            let (context, fault_store, object_store_url) = context_with_fault_store(mode, None)?;
            let checkpoint = RemoteCheckpointWriteExec::try_new(
                input,
                object_store_url,
                Path::from("checkpoint"),
                schema,
                None,
            )?;

            let mut output = checkpoint.execute(0, context.task_ctx())?;
            let commit = output.next().await.expect("commit batch")?;
            let metadata = partition_metadata(&commit);
            assert!(metadata.path.is_none());
            assert_eq!(metadata.size, 0);
            assert_eq!(metadata.row_count, 0);
            assert!(fault_store.objects().await?.is_empty());
            assert!(fault_store.open_uploads().is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn zero_column_partition_records_rows_without_an_object() -> Result<()> {
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&schema),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )?;
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        let (context, fault_store, _) =
            context_with_fault_store(Mode::Rename, Some(Arc::clone(&registry)))?;
        let (object_store_url, prefix) =
            registry.resolve_relation(context.runtime_env().as_ref(), "zero-columns")?;
        let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
            input,
            object_store_url.clone(),
            prefix.clone(),
            Arc::clone(&schema),
            None,
        )?);
        let checkpoint = RemoteCheckpointCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            "zero-columns".to_string(),
            object_store_url,
            prefix,
            Arc::clone(&schema),
            schema,
            Partitioning::UnknownPartitioning(1),
            None,
        );

        let mut output = checkpoint.execute(0, context.task_ctx())?;
        output.next().await.expect("checkpoint commit batch")?;
        let descriptor = registry
            .get("zero-columns")?
            .expect("checkpoint descriptor must be published");
        assert_eq!(descriptor.partitions[0].row_count, 3);
        assert!(descriptor.partitions[0].file.is_none());
        assert!(fault_store.objects().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn commit_publishes_checkpoint_and_registry_cleans_it() -> Result<()> {
        for mode in Mode::ALL {
            let logical_schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                false,
            )]));
            let storage_schema = checkpoint_storage_schema(&logical_schema);
            let batch = RecordBatch::try_new(
                Arc::clone(&logical_schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )?;
            let input = MemorySourceConfig::try_new_exec(
                &[vec![batch], vec![]],
                Arc::clone(&logical_schema),
                None,
            )?;
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(mode, Some(Arc::clone(&registry)))?;
            let (object_store_url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "relation")?;
            let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
                input,
                object_store_url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                None,
            )?);
            let commit = RemoteCheckpointCommitExec::new(
                Arc::new(CoalescePartitionsExec::new(writer)),
                "relation".to_string(),
                object_store_url,
                prefix.clone(),
                Arc::clone(&logical_schema),
                storage_schema,
                Partitioning::UnknownPartitioning(1),
                None,
            );

            let mut output = commit.execute(0, context.task_ctx())?;
            output.next().await.expect("checkpoint commit batch")?;
            let descriptor = registry
                .get("relation")?
                .expect("checkpoint descriptor must be published");
            assert!(matches!(
                descriptor.output_partitioning,
                Partitioning::UnknownPartitioning(2)
            ));
            assert_eq!(descriptor.partitions.len(), 2);
            assert_eq!(descriptor.partitions[0].row_count, 3);
            assert_eq!(descriptor.partitions[1].row_count, 0);
            assert!(descriptor.partitions[0].file.is_some());
            assert!(descriptor.partitions[1].file.is_none());
            assert_eq!(fault_store.objects().await?.len(), 1);
            assert!(fault_store.open_uploads().is_empty());

            registry
                .cleanup_session(context.runtime_env().as_ref())
                .await?;
            assert!(registry.get("relation")?.is_none());
            assert!(fault_store.objects().await?.is_empty());
            assert!(
                registry
                    .resolve_relation(context.runtime_env().as_ref(), "another")
                    .is_err()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_parquet_options_fail_cleanly_even_on_zero_row_and_zero_column_checkpoints()
    -> Result<()> {
        let utf8_schema = Arc::new(Schema::new(vec![Field::new("_c0", DataType::Utf8, true)]));
        let empty_schema = Arc::new(Schema::empty());

        let mut bad_configs: Vec<(&str, ConfigOptions, SchemaRef)> = Vec::new();
        {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.max_row_group_size = 0;
            bad_configs.push((
                "max_row_group_size=0",
                cfg.clone(),
                Arc::clone(&utf8_schema),
            ));
            bad_configs.push((
                "max_row_group_size=0 (0 cols)",
                cfg,
                Arc::clone(&empty_schema),
            ));
        }
        {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.column_index_truncate_length = Some(0);
            bad_configs.push((
                "column_index_truncate_length=0",
                cfg,
                Arc::clone(&utf8_schema),
            ));
        }
        {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.statistics_truncate_length = Some(0);
            bad_configs.push((
                "statistics_truncate_length=0",
                cfg,
                Arc::clone(&utf8_schema),
            ));
        }
        for fpp in [0.0, 1.0, -0.5, f64::NAN] {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.bloom_filter_fpp = Some(fpp);
            bad_configs.push(("bloom_filter_fpp", cfg, Arc::clone(&utf8_schema)));
        }
        {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.encoding = Some(DFParquetEncoding::RleDictionary);
            bad_configs.push(("encoding=rle_dictionary", cfg, Arc::clone(&utf8_schema)));
        }
        {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.encoding = Some(DFParquetEncoding::DeltaBinaryPacked);
            bad_configs.push((
                "encoding=delta_binary_packed on Utf8",
                cfg,
                Arc::clone(&utf8_schema),
            ));
        }
        {
            let mut cfg = ConfigOptions::default();
            cfg.execution.parquet.content_defined_chunking.enabled = true;
            cfg.execution
                .parquet
                .content_defined_chunking
                .min_chunk_size = 0;
            bad_configs.push(("cdc min_chunk_size=0", cfg, Arc::clone(&utf8_schema)));
        }

        for (label, cfg, schema) in bad_configs {
            let plan_err =
                RemoteCheckpointWriteExec::validate_session_parquet_options(&cfg, &schema);
            assert!(
                matches!(plan_err, Err(DataFusionError::Configuration(_))),
                "expected Configuration error at plan time for {label}, got {plan_err:?}"
            );

            // Also verify `execute()` fails on a 0-row stream without panicking.
            let input = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
            let object_store_url = ObjectStoreUrl::parse("memory://")?;
            let writer = RemoteCheckpointWriteExec::try_new(
                input,
                object_store_url.clone(),
                Path::from("checkpoint"),
                Arc::clone(&schema),
                None,
            )?;
            let context = SessionContext::new_with_config(SessionConfig::from(cfg));
            context.runtime_env().register_object_store(
                object_store_url.as_ref(),
                Arc::new(object_store::memory::InMemory::new()),
            );
            let exec_err = writer.execute(0, context.task_ctx());
            assert!(
                matches!(exec_err, Err(DataFusionError::Configuration(_))),
                "expected Configuration error on 0-row execute for {label}"
            );
        }
        Ok(())
    }

    #[test]
    fn unsupported_column_types_fail_cleanly_at_plan_time_on_zero_rows() -> Result<()> {
        for bad_type in [
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::FixedSizeBinary(0),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("_c0", bad_type, true)]));
            let input = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
            let object_store_url = ObjectStoreUrl::parse("memory://")?;
            let res = RemoteCheckpointWriteExec::try_new(
                input,
                object_store_url,
                Path::from("checkpoint"),
                schema,
                None,
            );
            assert!(matches!(res, Err(DataFusionError::NotImplemented(_))));
        }
        Ok(())
    }

    #[tokio::test]
    async fn dictionary_and_run_end_encoded_columns_normalize_and_round_trip_across_batches()
    -> Result<()> {
        let dict_bool_type =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean));
        let dict_i64_type =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64));
        let dict_utf8_type =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let ree_i64_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int64, true)),
        );
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("b", dict_bool_type, true),
            Field::new("n", dict_i64_type, false),
            Field::new("s", dict_utf8_type, false),
            Field::new("r", ree_i64_type, false),
        ]));
        let raw_storage = checkpoint_storage_schema(&logical_schema);
        let (norm_logical, norm_storage) =
            RemoteCheckpointWriteExec::normalize_checkpoint_schemas(&logical_schema, &raw_storage);

        assert_eq!(norm_logical.field(0).data_type(), &DataType::Boolean);
        assert_eq!(norm_logical.field(1).data_type(), &DataType::Int64);
        assert_eq!(
            norm_logical.field(2).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(norm_logical.field(3).data_type(), &DataType::Int64);
        assert!(norm_logical.field(3).is_nullable());

        // Three batches x 20,000 rows = 60,000 rows (> i16::MAX = 32,767 for REE),
        // with 300 distinct i64 and string dictionary values across batches (> i8::MAX = 127).
        let mut batches = Vec::with_capacity(3);
        for b in 0..3_i64 {
            let rows = 20_000_usize;
            let bool_values = BooleanArray::from(vec![Some(false), Some(true), None]);
            let bool_keys = Int8Array::from_iter_values((0..rows).map(|i| (i % 3) as i8));
            let col_b: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(
                bool_keys,
                Arc::new(bool_values),
            )?);

            let int_values = Int64Array::from_iter_values((b * 100)..((b + 1) * 100));
            let int_keys = Int8Array::from_iter_values((0..rows).map(|i| (i % 100) as i8));
            let col_n: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(
                int_keys,
                Arc::new(int_values),
            )?);

            let str_values = StringArray::from_iter_values(
                ((b * 100)..((b + 1) * 100)).map(|v| format!("val-{v:04}")),
            );
            let str_keys = Int8Array::from_iter_values((0..rows).map(|i| (i % 100) as i8));
            let col_s: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(
                str_keys,
                Arc::new(str_values),
            )?);

            let run_ends = Int16Array::from(vec![10_000_i16, 20_000_i16]);
            let run_vals = Int64Array::from(vec![Some(b * 10 + 1), None]);
            let col_r: ArrayRef = Arc::new(RunArray::<Int16Type>::try_new(&run_ends, &run_vals)?);

            batches.push(RecordBatch::try_new(
                Arc::clone(&logical_schema),
                vec![col_b, col_n, col_s, col_r],
            )?);
        }

        let input =
            MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&logical_schema), None)?;
        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        let (context, fault_store, _) =
            context_with_fault_store(Mode::Multipart, Some(Arc::clone(&registry)))?;
        let (object_store_url, prefix) =
            registry.resolve_relation(context.runtime_env().as_ref(), "dict-ree")?;

        let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
            input,
            object_store_url.clone(),
            prefix.clone(),
            Arc::clone(&norm_storage),
            None,
        )?);
        let commit = RemoteCheckpointCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            "dict-ree".to_string(),
            object_store_url,
            prefix,
            norm_logical,
            norm_storage,
            Partitioning::UnknownPartitioning(1),
            None,
        );
        let _ = collect(Arc::new(commit), context.task_ctx()).await?;
        assert!(fault_store.open_uploads().is_empty());

        let descriptor = registry
            .get("dict-ree")?
            .expect("published dict-ree descriptor");
        let file = descriptor.partitions[0]
            .file
            .as_ref()
            .expect("written checkpoint file");
        let source = with_parquet_options(
            ParquetSource::new(TableSchema::from(Arc::clone(&descriptor.storage_schema))),
            TableParquetOptions::default(),
        );
        let scan =
            FileScanConfigBuilder::new(descriptor.object_store_url.clone(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
                    file.location.to_string(),
                    file.size,
                )])])
                .build();
        let read_batches = collect(
            Arc::new(DataSourceExec::new(Arc::new(scan))),
            context.task_ctx(),
        )
        .await?;
        let combined = concat_batches(&descriptor.storage_schema, &read_batches)?;
        assert_eq!(combined.num_rows(), 60_000);
        assert_eq!(
            combined
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(59_999),
            299
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_view_with_cdc_and_non_monotonic_offsets_round_trips() -> Result<()> {
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..64_i64).map(|i| match i % 5 {
                2 => None,
                4 => Some(vec![]),
                _ => Some(vec![Some(i), None, Some(i * 10)]),
            }),
        ));
        let item = Arc::new(Field::new_list_field(DataType::Int64, true));
        let views = cast(&lists, &DataType::ListView(Arc::clone(&item)))?;
        let large_views = cast(&lists, &DataType::LargeListView(Arc::clone(&item)))?;
        let reversed = UInt32Array::from_iter_values((0..64_u32).rev());
        let rev_views = take(&views, &reversed, None)?;
        let rev_large = take(&large_views, &reversed, None)?;
        // Verify offsets are reversed (non-monotonic).
        assert!(rev_views.as_any().downcast_ref::<ListViewArray>().is_some());

        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("lv", rev_views.data_type().clone(), true),
            Field::new("llv", rev_large.data_type().clone(), true),
        ]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let batch = RecordBatch::try_new(
            Arc::clone(&logical_schema),
            vec![Arc::clone(&rev_views), Arc::clone(&rev_large)],
        )?;
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&logical_schema), None)?;

        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        let mut cfg = ConfigOptions::default();
        cfg.execution.parquet.content_defined_chunking.enabled = true;
        let store = FaultStore::new();
        let object_store_url = ObjectStoreUrl::parse("memory://")?;
        let session_cfg = SessionConfig::from(cfg).with_extension(Arc::clone(&registry));
        let context = SessionContext::new_with_config(session_cfg);
        context
            .runtime_env()
            .register_object_store(object_store_url.as_ref(), Arc::clone(&store) as _);

        let (url, prefix) =
            registry.resolve_relation(context.runtime_env().as_ref(), "listview-cdc")?;
        let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
            input,
            url.clone(),
            prefix.clone(),
            Arc::clone(&storage_schema),
            None,
        )?);
        let commit = RemoteCheckpointCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            "listview-cdc".to_string(),
            url,
            prefix,
            Arc::clone(&logical_schema),
            storage_schema,
            Partitioning::UnknownPartitioning(1),
            None,
        );
        let _ = collect(Arc::new(commit), context.task_ctx()).await?;
        let descriptor = registry
            .get("listview-cdc")?
            .expect("published listview-cdc descriptor");
        let file = descriptor.partitions[0].file.as_ref().expect("file");
        let source = with_parquet_options(
            ParquetSource::new(TableSchema::from(Arc::clone(&descriptor.storage_schema))),
            TableParquetOptions::default(),
        );
        let scan =
            FileScanConfigBuilder::new(descriptor.object_store_url.clone(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
                    file.location.to_string(),
                    file.size,
                )])])
                .build();
        let read_batches = collect(
            Arc::new(DataSourceExec::new(Arc::new(scan))),
            context.task_ctx(),
        )
        .await?;
        let combined = concat_batches(&descriptor.storage_schema, &read_batches)?;
        assert_eq!(combined.num_rows(), 64);
        assert_eq!(
            &cast(combined.column(0), &DataType::List(Arc::clone(&item)))?,
            &cast(&rev_views, &DataType::List(item))?
        );
        Ok(())
    }

    #[tokio::test]
    async fn sorted_checkpoint_records_parquet_sorting_columns_with_duplicate_logical_names()
    -> Result<()> {
        // Column 0 is a nested 2-leaf struct, columns 1 and 2 share duplicate logical name `"dup"`.
        // Sorting by column index 2 (`DESC NULLS LAST`) must map to `_c2` -> Parquet leaf index 3!
        let struct_fields: datafusion::arrow::datatypes::Fields = vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]
        .into();
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("nested", DataType::Struct(struct_fields.clone()), false),
            Field::new("dup", DataType::Int64, false),
            Field::new("dup", DataType::Int64, false),
        ]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let nested = StructArray::try_new(
            struct_fields,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![4, 5, 6])),
            ],
            None,
        )?;
        let batch = RecordBatch::try_new(
            Arc::clone(&logical_schema),
            vec![
                Arc::new(nested),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(Int64Array::from(vec![300, 200, 100])),
            ],
        )?;
        let ordering = LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("dup", 2)),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )])
        .expect("non-empty ordering");
        // Attach the declared ordering on MemorySourceConfig so required_input_ordering is satisfied.
        let memory =
            MemorySourceConfig::try_new(&[vec![batch]], Arc::clone(&logical_schema), None)?
                .try_with_sort_information(vec![ordering.clone()])?;
        let ordered_input: Arc<dyn ExecutionPlan> = Arc::new(DataSourceExec::new(Arc::new(memory)));

        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        let (context, fault_store, _) =
            context_with_fault_store(Mode::Rename, Some(Arc::clone(&registry)))?;
        let (url, prefix) =
            registry.resolve_relation(context.runtime_env().as_ref(), "sorted-dup")?;
        let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
            ordered_input,
            url.clone(),
            prefix.clone(),
            Arc::clone(&storage_schema),
            Some(ordering),
        )?);
        let commit = RemoteCheckpointCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            "sorted-dup".to_string(),
            url,
            prefix,
            logical_schema,
            storage_schema,
            Partitioning::UnknownPartitioning(1),
            None,
        );
        let _ = collect(Arc::new(commit), context.task_ctx()).await?;
        let descriptor = registry.get("sorted-dup")?.expect("descriptor");
        let file = descriptor.partitions[0].file.as_ref().expect("file");
        let bytes = fault_store
            .inner()
            .get(&file.location)
            .await
            .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?
            .bytes()
            .await
            .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        assert_eq!(
            reader.metadata().row_group(0).sorting_columns(),
            Some(&vec![SortingColumn {
                column_idx: 3,
                descending: true,
                nulls_first: false,
            }])
        );
        Ok(())
    }

    #[tokio::test]
    async fn failed_or_aborted_checkpoint_cleans_up_staged_files_and_uploads() -> Result<()> {
        let logical_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let batch = RecordBatch::try_new(
            Arc::clone(&logical_schema),
            vec![Arc::new(Int32Array::from(vec![10, 20, 30]))],
        )?;

        // 1. Upstream partition 1 fails after partition 0 stages a file (`Rename` & `Multipart`).
        for mode in Mode::ALL {
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(mode, Some(Arc::clone(&registry)))?;
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "failing")?;
            let failing_input: Arc<dyn ExecutionPlan> = Arc::new(FailingPartitionExec::new(
                Arc::clone(&logical_schema),
                vec![batch.clone()],
            ));
            let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
                failing_input,
                url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                None,
            )?);
            let commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                Arc::new(CoalescePartitionsExec::new(writer)),
                "failing".to_string(),
                url,
                prefix,
                Arc::clone(&logical_schema),
                Arc::clone(&storage_schema),
                Partitioning::UnknownPartitioning(2),
                None,
            ));

            let res = collect(commit, context.task_ctx()).await;
            assert!(res.is_err(), "expected failure in {mode:?}");
            assert!(registry.get("failing")?.is_none());
            assert_eq!(
                fault_store.objects().await?,
                Vec::<String>::new(),
                "{mode:?}"
            );
            assert_eq!(fault_store.open_uploads(), Vec::<String>::new(), "{mode:?}");
        }

        // 2. Stage-0 abort across BOTH `Rename` and `Multipart` before `RemoteCheckpointCommitExec`
        // runs (`AbortedWriteCleanup` sweeps the entire isolated checkpoint prefix).
        for mode in Mode::ALL {
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(mode, Some(Arc::clone(&registry)))?;
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "stage0-abort")?;
            let input = MemorySourceConfig::try_new_exec(
                &[vec![batch.clone()]],
                Arc::clone(&logical_schema),
                None,
            )?;
            let writer_exec = Arc::new(RemoteCheckpointWriteExec::try_new(
                input,
                url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                None,
            )?);
            let commit_plan: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                Arc::new(CoalescePartitionsExec::new(
                    Arc::clone(&writer_exec) as Arc<dyn ExecutionPlan>
                )),
                "stage0-abort".to_string(),
                url,
                prefix,
                Arc::clone(&logical_schema),
                Arc::clone(&storage_schema),
                Partitioning::UnknownPartitioning(1),
                None,
            ));
            let (gated_ctx, cleanups) =
                AbortedWriteCleanup::from_plan(&commit_plan, &context.task_ctx())?;
            assert_eq!(cleanups.len(), 1, "expected cleanup in {mode:?}");

            // Simulate worker Stage 0 finishing partition 0, leaving an uncommitted file under `prefix`.
            let mut stage0 = writer_exec.execute(0, Arc::clone(&gated_ctx))?;
            let _ = stage0.next().await.expect("stage0 metadata")?;
            assert_eq!(fault_store.objects().await?.len(), 1, "{mode:?}");

            // Job aborts before Stage 1 runs -> `AbortedWriteCleanup::run()` sweeps `prefix`.
            for cleanup in &cleanups {
                cleanup.run().await;
            }
            assert_eq!(
                fault_store.objects().await?,
                Vec::<String>::new(),
                "{mode:?}"
            );
            assert_eq!(fault_store.open_uploads(), Vec::<String>::new(), "{mode:?}");
        }

        // 3. Tight `FairSpillPool` Two-Tier memory pressure flushes row groups cleanly.
        {
            let large_batch = RecordBatch::try_new(
                Arc::clone(&logical_schema),
                vec![Arc::new(Int32Array::from_iter_values(0..50_000))],
            )?;
            let input = MemorySourceConfig::try_new_exec(
                &[vec![large_batch.clone(), large_batch]],
                Arc::clone(&logical_schema),
                None,
            )?;
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::new(FairSpillPool::new(8 * 1024 * 1024)))
                .build_arc()?;
            let store = FaultStore::new();
            let object_store_url = ObjectStoreUrl::parse("memory://")?;
            runtime.register_object_store(object_store_url.as_ref(), Arc::clone(&store) as _);
            let config = SessionConfig::new().with_extension(Arc::clone(&registry));
            let context = SessionContext::new_with_config_rt(config, runtime);
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "mem-pressure")?;
            let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
                input,
                url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                None,
            )?);
            let commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                Arc::new(CoalescePartitionsExec::new(writer)),
                "mem-pressure".to_string(),
                url,
                prefix,
                logical_schema,
                storage_schema,
                Partitioning::UnknownPartitioning(1),
                None,
            ));
            let _ = collect(commit, context.task_ctx()).await?;
            let descriptor = registry.get("mem-pressure")?.expect("descriptor");
            assert_eq!(descriptor.partitions[0].row_count, 100_000);
        }

        Ok(())
    }

    #[tokio::test]
    async fn retried_partition_commit_removes_stray_attempt_files_under_prefix() -> Result<()> {
        let logical_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let batch = RecordBatch::try_new(
            Arc::clone(&logical_schema),
            vec![Arc::new(Int32Array::from(vec![10, 20, 30]))],
        )?;
        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        let (context, fault_store, _) =
            context_with_fault_store(Mode::Rename, Some(Arc::clone(&registry)))?;
        let (url, prefix) = registry.resolve_relation(context.runtime_env().as_ref(), "retried")?;

        // Seed a stray object from a failed earlier attempt under the same relation prefix.
        let stray = prefix
            .clone()
            .join(format!("part-00000-{}.parquet", Uuid::new_v4()));
        fault_store
            .inner()
            .put(&stray, PutPayload::from_static(b"stale-attempt"))
            .await
            .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;

        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&logical_schema), None)?;
        let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
            input,
            url.clone(),
            prefix.clone(),
            Arc::clone(&storage_schema),
            None,
        )?);
        let commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            "retried".to_string(),
            url,
            prefix,
            logical_schema,
            storage_schema,
            Partitioning::UnknownPartitioning(1),
            None,
        ));
        let retried_ctx =
            task_context_with_extension(&context.task_ctx(), Arc::new(TaskAttemptNumber(1)));
        let _ = collect(commit, retried_ctx).await?;

        let descriptor = registry.get("retried")?.expect("descriptor");
        let surviving = descriptor.partitions[0]
            .file
            .as_ref()
            .expect("surviving file")
            .location
            .to_string();
        assert_eq!(fault_store.objects().await?, vec![surviving]);
        Ok(())
    }

    /// Reproduces the multi-thread race where `RemoteCheckpointCommitExec` drops/abandons
    /// `InProcessCheckpointFiles` BEFORE a sibling `RemoteCheckpointWriteExec` task hands
    /// off its written file: the closed registry rejects `take_from_slots` without taking
    /// `state.written`, so `CheckpointWriteAbandonGuard::drop` deletes the written file.
    #[tokio::test]
    async fn late_checkpoint_writer_after_commit_abandon_deletes_written_file() -> Result<()> {
        #[derive(Debug)]
        struct CaptureCtxStream {
            schema: SchemaRef,
            tx: Mutex<Option<tokio::sync::oneshot::Sender<Arc<TaskContext>>>>,
        }

        impl PartitionStream for CaptureCtxStream {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                if let Some(tx) = self
                    .tx
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                {
                    let _ = tx.send(ctx);
                }
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    stream::pending(),
                ))
            }
        }

        let logical_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let batch = RecordBatch::try_new(
            Arc::clone(&logical_schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;

        for mode in Mode::ALL {
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(mode, Some(Arc::clone(&registry)))?;
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "late-writer")?;
            let input = MemorySourceConfig::try_new_exec(
                &[vec![batch.clone()]],
                Arc::clone(&logical_schema),
                None,
            )?;
            let writer = Arc::new(RemoteCheckpointWriteExec::try_new(
                input,
                url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                None,
            )?);

            let meta_schema = checkpoint_metadata_schema();
            let (ctx_tx, ctx_rx) = tokio::sync::oneshot::channel();
            let child = StreamingTableExec::try_new(
                Arc::clone(&meta_schema),
                vec![Arc::new(CaptureCtxStream {
                    schema: meta_schema,
                    tx: Mutex::new(Some(ctx_tx)),
                })],
                None,
                [],
                false,
                None,
            )?;
            let commit_plan = RemoteCheckpointCommitExec::new(
                Arc::new(child),
                "late-writer".to_string(),
                url,
                prefix,
                Arc::clone(&logical_schema),
                Arc::clone(&storage_schema),
                Partitioning::UnknownPartitioning(1),
                None,
            );
            let mut commit_stream = commit_plan.execute(0, context.task_ctx())?;
            let shared_writer_ctx = ctx_rx.await.map_err(|e| internal_datafusion_err!("{e}"))?;
            assert!(futures::poll!(commit_stream.next()).is_pending());

            // Drop `commit_stream` BEFORE the sibling writer task finishes handing off its file.
            drop(commit_stream);

            let mut writer_stream = writer.execute(0, shared_writer_ctx)?;
            let item = writer_stream.next().await;
            assert!(
                matches!(item, Some(Err(ref e)) if e.to_string().contains("the write is canceled")),
                "unexpected writer item after commit abandon in {mode:?}: {item:?}"
            );
            drop(writer_stream);

            fault_store.wait_for(&[]).await?;
            assert_eq!(fault_store.open_uploads(), Vec::<String>::new(), "{mode:?}");
            assert!(registry.get("late-writer")?.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn distributed_commit_failure_preserves_sibling_retry_attempt_files() -> Result<()> {
        #[derive(Debug)]
        struct EmitThenFailStream {
            schema: SchemaRef,
            batch: RecordBatch,
        }

        impl PartitionStream for EmitThenFailStream {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                let batch = self.batch.clone();
                let s = stream::iter(vec![
                    Ok(batch),
                    exec_err!("injected distributed attempt 0 failure"),
                ]);
                Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.schema), s))
            }
        }

        let logical_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);

        // Distributed mode (`TaskAttemptNumber(0)`): must delete ONLY attempt 0's own reported
        // file and MUST NOT list/sweep `prefix` or delete attempt 1's sibling file.
        {
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(Mode::Rename, Some(Arc::clone(&registry)))?;
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "retry-overlap")?;

            let attempt0_file = prefix
                .clone()
                .join(format!("part-00000-{}.parquet", Uuid::new_v4()));
            let attempt1_file = prefix
                .clone()
                .join(format!("part-00000-{}.parquet", Uuid::new_v4()));
            fault_store
                .inner()
                .put(&attempt0_file, PutPayload::from_static(b"attempt-0-data"))
                .await
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
            fault_store
                .inner()
                .put(&attempt1_file, PutPayload::from_static(b"attempt-1-data"))
                .await
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;

            let meta_schema = checkpoint_metadata_schema();
            let meta_batch = checkpoint_metadata_batch(
                Arc::clone(&meta_schema),
                0,
                3,
                false,
                Some(attempt0_file.to_string()),
                14,
            )?;
            let child = StreamingTableExec::try_new(
                Arc::clone(&meta_schema),
                vec![Arc::new(EmitThenFailStream {
                    schema: Arc::clone(&meta_schema),
                    batch: meta_batch.clone(),
                })],
                None,
                [],
                false,
                None,
            )?;
            let commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                Arc::new(child),
                "retry-overlap".to_string(),
                url.clone(),
                prefix.clone(),
                Arc::clone(&logical_schema),
                Arc::clone(&storage_schema),
                Partitioning::UnknownPartitioning(1),
                None,
            ));

            // Attempt 0 fails in distributed mode: MUST preserve both `attempt0_file`
            // (reusable by Storage-shuffle Stage-1 retries) and `attempt1_file` (Flight
            // retry sibling) with zero `LIST` and zero `DELETE` RPCs.
            let attempt0_ctx =
                task_context_with_extension(&context.task_ctx(), Arc::new(TaskAttemptNumber(0)));
            let res = collect(commit, attempt0_ctx).await;
            assert!(res.is_err());
            assert_eq!(fault_store.count("LIST"), 0);
            assert_eq!(fault_store.count("DELETE"), 0);
            let mut expected_both = vec![attempt0_file.to_string(), attempt1_file.to_string()];
            expected_both.sort();
            assert_eq!(fault_store.objects().await?, expected_both);
            assert!(registry.get("retry-overlap")?.is_none());

            // Stage-1 retry (`TaskAttemptNumber(1)`) reusing Stage 0's `attempt0_file`
            // succeeds and sweeps stray `attempt1_file` via `any_retried`.
            let retry_input = MemorySourceConfig::try_new_exec(
                &[vec![meta_batch]],
                Arc::clone(&meta_schema),
                None,
            )?;
            let retry_commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                retry_input,
                "retry-overlap".to_string(),
                url,
                prefix,
                Arc::clone(&logical_schema),
                Arc::clone(&storage_schema),
                Partitioning::UnknownPartitioning(1),
                None,
            ));
            let attempt1_ctx =
                task_context_with_extension(&context.task_ctx(), Arc::new(TaskAttemptNumber(1)));
            let _ = collect(retry_commit, attempt1_ctx).await?;
            assert_eq!(
                fault_store.objects().await?,
                vec![attempt0_file.to_string()]
            );
            assert!(registry.get("retry-overlap")?.is_some());
        }

        // Permanent distributed job abort sweeps all files under `prefix` via `AbortedWriteCleanup`.
        {
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(Mode::Rename, Some(Arc::clone(&registry)))?;
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "perm-abort")?;
            let staged_file = prefix
                .clone()
                .join(format!("part-00000-{}.parquet", Uuid::new_v4()));
            fault_store
                .inner()
                .put(&staged_file, PutPayload::from_static(b"uncommitted"))
                .await
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;

            let meta_schema = checkpoint_metadata_schema();
            let meta_batch = checkpoint_metadata_batch(
                Arc::clone(&meta_schema),
                0,
                3,
                false,
                Some(staged_file.to_string()),
                11,
            )?;
            let child = StreamingTableExec::try_new(
                Arc::clone(&meta_schema),
                vec![Arc::new(EmitThenFailStream {
                    schema: meta_schema,
                    batch: meta_batch,
                })],
                None,
                [],
                false,
                None,
            )?;
            let commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                Arc::new(child),
                "perm-abort".to_string(),
                url,
                prefix,
                Arc::clone(&logical_schema),
                Arc::clone(&storage_schema),
                Partitioning::UnknownPartitioning(1),
                None,
            ));
            let (gated_ctx, cleanups) =
                AbortedWriteCleanup::from_plan(&commit, &context.task_ctx())?;
            let attempt0_ctx =
                task_context_with_extension(&gated_ctx, Arc::new(TaskAttemptNumber(0)));
            assert!(collect(commit, attempt0_ctx).await.is_err());
            assert_eq!(fault_store.objects().await?, vec![staged_file.to_string()]);
            for cleanup in &cleanups {
                cleanup.run().await;
            }
            assert_eq!(fault_store.objects().await?, Vec::<String>::new());
        }

        // Local mode (`TaskAttemptNumber` is `None`): sweeps the entire prefix on failure.
        {
            let registry = Arc::new(RemoteCheckpointRegistry::new(
                Some("memory:///checkpoint".to_string()),
                "session".to_string(),
            ));
            let (context, fault_store, _) =
                context_with_fault_store(Mode::Rename, Some(Arc::clone(&registry)))?;
            let (url, prefix) =
                registry.resolve_relation(context.runtime_env().as_ref(), "local-fail")?;

            let orphan_file = prefix
                .clone()
                .join(format!("part-00000-{}.parquet", Uuid::new_v4()));
            fault_store
                .inner()
                .put(&orphan_file, PutPayload::from_static(b"local-orphan"))
                .await
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;

            let meta_schema = checkpoint_metadata_schema();
            let meta_batch =
                checkpoint_metadata_batch(Arc::clone(&meta_schema), 0, 0, false, None, 0)?;
            let child = StreamingTableExec::try_new(
                Arc::clone(&meta_schema),
                vec![Arc::new(EmitThenFailStream {
                    schema: meta_schema,
                    batch: meta_batch,
                })],
                None,
                [],
                false,
                None,
            )?;
            let commit: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointCommitExec::new(
                Arc::new(child),
                "local-fail".to_string(),
                url,
                prefix,
                logical_schema,
                storage_schema,
                Partitioning::UnknownPartitioning(1),
                None,
            ));

            let res = collect(commit, context.task_ctx()).await;
            assert!(res.is_err());
            assert_eq!(fault_store.objects().await?, Vec::<String>::new());
        }
        Ok(())
    }
}
