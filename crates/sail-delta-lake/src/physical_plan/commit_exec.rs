// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::TaskContext;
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
use futures::stream::{self, StreamExt};
use object_store::path::Path;
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{LakehouseCapability, RegisterStagedDeltaTableRequest};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::delta::{DeltaCatalogManaged, DeltaCreatedVersion};
use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseOperation, TableReplacement,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::error::{CommitStateUnknownError, NonRetryableError};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use url::Url;

use crate::catalog::coordinator::{DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable};
use crate::catalog_managed::{catalog_managed_delta_table, enable_catalog_managed_create_actions};
use crate::delta_log::{LogStoreRef, StorageConfig, get_object_store_from_context};
use crate::physical_plan::action_schema::{ExecCommitMeta, IdentityHighWaterMarks};
use crate::physical_plan::{COL_ACTION, DeltaCommitContext, decode_actions_and_meta_from_batch};
use crate::schema::{
    metadata_for_create_with_struct_type, normalize_delta_schema, protocol_for_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    ColumnMappingMode, ColumnMetadataKey, CommitAction, DeltaError, DeltaOperation, Metadata,
    MetadataValue, SaveMode, StructField, StructType, WriteOverwriteScope,
    update_materialized_row_tracking_column_names,
};
use crate::table::{
    create_logstore_with_object_store, open_catalog_table, open_table_error,
    resolved_delta_catalog_context,
};
use crate::transaction::{
    CommitBuilder, CommitProperties, CommitReadScope, FinalizedCommit, IDENTITY_COMMITINFO_TAG,
    OperationMetrics, extract_add_partition_key,
};

const METRIC_NUM_COMMIT_RETRIES: &str = "num_commit_retries";
const METRIC_CHECKPOINT_CREATED: &str = "checkpoint_created";
const METRIC_LOG_FILES_CLEANED: &str = "log_files_cleaned";

fn commit_output_batch(
    output: CommandOutput,
    row_count: u64,
    operation: &DeltaOperation,
    metrics: &OperationMetrics,
) -> Result<RecordBatch> {
    let count = |value: u64| {
        i64::try_from(value).map_err(|error| {
            DataFusionError::Execution(format!("Delta command row count overflow: {error}"))
        })
    };
    let values = match output {
        CommandOutput::Empty => vec![],
        CommandOutput::Count => vec![count(row_count)?],
        CommandOutput::AffectedRows => vec![match operation {
            DeltaOperation::Update { .. } => count(metrics.num_updated_rows.unwrap_or_default())?,
            DeltaOperation::Delete { .. } => match metrics.num_deleted_rows {
                Some(rows) => count(rows)?,
                None if metrics.num_removed_files.unwrap_or_default() > 0 => -1,
                None => 0,
            },
            _ => return internal_err!("affected-row result requires a Delta UPDATE or DELETE"),
        }],
        CommandOutput::MergeRows => {
            let updated = count(metrics.num_target_rows_updated.unwrap_or_default())?;
            let deleted = count(metrics.num_target_rows_deleted.unwrap_or_default())?;
            let inserted = count(metrics.num_target_rows_inserted.unwrap_or_default())?;
            let affected = updated
                .checked_add(deleted)
                .and_then(|n| n.checked_add(inserted))
                .ok_or_else(|| {
                    DataFusionError::Execution("Delta affected row count overflow".into())
                })?;
            vec![affected, updated, deleted, inserted]
        }
    };
    output.batch(&values)
}

#[derive(Debug, Clone)]
struct IdentityColumnCommitInfo {
    name: String,
    start: i64,
    step: i64,
    high_water_mark: Option<i64>,
}

/// Catalog registration payload for a Delta table staged by the catalog before version 0 is
/// written by [`DeltaCommitExec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaStagedCreate {
    pub catalog_table: Vec<String>,
    pub location: String,
    pub staging_table_id: String,
    pub staging_context: Option<String>,
    pub comment: Option<String>,
    pub ignore_if_exists: bool,
}

/// Physical execution node for Delta Lake commit operations
#[derive(Debug)]
pub struct DeltaCommitExec {
    /// The plan that produces action metadata (Add and Remove actions).
    input: Arc<dyn ExecutionPlan>,
    table_url: Url,
    partition_columns: Vec<String>,
    table_exists: bool,
    sink_schema: SchemaRef,
    sink_mode: PhysicalSinkMode,
    /// Per-commit user-defined metadata to record in `commitInfo.userMetadata`.
    user_metadata: Option<String>,
    commit_context: DeltaCommitContext,
    lakehouse_table: Option<LakehouseExecutionContext>,
    staged_create: Option<DeltaStagedCreate>,
    table_replacement: Option<TableReplacement>,
    metrics: ExecutionPlanMetricsSet,
    output: CommandOutput,
    cache: Arc<PlanProperties>,
}

impl DeltaCommitExec {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<String>,
        table_exists: bool,
        sink_schema: SchemaRef,
        sink_mode: PhysicalSinkMode,
        user_metadata: Option<String>,
        mut commit_context: DeltaCommitContext,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Self {
        fn writer_partitions(plan: &Arc<dyn ExecutionPlan>, counts: &mut Vec<usize>) {
            if let Some(writer) = plan.downcast_ref::<crate::physical_plan::DeltaWriterExec>() {
                if !writer.options().change_data
                    && !writer
                        .write_context()
                        .commit_context
                        .identity_columns_to_track
                        .is_empty()
                {
                    counts.push(writer.properties().output_partitioning().partition_count());
                }
                return;
            }
            for child in plan.children() {
                writer_partitions(child, counts);
            }
        }
        let mut counts = Vec::new();
        writer_partitions(&input, &mut counts);
        if !commit_context.identity_columns_to_track.is_empty() {
            match counts.as_slice() {
                [count] => commit_context.identity_writer_partitions = Some(*count),
                [] => {} // A serialized driver stage has only its action-stream input.
                _ => commit_context.identity_writer_partitions = Some(0), // Reject multiple domains.
            }
        }
        let output = CommandOutput::Count;
        let cache = Self::compute_properties(output.schema());
        Self {
            input,
            table_url,
            partition_columns,
            table_exists,
            sink_schema,
            sink_mode,
            user_metadata,
            commit_context,
            lakehouse_table,
            staged_create: None,
            table_replacement: None,
            metrics: ExecutionPlanMetricsSet::new(),
            output,
            cache,
        }
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self.cache = Self::compute_properties(output.schema());
        self
    }

    pub fn with_staged_create(mut self, staged_create: Option<DeltaStagedCreate>) -> Self {
        self.staged_create = staged_create;
        self
    }

    pub fn with_table_replacement(mut self, table_replacement: Option<TableReplacement>) -> Self {
        self.table_replacement = table_replacement;
        self
    }

    pub fn output(&self) -> CommandOutput {
        self.output
    }

    pub fn staged_create(&self) -> Option<&DeltaStagedCreate> {
        self.staged_create.as_ref()
    }

    pub fn table_replacement(&self) -> Option<&TableReplacement> {
        self.table_replacement.as_ref()
    }

    fn compute_properties(schema: SchemaRef) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn partition_columns(&self) -> &[String] {
        &self.partition_columns
    }

    pub fn table_exists(&self) -> bool {
        self.table_exists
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

    pub fn user_metadata(&self) -> Option<&str> {
        self.user_metadata.as_deref()
    }

    pub fn commit_context(&self) -> &DeltaCommitContext {
        &self.commit_context
    }

    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(LakehouseExecutionContext::catalog_table)
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.lakehouse_table.as_ref()
    }

    /// Returns the table of the catalog that the write commits to. The table is the one
    /// that the catalog resolved. A table that the statement itself registers in a catalog
    /// that registers a table before version 0 is written is resolved without its ID, so
    /// it is looked up.
    async fn load_catalog_managed_table(
        context: &Arc<TaskContext>,
        lakehouse_table: &LakehouseExecutionContext,
    ) -> Result<Option<DeltaCatalogManagedTable>> {
        if let Some(table) = DeltaCatalogManagedTable::from_context(lakehouse_table) {
            return Ok(Some(table));
        }
        let manager = context.extension::<CatalogManager>()?;
        let status = manager
            .get_table(lakehouse_table.catalog_table())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let Some(table) = catalog_managed_delta_table(status) else {
            return Ok(None);
        };
        let Some(table_uri) = table
            .location
            .or(lakehouse_table.table_identity.table_uri.clone())
        else {
            return Ok(None);
        };
        Ok(Some(DeltaCatalogManagedTable {
            table_id: table.table_id,
            table_uri,
        }))
    }

    /// Registers the table that the catalog staged, after the first commit of the write
    /// created the table at the staged location. The catalog registers the table with the
    /// protocol and the metadata of version 0, which also has the data of the write.
    /// A write that ignores an existing table does nothing when the table is created
    /// concurrently, and the staged table is abandoned.
    async fn register_staged_table(
        context: &Arc<TaskContext>,
        staged_create: &DeltaStagedCreate,
        create_commit: Option<DeltaCreatedVersion>,
    ) -> Result<()> {
        let create_commit = create_commit.ok_or_else(|| {
            DataFusionError::Internal(
                "staged Delta table commit did not produce version 0 metadata".to_string(),
            )
        })?;
        let comment = staged_create
            .comment
            .clone()
            .or_else(|| create_commit.metadata.description.clone());
        let request = RegisterStagedDeltaTableRequest {
            catalog_table: staged_create.catalog_table.clone(),
            location: staged_create.location.clone(),
            staging_table_id: staged_create.staging_table_id.clone(),
            staging_context: staged_create.staging_context.clone(),
            create_commit,
            comment,
            if_not_exists: staged_create.ignore_if_exists,
        };
        context
            .extension::<CatalogManager>()?
            .register_staged_delta_table(&staged_create.catalog_table, request)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }
    async fn load_reference_snapshot(
        context: &Arc<TaskContext>,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        log_store: &LogStoreRef,
        version: Option<i64>,
        require_files: bool,
        use_catalog_managed_replay: bool,
    ) -> Result<Arc<crate::table::DeltaSnapshot>> {
        let mut refreshed_lakehouse_table;
        let lakehouse_table = if use_catalog_managed_replay {
            if stale_catalog_state_version(lakehouse_table, version).is_some() {
                // Cached catalog commits predate the version this write was prepared from;
                // clear them so `open_catalog_table` fetches authoritative commits from the
                // catalog (matching `DeltaCatalogCommitCoordinator::commit_actions`).
                refreshed_lakehouse_table = lakehouse_table.cloned();
                if let Some(delta) = refreshed_lakehouse_table
                    .as_mut()
                    .and_then(|table| table.delta.as_mut())
                {
                    delta.commits = None;
                }
                refreshed_lakehouse_table.as_ref()
            } else {
                lakehouse_table
            }
        } else {
            None
        };
        let table = open_catalog_table(
            context.as_ref(),
            lakehouse_table,
            log_store.clone(),
            DeltaSnapshotConfig {
                require_files,
                ..Default::default()
            },
            version,
        )
        .await
        .map_err(open_table_error)?;
        Ok(table.snapshot()?.clone())
    }

    fn split_create_actions_for_catalog_managed_commit(
        actions: Vec<CommitAction>,
    ) -> (Vec<CommitAction>, Vec<CommitAction>) {
        let mut bootstrap_actions = Vec::new();
        let mut commit_actions = Vec::new();
        for action in actions {
            match action {
                CommitAction::Protocol(_) | CommitAction::Metadata(_) => {
                    bootstrap_actions.push(action);
                }
                _ => commit_actions.push(action),
            }
        }
        (bootstrap_actions, commit_actions)
    }

    fn write_operation_for_sink_mode(
        partition_columns: &[String],
        sink_mode: &PhysicalSinkMode,
    ) -> DeltaOperation {
        let partition_by = (!partition_columns.is_empty()).then(|| partition_columns.to_vec());
        match sink_mode {
            PhysicalSinkMode::Overwrite => DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by,
                predicate: None,
                overwrite_scope: Some(WriteOverwriteScope::FullTable),
            },
            PhysicalSinkMode::OverwriteIf { source, .. } => DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by,
                predicate: source.clone(),
                overwrite_scope: Some(WriteOverwriteScope::Partial),
            },
            PhysicalSinkMode::OverwritePartitions => {
                DeltaOperation::DynamicPartitionOverwrite { partition_by }
            }
            PhysicalSinkMode::IgnoreIfExists => DeltaOperation::Write {
                mode: SaveMode::Ignore,
                partition_by,
                predicate: None,
                overwrite_scope: None,
            },
            PhysicalSinkMode::Append | PhysicalSinkMode::ErrorIfExists => DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by,
                predicate: None,
                overwrite_scope: None,
            },
        }
    }

    /// Loads the table that exists where the create actions are to be committed.
    ///
    /// The existing table must have the protocol and the metadata of the create actions,
    /// and its domain metadata (including clustering columns) must not conflict with them.
    /// For a catalog-managed table, the catalog creates the table before the data is
    /// written and decides its protocol and configuration, so only the schema, the
    /// column mapping and the partition columns must be the same alongside domain metadata.
    async fn existing_create_bootstrap_snapshot(
        log_store: &LogStoreRef,
        actions: &[CommitAction],
        catalog_managed: bool,
    ) -> Result<Option<Arc<crate::table::DeltaSnapshot>>> {
        let latest_version = match log_store.get_latest_version(-1).await {
            Ok(version) => version,
            Err(DeltaError::MissingVersion) => return Ok(None),
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        };
        let snapshot = crate::table::DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig {
                require_files: false,
                ..Default::default()
            },
            Some(latest_version),
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        if let Some(protocol) = CommitAction::last_protocol(actions)
            && !catalog_managed
            && protocol != snapshot.protocol()
        {
            return Err(DataFusionError::Plan(
                "Delta table already exists with a different protocol".to_string(),
            ));
        }

        if let Some(metadata) = CommitAction::last_metadata(actions) {
            let metadata_matches = crate::transaction::create_metadata_matches(
                metadata,
                snapshot.metadata(),
                catalog_managed,
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if !metadata_matches {
                return Err(DataFusionError::Plan(
                    "Delta table already exists with different metadata".to_string(),
                ));
            }
        }

        crate::transaction::check_creation_domain_metadata_conflicts(&snapshot, actions).map_err(
            |err| {
                DataFusionError::External(Box::new(DeltaError::Transaction(
                    crate::transaction::TransactionError::CommitConflict(err),
                )))
            },
        )?;

        Ok(Some(Arc::new(snapshot)))
    }

    async fn existing_create_bootstrap_commit_matches(
        log_store: &LogStoreRef,
        actions: &[CommitAction],
        catalog_managed: bool,
    ) -> Result<bool> {
        Self::existing_create_bootstrap_snapshot(log_store, actions, catalog_managed)
            .await
            .map(|snapshot| snapshot.is_some())
    }
}

#[async_trait]
impl ExecutionPlan for DeltaCommitExec {
    fn name(&self) -> &'static str {
        "DeltaCommitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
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
        let [child] = children.as_slice() else {
            return internal_err!("DeltaCommitExec requires exactly one child");
        };

        Ok(Arc::new(
            Self::new(
                Arc::clone(child),
                self.table_url.clone(),
                self.partition_columns.clone(),
                self.table_exists,
                self.sink_schema.clone(),
                self.sink_mode.clone(),
                self.user_metadata.clone(),
                self.commit_context.clone(),
                self.lakehouse_table.clone(),
            )
            .with_output(self.output)
            .with_staged_create(self.staged_create.clone())
            .with_table_replacement(self.table_replacement.clone()),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("DeltaCommitExec can only be executed in a single partition");
        }

        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions != 1 {
            return internal_err!(
                "DeltaCommitExec requires exactly one input partition, got {}",
                input_partitions
            );
        }

        let discover_existing = Self::uses_log_discovery(
            context.as_ref(),
            self.lakehouse_table.as_ref(),
            self.table_exists,
            &self.sink_mode,
        )?;
        self.execute_stream(context, discover_existing)
    }
}

impl DeltaCommitExec {
    pub(super) fn uses_log_discovery(
        context: &impl SessionExtensionAccessor,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        table_exists: bool,
        sink_mode: &PhysicalSinkMode,
    ) -> Result<bool> {
        if !table_exists
            && matches!(
                sink_mode,
                PhysicalSinkMode::ErrorIfExists | PhysicalSinkMode::IgnoreIfExists
            )
            && let Some(binding) = lakehouse_table
            && binding.operation == LakehouseOperation::Create
        {
            context
                .extension::<CatalogManager>()?
                .has_lakehouse_capability(
                    &binding.catalog_table,
                    LakehouseCapability::DeltaLogDiscovery,
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))
        } else {
            Ok(false)
        }
    }

    pub(crate) fn execute_stream(
        &self,
        context: Arc<TaskContext>,
        discover_existing: bool,
    ) -> Result<SendableRecordBatchStream> {
        // The write creates the table that the catalog staged, and the catalog registers
        // the table after the version 0 commit succeeds.
        let staged_create = self.staged_create.clone().filter(|_| !self.table_exists);
        let table_replacement = self.table_replacement.clone();

        let properties = CommitProperties::with_checksum_config(context.session_config())?;
        let input_stream = self.input.execute(0, Arc::clone(&context))?;

        let output_rows = MetricBuilder::new(&self.metrics).output_rows(0);
        let elapsed_compute = MetricBuilder::new(&self.metrics).elapsed_compute(0);
        let plan_metrics = self.metrics.clone();

        let table_url = self.table_url.clone();
        let partition_columns = self.partition_columns.clone();
        let table_exists = self.table_exists;
        let sink_schema = self.sink_schema.clone();
        let sink_mode = self.sink_mode.clone();
        let user_metadata = self.user_metadata.clone();
        let commit_context = self.commit_context.clone();
        let lakehouse_table = self.lakehouse_table.clone();
        let output = self.output;
        let future = async move {
            let _elapsed_compute_timer = elapsed_compute.timer();
            let object_store = get_object_store_from_context(&context, &table_url)?;
            let log_store =
                create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let mut discovered = false;
            let mut created_files = Vec::new();

            let mut total_rows = 0u64;
            let mut has_data = false;
            // "data" actions (Add/Remove/other) and "initial" actions (Protocol/Metadata)
            // are kept separate so we can preserve the required action ordering on commit.
            let mut actions: Vec<CommitAction> = Vec::new();
            let mut initial_actions: Vec<CommitAction> = Vec::new();
            let mut operation: Option<DeltaOperation> = None;
            let mut operation_metrics = OperationMetrics::default();
            let mut identity_evidence = Vec::new();
            let mut replaced_files = std::collections::HashSet::new();
            let mut unknown_touched_rows = false;
            let mut data = input_stream;

            while let Some(batch_result) = data.next().await {
                let batch = batch_result?;

                // A batch may coalesce action rows from multiple writer partitions.
                if batch.column_by_name(COL_ACTION).is_some() {
                    let (decoded_actions, decoded_meta) =
                        decode_actions_and_meta_from_batch(&batch)?;
                    for a in decoded_actions {
                        // Convert from the broad Action type (used for log replay) to
                        // CommitAction, rejecting any checkpoint-only variants at the
                        // boundary.  In practice decode_actions_and_meta_from_batch only
                        // produces Metadata/Protocol/Add/Remove/Cdc/Txn actions.
                        let ca = CommitAction::try_from(a).map_err(|e| {
                            DataFusionError::Plan(format!(
                                "unsupported action in commit batch: {e}"
                            ))
                        })?;
                        if discover_existing && let CommitAction::Add(add) = &ca {
                            created_files.push(Path::from_url_path(&add.path)?);
                        }
                        match ca {
                            CommitAction::Protocol(_)
                            | CommitAction::Metadata(_)
                            | CommitAction::DomainMetadata(_) => initial_actions.push(ca),
                            _ => actions.push(ca),
                        }
                    }
                    for ExecCommitMeta {
                        row_count,
                        operation: mut op,
                        operation_metrics: metrics,
                        identity_high_water_marks,
                    } in decoded_meta
                    {
                        // A discovery writer always reports Create unless it saw a
                        // competing log and returned the no-op commit metadata.
                        discovered |= discover_existing && op.is_none();
                        total_rows = total_rows.checked_add(row_count).ok_or_else(|| {
                            DataFusionError::Execution("Delta commit row count overflow".into())
                        })?;
                        unknown_touched_rows |= metrics.num_removed_files.unwrap_or_default() > 0
                            && metrics.num_touched_rows.is_none();
                        if let Some(DeltaOperation::Write {
                            overwrite_scope:
                                Some(
                                    WriteOverwriteScope::ReplaceUsing { touched_files, .. }
                                    | WriteOverwriteScope::ReplaceOn { touched_files, .. },
                                ),
                            ..
                        }) = &mut op
                        {
                            replaced_files.extend(touched_files.drain());
                        }
                        if operation.is_none() {
                            operation = op;
                        }
                        operation_metrics.merge(metrics);
                        identity_evidence.extend(identity_high_water_marks);
                    }
                    has_data = has_data || batch.num_rows() > 0;
                } else {
                    return Err(DataFusionError::Plan(
                        "DeltaCommitExec input must be delta action rows (action_type: UInt8)"
                            .to_string(),
                    ));
                }
            }

            if discovered {
                return concurrent_create(
                    &log_store,
                    created_files,
                    &sink_mode,
                    &table_url,
                    output,
                )
                .await;
            }

            // A missing count from any removal partition must not become a partial total.
            // Exact scan/DV operation counts remain authoritative when available.
            if unknown_touched_rows {
                operation_metrics.num_touched_rows = None;
            }

            // Prepend initial actions
            let mut final_actions = initial_actions;
            for dm in &commit_context.domain_metadata_actions {
                final_actions.push(CommitAction::DomainMetadata(dm.clone()));
            }
            final_actions.extend(actions);
            if let Some(mut txn) = commit_context.transaction.clone() {
                txn.last_updated = Some(Utc::now().timestamp_millis());
                final_actions.push(CommitAction::Txn(txn));
            }
            // Empty overwrites may emit writer metrics but no log actions. They still
            // register a missing name, just like an idempotent retry.
            if (!has_data && commit_context.transaction.is_none())
                || !has_commit_payload_actions(&final_actions)
            {
                if let Some(replacement) = table_replacement
                    && !replacement.existing
                {
                    let manager = context.extension::<CatalogManager>()?;
                    manager
                        .publish_table_replacement(replacement, Box::pin(async { Ok(None) }))
                        .await
                        .map_err(|err| {
                            let is_unknown = matches!(&err, CatalogError::CommitStateUnknown(_));
                            let df_err = DataFusionError::External(Box::new(err));
                            if is_unknown {
                                NonRetryableError::wrap(df_err)
                            } else {
                                df_err
                            }
                        })?;
                }
                return output.empty_batch();
            }
            if !table_exists {
                (final_actions, _) = apply_identity_high_water_marks(
                    final_actions,
                    None,
                    &commit_context,
                    &identity_evidence,
                )?;
            }
            let kinds: Vec<&'static str> = final_actions
                .iter()
                .map(|a| match a {
                    CommitAction::Protocol(_) => "Protocol",
                    CommitAction::Metadata(_) => "Metadata",
                    CommitAction::Add(_) => "Add",
                    CommitAction::Remove(_) => "Remove",
                    _ => "Other",
                })
                .collect();
            log::trace!(
                "final_actions_len: {}, final_action_kinds: {:?}",
                final_actions.len(),
                kinds
            );

            let catalog_managed_table = match lakehouse_table.as_ref() {
                Some(lakehouse_table)
                    if resolved_delta_catalog_context(Some(lakehouse_table)).is_some()
                        && staged_create.is_none()
                        && (table_exists
                            || lakehouse_table.delta.as_ref().is_none_or(|state| {
                                state.catalog_managed != DeltaCatalogManaged::No
                            })) =>
                {
                    Self::load_catalog_managed_table(&context, lakehouse_table).await?
                }
                _ => None,
            };
            // For new tables, always ensure Protocol + Metadata are present and use Create.
            // Even if the writer supplied an operation (e.g., Overwrite), the first commit
            // must initialize the table with protocol and metadata.
            let (operation, mut final_actions) = if !table_exists {
                let mut create_actions = final_actions;
                let has_protocol = create_actions
                    .iter()
                    .any(|action| matches!(action, CommitAction::Protocol(_)));
                let has_metadata = create_actions
                    .iter()
                    .any(|action| matches!(action, CommitAction::Metadata(_)));
                if !has_protocol || !has_metadata {
                    // Construct minimal protocol/metadata and insert them
                    let normalized_sink = normalize_delta_schema(&sink_schema);
                    let kernel_schema = StructType::try_from(normalized_sink.as_ref())
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let metadata = metadata_for_create_with_struct_type(
                        kernel_schema,
                        partition_columns.to_vec(),
                        Utc::now().timestamp_millis(),
                        HashMap::new(),
                    )
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let protocol = protocol_for_metadata(&metadata)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;

                    // Insert in order: Protocol, then Metadata
                    create_actions.insert(0, CommitAction::Metadata(metadata));
                    create_actions.insert(0, CommitAction::Protocol(protocol));
                }
                if let Some(table) = catalog_managed_table.as_ref() {
                    enable_catalog_managed_create_actions(&mut create_actions, &table.table_id)
                        .map_err(DataFusionError::from)?;
                }
                let protocol = create_actions
                    .iter()
                    .find_map(|action| match action {
                        CommitAction::Protocol(protocol) => Some(protocol.clone()),
                        _ => None,
                    })
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Delta table creation requires a Protocol action".to_string(),
                        )
                    })?;
                for action in &mut create_actions {
                    if let CommitAction::Metadata(metadata) = action {
                        let mut configuration = metadata.configuration().clone();
                        update_materialized_row_tracking_column_names(
                            &protocol,
                            Some(metadata.configuration()),
                            &mut configuration,
                        );
                        *metadata = metadata.clone().with_configuration(configuration);
                    }
                }
                let metadata = create_actions
                    .iter()
                    .find_map(|action| match action {
                        CommitAction::Metadata(metadata) => Some(metadata.clone()),
                        _ => None,
                    })
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Delta table creation requires a Metadata action".to_string(),
                        )
                    })?;
                let create_mode = match &operation {
                    Some(DeltaOperation::Create { mode, .. }) => *mode,
                    _ => match sink_mode {
                        PhysicalSinkMode::Append => SaveMode::Append,
                        PhysicalSinkMode::IgnoreIfExists => SaveMode::Ignore,
                        PhysicalSinkMode::Overwrite
                        | PhysicalSinkMode::OverwriteIf { .. }
                        | PhysicalSinkMode::OverwritePartitions => SaveMode::Overwrite,
                        PhysicalSinkMode::ErrorIfExists => SaveMode::ErrorIfExists,
                    },
                };
                (
                    DeltaOperation::Create {
                        mode: create_mode,
                        location: table_url.to_string(),
                        protocol: Box::new(protocol),
                        metadata: Box::new(metadata),
                    },
                    create_actions,
                )
            } else {
                (
                    operation.clone().unwrap_or_else(|| {
                        Self::write_operation_for_sink_mode(&partition_columns, &sink_mode)
                    }),
                    final_actions,
                )
            };

            let needs_full_snapshot = final_actions
                .iter()
                .any(|action| matches!(action, CommitAction::Remove(_)))
                || matches!(sink_mode, PhysicalSinkMode::OverwritePartitions)
                || operation.read_whole_table()
                || operation.read_predicate().is_some()
                || operation.is_table_replace()
                || operation.is_unconditional_overwrite();

            if !table_exists
                && staged_create.is_none()
                && table_replacement.is_none()
                && !discover_existing
                && matches!(sink_mode, PhysicalSinkMode::IgnoreIfExists)
            {
                match log_store.get_latest_version(-1).await {
                    Ok(_) => return output.empty_batch(),
                    Err(DeltaError::MissingVersion) => {}
                    Err(err) => return Err(DataFusionError::External(Box::new(err))),
                }
            }

            if !table_exists
                && staged_create.is_none()
                && table_replacement.is_none()
                && !discover_existing
                && is_create_bootstrap_only_commit(&final_actions)
                && Self::existing_create_bootstrap_commit_matches(
                    &log_store,
                    &final_actions,
                    catalog_managed_table.is_some(),
                )
                .await?
            {
                return output.empty_batch();
            }

            let reference = if table_exists {
                if needs_full_snapshot {
                    Some(
                        Self::load_reference_snapshot(
                            &context,
                            lakehouse_table.as_ref(),
                            &log_store,
                            commit_context.base_version(),
                            true,
                            catalog_managed_table.is_some(),
                        )
                        .await?,
                    )
                } else {
                    if let Some(snapshot_context) = commit_context.base_snapshot.as_ref() {
                        Some(Arc::new(
                            snapshot_context
                                .to_snapshot(
                                    log_store.as_ref(),
                                    DeltaSnapshotConfig {
                                        require_files: false,
                                        ..Default::default()
                                    },
                                )
                                .map_err(|e| DataFusionError::External(Box::new(e)))?,
                        ))
                    } else {
                        Some(
                            Self::load_reference_snapshot(
                                &context,
                                lakehouse_table.as_ref(),
                                &log_store,
                                commit_context.base_version(),
                                false,
                                catalog_managed_table.is_some(),
                            )
                            .await?,
                        )
                    }
                }
            } else {
                None
            };

            // Use the authoritative Add actions, including any deletion vectors and encoded paths.
            if !replaced_files.is_empty() {
                let snapshot = reference.as_ref().ok_or_else(|| {
                    DataFusionError::Internal("Delta replacement requires a base snapshot".into())
                })?;
                let mut removed = Vec::with_capacity(replaced_files.len());
                let mut matched_paths =
                    std::collections::HashSet::with_capacity(replaced_files.len());
                for add in snapshot.adds() {
                    let path = crate::spec::utils::decode_path(&add.path)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    if replaced_files.contains(&path) {
                        matched_paths.insert(path);
                        removed.push(add.clone());
                    }
                }
                if matched_paths.len() != replaced_files.len() {
                    return internal_err!(
                        "Delta replacement found files outside the write snapshot"
                    );
                }
                operation_metrics.num_removed_files = Some(removed.len() as u64);
                operation_metrics.num_removed_bytes = Some(
                    removed
                        .iter()
                        .map(|a| u64::try_from(a.size).unwrap_or_default())
                        .sum(),
                );
                final_actions.extend(
                    crate::datasource::actions::adds_to_remove_actions(removed)
                        .into_iter()
                        .map(CommitAction::Remove),
                );
            }
            let mut explicit_read_scope: Option<CommitReadScope> = None;
            if matches!(sink_mode, PhysicalSinkMode::OverwritePartitions)
                && let Some(snapshot) = &reference
            {
                let partition_schema = final_actions
                    .iter()
                    .rev()
                    .find_map(|action| match action {
                        CommitAction::Metadata(metadata) => Some(metadata.parse_schema_arrow()),
                        _ => None,
                    })
                    .transpose()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?
                    .unwrap_or_else(|| snapshot.schema().clone());
                let partition_fields = snapshot
                    .physical_partition_columns()
                    .into_iter()
                    .map(|column| {
                        let field = partition_schema.field_with_name(&column.logical_name)?;
                        Ok((column.physical_name, field.data_type().clone()))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let partitions = final_actions
                    .iter()
                    .filter_map(|action| match action {
                        CommitAction::Add(add) => {
                            Some(extract_add_partition_key(add, &partition_fields))
                        }
                        _ => None,
                    })
                    .collect::<Result<std::collections::HashSet<_>>>()?;
                let removed = snapshot.adds().iter().try_fold(
                    Vec::new(),
                    |mut removed, add| -> Result<_> {
                        if partitions.contains(&extract_add_partition_key(add, &partition_fields)?)
                        {
                            removed.push(add.clone());
                        }
                        Ok(removed)
                    },
                )?;
                final_actions.extend(
                    crate::datasource::actions::adds_to_remove_actions(removed)
                        .into_iter()
                        .map(CommitAction::Remove),
                );
                let has_metadata_action = final_actions
                    .iter()
                    .any(|action| matches!(action, CommitAction::Metadata(_)));
                if !partitions.is_empty()
                    && !commit_context.reads_target_table
                    && !has_metadata_action
                {
                    explicit_read_scope = Some(CommitReadScope::PartitionKeys(partitions));
                }
            }

            let identity_only_metadata_update = if table_exists {
                let (updated_actions, identity_only) = apply_identity_high_water_marks(
                    final_actions,
                    reference.as_deref().map(|snapshot| snapshot.metadata()),
                    &commit_context,
                    &identity_evidence,
                )?;
                final_actions = updated_actions;
                identity_only
            } else {
                false
            };

            // Dynamic partition overwrites generate their removes here, after the writers finish.
            if commit_context.rearrange_only {
                for action in &mut final_actions {
                    match action {
                        CommitAction::Add(add) => add.data_change = false,
                        CommitAction::Remove(remove) => remove.data_change = false,
                        CommitAction::Txn(_) => {}
                        _ => return internal_err!("Unexpected action in a dataChange=false write"),
                    }
                }
            }

            crate::table::ensure_not_upgrading_to_catalog_managed(
                reference.as_deref(),
                &final_actions,
            )?;
            let commit_uses_catalog_managed_protocol =
                crate::table::is_catalog_managed_commit(reference.as_deref(), &final_actions);
            // Version 0 of a table that the catalog staged is written to the Delta log
            // before the table is registered.
            if commit_uses_catalog_managed_protocol
                && catalog_managed_table.is_none()
                && staged_create.is_none()
            {
                return Err(DataFusionError::Plan(
                    "catalog-managed Delta writes require a managed catalog table reference"
                        .to_string(),
                ));
            }
            let use_catalog_managed_commit =
                catalog_managed_table.is_some() && commit_uses_catalog_managed_protocol;

            let result;
            let finalized_commit = if let Some(table) = catalog_managed_table
                .as_ref()
                .filter(|_| use_catalog_managed_commit)
            {
                let lakehouse_context = lakehouse_table.as_ref().ok_or_else(|| {
                    DataFusionError::Internal(
                        "catalog-managed Delta commit missing lakehouse context".to_string(),
                    )
                })?;
                let (reference, final_actions, operation, operation_metrics) = if !table_exists {
                    let (bootstrap_actions, commit_actions) =
                        Self::split_create_actions_for_catalog_managed_commit(final_actions);
                    if commit_actions.is_empty() {
                        (
                            reference.clone(),
                            bootstrap_actions,
                            operation,
                            operation_metrics,
                        )
                    } else {
                        match Self::existing_create_bootstrap_snapshot(
                            &log_store,
                            &bootstrap_actions,
                            true,
                        )
                        .await?
                        {
                            Some(bootstrap_reference) => {
                                let operation = Self::write_operation_for_sink_mode(
                                    &partition_columns,
                                    &sink_mode,
                                );
                                (
                                    Some(bootstrap_reference),
                                    commit_actions,
                                    operation,
                                    operation_metrics,
                                )
                            }
                            _ => {
                                let bootstrap_commit = CommitBuilder::from(
                                    properties.clone().with_user_metadata(user_metadata.clone()),
                                )
                                .with_actions(bootstrap_actions)
                                .build(None, log_store.clone(), operation)
                                .await
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                                let bootstrap_snapshot = match bootstrap_commit.snapshot {
                                    Some(snapshot) => snapshot,
                                    None => Arc::new(
                                        crate::table::DeltaSnapshot::try_new(
                                            log_store.as_ref(),
                                            DeltaSnapshotConfig {
                                                require_files: false,
                                                ..Default::default()
                                            },
                                            Some(0),
                                            None,
                                        )
                                        .await
                                        .map_err(|e| DataFusionError::External(Box::new(e)))?,
                                    ),
                                };
                                let operation = Self::write_operation_for_sink_mode(
                                    &partition_columns,
                                    &sink_mode,
                                );
                                (
                                    Some(bootstrap_snapshot),
                                    commit_actions,
                                    operation,
                                    operation_metrics,
                                )
                            }
                        }
                    }
                } else {
                    (
                        reference.clone(),
                        final_actions,
                        operation,
                        operation_metrics,
                    )
                };
                let mut operation_metrics = operation_metrics;
                if !table_exists
                    && final_actions.iter().all(|action| {
                        matches!(
                            action,
                            CommitAction::Protocol(_) | CommitAction::Metadata(_)
                        )
                    })
                {
                    operation_metrics.finalize_for(&operation);
                    result =
                        commit_output_batch(output, total_rows, &operation, &operation_metrics)?;
                    CommitBuilder::from(
                        properties
                            .with_operation_metrics(operation_metrics)
                            .with_user_metadata(user_metadata),
                    )
                    .with_actions(final_actions)
                    .build(reference, log_store.clone(), operation)
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                } else {
                    let reference = reference.ok_or_else(|| {
                        DataFusionError::Internal(
                            "catalog-managed Delta commit requires a base snapshot".to_string(),
                        )
                    })?;
                    operation_metrics.finalize_for(&operation);
                    result =
                        commit_output_batch(output, total_rows, &operation, &operation_metrics)?;
                    let mut commit_properties = properties
                        .with_operation_metrics(operation_metrics)
                        .with_user_metadata(user_metadata)
                        .with_reads_target_table(commit_context.reads_target_table)
                        .with_read_scope(explicit_read_scope);
                    if identity_only_metadata_update {
                        commit_properties =
                            commit_properties.with_tag(IDENTITY_COMMITINFO_TAG, "true");
                    }
                    let staged =
                        DeltaCatalogCommitCoordinator::new(context.as_ref(), lakehouse_context)
                            .with_rearrange_only(commit_context.rearrange_only)
                            .commit_actions(
                                table,
                                &log_store,
                                reference,
                                &final_actions,
                                &operation,
                                commit_properties,
                            )
                            .await?;
                    FinalizedCommit {
                        version: staged.version,
                        commit_timestamp: Some(staged.in_commit_timestamp),
                        snapshot: None,
                        metrics: staged.metrics,
                        created_commit: None,
                        commit_actions: None,
                        committed_metadata: staged.metadata,
                    }
                }
            } else if let Some(mut replacement) = table_replacement {
                operation_metrics.finalize_for(&operation);
                result = commit_output_batch(output, total_rows, &operation, &operation_metrics)?;
                let effective_metadata = final_actions
                    .iter()
                    .rev()
                    .find_map(|action| match action {
                        CommitAction::Metadata(metadata) => Some(metadata),
                        _ => None,
                    })
                    .or_else(|| reference.as_deref().map(|snapshot| snapshot.metadata()));
                if let Some(metadata) = effective_metadata {
                    crate::lake_source::populate_replacement_from_delta_metadata(
                        &mut replacement,
                        metadata,
                    )?;
                }
                let mut commit_properties = properties
                    .with_operation_metrics(operation_metrics)
                    .with_user_metadata(user_metadata)
                    .with_reads_target_table(commit_context.reads_target_table);
                if identity_only_metadata_update {
                    commit_properties = commit_properties.with_tag(IDENTITY_COMMITINFO_TAG, "true");
                }
                let mut builder = CommitBuilder::from(commit_properties)
                    .with_actions(final_actions)
                    .with_reject_concurrent_creation(reference.is_none());
                if let Some(read_scope) = explicit_read_scope {
                    builder = builder.with_read_scope(read_scope);
                }
                let commit = builder.build(reference.clone(), log_store.clone(), operation);
                let manager = context.extension::<CatalogManager>()?;
                publish_delta_replacement(&manager, replacement, commit).await?
            } else {
                operation_metrics.finalize_for(&operation);
                result = commit_output_batch(output, total_rows, &operation, &operation_metrics)?;
                let mut commit_properties = properties
                    .with_operation_metrics(operation_metrics)
                    .with_user_metadata(user_metadata)
                    .with_reads_target_table(commit_context.reads_target_table);
                if identity_only_metadata_update {
                    commit_properties = commit_properties.with_tag(IDENTITY_COMMITINFO_TAG, "true");
                }
                let mut builder =
                    CommitBuilder::from(commit_properties).with_actions(final_actions);
                if let Some(read_scope) = explicit_read_scope {
                    builder = builder.with_read_scope(read_scope);
                }
                let Some(finalized) = builder
                    .commit_or_discover(
                        reference.clone(),
                        log_store.clone(),
                        operation,
                        discover_existing,
                    )
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                else {
                    return concurrent_create(
                        &log_store,
                        created_files,
                        &sink_mode,
                        &table_url,
                        output,
                    )
                    .await;
                };
                finalized
            };
            if let Some(staged_create) = &staged_create {
                Self::register_staged_table(
                    &context,
                    staged_create,
                    finalized_commit.created_commit,
                )
                .await
                .map_err(NonRetryableError::wrap)?;
            }

            let retries =
                usize::try_from(finalized_commit.metrics.num_retries).unwrap_or(usize::MAX);
            MetricBuilder::new(&plan_metrics)
                .global_counter(METRIC_NUM_COMMIT_RETRIES)
                .add(retries);

            if finalized_commit.metrics.new_checkpoint_created {
                MetricBuilder::new(&plan_metrics)
                    .global_counter(METRIC_CHECKPOINT_CREATED)
                    .add(1);
            }

            let cleaned = usize::try_from(finalized_commit.metrics.num_log_files_cleaned_up)
                .unwrap_or(usize::MAX);
            MetricBuilder::new(&plan_metrics)
                .global_counter(METRIC_LOG_FILES_CLEANED)
                .add(cleaned);

            output_rows.add(result.num_rows());
            Ok(result)
        };

        let stream = stream::once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// Only a confirmed competing create can discard this attempt's unique data files.
/// A failed commit may have landed, so errors never reach this cleanup path.
async fn concurrent_create(
    log_store: &LogStoreRef,
    created_files: Vec<Path>,
    sink_mode: &PhysicalSinkMode,
    table_url: &Url,
    output: CommandOutput,
) -> Result<RecordBatch> {
    if !created_files.is_empty() {
        let paths = stream::iter(created_files.into_iter().map(Ok)).boxed();
        let mut deletes = log_store.object_store(None).delete_stream(paths);
        let mut failures = 0;
        while let Some(result) = deletes.next().await {
            if result.is_err() {
                failures += 1;
            }
        }
        if failures > 0 {
            log::warn!("Failed to delete {failures} uncommitted Delta data files");
        }
    }
    if matches!(sink_mode, PhysicalSinkMode::IgnoreIfExists) {
        return output.empty_batch();
    }
    Err(NonRetryableError::wrap(DataFusionError::Plan(format!(
        "Delta table already exists at path: {table_url}"
    ))))
}

/// A replacement may fail to register after committing storage. Only a successful log
/// commit makes a subsequent catalog conflict unsafe to retry. Registration-only paths
/// use the catalog directly and retain their normal conflict handling.
pub(crate) async fn publish_delta_replacement(
    manager: &CatalogManager,
    replacement: TableReplacement,
    commit: crate::transaction::PreCommit,
) -> Result<FinalizedCommit> {
    let name = replacement.catalog_table.join(".");
    let publication_name = name.clone();
    let property_updates = replacement.property_updates.clone();
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let publication = Box::pin(async move {
        let finalized = commit.await.map_err(delta_error_to_catalog_error)?;
        let published = finalized
            .committed_metadata
            .as_ref()
            .map(|metadata| {
                crate::lake_source::delta_metadata_to_replacement_metadata(
                    &property_updates,
                    metadata,
                )
                .map_err(|err| {
                    CatalogError::CommitStateUnknown(
                        format!(
                            "Delta log commit succeeded for '{publication_name}', but reading finalized metadata failed: {err}"
                        )
                        .into(),
                    )
                })
            })
            .transpose()?;
        let _ = tx.send(finalized);
        Ok(published)
    });
    if let Err(err) = manager
        .publish_table_replacement(replacement, publication)
        .await
    {
        let err = if rx.try_recv().is_ok() {
            CatalogError::CommitStateUnknown(
                format!(
                    "Delta log commit succeeded for '{name}', but catalog publication failed: {err}"
                )
                .into(),
            )
        } else {
            err
        };
        let is_unknown = matches!(&err, CatalogError::CommitStateUnknown(_));
        let err = DataFusionError::External(Box::new(err));
        return Err(if is_unknown {
            NonRetryableError::wrap(err)
        } else {
            err
        });
    }
    rx.await.map_err(|_| {
        DataFusionError::Internal(
            "Delta replacement publication completed without commit metrics".to_string(),
        )
    })
}

fn delta_error_to_catalog_error(err: DeltaError) -> CatalogError {
    match &err {
        DeltaError::Transaction(crate::spec::TransactionError::CommitConflict(conflict)) => {
            return CatalogError::Conflict(conflict.to_string());
        }
        DeltaError::Transaction(crate::spec::TransactionError::VersionAlreadyExists(version)) => {
            return CatalogError::Conflict(format!("Delta version {version} already exists"));
        }
        _ => {}
    }
    let mut cause: &(dyn std::error::Error + 'static) = &err;
    loop {
        if cause.is::<CommitStateUnknownError>() {
            return CatalogError::CommitStateUnknown(err.to_string().into());
        }
        match cause.source() {
            Some(source) => cause = source,
            None => return CatalogError::External(err.to_string()),
        }
    }
}

fn apply_identity_high_water_marks(
    mut actions: Vec<CommitAction>,
    reference_metadata: Option<&Metadata>,
    context: &DeltaCommitContext,
    evidence: &[IdentityHighWaterMarks],
) -> Result<(Vec<CommitAction>, bool)> {
    if context.identity_columns_to_track.is_empty() {
        return Ok((actions, false));
    }
    let metadata_index = actions
        .iter()
        .rposition(|action| matches!(action, CommitAction::Metadata(_)));
    let Some(base_metadata) = metadata_index
        .and_then(|idx| match &actions[idx] {
            CommitAction::Metadata(metadata) => Some(metadata.clone()),
            _ => None,
        })
        .or_else(|| reference_metadata.cloned())
    else {
        return internal_err!("tracked identity commit is missing table metadata");
    };

    let schema = base_metadata
        .parse_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let identity_columns = collect_identity_columns_for_commit(&schema)?;
    if identity_columns.is_empty() {
        return internal_err!("tracked identity commit has no identity definitions");
    }

    let candidates = collect_identity_writer_candidates(context, evidence, &identity_columns)?;
    if candidates.is_empty() {
        return Ok((actions, false));
    }

    let (updated_schema, changed) =
        update_identity_high_water_marks_in_schema(schema, &identity_columns, &candidates, false)?;
    if !changed {
        return Ok((actions, false));
    }

    let updated_metadata = base_metadata
        .with_schema(&updated_schema)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let identity_only_metadata_update = if let Some(idx) = metadata_index {
        actions[idx] = CommitAction::Metadata(updated_metadata);
        false
    } else {
        actions.insert(0, CommitAction::Metadata(updated_metadata));
        true
    };
    Ok((actions, identity_only_metadata_update))
}

fn has_commit_payload_actions(actions: &[CommitAction]) -> bool {
    actions
        .iter()
        .any(|action| !matches!(action, CommitAction::CommitInfo(_)))
}

fn is_create_bootstrap_only_commit(actions: &[CommitAction]) -> bool {
    actions.iter().any(|action| {
        matches!(
            action,
            CommitAction::Protocol(_) | CommitAction::Metadata(_)
        )
    }) && actions.iter().all(|action| {
        matches!(
            action,
            CommitAction::Protocol(_) | CommitAction::Metadata(_) | CommitAction::CommitInfo(_)
        )
    })
}

fn collect_identity_columns_for_commit(
    schema: &StructType,
) -> Result<Vec<IdentityColumnCommitInfo>> {
    schema
        .fields()
        .filter_map(|field| {
            let start = metadata_i64(field, &ColumnMetadataKey::IdentityStart)?;
            let step = metadata_i64(field, &ColumnMetadataKey::IdentityStep)?;
            let _allow_explicit =
                metadata_bool(field, &ColumnMetadataKey::IdentityAllowExplicitInsert)?;
            let high_water_mark = metadata_i64(field, &ColumnMetadataKey::IdentityHighWaterMark);
            Some(if step == 0 {
                Err(DataFusionError::Plan(format!(
                    "identity column `{}` has invalid step 0",
                    field.name
                )))
            } else {
                Ok(IdentityColumnCommitInfo {
                    name: field.name.clone(),
                    start,
                    step,
                    high_water_mark,
                })
            })
        })
        .collect()
}

fn collect_identity_writer_candidates(
    context: &DeltaCommitContext,
    evidence: &[IdentityHighWaterMarks],
    identities: &[IdentityColumnCommitInfo],
) -> Result<HashMap<String, i64>> {
    let expected = context.identity_writer_partitions.ok_or_else(|| {
        DataFusionError::Execution("missing identity writer partition count".into())
    })?;
    if expected == 0 {
        return internal_err!("identity writes require exactly one reporting writer domain");
    }
    let mut seen = std::collections::HashSet::new();
    let mut candidates = HashMap::<String, i64>::new();
    for partition in evidence {
        if partition.partition >= expected || !seen.insert(partition.partition) {
            return internal_err!("invalid or duplicate identity writer completion");
        }
        if partition.candidates.len() != context.identity_columns_to_track.len() {
            return internal_err!("incomplete identity writer evidence");
        }
        for name in &context.identity_columns_to_track {
            let value = partition.candidates.get(name).ok_or_else(|| {
                DataFusionError::Execution(format!("missing identity evidence for `{name}`"))
            })?;
            let identity = identities
                .iter()
                .find(|identity| &identity.name == name)
                .ok_or_else(|| {
                    DataFusionError::Execution(format!("unknown tracked identity `{name}`"))
                })?;
            if let Some(value) = value {
                candidates
                    .entry(name.clone())
                    .and_modify(|current| {
                        *current = if identity.step > 0 {
                            (*current).max(*value)
                        } else {
                            (*current).min(*value)
                        };
                    })
                    .or_insert(*value);
            }
        }
    }
    if seen.len() != expected {
        return internal_err!(
            "missing identity writer completion: expected {expected}, got {}",
            seen.len()
        );
    }
    Ok(candidates)
}

/// Carry forward identity values already issued by the destination. Match physical
/// names across renames and round to the incoming column's start and step.
pub(crate) fn merge_identity_high_water_marks(
    incoming: &Metadata,
    incoming_mode: ColumnMappingMode,
    current: &Metadata,
    current_mode: ColumnMappingMode,
) -> Result<Metadata> {
    let current_schema = current.parse_schema()?;
    let marks = current_schema
        .fields()
        .filter_map(|field| {
            let mark = metadata_i64(field, &ColumnMetadataKey::IdentityHighWaterMark)?;
            Some((field.physical_name(current_mode), mark))
        })
        .collect::<HashMap<_, _>>();
    if marks.is_empty() {
        return Ok(incoming.clone());
    }
    let schema = incoming.parse_schema()?;
    let identities = collect_identity_columns_for_commit(&schema)?;
    let candidates = schema
        .fields()
        .filter_map(|field| {
            let mark = marks.get(field.physical_name(incoming_mode))?;
            Some((field.name.clone(), *mark))
        })
        .collect();
    let (schema, changed) =
        update_identity_high_water_marks_in_schema(schema, &identities, &candidates, false)?;
    if changed {
        Ok(incoming.clone().with_schema(&schema)?)
    } else {
        Ok(incoming.clone())
    }
}

pub(crate) fn sync_identity_high_water_mark_in_schema(
    schema: StructType,
    column_name: &str,
    candidate: Option<i64>,
    allow_lowering: bool,
) -> Result<(StructType, bool)> {
    let Some(candidate) = candidate else {
        return Ok((schema, false));
    };
    let identities = collect_identity_columns_for_commit(&schema)?;
    let candidates = HashMap::from([(column_name.to_string(), candidate)]);
    update_identity_high_water_marks_in_schema(schema, &identities, &candidates, allow_lowering)
}

fn update_identity_high_water_marks_in_schema(
    schema: StructType,
    identity_columns: &[IdentityColumnCommitInfo],
    candidates: &HashMap<String, i64>,
    allow_lowering: bool,
) -> Result<(StructType, bool)> {
    let identity_by_name = identity_columns
        .iter()
        .map(|identity| (identity.name.as_str(), identity))
        .collect::<HashMap<_, _>>();
    let mut changed = false;
    let fields = schema
        .into_fields()
        .map(|field| {
            let Some(identity) = identity_by_name.get(field.name.as_str()) else {
                return Ok(field);
            };
            let Some(candidate) = candidates.get(&identity.name).copied() else {
                return Ok(field);
            };
            let before_start =
                identity_value_is_before_start(candidate, identity.start, identity.step);
            let rounded = round_identity_high_water_mark(identity.start, identity.step, candidate)?;
            let new_high_water_mark = match identity.high_water_mark {
                Some(old) if !allow_lowering && identity.step > 0 => old.max(rounded),
                Some(old) if !allow_lowering => old.min(rounded),
                _ => rounded,
            };
            let old_bad = identity.high_water_mark.is_some_and(|old| {
                identity_value_is_before_start(old, identity.start, identity.step)
            });
            if old_bad || (!before_start && identity.high_water_mark != Some(new_high_water_mark)) {
                changed = true;
                let StructField {
                    name,
                    data_type,
                    nullable,
                    mut metadata,
                } = field;
                metadata.insert(
                    ColumnMetadataKey::IdentityHighWaterMark
                        .as_ref()
                        .to_string(),
                    MetadataValue::Number(new_high_water_mark),
                );
                Ok(StructField {
                    name,
                    data_type,
                    nullable,
                    metadata,
                })
            } else {
                Ok(field)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((
        StructType::try_new(fields).map_err(|e| DataFusionError::External(Box::new(e)))?,
        changed,
    ))
}

fn identity_value_is_before_start(value: i64, start: i64, step: i64) -> bool {
    if step > 0 {
        value < start
    } else {
        value > start
    }
}

fn round_identity_high_water_mark(start: i64, step: i64, value: i64) -> Result<i64> {
    let value_offset = value.checked_sub(start).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "identity high water mark `{value}` cannot be compared with start `{start}` without overflowing BIGINT"
        ))
    })?;
    let overflow =
        || DataFusionError::Plan("identity high water mark rounding overflowed BIGINT".to_string());
    if step == 1 || step == -1 || value_offset.checked_rem(step).ok_or_else(overflow)? == 0 {
        return Ok(value);
    }
    let quotient = value_offset.checked_div(step).ok_or_else(overflow)?;
    let same_direction = (value_offset > 0 && step > 0) || (value_offset < 0 && step < 0);
    let step_multiple = if same_direction {
        quotient.checked_add(1).ok_or_else(|| {
            DataFusionError::Plan("identity high water mark rounding overflowed BIGINT".to_string())
        })?
    } else {
        quotient
    };
    let delta = step.checked_mul(step_multiple).ok_or_else(|| {
        DataFusionError::Plan("identity high water mark rounding overflowed BIGINT".to_string())
    })?;
    start.checked_add(delta).ok_or_else(|| {
        DataFusionError::Plan("identity high water mark rounding overflowed BIGINT".to_string())
    })
}

fn metadata_i64(field: &StructField, key: &ColumnMetadataKey) -> Option<i64> {
    match field.metadata.get(key.as_ref())? {
        MetadataValue::Number(value) => Some(*value),
        MetadataValue::String(value) => value.parse().ok(),
        _ => None,
    }
}

fn metadata_bool(field: &StructField, key: &ColumnMetadataKey) -> Option<bool> {
    match field.metadata.get(key.as_ref())? {
        MetadataValue::Boolean(value) => Some(*value),
        MetadataValue::String(value) => value.parse().ok(),
        _ => None,
    }
}

/// Returns the latest version of the table that the catalog told when it resolved the table,
/// when the version that a write was prepared from is after it.
fn stale_catalog_state_version(
    lakehouse_table: Option<&LakehouseExecutionContext>,
    version: Option<i64>,
) -> Option<i64> {
    let latest = lakehouse_table?
        .delta
        .as_ref()?
        .commits
        .as_ref()?
        .latest_table_version;
    (latest >= 0 && version? > latest).then_some(latest)
}

#[cfg(test)]
mod identity_tests {
    use super::*;

    fn identity(step: i64) -> IdentityColumnCommitInfo {
        IdentityColumnCommitInfo {
            name: "id".to_string(),
            start: 0,
            step,
            high_water_mark: None,
        }
    }

    fn evidence(partition: usize, value: Option<i64>) -> IdentityHighWaterMarks {
        IdentityHighWaterMarks {
            partition,
            candidates: HashMap::from([("id".into(), value)]),
        }
    }

    #[test]
    fn writer_evidence_is_directional_exact_and_complete() -> Result<()> {
        let context = DeltaCommitContext {
            identity_columns_to_track: vec!["id".into()],
            identity_writer_partitions: Some(3),
            ..Default::default()
        };
        for (step, expected) in [(3, i64::MAX), (-3, i64::MIN)] {
            let evidence = [
                evidence(0, Some(i64::MIN)),
                evidence(1, None),
                evidence(2, Some(i64::MAX)),
            ];
            assert_eq!(
                collect_identity_writer_candidates(&context, &evidence, &[identity(step)])?["id"],
                expected
            );
        }
        assert!(
            collect_identity_writer_candidates(
                &context,
                &[evidence(0, None), evidence(1, None), evidence(2, None)],
                &[identity(1)]
            )?
            .is_empty()
        );
        for incomplete in [
            vec![],
            vec![evidence(0, None)],
            vec![evidence(0, None), evidence(0, None), evidence(2, None)],
            vec![evidence(0, None), evidence(1, None), evidence(3, None)],
        ] {
            assert!(
                collect_identity_writer_candidates(&context, &incomplete, &[identity(1)]).is_err()
            );
        }
        let mut missing_column = evidence(0, None);
        missing_column.candidates.clear();
        assert!(
            collect_identity_writer_candidates(
                &context,
                &[missing_column, evidence(1, None), evidence(2, None)],
                &[identity(1)]
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn watermark_rounding_is_directional_and_checked() {
        for (start, step, value, expected) in [
            (10, 3, 42, 43),
            (0, -3, -4, -6),
            (0, -3, 4, 3),
            (0, 1, i64::MAX, i64::MAX),
            (i64::MAX, 1, i64::MAX, i64::MAX),
            (0, -1, i64::MIN, i64::MIN),
            (10, -1, i64::MIN + 10, i64::MIN + 10),
            (i64::MIN, -1, i64::MIN, i64::MIN),
            (0, -2, i64::MIN, i64::MIN),
        ] {
            assert_eq!(
                round_identity_high_water_mark(start, step, value).ok(),
                Some(expected),
                "start={start}, step={step}, value={value}"
            );
        }
        for (start, step, value) in [
            (0, 0, 1),
            (i64::MIN, 1, i64::MAX),
            (10, -1, i64::MIN),
            (0, 2, i64::MAX),
            (0, -3, i64::MIN),
        ] {
            assert!(
                round_identity_high_water_mark(start, step, value).is_err(),
                "expected overflow for start={start}, step={step}, value={value}"
            );
        }
    }

    #[test]
    fn apply_identity_high_water_marks_tracks_identity_only_metadata_updates() -> Result<()> {
        use crate::spec::{DataType, MetadataValue, StructField, StructType};

        let make_metadata = |hwm: Option<i64>| -> Result<Metadata> {
            let mut metadata = HashMap::from([
                (
                    ColumnMetadataKey::IdentityStart.as_ref().to_string(),
                    MetadataValue::Number(1),
                ),
                (
                    ColumnMetadataKey::IdentityStep.as_ref().to_string(),
                    MetadataValue::Number(2),
                ),
                (
                    ColumnMetadataKey::IdentityAllowExplicitInsert
                        .as_ref()
                        .to_string(),
                    MetadataValue::Boolean(true),
                ),
            ]);
            if let Some(hwm) = hwm {
                metadata.insert(
                    ColumnMetadataKey::IdentityHighWaterMark
                        .as_ref()
                        .to_string(),
                    MetadataValue::Number(hwm),
                );
            }
            let schema = StructType::try_new([StructField {
                name: "id".to_string(),
                data_type: DataType::LONG,
                nullable: true,
                metadata,
            }])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Metadata::try_new(None, None, schema, vec![], 0, HashMap::new())
                .map_err(|e| DataFusionError::External(Box::new(e)))
        };

        let context = DeltaCommitContext {
            identity_columns_to_track: vec!["id".into()],
            identity_writer_partitions: Some(1),
            ..Default::default()
        };
        let reference = make_metadata(None)?;

        // Sole metadata update for identity high water mark -> identity_only = true.
        let (actions, identity_only) = apply_identity_high_water_marks(
            vec![],
            Some(&reference),
            &context,
            &[evidence(0, Some(3))],
        )?;
        assert!(identity_only);
        assert_eq!(actions.len(), 1);
        assert!(matches!(actions[0], CommitAction::Metadata(_)));

        // Pre-existing metadata action in commit (e.g. schema evolution) -> identity_only = false.
        let (actions, identity_only) = apply_identity_high_water_marks(
            vec![CommitAction::Metadata(reference.clone())],
            Some(&reference),
            &context,
            &[evidence(0, Some(3))],
        )?;
        assert!(!identity_only);
        assert_eq!(actions.len(), 1);

        // No high water mark change -> identity_only = false and no metadata action inserted.
        let existing_high = make_metadata(Some(5))?;
        let (actions, identity_only) = apply_identity_high_water_marks(
            vec![],
            Some(&existing_high),
            &context,
            &[evidence(0, Some(3))],
        )?;
        assert!(!identity_only);
        assert!(actions.is_empty());
        Ok(())
    }

    #[test]
    fn sync_identity_high_water_mark_matches_delta_spark() -> Result<()> {
        use crate::spec::{DataType, MetadataValue, StructField, StructType};

        let make_schema = |start: i64, step: i64, allow_explicit: bool, hwm: Option<i64>| {
            let mut metadata = HashMap::from([
                (
                    ColumnMetadataKey::IdentityStart.as_ref().to_string(),
                    MetadataValue::Number(start),
                ),
                (
                    ColumnMetadataKey::IdentityStep.as_ref().to_string(),
                    MetadataValue::Number(step),
                ),
                (
                    ColumnMetadataKey::IdentityAllowExplicitInsert
                        .as_ref()
                        .to_string(),
                    MetadataValue::Boolean(allow_explicit),
                ),
            ]);
            if let Some(hwm) = hwm {
                metadata.insert(
                    ColumnMetadataKey::IdentityHighWaterMark
                        .as_ref()
                        .to_string(),
                    MetadataValue::Number(hwm),
                );
            }
            StructType::try_new([StructField {
                name: "id".to_string(),
                data_type: DataType::LONG,
                nullable: true,
                metadata,
            }])
            .map_err(|e| DataFusionError::External(Box::new(e)))
        };

        type SyncCase = (i64, i64, Option<i64>, Option<i64>, Option<i64>);

        for allow_explicit in [false, true] {
            for allow_lowering in [false, true] {
                let cases: &[SyncCase] = &[
                    // Empty / null candidate leaves watermark unchanged.
                    (1, 3, None, None, None),
                    (1, 3, Some(4), None, Some(4)),
                    // existing = None, positive step
                    (1, 3, None, Some(2), Some(4)),
                    (1, 3, None, Some(0), None),
                    (1, 3, None, Some(1), Some(1)),
                    (1, 3, None, Some(7), Some(7)),
                    // existing = None, negative step
                    (1, -3, None, Some(-1), Some(-2)),
                    (1, -3, None, Some(2), None),
                    (1, -3, None, Some(1), Some(1)),
                    (1, -3, None, Some(-5), Some(-5)),
                    // existing = Some, positive step
                    (1, 3, Some(4), Some(5), Some(7)),
                    (1, 3, Some(4), Some(0), Some(4)),
                    (1, 3, Some(-5), Some(-2), Some(-2)),
                    (1, 3, Some(-5), Some(0), Some(1)),
                    (
                        1,
                        3,
                        Some(-5),
                        Some(-9),
                        if allow_lowering { Some(-8) } else { Some(-5) },
                    ),
                    (
                        1,
                        3,
                        Some(4),
                        Some(1),
                        if allow_lowering { Some(1) } else { Some(4) },
                    ),
                    (1, 3, Some(4), Some(7), Some(7)),
                    // existing = Some, negative step
                    (1, -3, Some(-2), Some(-3), Some(-5)),
                    (1, -3, Some(-2), Some(2), Some(-2)),
                    (1, -3, Some(7), Some(4), Some(4)),
                    (1, -3, Some(7), Some(6), Some(4)),
                    (
                        1,
                        -3,
                        Some(7),
                        Some(11),
                        if allow_lowering { Some(10) } else { Some(7) },
                    ),
                    (
                        1,
                        -3,
                        Some(-2),
                        Some(1),
                        if allow_lowering { Some(1) } else { Some(-2) },
                    ),
                    (1, -3, Some(-2), Some(-5), Some(-5)),
                ];
                for &(start, step, existing, candidate, expected) in cases {
                    let schema = make_schema(start, step, allow_explicit, existing)?;
                    let (updated, _) = sync_identity_high_water_mark_in_schema(
                        schema,
                        "id",
                        candidate,
                        allow_lowering,
                    )?;
                    let actual = updated
                        .field("id")
                        .and_then(|f| metadata_i64(f, &ColumnMetadataKey::IdentityHighWaterMark));
                    assert_eq!(
                        actual, expected,
                        "start={start}, step={step}, existing={existing:?}, candidate={candidate:?}, allow_lowering={allow_lowering}"
                    );
                }
            }
        }

        // Overflow on rounding fails cleanly.
        let schema = make_schema(1, 10, true, None)?;
        assert!(
            sync_identity_high_water_mark_in_schema(schema, "id", Some(i64::MAX), false).is_err()
        );
        Ok(())
    }
}

impl DisplayAs for DeltaCommitExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "DeltaCommitExec(table_path={})", self.table_url)
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: delta")?;
                write!(f, "table_path={}", self.table_url)
            }
        }
    }
}

#[cfg(test)]
mod result_tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion_common::internal_datafusion_err;

    use super::*;

    fn values(batch: RecordBatch) -> Result<Vec<i64>> {
        batch
            .columns()
            .iter()
            .map(|column| {
                let column = column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| internal_datafusion_err!("expected Int64 result column"))?;
                Ok(column.value(0))
            })
            .collect()
    }

    #[test]
    fn affected_rows_use_finalized_metrics_not_written_rows() -> Result<()> {
        let mut metrics = OperationMetrics {
            num_updated_rows: Some(2),
            num_copied_rows: Some(8),
            num_output_rows: Some(10),
            ..Default::default()
        };
        let update = DeltaOperation::Update { predicate: None };
        metrics.finalize_for(&update);
        assert_eq!(
            values(commit_output_batch(
                CommandOutput::AffectedRows,
                10,
                &update,
                &metrics
            )?)?,
            vec![2]
        );
        let delete = DeltaOperation::Delete { predicate: None };
        let mut metrics = OperationMetrics {
            num_removed_files: Some(1),
            num_output_rows: Some(0),
            ..Default::default()
        };
        metrics.finalize_for(&delete);
        assert_eq!(
            values(commit_output_batch(
                CommandOutput::AffectedRows,
                0,
                &delete,
                &metrics
            )?)?,
            vec![-1]
        );
        metrics.num_deleted_rows = Some(0);
        assert_eq!(
            values(commit_output_batch(
                CommandOutput::AffectedRows,
                0,
                &delete,
                &metrics
            )?)?,
            vec![0]
        );
        Ok(())
    }

    #[test]
    fn merge_result_order_and_sum_exclude_copies() -> Result<()> {
        let metrics = OperationMetrics {
            num_target_rows_updated: Some(2),
            num_target_rows_deleted: Some(3),
            num_target_rows_inserted: Some(4),
            num_target_rows_copied: Some(100),
            ..Default::default()
        };
        let operation = DeltaOperation::Merge {
            predicate: None,
            merge_predicate: None,
            matched_predicates: vec![],
            not_matched_predicates: vec![],
            not_matched_by_source_predicates: vec![],
        };
        assert_eq!(
            values(commit_output_batch(
                CommandOutput::MergeRows,
                106,
                &operation,
                &metrics
            )?)?,
            vec![9, 2, 3, 4]
        );
        let overflow = OperationMetrics {
            num_target_rows_updated: Some(i64::MAX as u64),
            ..metrics
        };
        assert!(commit_output_batch(CommandOutput::MergeRows, 0, &operation, &overflow).is_err());
        Ok(())
    }
}
