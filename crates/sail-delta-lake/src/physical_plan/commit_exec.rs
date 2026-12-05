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
use datafusion_common::{DataFusionError, Result, ScalarValue, internal_err};
use datafusion_physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use futures::stream::{self, StreamExt};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableMode, CreateTableOptions, StagedTableCreate};
use sail_catalog::storage_credentials::remove_table_storage_credentials;
use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, LakehouseOperation,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use url::Url;

use crate::catalog::coordinator::{
    DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable, commit_conflict_error,
};
use crate::catalog_managed::{catalog_managed_delta_table, enable_catalog_managed_create_actions};
use crate::delta_log::{LogStoreRef, StorageConfig, get_object_store_from_context};
use crate::physical_plan::action_schema::{ExecCommitMeta, IdentityHighWaterMarks};
use crate::physical_plan::{COL_ACTION, DeltaCommitContext, decode_actions_and_meta_from_batch};
use crate::schema::{
    column_mapping_metadata_only, column_mapping_mode, metadata_for_create_with_struct_type,
    normalize_delta_schema, protocol_for_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    ColumnMetadataKey, CommitAction, DeltaError, DeltaOperation, Metadata, MetadataValue, SaveMode,
    StructField, StructType,
};
use crate::table::{create_delta_table_with_object_store, open_catalog_table, open_table_error};
use crate::transaction::{CommitBuilder, CommitProperties, FinalizedCommit, OperationMetrics};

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

    pub fn output(&self) -> CommandOutput {
        self.output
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
        let Some(table) = catalog_managed_delta_table(status.kind) else {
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
        staged_table: &LakehouseExecutionContext,
        log_store: &LogStoreRef,
        sink_mode: &PhysicalSinkMode,
    ) -> Result<()> {
        let location = staged_table
            .table_identity
            .table_uri
            .clone()
            .ok_or_else(|| {
                DataFusionError::Internal("staged Delta table is missing its location".to_string())
            })?;
        let created = crate::lake_source::unity_create_commit(log_store.as_ref()).await?;
        let staging_table_id = staged_table.table_identity.table_id.clone().or_else(|| {
            created
                .metadata
                .configuration
                .get(sail_common_datafusion::catalog::delta::DELTA_UNITY_TABLE_ID_KEY)
                .cloned()
        });
        let options = CreateTableOptions {
            columns: vec![],
            comment: created.metadata.description.clone(),
            constraints: vec![],
            location: Some(location),
            format: "delta".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            mode: match sink_mode {
                PhysicalSinkMode::IgnoreIfExists => CreateTableMode::CreateIfNotExists,
                _ => CreateTableMode::Create,
            },
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
            staged: Some(Box::new(StagedTableCreate {
                staging_table_id,
                properties: vec![],
                required_protocol: None,
                created_metadata: Some(created),
                initial_credentials: None,
            })),
        };
        let result = context
            .extension::<CatalogManager>()?
            .create_table(staged_table.catalog_table(), options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)));
        // Staging routes are scoped to the staging table ID and must be removed once
        // registration finishes (whether it succeeded or failed).
        if let Some(cleanup) = &staged_table.access_cleanup {
            cleanup.run_now();
        } else {
            remove_table_storage_credentials(context.as_ref(), staged_table.catalog_table());
        }
        result?;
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
        if use_catalog_managed_replay
            && let Some(latest) = stale_catalog_state_version(lakehouse_table, version)
        {
            // The write was prepared from a version of the table that is after the one
            // that the catalog told when it resolved the table for the commit, so another
            // writer has committed to the table since then.
            return Err(commit_conflict_error(&format!(
                "the write was prepared from version {} of the table, but the latest version \
                 of the table was {latest} when the catalog resolved the table",
                version.unwrap_or_default()
            )));
        }
        let table = open_catalog_table(
            context.as_ref(),
            lakehouse_table.filter(|_| use_catalog_managed_replay),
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
            PhysicalSinkMode::Overwrite
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions => DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by,
                predicate: None,
            },
            PhysicalSinkMode::IgnoreIfExists => DeltaOperation::Write {
                mode: SaveMode::Ignore,
                partition_by,
                predicate: None,
            },
            PhysicalSinkMode::Append | PhysicalSinkMode::ErrorIfExists => DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by,
                predicate: None,
            },
        }
    }

    /// Loads the table that exists where the create actions are to be committed.
    ///
    /// The existing table must have the protocol and the metadata of the create actions.
    /// For a catalog-managed table, the catalog creates the table before the data is
    /// written and decides its protocol and configuration, so only the schema, the
    /// column mapping and the partition columns must be the same.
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

        if let Some(protocol) = actions.iter().find_map(|action| match action {
            CommitAction::Protocol(protocol) => Some(protocol),
            _ => None,
        }) && !catalog_managed
            && protocol != snapshot.protocol()
        {
            return Err(DataFusionError::Plan(
                "Delta table already exists with a different protocol".to_string(),
            ));
        }

        if let Some(metadata) = actions.iter().find_map(|action| match action {
            CommitAction::Metadata(metadata) => Some(metadata),
            _ => None,
        }) {
            let create_schema = metadata
                .parse_schema()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let existing_schema = snapshot
                .metadata()
                .parse_schema()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            // The catalog creates the table from the column names and types, so the
            // field metadata of the written data is not part of the comparison, except
            // for the column mapping that the data files are written with.
            let schema_matches = if catalog_managed {
                // The JSON form is compared, as the order of the fields is part of it.
                let fields = |schema| {
                    serde_json::to_value(column_mapping_metadata_only(schema))
                        .map_err(|e| DataFusionError::External(Box::new(e)))
                };
                fields(&create_schema)? == fields(&existing_schema)?
                    && column_mapping_mode(metadata.configuration())
                        == column_mapping_mode(snapshot.metadata().configuration())
            } else {
                create_schema == existing_schema
            };
            let metadata_matches = schema_matches
                && metadata.partition_columns() == snapshot.metadata().partition_columns()
                && (catalog_managed
                    || crate::transaction::row_tracking::same_configuration_for_create(
                        metadata.configuration(),
                        snapshot.metadata().configuration(),
                    ));
            if !metadata_matches {
                return Err(DataFusionError::Plan(
                    "Delta table already exists with different metadata".to_string(),
                ));
            }
        }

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
        if children.len() != 1 {
            return internal_err!("DeltaCommitExec requires exactly one child");
        }

        Ok(Arc::new(
            Self::new(
                children[0].clone(),
                self.table_url.clone(),
                self.partition_columns.clone(),
                self.table_exists,
                self.sink_schema.clone(),
                self.sink_mode.clone(),
                self.user_metadata.clone(),
                self.commit_context.clone(),
                self.lakehouse_table.clone(),
            )
            .with_output(self.output),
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

        struct StagedCreateCleanupGuard {
            cleanup: Option<sail_common_datafusion::catalog::TableAccessCleanup>,
            fallback: Option<(Arc<TaskContext>, Vec<String>)>,
        }

        impl StagedCreateCleanupGuard {
            fn new(
                staged_table: Option<&LakehouseExecutionContext>,
                context: &Arc<TaskContext>,
            ) -> Self {
                let cleanup = staged_table.and_then(|table| table.access_cleanup.clone());
                let fallback = if cleanup.is_none() {
                    staged_table.map(|table| (Arc::clone(context), table.catalog_table().to_vec()))
                } else {
                    None
                };
                Self { cleanup, fallback }
            }

            fn run_now(&mut self) {
                if let Some(cleanup) = self.cleanup.take() {
                    cleanup.run_now();
                }
                if let Some((context, catalog_table)) = self.fallback.take() {
                    remove_table_storage_credentials(context.as_ref(), &catalog_table);
                }
            }
        }

        impl Drop for StagedCreateCleanupGuard {
            fn drop(&mut self) {
                self.run_now();
            }
        }

        // The write creates the table that the catalog staged, and the catalog registers
        // the table after the commit.
        let staged_table = self.lakehouse_table.clone().filter(|context| {
            !self.table_exists && context.operation == LakehouseOperation::Create
        });
        let mut staged_cleanup = StagedCreateCleanupGuard::new(staged_table.as_ref(), &context);

        let input_stream = self.input.execute(0, Arc::clone(&context))?;

        let output_rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let elapsed_compute = MetricBuilder::new(&self.metrics).elapsed_compute(partition);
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
            let storage_config = StorageConfig;
            let object_store = get_object_store_from_context(&context, &table_url)?;

            let mut total_rows = 0u64;
            let mut has_data = false;
            // "data" actions (Add/Remove/other) and "initial" actions (Protocol/Metadata)
            // are kept separate so we can preserve the required action ordering on commit.
            let mut actions: Vec<CommitAction> = Vec::new();
            let mut initial_actions: Vec<CommitAction> = Vec::new();
            let mut operation: Option<DeltaOperation> = None;
            let mut operation_metrics = OperationMetrics::default();
            let mut identity_evidence = Vec::new();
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
                        match ca {
                            CommitAction::Protocol(_) | CommitAction::Metadata(_) => {
                                initial_actions.push(ca)
                            }
                            _ => actions.push(ca),
                        }
                    }
                    for ExecCommitMeta {
                        row_count,
                        operation: op,
                        operation_metrics: metrics,
                        identity_high_water_marks,
                    } in decoded_meta
                    {
                        total_rows = total_rows.checked_add(row_count).ok_or_else(|| {
                            DataFusionError::Execution("Delta commit row count overflow".into())
                        })?;
                        unknown_touched_rows |= metrics.num_removed_files.unwrap_or_default() > 0
                            && metrics.num_touched_rows.is_none();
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

            if !has_data && commit_context.transaction.is_none() {
                return output.empty_batch();
            }
            // A missing count from any removal partition must not become a partial total.
            // Exact scan/DV operation counts remain authoritative when available.
            if unknown_touched_rows {
                operation_metrics.num_touched_rows = None;
            }

            // Prepend initial actions
            let mut final_actions = initial_actions;
            final_actions.extend(actions);
            if let Some(mut txn) = commit_context.transaction.clone() {
                txn.last_updated = Some(Utc::now().timestamp_millis());
                final_actions.push(CommitAction::Txn(txn));
            }
            if !table_exists {
                final_actions = apply_identity_high_water_marks(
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

            if !has_commit_payload_actions(&final_actions) {
                return output.empty_batch();
            }

            let catalog_managed_table = match lakehouse_table.as_ref() {
                Some(lakehouse_table)
                    if lakehouse_table.commit == CommitAuthority::DeltaRatifiedCommit
                        && staged_table.is_none() =>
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
                (
                    DeltaOperation::Create {
                        mode: SaveMode::ErrorIfExists,
                        location: table_url.to_string(),
                        protocol: Box::new(protocol),
                        metadata: Box::new(metadata),
                    },
                    create_actions,
                )
            } else {
                (
                    operation.clone().unwrap_or(DeltaOperation::Write {
                        mode: SaveMode::Append,
                        partition_by: if partition_columns.is_empty() {
                            None
                        } else {
                            Some(partition_columns.to_vec())
                        },
                        predicate: None,
                    }),
                    final_actions,
                )
            };

            let needs_full_snapshot = final_actions
                .iter()
                .any(|action| matches!(action, CommitAction::Remove(_)))
                || operation.read_whole_table();

            let table = create_delta_table_with_object_store(
                table_url.clone(),
                object_store.clone(),
                storage_config.clone(),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let log_store = table.log_store();

            if !table_exists
                && staged_table.is_none()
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
                let partition_key = |add: &crate::spec::Add| -> Result<Vec<ScalarValue>> {
                    partition_fields
                        .iter()
                        .map(|(name, data_type)| {
                            crate::conversion::parse_optional_partition_value(
                                add.partition_values
                                    .get(name)
                                    .and_then(|value| value.as_deref()),
                                data_type,
                            )
                            // ScalarValue compares float bits, while Spark equates signed zeros.
                            .map(|value| match value {
                                ScalarValue::Float32(Some(0.0)) => ScalarValue::Float32(Some(0.0)),
                                ScalarValue::Float64(Some(0.0)) => ScalarValue::Float64(Some(0.0)),
                                value => value,
                            })
                            .map_err(|error| DataFusionError::External(Box::new(error)))
                        })
                        .collect()
                };
                let partitions = final_actions
                    .iter()
                    .filter_map(|action| match action {
                        CommitAction::Add(add) => Some(partition_key(add)),
                        _ => None,
                    })
                    .collect::<Result<std::collections::HashSet<_>>>()?;
                let removed = snapshot.adds().iter().try_fold(
                    Vec::new(),
                    |mut removed, add| -> Result<_> {
                        if partitions.contains(&partition_key(add)?) {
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
            }

            if table_exists {
                final_actions = apply_identity_high_water_marks(
                    final_actions,
                    reference.as_deref().map(|snapshot| snapshot.metadata()),
                    &commit_context,
                    &identity_evidence,
                )?;
            }

            let commit_uses_catalog_managed_protocol =
                crate::table::is_catalog_managed_commit(reference.as_deref(), &final_actions);
            // Version 0 of a table that the catalog staged is written to the Delta log
            // before the table is registered.
            if commit_uses_catalog_managed_protocol
                && catalog_managed_table.is_none()
                && staged_table.is_none()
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
                                    CommitProperties::default()
                                        .with_user_metadata(user_metadata.clone()),
                                )
                                .with_actions(bootstrap_actions)
                                .build(None, log_store.clone(), operation)
                                .await
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                                let operation = Self::write_operation_for_sink_mode(
                                    &partition_columns,
                                    &sink_mode,
                                );
                                (
                                    bootstrap_commit.snapshot,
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
                        CommitProperties::default()
                            .with_operation_metrics(operation_metrics)
                            .with_user_metadata(user_metadata),
                    )
                    .with_actions(final_actions)
                    .build(reference, log_store.clone(), operation)
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                } else {
                    operation_metrics.finalize_for(&operation);
                    result =
                        commit_output_batch(output, total_rows, &operation, &operation_metrics)?;
                    let staged =
                        DeltaCatalogCommitCoordinator::new(context.as_ref(), lakehouse_context)
                            .commit_actions(
                                table,
                                &log_store,
                                reference,
                                &final_actions,
                                &operation,
                                CommitProperties::default()
                                    .with_operation_metrics(operation_metrics)
                                    .with_user_metadata(user_metadata),
                            )
                            .await?;
                    FinalizedCommit {
                        snapshot: None,
                        metrics: staged.metrics,
                    }
                }
            } else {
                operation_metrics.finalize_for(&operation);
                result = commit_output_batch(output, total_rows, &operation, &operation_metrics)?;
                let pre_commit = CommitBuilder::from(
                    CommitProperties::default()
                        .with_operation_metrics(operation_metrics)
                        .with_user_metadata(user_metadata),
                )
                .with_actions(final_actions)
                .build(reference.clone(), log_store.clone(), operation);
                pre_commit
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            };
            if let Some(staged_table) = &staged_table {
                Self::register_staged_table(&context, staged_table, &log_store, &sink_mode).await?;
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

        // Evict staging credentials synchronously once the commit finishes (whether it
        // succeeded, failed, or was cancelled) before yielding to the next statement.
        let future = async move {
            let result = future.await;
            staged_cleanup.run_now();
            result
        };
        let stream = stream::once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

fn apply_identity_high_water_marks(
    mut actions: Vec<CommitAction>,
    reference_metadata: Option<&Metadata>,
    context: &DeltaCommitContext,
    evidence: &[IdentityHighWaterMarks],
) -> Result<Vec<CommitAction>> {
    if context.identity_columns_to_track.is_empty() {
        return Ok(actions);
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
        return Ok(actions);
    }

    let (updated_schema, changed) =
        update_identity_high_water_marks_in_schema(schema, &identity_columns, &candidates)?;
    if !changed {
        return Ok(actions);
    }

    let updated_metadata = base_metadata
        .with_schema(&updated_schema)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if let Some(idx) = metadata_index {
        actions[idx] = CommitAction::Metadata(updated_metadata);
    } else {
        actions.insert(0, CommitAction::Metadata(updated_metadata));
    }
    Ok(actions)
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

fn update_identity_high_water_marks_in_schema(
    schema: StructType,
    identity_columns: &[IdentityColumnCommitInfo],
    candidates: &HashMap<String, i64>,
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
                Some(old) if identity.step > 0 => old.max(rounded),
                Some(old) => old.min(rounded),
                None => rounded,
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
    if value_offset.checked_rem(step).ok_or_else(overflow)? == 0 {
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
            (i64::MAX, 1, i64::MAX, i64::MAX),
            (i64::MIN, -1, i64::MIN, i64::MIN),
        ] {
            assert_eq!(
                round_identity_high_water_mark(start, step, value).ok(),
                Some(expected)
            );
        }
        for (start, step, value) in [
            (0, -1, i64::MIN),
            (0, 0, 1),
            (i64::MIN, 1, i64::MAX),
            (0, 2, i64::MAX),
        ] {
            assert!(round_identity_high_water_mark(start, step, value).is_err());
        }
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

#[cfg(test)]
mod create_bootstrap_tests {
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;
    use crate::spec::{DataType, Protocol, StructField, TableFeature};

    fn create_actions(
        features: Vec<TableFeature>,
        configuration: &[(&str, &str)],
        column: &str,
    ) -> Result<Vec<CommitAction>> {
        let schema = StructType::try_new([StructField::nullable(column, DataType::LONG)])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = metadata_for_create_with_struct_type(
            schema,
            vec![],
            0,
            configuration
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(vec![
            CommitAction::Protocol(Protocol::new(3, 7, Some(vec![]), Some(features))),
            CommitAction::Metadata(metadata),
        ])
    }

    /// The data of CREATE TABLE AS SELECT is committed to the table that the catalog
    /// created with the protocol and the properties that the catalog requires.
    #[tokio::test]
    async fn catalog_managed_create_adopts_existing_table_of_catalog() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let existing = create_actions(
            vec![TableFeature::InCommitTimestamp, TableFeature::AppendOnly],
            &[("delta.appendOnly", "true")],
            "id",
        )?;
        let commit = existing
            .iter()
            .map(serde_json::to_string)
            .collect::<serde_json::Result<Vec<_>>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .join("\n");
        store
            .put(
                &object_store::path::Path::from("t/_delta_log/00000000000000000000.json"),
                commit.into(),
            )
            .await?;
        let table_url =
            url::Url::parse("memory:///t").map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store = create_delta_table_with_object_store(table_url, store, StorageConfig)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .log_store();
        let snapshot = |actions: Vec<CommitAction>, catalog_managed| {
            let log_store = log_store.clone();
            async move {
                DeltaCommitExec::existing_create_bootstrap_snapshot(
                    &log_store,
                    &actions,
                    catalog_managed,
                )
                .await
            }
        };

        assert!(snapshot(existing, false).await?.is_some());
        let writer = create_actions(vec![TableFeature::InCommitTimestamp], &[], "id")?;
        let Err(error) = snapshot(writer.clone(), false).await else {
            return internal_err!("expected an error for a different protocol");
        };
        assert!(error.to_string().contains("different protocol"), "{error}");
        let adopted = snapshot(writer, true).await?;
        assert_eq!(adopted.map(|snapshot| snapshot.version()), Some(0));

        let writer = create_actions(vec![TableFeature::InCommitTimestamp], &[], "other")?;
        let Err(error) = snapshot(writer, true).await else {
            return internal_err!("expected an error for a different schema");
        };
        assert!(error.to_string().contains("different metadata"), "{error}");
        Ok(())
    }

    /// The data files of CREATE TABLE AS SELECT are written with the column mapping that
    /// the writer planned, so the table that the catalog created must have the same one.
    #[tokio::test]
    async fn catalog_managed_create_requires_the_column_mapping_of_the_data() -> Result<()> {
        let schema = |comment: bool| {
            let mut field = StructField::nullable("id", DataType::LONG);
            if comment {
                field = field.with_metadata([("comment", MetadataValue::String("c".to_string()))]);
            }
            StructType::try_new([field]).map_err(|e| DataFusionError::External(Box::new(e)))
        };
        let mapped_create_actions = |schema: StructType, mode: &str| {
            let metadata = metadata_for_create_with_struct_type(
                schema,
                vec![],
                0,
                [("delta.columnMapping.mode".to_string(), mode.to_string())]
                    .into_iter()
                    .collect(),
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let features = vec![TableFeature::ColumnMapping];
            Ok::<_, DataFusionError>(vec![
                CommitAction::Protocol(Protocol::new(3, 7, Some(features.clone()), Some(features))),
                CommitAction::Metadata(metadata),
            ])
        };
        let annotated = crate::schema::annotate_schema_for_column_mapping(&schema(false)?);
        let store = Arc::new(InMemory::new());
        let commit = mapped_create_actions(annotated.clone(), "name")?
            .iter()
            .map(serde_json::to_string)
            .collect::<serde_json::Result<Vec<_>>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .join("\n");
        store
            .put(
                &object_store::path::Path::from("t/_delta_log/00000000000000000000.json"),
                commit.into(),
            )
            .await?;
        let table_url =
            url::Url::parse("memory:///t").map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store = create_delta_table_with_object_store(table_url, store, StorageConfig)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .log_store();
        let snapshot = |actions: Vec<CommitAction>| {
            let log_store = log_store.clone();
            async move {
                DeltaCommitExec::existing_create_bootstrap_snapshot(&log_store, &actions, true)
                    .await
            }
        };

        // The writer has the column mapping of the table, and the other field metadata
        // is not compared.
        let (with_comment, _) =
            crate::schema::annotate_new_fields_for_column_mapping(&annotated, &schema(true)?, 2);
        let adopted = snapshot(mapped_create_actions(with_comment, "name")?).await?;
        assert_eq!(adopted.map(|snapshot| snapshot.version()), Some(0));

        for (schema, mode) in [
            (
                crate::schema::annotate_schema_for_column_mapping(&schema(false)?),
                "name",
            ),
            (annotated.clone(), "id"),
            (schema(false)?, "none"),
        ] {
            let Err(error) = snapshot(mapped_create_actions(schema, mode)?).await else {
                return internal_err!("expected an error for column mapping {mode}");
            };
            assert!(error.to_string().contains("different metadata"), "{error}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod stale_catalog_state_tests {
    use sail_common_datafusion::catalog::delta::{
        DeltaCatalogManaged, DeltaCatalogState, DeltaRatifiedCommits,
    };
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
        LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
        TableLifecycle,
    };

    use super::*;

    fn context(latest_table_version: Option<i64>) -> LakehouseExecutionContext {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["unity".to_string(), "s".to_string(), "t".to_string()],
            CatalogTableIdentity {
                table_id: Some("id".to_string()),
                table_uri: Some("file:///tmp/t".to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.delta = Some(DeltaCatalogState {
            catalog_managed: DeltaCatalogManaged::Yes,
            commits: latest_table_version.map(|latest_table_version| DeltaRatifiedCommits {
                latest_table_version,
                commits: vec![],
            }),
            registered_before_log: false,
        });
        context
    }

    #[test]
    fn a_version_after_the_resolved_latest_version_is_stale() {
        let resolved = context(Some(2));
        assert_eq!(
            stale_catalog_state_version(Some(&resolved), Some(3)),
            Some(2)
        );
        assert_eq!(stale_catalog_state_version(Some(&resolved), Some(2)), None);
        assert_eq!(stale_catalog_state_version(Some(&resolved), Some(1)), None);
        assert_eq!(stale_catalog_state_version(Some(&resolved), None), None);
        // The commits are requested from the catalog when they are not carried.
        assert_eq!(
            stale_catalog_state_version(Some(&context(None)), Some(3)),
            None
        );
        assert_eq!(stale_catalog_state_version(None, Some(3)), None);
    }
}
