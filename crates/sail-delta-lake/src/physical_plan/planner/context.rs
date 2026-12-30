// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, plan_err};
use object_store::ObjectStore;
use sail_common_datafusion::catalog::{
    CatalogTableColumnIdentity, LakehouseExecutionContext, TableReplacement,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{PhysicalSinkMode, TableDefinitionReplace};
use url::Url;

use super::log_segment::LogSegmentFiles;
use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
use crate::options::r#gen::DeltaWriteOptions;
use crate::physical_plan::{
    DeltaCommitContext, DeltaStagedCreate, DeltaWriteContext, DeltaWriterExecOptions,
    prepare_delta_write_context,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{Metadata, Protocol};
use crate::table::{
    DeltaSnapshot, DeltaTable, create_delta_table_with_object_store, open_catalog_table,
    open_table_error,
};

/// Configuration shared by all Delta planners.
#[derive(Clone)]
pub struct DeltaPlannerConfig {
    pub output: CommandOutput,
    pub table_url: Url,
    pub options: DeltaWriteOptions,
    pub metadata_configuration: HashMap<String, String>,
    pub partition_columns: Vec<String>,
    pub table_schema_for_cond: Option<SchemaRef>,
    pub table_exists: bool,
    /// Column-level generation expressions keyed by column name. Populated from
    /// `delta.generationExpression` metadata attached to the write input's logical
    /// schema. Used by the writer to carry generation metadata into the initial
    /// Delta commit (new tables) even when the physical planner strips the arrow
    /// field metadata set at logical-plan construction time.
    pub generation_expressions: HashMap<String, String>,
    /// Column-level default expressions keyed by column name. Populated from
    /// `CURRENT_DEFAULT` metadata attached to the write input's logical schema.
    pub default_expressions: HashMap<String, String>,
    /// Target catalog field nullability keyed by column name.
    pub target_nullability: HashMap<String, bool>,
    /// Logical schema override used for Delta metadata planning. It can carry
    /// nullability/metadata that the physical plan schema cannot represent after
    /// projection rewrites.
    pub metadata_schema: Option<SchemaRef>,
    pub identity_columns: HashMap<String, CatalogTableColumnIdentity>,
    pub identity_columns_to_track: Vec<String>,
    pub table_snapshot: Option<Arc<DeltaSnapshot>>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub cluster_by: Option<Vec<Vec<String>>>,
    /// Table definition replacement for `REPLACE TABLE ... AS SELECT`,
    /// `CREATE OR REPLACE TABLE ... AS SELECT`, and DataFrameWriterV2 `replace` / `createOrReplace`.
    pub table_definition_replace: Option<TableDefinitionReplace>,
    /// The protocol and the metadata of a table that the first commit of the write creates.
    pub create_actions: Option<(Protocol, Metadata)>,
    /// Staged catalog registration performed by `DeltaCommitExec` after writing version 0.
    pub staged_create: Option<DeltaStagedCreate>,
    /// Staged catalog table replacement finalized by `DeltaCommitExec` via `publish_table_replacement`.
    pub table_replacement: Option<TableReplacement>,
    /// Whether the statement read its own target table at the current snapshot.
    pub reads_target_table: bool,
    /// Whether this write is schema-only DDL that commits metadata without writing Parquet files.
    pub metadata_only: bool,
}

impl DeltaPlannerConfig {
    pub fn new(
        table_url: Url,
        options: DeltaWriteOptions,
        metadata_configuration: HashMap<String, String>,
        partition_columns: Vec<String>,
        table_schema_for_cond: Option<SchemaRef>,
        table_exists: bool,
    ) -> Self {
        Self {
            output: CommandOutput::Count,
            table_url,
            options,
            metadata_configuration,
            partition_columns,
            table_schema_for_cond,
            table_exists,
            generation_expressions: HashMap::new(),
            default_expressions: HashMap::new(),
            target_nullability: HashMap::new(),
            metadata_schema: None,
            identity_columns: HashMap::new(),
            identity_columns_to_track: Vec::new(),
            table_snapshot: None,
            lakehouse_table: None,
            cluster_by: None,
            table_definition_replace: None,
            create_actions: None,
            staged_create: None,
            table_replacement: None,
            reads_target_table: false,
            metadata_only: false,
        }
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self
    }

    pub fn with_cluster_by(mut self, cluster_by: Option<Vec<Vec<String>>>) -> Self {
        self.cluster_by = cluster_by;
        self
    }

    pub fn with_generation_expressions(
        mut self,
        generation_expressions: HashMap<String, String>,
    ) -> Self {
        self.generation_expressions = generation_expressions;
        self
    }

    pub fn with_default_expressions(
        mut self,
        default_expressions: HashMap<String, String>,
    ) -> Self {
        self.default_expressions = default_expressions;
        self
    }

    pub fn with_target_nullability(mut self, target_nullability: HashMap<String, bool>) -> Self {
        self.target_nullability = target_nullability;
        self
    }

    pub fn with_metadata_schema(mut self, metadata_schema: Option<SchemaRef>) -> Self {
        self.metadata_schema = metadata_schema;
        self
    }

    pub fn with_create_actions(mut self, create_actions: Option<(Protocol, Metadata)>) -> Self {
        self.create_actions = create_actions;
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

    pub fn with_identity_columns(
        mut self,
        identity_columns: HashMap<String, CatalogTableColumnIdentity>,
    ) -> Self {
        self.identity_columns = identity_columns;
        self
    }

    pub fn with_identity_columns_to_track(mut self, columns: Vec<String>) -> Self {
        self.identity_columns_to_track = columns;
        self
    }

    pub fn with_table_snapshot(mut self, table_snapshot: Option<Arc<DeltaSnapshot>>) -> Self {
        self.table_snapshot = table_snapshot;
        self
    }

    pub fn with_lakehouse_table(
        mut self,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Self {
        self.lakehouse_table = lakehouse_table;
        self
    }

    pub fn with_reads_target_table(mut self, reads_target_table: bool) -> Self {
        self.reads_target_table = reads_target_table;
        self
    }

    pub fn with_metadata_only(mut self, metadata_only: bool) -> Self {
        self.metadata_only = metadata_only;
        self
    }

    pub fn with_table_definition_replace(
        mut self,
        table_definition_replace: Option<TableDefinitionReplace>,
    ) -> Self {
        self.table_definition_replace = table_definition_replace;
        self
    }
}

/// Shared planner context containing table/session state.
pub struct PlannerContext<'a> {
    session: &'a dyn Session,
    config: DeltaPlannerConfig,
    // Planner-local memoization cache used to avoid repeated `_delta_log` listings when
    // one planning request builds multiple log-replay branches (e.g. overwrite-if old/new).
    log_segment_files_cache: Arc<Mutex<HashMap<i64, LogSegmentFiles>>>,
}

impl<'a> PlannerContext<'a> {
    pub fn new(session: &'a dyn Session, config: DeltaPlannerConfig) -> Self {
        Self {
            session,
            config,
            log_segment_files_cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn session(&self) -> &'a dyn Session {
        self.session
    }

    pub fn config(&self) -> &DeltaPlannerConfig {
        &self.config
    }

    pub fn table_url(&self) -> &Url {
        &self.config.table_url
    }

    pub fn options(&self) -> &DeltaWriteOptions {
        &self.config.options
    }

    pub fn metadata_only(&self) -> bool {
        self.config.metadata_only
    }

    pub fn writer_options(&self) -> Result<DeltaWriterExecOptions> {
        if self.metadata_only() {
            Ok(DeltaWriterExecOptions::for_metadata_only(
                self.options().clone(),
            ))
        } else {
            DeltaWriterExecOptions::try_from(self.options().clone())
        }
    }

    pub fn partition_columns(&self) -> &[String] {
        &self.config.partition_columns
    }

    pub fn metadata_configuration(&self) -> &HashMap<String, String> {
        &self.config.metadata_configuration
    }

    pub fn table_schema_for_cond(&self) -> Option<SchemaRef> {
        self.config.table_schema_for_cond.clone()
    }

    pub fn table_exists(&self) -> bool {
        self.config.table_exists
    }

    pub fn generation_expressions(&self) -> &HashMap<String, String> {
        &self.config.generation_expressions
    }

    pub fn default_expressions(&self) -> &HashMap<String, String> {
        &self.config.default_expressions
    }

    pub fn target_nullability(&self) -> &HashMap<String, bool> {
        &self.config.target_nullability
    }

    pub fn metadata_schema(&self) -> Option<&SchemaRef> {
        self.config.metadata_schema.as_ref()
    }

    pub fn identity_columns(&self) -> &HashMap<String, CatalogTableColumnIdentity> {
        &self.config.identity_columns
    }

    pub fn table_snapshot(&self) -> Option<&Arc<DeltaSnapshot>> {
        self.config.table_snapshot.as_ref()
    }

    pub fn catalog_table(&self) -> Option<&[String]> {
        self.config
            .lakehouse_table
            .as_ref()
            .map(LakehouseExecutionContext::catalog_table)
    }

    pub fn catalog_table_vec(&self) -> Option<Vec<String>> {
        self.catalog_table().map(<[String]>::to_vec)
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.config.lakehouse_table.as_ref()
    }

    pub fn commit_context(&self) -> DeltaCommitContext {
        let mut context = self
            .table_snapshot()
            .map(|snapshot| DeltaCommitContext::from_snapshot(snapshot.as_ref()))
            .unwrap_or_default();
        context.identity_columns_to_track = self.config.identity_columns_to_track.clone();
        context.reads_target_table = self.config.reads_target_table;
        context
    }

    pub fn configure_write_commit(&self, context: &mut DeltaCommitContext) {
        context.identity_columns_to_track = self.config.identity_columns_to_track.clone();
        context.reads_target_table = self.config.reads_target_table;
        context.transaction = self
            .options()
            .txn_app_id
            .clone()
            .zip(self.options().txn_version)
            .map(|(app_id, version)| crate::spec::Transaction {
                app_id,
                version,
                last_updated: None,
            });
    }

    pub fn prepare_write_context(
        &self,
        input_schema: &SchemaRef,
        sink_mode: &PhysicalSinkMode,
        operation_override: Option<crate::spec::DeltaOperation>,
    ) -> Result<DeltaWriteContext> {
        self.prepare_write_context_for_snapshot(
            self.table_snapshot(),
            input_schema,
            sink_mode,
            operation_override,
            false,
        )
    }

    pub fn prepare_write_context_for_snapshot(
        &self,
        table_snapshot: Option<&Arc<DeltaSnapshot>>,
        input_schema: &SchemaRef,
        sink_mode: &PhysicalSinkMode,
        operation_override: Option<crate::spec::DeltaOperation>,
        change_data_row_tags: bool,
    ) -> Result<DeltaWriteContext> {
        let mut options = self
            .writer_options()?
            .with_generation_expressions(self.generation_expressions().clone())
            .with_default_expressions(self.default_expressions().clone())
            .with_target_nullability(self.target_nullability().clone())
            .with_identity_columns(self.identity_columns().clone())
            .with_cluster_by(self.config.cluster_by.clone());
        options.change_data_row_tags = change_data_row_tags;
        options.enforce_v1_required_properties = self
            .config
            .lakehouse_table
            .as_ref()
            .and_then(|ctx| ctx.delta.as_ref())
            .is_some_and(|delta| delta.commits.is_some());
        if self.config.table_definition_replace.is_some() && options.overwrite_schema == Some(false)
        {
            return plan_err!(
                "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
            );
        }
        let table_definition_replace = self.config.table_definition_replace.as_ref();
        let input_schema = self.metadata_schema().unwrap_or(input_schema);
        let mut context = prepare_delta_write_context(
            self.table_url(),
            table_snapshot,
            &options,
            self.metadata_configuration(),
            self.partition_columns(),
            sink_mode,
            self.table_exists(),
            input_schema,
            self.config.create_actions.as_ref(),
            operation_override,
            table_definition_replace,
        )?;
        // A zero-row DataFrame still needs a writable Parquet schema. DDL
        // can declare VOID fields without attempting to write any data.
        if !self.metadata_only()
            && input_schema
                .fields()
                .iter()
                .any(crate::writer::contains_void)
        {
            crate::writer::parquet_file_schema(
                &context.writer_schema()?,
                &context.physical_partition_columns,
                false,
            )?;
        }
        if !self.options().data_change {
            if !context.schema_actions.is_empty()
                || !context.commit_context.domain_metadata_actions.is_empty()
            {
                return plan_err!(
                    "[DELTA_DATA_CHANGE_FALSE] Cannot change table metadata with dataChange=false"
                );
            }
            context.commit_context.rearrange_only = true;
        }
        self.configure_write_commit(&mut context.commit_context);
        // Validate the effective write target before `DeltaWriterExec` writes any Parquet files.
        let (effective_protocol, effective_metadata) = context.effective_protocol_and_metadata();
        if let Some(protocol) = effective_protocol {
            crate::transaction::PROTOCOL
                .can_write_to_protocol(protocol)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let has_explicit_clustering = context
                .commit_context
                .domain_metadata_actions
                .iter()
                .any(|dm| dm.domain == crate::clustering::CLUSTERING_DOMAIN_NAME);
            let allow_enable_clustering = has_explicit_clustering
                || context
                    .operation
                    .as_ref()
                    .is_some_and(crate::spec::DeltaOperation::is_table_replace);
            crate::transaction::clustering::validate_clustering_write_target(
                self.table_snapshot().map(|snapshot| snapshot.protocol()),
                protocol,
                effective_metadata,
                allow_enable_clustering,
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        Ok(context)
    }

    pub fn into_config(self) -> DeltaPlannerConfig {
        self.config
    }

    pub(crate) fn get_cached_log_segment_files(&self, version: i64) -> Option<LogSegmentFiles> {
        self.log_segment_files_cache
            .lock()
            .ok()
            .and_then(|cache| cache.get(&version).cloned())
    }

    pub(crate) fn set_cached_log_segment_files(&self, version: i64, files: LogSegmentFiles) {
        if let Ok(mut cache) = self.log_segment_files_cache.lock() {
            cache.insert(version, files);
        }
    }

    pub fn object_store(&self) -> Result<Arc<dyn ObjectStore>> {
        self.session
            .runtime_env()
            .object_store_registry
            .get_store(&self.config.table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    pub fn log_store(&self) -> Result<LogStoreRef> {
        let storage_config = StorageConfig;
        let object_store = self.object_store()?;
        let prefixed_store = storage_config
            .decorate_store(Arc::clone(&object_store), &self.config.table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(default_logstore(
            prefixed_store,
            object_store,
            &self.config.table_url,
            &storage_config,
        ))
    }

    pub async fn open_table(&self) -> Result<DeltaTable> {
        let object_store = self.object_store()?;
        // Planning-time code only needs the log segment / metadata; avoid eagerly materializing
        // the full active file list on the driver.
        let table_config = DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        };

        if let Some(snapshot) = &self.config.table_snapshot {
            let mut table = create_delta_table_with_object_store(
                self.config.table_url.clone(),
                object_store,
                StorageConfig,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            table.config = table_config;
            table.state = Some(Arc::clone(snapshot));
            Ok(table)
        } else {
            open_catalog_table(
                &self.session,
                self.config.lakehouse_table.as_ref(),
                self.log_store()?,
                table_config,
                None,
            )
            .await
            .map_err(open_table_error)
        }
    }
}
