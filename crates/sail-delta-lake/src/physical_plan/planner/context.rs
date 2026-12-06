// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, plan_err};
use object_store::ObjectStore;
use sail_common_datafusion::catalog::{CatalogTableColumnIdentity, LakehouseExecutionContext};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{PhysicalSinkMode, TableDefinitionReplace};
use url::Url;

use super::log_segment::LogSegmentFiles;
use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
use crate::options::r#gen::DeltaWriteOptions;
use crate::physical_plan::{
    DeltaCommitContext, DeltaStagedCreate, DeltaTableReplacement, DeltaWriteContext,
    DeltaWriterExecOptions, prepare_delta_write_context,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{Metadata, Protocol};
use crate::table::{
    DeltaSnapshot, DeltaTable, create_delta_table_with_object_store, open_catalog_table,
    open_table_error,
};

/// How a write replaces an existing Delta table.
#[derive(Debug, Clone, Default)]
pub enum DeltaReplaceMode {
    #[default]
    None,
    /// Replaces table data while keeping existing table properties and metadata.
    DataOnly,
    /// Replaces table data, properties, and description via a prepared replacement.
    Metadata(DeltaTableReplacement),
    /// Replaces table data and/or full table definition (`REPLACE TABLE` / `CREATE OR REPLACE`).
    TableDefinition(TableDefinitionReplace),
}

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
    /// Table replacement mode for `REPLACE TABLE ... AS SELECT`,
    /// `CREATE OR REPLACE TABLE ... AS SELECT`, and DataFrameWriterV2 `replace` / `createOrReplace`.
    pub replace_mode: DeltaReplaceMode,
    /// The protocol and the metadata of a table that the first commit of the write creates.
    pub create_actions: Option<(Protocol, Metadata)>,
    /// Staged catalog registration performed by `DeltaCommitExec` after writing version 0.
    pub staged_create: Option<DeltaStagedCreate>,
    /// Whether the statement read its own target table at the current snapshot.
    pub reads_target_table: bool,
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
            replace_mode: DeltaReplaceMode::None,
            create_actions: None,
            staged_create: None,
            reads_target_table: false,
        }
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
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

    pub fn with_replace_mode(mut self, replace_mode: DeltaReplaceMode) -> Self {
        self.replace_mode = replace_mode;
        self
    }

    pub fn with_replacement(mut self, replacement: Option<DeltaTableReplacement>) -> Self {
        if let Some(replacement) = replacement {
            self.replace_mode = DeltaReplaceMode::Metadata(replacement);
        }
        self
    }

    pub fn with_replace_table(mut self, replace_table: bool) -> Self {
        if replace_table && matches!(self.replace_mode, DeltaReplaceMode::None) {
            self.replace_mode = DeltaReplaceMode::DataOnly;
        }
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

    pub fn with_table_definition_replace(
        mut self,
        table_definition_replace: Option<TableDefinitionReplace>,
    ) -> Self {
        if let Some(replace) = table_definition_replace {
            self.replace_mode = DeltaReplaceMode::TableDefinition(replace);
        }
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
        let mut options = DeltaWriterExecOptions::from(self.options().clone())
            .with_generation_expressions(self.generation_expressions().clone())
            .with_default_expressions(self.default_expressions().clone())
            .with_target_nullability(self.target_nullability().clone())
            .with_identity_columns(self.identity_columns().clone());
        options.change_data_row_tags = change_data_row_tags;
        if !matches!(self.config.replace_mode, DeltaReplaceMode::None)
            && options.overwrite_schema == Some(false)
        {
            return plan_err!(
                "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
            );
        }
        let table_definition_replace = match &self.config.replace_mode {
            DeltaReplaceMode::TableDefinition(replace) => Some(replace),
            _ => None,
        };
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
        self.configure_write_commit(&mut context.commit_context);
        match (&self.config.replace_mode, self.table_snapshot()) {
            (DeltaReplaceMode::Metadata(replacement), Some(snapshot)) => {
                replacement.apply(&mut context, snapshot, self.table_url())?;
            }
            (DeltaReplaceMode::DataOnly, Some(snapshot))
            | (
                DeltaReplaceMode::TableDefinition(TableDefinitionReplace {
                    replace_metadata: false,
                    ..
                }),
                Some(snapshot),
            ) if matches!(sink_mode, PhysicalSinkMode::Overwrite) => {
                let mut protocol = None;
                let mut metadata = None;
                for action in context.schema_actions.iter().rev() {
                    match action {
                        crate::spec::Action::Protocol(p) if protocol.is_none() => {
                            protocol = Some(p.clone());
                        }
                        crate::spec::Action::Metadata(m) if metadata.is_none() => {
                            metadata = Some(m.clone());
                        }
                        _ => {}
                    }
                    if protocol.is_some() && metadata.is_some() {
                        break;
                    }
                }
                let protocol = protocol.unwrap_or_else(|| snapshot.protocol().clone());
                let metadata = match metadata {
                    Some(metadata) => metadata,
                    None => {
                        let metadata = snapshot.metadata().clone();
                        context
                            .schema_actions
                            .push(crate::spec::Action::Metadata(metadata.clone()));
                        metadata
                    }
                };
                context.operation = Some(crate::spec::DeltaOperation::Create {
                    mode: crate::spec::SaveMode::Overwrite,
                    location: self.table_url().to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                });
            }
            _ => {}
        }
        // Validate the effective write target before `DeltaWriterExec` writes any Parquet files.
        let (effective_protocol, effective_metadata) = context.effective_protocol_and_metadata();
        if let Some(protocol) = effective_protocol {
            crate::transaction::PROTOCOL
                .can_write_to_protocol(protocol)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            crate::transaction::clustering::validate_clustering_write_target(
                self.table_snapshot().map(|snapshot| snapshot.protocol()),
                protocol,
                effective_metadata,
                context
                    .operation
                    .as_ref()
                    .is_some_and(crate::spec::DeltaOperation::is_table_replace),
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
