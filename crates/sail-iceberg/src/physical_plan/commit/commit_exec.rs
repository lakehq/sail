// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use datafusion::arrow::array::{Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::{DataFusionError, Result, internal_err};
use futures::StreamExt;
use futures::stream::once;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use url::Url;

use crate::catalog_support::commit::{
    CatalogCommitOutcome, CatalogTableInfo, IcebergCatalogCommitCoordinator,
    IcebergCatalogCommitMode, catalog_requirements, is_catalog_conflict,
};
use crate::io::StoreContext;
use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location,
};
use crate::operations::bootstrap::{
    NewTableMetadataStyle, bootstrap_new_table_with_style, prepare_bootstrap_snapshot,
};
use crate::operations::conflict::{
    CommitRetryPolicy, OverwriteFilter, RowLevelCommitChanges, RowLevelConflictValidation,
    canonical_partition_key, validate_dynamic_partition_overwrite, validate_predicate_overwrite,
    validate_row_level_conflict,
};
use crate::operations::helpers::format_version_for_schema;
use crate::operations::metadata_commit::{
    BaseMetadataCodec, MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome,
    PreviousMetadataFile, apply_snapshot_updates, validate_catalog_write_location,
    validate_rest_table_uuid,
};
use crate::operations::{SnapshotProducer, SnapshotUpdateKind, Transaction};
use crate::physical_plan::action_schema::{CommitMeta, decode_actions_and_meta_from_batch};
use crate::physical_plan::commit::IcebergCommitInfo;
use crate::spec::catalog::TableUpdate;
use crate::spec::partition::UnboundPartitionSpec;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::{
    DataContentType, DataFile, PartitionSpec, Schema as IcebergSchema, TableMetadata,
    TableRequirement,
};
use crate::table::metadata_loader::{
    is_missing_table_metadata, metadata_file_version_from_path,
    metadata_location_to_object_path_string,
};
use crate::utils::get_object_store_from_context;
use crate::utils::metadata::metadata_files_for_version;
use crate::wap::SnapshotCommitTarget;
pub(crate) const MAX_COMMIT_RETRIES: usize = 5;

fn commit_count_batch(schema: SchemaRef, row_count: u64) -> Result<RecordBatch> {
    let row_count = i64::try_from(row_count).map_err(|e| {
        DataFusionError::Execution(format!("Iceberg commit row count overflow: {e}"))
    })?;
    let array = Arc::new(Int64Array::from(vec![row_count]));
    RecordBatch::try_new(schema, vec![array])
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutput {
    Command(CommandOutput),
    RewriteDataFiles {
        rewritten_data_files_count: i32,
        rewritten_bytes_count: i64,
        starting_sequence_number: Option<i64>,
    },
}

fn commit_output_batch(
    schema: SchemaRef,
    output: &CommitOutput,
    row_count: u64,
    added_data_files_count: usize,
    removed_delete_files_count: usize,
) -> Result<RecordBatch> {
    match output {
        CommitOutput::Command(CommandOutput::Empty) => Ok(RecordBatch::new_empty(schema)),
        CommitOutput::Command(CommandOutput::Count) => commit_count_batch(schema, row_count),
        CommitOutput::Command(_) => internal_err!("unsupported Iceberg command result"),
        CommitOutput::RewriteDataFiles {
            rewritten_data_files_count,
            rewritten_bytes_count,
            ..
        } => {
            let added_data_files_count =
                i32::try_from(added_data_files_count).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "rewrite_data_files added file count overflow: {error}"
                    ))
                })?;
            let removed_delete_files_count =
                i32::try_from(removed_delete_files_count).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "rewrite_data_files removed delete count overflow: {error}"
                    ))
                })?;
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![*rewritten_data_files_count])),
                    Arc::new(Int32Array::from(vec![added_data_files_count])),
                    Arc::new(Int64Array::from(vec![*rewritten_bytes_count])),
                    Arc::new(Int32Array::from(vec![0])),
                    Arc::new(Int32Array::from(vec![removed_delete_files_count])),
                ],
            )
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))
        }
    }
}

fn expected_snapshot_requirement(
    expected_snapshot_id: Option<Option<i64>>,
    commit_target: &SnapshotCommitTarget,
) -> Option<TableRequirement> {
    crate::wap::expected_snapshot_requirement(expected_snapshot_id, commit_target)
}

fn initializes_catalog_metadata_pointer(
    expected_snapshot_id: Option<Option<i64>>,
    commit_mode: IcebergCatalogCommitMode,
    catalog_metadata_location: Option<&str>,
) -> bool {
    expected_snapshot_id.is_none()
        && catalog_metadata_location.is_none()
        && commit_mode.uses_metadata_location_update()
}

fn empty_rewrite_is_noop(
    snapshot_update_kind: SnapshotUpdateKind,
    dynamic_partition_overwrite: bool,
) -> bool {
    matches!(snapshot_update_kind, SnapshotUpdateKind::RewriteDataFiles)
        || (snapshot_update_kind.is_targeted_rewrite() && dynamic_partition_overwrite)
}

#[derive(Debug)]
pub struct IcebergCommitExec {
    input: Arc<dyn ExecutionPlan>,
    table_url: Url,
    lakehouse_table: Option<LakehouseExecutionContext>,
    snapshot_update_kind: SnapshotUpdateKind,
    commit_target: SnapshotCommitTarget,
    expected_snapshot_id: Option<Option<i64>>,
    table_replacement: Option<crate::operations::replacement::IcebergTableReplacement>,
    removed_data_file_paths: Vec<String>,
    referenced_data_file_paths: Vec<String>,
    dynamic_partition_overwrite: bool,
    overwrite_filter: Option<OverwriteFilter>,
    row_level_conflict: Option<RowLevelConflictValidation>,
    output: CommitOutput,
    cache: Arc<PlanProperties>,
}

impl IcebergCommitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        lakehouse_table: Option<LakehouseExecutionContext>,
        snapshot_update_kind: SnapshotUpdateKind,
    ) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            true,
        )]));
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            table_url,
            lakehouse_table,
            snapshot_update_kind,
            commit_target: SnapshotCommitTarget::default(),
            expected_snapshot_id: None,
            table_replacement: None,
            removed_data_file_paths: Vec::new(),
            referenced_data_file_paths: Vec::new(),
            dynamic_partition_overwrite: false,
            overwrite_filter: None,
            row_level_conflict: None,
            output: CommitOutput::Command(CommandOutput::Count),
            cache,
        }
    }

    pub fn with_commit_target(mut self, commit_target: SnapshotCommitTarget) -> Self {
        self.commit_target = commit_target;
        self
    }

    pub fn commit_target(&self) -> &SnapshotCommitTarget {
        &self.commit_target
    }

    pub fn with_table_replacement(
        mut self,
        replacement: Option<crate::operations::replacement::IcebergTableReplacement>,
    ) -> Self {
        self.table_replacement = replacement;
        self
    }

    pub fn table_replacement(
        &self,
    ) -> Option<&crate::operations::replacement::IcebergTableReplacement> {
        self.table_replacement.as_ref()
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = CommitOutput::Command(output);
        self.cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        self
    }

    pub fn output(&self) -> &CommitOutput {
        &self.output
    }

    pub fn with_expected_snapshot_id(mut self, expected_snapshot_id: Option<Option<i64>>) -> Self {
        self.expected_snapshot_id = expected_snapshot_id;
        self
    }

    pub fn with_removed_data_file_paths(mut self, paths: Vec<String>) -> Self {
        self.removed_data_file_paths = paths;
        self
    }

    pub fn with_referenced_data_file_paths(mut self, paths: Vec<String>) -> Self {
        self.referenced_data_file_paths = paths;
        self
    }

    pub fn with_dynamic_partition_overwrite(mut self, enabled: bool) -> Self {
        self.dynamic_partition_overwrite = enabled;
        self
    }

    pub fn with_overwrite_filter(mut self, overwrite_filter: Option<OverwriteFilter>) -> Self {
        self.overwrite_filter = overwrite_filter;
        self
    }

    pub fn with_row_level_conflict(
        mut self,
        row_level_conflict: Option<RowLevelConflictValidation>,
    ) -> Self {
        self.row_level_conflict = row_level_conflict;
        self
    }

    pub fn with_rewrite_data_files_output(
        mut self,
        schema: SchemaRef,
        rewritten_data_files_count: i32,
        rewritten_bytes_count: i64,
        starting_sequence_number: Option<i64>,
    ) -> Self {
        self.output = CommitOutput::RewriteDataFiles {
            rewritten_data_files_count,
            rewritten_bytes_count,
            starting_sequence_number,
        };
        self.cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        self
    }

    pub fn removed_data_file_paths(&self) -> &[String] {
        &self.removed_data_file_paths
    }

    pub fn dynamic_partition_overwrite(&self) -> bool {
        self.dynamic_partition_overwrite
    }

    pub fn overwrite_filter(&self) -> Option<&OverwriteFilter> {
        self.overwrite_filter.as_ref()
    }

    pub fn row_level_conflict(&self) -> Option<&RowLevelConflictValidation> {
        self.row_level_conflict.as_ref()
    }

    pub fn referenced_data_file_paths(&self) -> &[String] {
        &self.referenced_data_file_paths
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.lakehouse_table.as_ref()
    }

    pub fn snapshot_update_kind(&self) -> SnapshotUpdateKind {
        self.snapshot_update_kind
    }

    pub fn expected_snapshot_id(&self) -> Option<Option<i64>> {
        self.expected_snapshot_id
    }

    fn apply_schema_update(table_meta: &mut TableMetadata, new_schema: IcebergSchema) {
        let schema_id = new_schema.schema_id();
        let highest_field_id = new_schema.highest_field_id();

        let mut replaced = false;
        for schema in table_meta.schemas.iter_mut() {
            if schema.schema_id() == schema_id {
                *schema = new_schema.clone();
                replaced = true;
                break;
            }
        }
        if !replaced {
            table_meta.schemas.push(new_schema.clone());
        }

        table_meta.current_schema_id = schema_id;
        table_meta.last_column_id = table_meta.last_column_id.max(highest_field_id);
        table_meta.format_version = table_meta
            .format_version
            .max(format_version_for_schema(&new_schema));
    }

    fn apply_partition_spec_update(
        table_meta: &mut TableMetadata,
        new_spec: PartitionSpec,
    ) -> Result<()> {
        let spec_id = new_spec.spec_id();
        if let Some(previous) = table_meta
            .partition_specs
            .iter()
            .find(|spec| spec.spec_id() == spec_id)
        {
            if previous != &new_spec {
                return Err(DataFusionError::Plan(format!(
                    "Cannot replace Iceberg partition spec {spec_id} with a different definition"
                )));
            }
        } else {
            table_meta.partition_specs.push(new_spec.clone());
        }
        table_meta.default_spec_id = spec_id;
        table_meta.last_partition_id = table_meta
            .last_partition_id
            .max(new_spec.last_assigned_field_id());
        Ok(())
    }

    fn validate_requirements(
        table_meta: Option<&TableMetadata>,
        requirements: &[TableRequirement],
    ) -> Result<()> {
        for requirement in requirements {
            match requirement {
                TableRequirement::NotExist => {
                    if table_meta.is_some() {
                        return Err(DataFusionError::Plan(
                            "Iceberg table already exists but commit asserted non-existence."
                                .to_string(),
                        ));
                    }
                }
                TableRequirement::LastAssignedFieldIdMatch {
                    last_assigned_field_id,
                } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating field id requirement"
                                .to_string(),
                        )
                    })?;
                    if &meta.last_column_id != last_assigned_field_id {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: expected last assigned field id {} but found {}. Reload table metadata and retry.",
                            last_assigned_field_id, meta.last_column_id
                        )));
                    }
                }
                TableRequirement::CurrentSchemaIdMatch { current_schema_id } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating schema requirement"
                                .to_string(),
                        )
                    })?;
                    if &meta.current_schema_id != current_schema_id {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: expected current schema id {} but found {}. Reload table metadata and retry.",
                            current_schema_id, meta.current_schema_id
                        )));
                    }
                }
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: reference,
                    snapshot_id,
                } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating snapshot requirement"
                                .to_string(),
                        )
                    })?;
                    let actual = if reference == MAIN_BRANCH {
                        meta.current_snapshot_id
                    } else {
                        meta.refs
                            .get(reference)
                            .map(|ref_entry| ref_entry.snapshot_id)
                    };
                    let actual = actual.filter(|snapshot_id| *snapshot_id >= 0);
                    if &actual != snapshot_id {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: reference '{}' expected snapshot {:?} but found {:?}",
                            reference, snapshot_id, actual
                        )));
                    }
                }
                TableRequirement::UuidMatch { uuid } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating UUID requirement"
                                .to_string(),
                        )
                    })?;
                    if meta.table_uuid.as_ref() != Some(uuid) {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: expected table UUID {} but found {:?}. Reload table metadata and retry.",
                            uuid, meta.table_uuid
                        )));
                    }
                }
                TableRequirement::LastAssignedPartitionIdMatch {
                    last_assigned_partition_id,
                } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating partition id requirement"
                                .to_string(),
                        )
                    })?;
                    if &meta.last_partition_id != last_assigned_partition_id {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: expected last assigned partition id {} but found {}. Reload table metadata and retry.",
                            last_assigned_partition_id, meta.last_partition_id
                        )));
                    }
                }
                TableRequirement::DefaultSpecIdMatch { default_spec_id } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating partition spec requirement"
                                .to_string(),
                        )
                    })?;
                    if &meta.default_spec_id != default_spec_id {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: expected default partition spec id {} but found {}. Reload table metadata and retry.",
                            default_spec_id, meta.default_spec_id
                        )));
                    }
                }
                TableRequirement::DefaultSortOrderIdMatch {
                    default_sort_order_id,
                } => {
                    let meta = table_meta.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata missing while validating sort order requirement"
                                .to_string(),
                        )
                    })?;
                    let actual = meta.default_sort_order_id.map(i64::from).unwrap_or(0);
                    if &actual != default_sort_order_id {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg commit failed: expected default sort order id {} but found {}. Reload table metadata and retry.",
                            default_sort_order_id, actual
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn unbound_partition_spec(spec: &PartitionSpec) -> UnboundPartitionSpec {
        spec.into()
    }

    async fn load_catalog_table_info(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
    ) -> Result<CatalogTableInfo> {
        IcebergCatalogCommitCoordinator::load_table_info(context.as_ref(), catalog_table).await
    }

    async fn load_catalog_metadata_location(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
    ) -> Result<Option<String>> {
        IcebergCatalogCommitCoordinator::load_metadata_location(context.as_ref(), catalog_table)
            .await
    }

    async fn try_commit_to_catalog(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        lakehouse_table: &LakehouseExecutionContext,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<CatalogCommitOutcome> {
        IcebergCatalogCommitCoordinator::new(context.as_ref(), catalog_table)
            .commit(lakehouse_table, requirements, updates)
            .await
    }

    async fn update_catalog_metadata_location(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        existing_properties: &[(String, String)],
        previous_metadata_location: Option<&str>,
        new_metadata_location: &str,
        metadata: &TableMetadata,
    ) -> Result<()> {
        IcebergCatalogCommitCoordinator::new(context.as_ref(), catalog_table)
            .update_metadata_location(
                existing_properties,
                previous_metadata_location,
                new_metadata_location,
                Some(metadata),
            )
            .await
    }

    async fn publish_filesystem_metadata_location(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        planned_metadata_location: Option<&str>,
        new_metadata_location: &str,
    ) -> Result<()> {
        IcebergCatalogCommitCoordinator::new(context.as_ref(), catalog_table)
            .publish_filesystem_metadata_location(
                planned_metadata_location,
                new_metadata_location,
                MAX_COMMIT_RETRIES,
            )
            .await
    }

    async fn current_live_data_files(
        store_ctx: &StoreContext,
        table_metadata: &TableMetadata,
        commit_target: &SnapshotCommitTarget,
    ) -> Result<Vec<DataFile>> {
        let Some(snapshot) = crate::wap::target_snapshot(table_metadata, commit_target)? else {
            return Ok(Vec::new());
        };
        crate::table::files::collect_live_files_for_snapshot(
            store_ctx,
            table_metadata,
            snapshot.snapshot_id(),
            1,
            |file| {
                if !matches!(file.content, DataContentType::Data) {
                    return Err(DataFusionError::Plan(
                        "copy-on-write scoped overwrite is not supported for Iceberg tables with active delete files"
                            .to_string(),
                    ));
                }
                Ok(Some(file))
            },
        )
        .await
    }

    fn dynamic_partition_overwrite_paths(
        added_data_files: &[DataFile],
        live_data_files: &[DataFile],
        default_spec: &PartitionSpec,
        schema: &IcebergSchema,
    ) -> Result<Vec<String>> {
        if added_data_files.is_empty() {
            return Ok(Vec::new());
        }
        let default_spec_id = default_spec.spec_id();
        let partition_field_count = default_spec.fields().len();
        if added_data_files.iter().any(|file| {
            file.partition_spec_id != default_spec_id
                || file.partition.len() != partition_field_count
        }) {
            return Err(DataFusionError::Plan(format!(
                "dynamic partition overwrite produced files that do not match the default Iceberg partition spec {default_spec_id}"
            )));
        }
        if live_data_files.iter().any(|file| {
            file.partition_spec_id != default_spec_id
                || file.partition.len() != partition_field_count
        }) {
            return Err(DataFusionError::NotImplemented(
                "dynamic partition overwrite is not supported for Iceberg tables with incomparable live partition specs"
                    .to_string(),
                ));
        }
        let partition_type = default_spec
            .partition_type(schema)
            .map_err(DataFusionError::Plan)?;
        let touched_partitions = added_data_files
            .iter()
            .map(|file| canonical_partition_key(file, &partition_type))
            .collect::<Result<HashSet<_>>>()?;
        let mut paths = live_data_files
            .iter()
            .filter_map(|file| {
                let key = canonical_partition_key(file, &partition_type);
                match key {
                    Ok(key) if touched_partitions.contains(&key) => {
                        Some(Ok(file.file_path.clone()))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(error)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        paths.sort();
        paths.dedup();
        Ok(paths)
    }

    fn merge_writer_commit_meta(
        accumulated: &mut Option<CommitMeta>,
        mut incoming: CommitMeta,
    ) -> Result<()> {
        let Some(existing) = accumulated.as_mut() else {
            *accumulated = Some(incoming);
            return Ok(());
        };

        let action_summary = match (&existing.action_summary, &incoming.action_summary) {
            (Some(existing), Some(incoming)) => Some(existing.checked_add(incoming)?),
            (None, None) => None,
            _ => return internal_err!("Inconsistent Iceberg action summary availability"),
        };
        incoming.action_summary.clone_from(&existing.action_summary);
        let incoming_row_count = incoming.row_count;
        let incoming_removals = std::mem::take(&mut incoming.removed_data_file_paths);
        let incoming_references = std::mem::take(&mut incoming.referenced_data_file_paths);
        incoming
            .removed_data_file_paths
            .clone_from(&existing.removed_data_file_paths);
        incoming
            .referenced_data_file_paths
            .clone_from(&existing.referenced_data_file_paths);
        incoming.row_count = existing.row_count;
        if existing != &incoming {
            return Err(DataFusionError::Internal(
                "inconsistent commit_meta actions from Iceberg writer partitions".to_string(),
            ));
        }
        existing.action_summary = action_summary;
        existing.removed_data_file_paths.extend(incoming_removals);
        existing
            .referenced_data_file_paths
            .extend(incoming_references);
        existing.row_count = existing
            .row_count
            .checked_add(incoming_row_count)
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "Iceberg writer row count overflow across partitions".to_string(),
                )
            })?;
        Ok(())
    }
}

#[async_trait]
impl ExecutionPlan for IcebergCommitExec {
    fn name(&self) -> &'static str {
        "IcebergCommitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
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
            return internal_err!("IcebergCommitExec requires exactly one child");
        }
        let mut commit = Self::new(
            Arc::clone(&children[0]),
            self.table_url.clone(),
            self.lakehouse_table.clone(),
            self.snapshot_update_kind,
        )
        .with_commit_target(self.commit_target.clone())
        .with_expected_snapshot_id(self.expected_snapshot_id)
        .with_table_replacement(self.table_replacement.clone())
        .with_removed_data_file_paths(self.removed_data_file_paths.clone())
        .with_referenced_data_file_paths(self.referenced_data_file_paths.clone())
        .with_dynamic_partition_overwrite(self.dynamic_partition_overwrite)
        .with_overwrite_filter(self.overwrite_filter.clone())
        .with_row_level_conflict(self.row_level_conflict.clone());
        if let CommitOutput::Command(output) = &self.output {
            commit = commit.with_output(*output);
        }
        if let CommitOutput::RewriteDataFiles {
            rewritten_data_files_count,
            rewritten_bytes_count,
            starting_sequence_number,
        } = &self.output
        {
            commit = commit.with_rewrite_data_files_output(
                self.schema(),
                *rewritten_data_files_count,
                *rewritten_bytes_count,
                *starting_sequence_number,
            );
        }
        Ok(Arc::new(commit))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("IcebergCommitExec can only be executed in a single partition");
        }

        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions != 1 {
            return internal_err!(
                "IcebergCommitExec requires exactly one input partition, got {input_partitions}"
            );
        }

        let input_stream = self.input.execute(0, Arc::clone(&context))?;

        let table_url = self.table_url.clone();
        let lakehouse_table = self.lakehouse_table.clone();
        let snapshot_update_kind = self.snapshot_update_kind;
        let commit_target = self.commit_target.clone();
        let expected_snapshot_id = self.expected_snapshot_id;
        let table_replacement = self.table_replacement.clone();
        let planned_removed_data_file_paths = self.removed_data_file_paths.clone();
        let planned_referenced_data_file_paths = self.referenced_data_file_paths.clone();
        let dynamic_partition_overwrite = self.dynamic_partition_overwrite;
        let overwrite_filter = self.overwrite_filter.clone();
        let row_level_conflict = self.row_level_conflict.clone();
        let output = self.output.clone();
        let schema = self.schema();
        let future = async move {
            let object_store = get_object_store_from_context(&context, &table_url)?;
            let store_ctx = StoreContext::new(object_store.clone(), &table_url)?
                .with_runtime(context.try_runtime_handle())
                .with_task_cache(&context, &table_url);

            // Read writer result as Arrow-native action batches (may be empty for IgnoreIfExists).
            let mut data = input_stream;
            let mut added_data_files: Vec<DataFile> = Vec::new();
            let mut added_delete_files: Vec<DataFile> = Vec::new();
            let mut commit_meta = None;
            // Writer output may be replayed after publication. Commit attempts do not own
            // these task files, including when input consumption or publication fails.
            while let Some(batch_result) = data.next().await {
                let batch = batch_result?;
                if batch.num_rows() == 0 {
                    continue;
                }
                let (adds, deletes, meta) = decode_actions_and_meta_from_batch(&batch)?;
                added_data_files.extend(adds);
                added_delete_files.extend(deletes);
                for meta in meta {
                    Self::merge_writer_commit_meta(&mut commit_meta, meta)?;
                }
            }
            let added_data_files_count = added_data_files.len();
            // No-op path (e.g. IgnoreIfExists on existing table): no rows, no meta.
            if commit_meta.is_none() && added_data_files.is_empty() && added_delete_files.is_empty()
            {
                return commit_output_batch(schema, &output, 0, 0, 0);
            }

            let commit_meta = commit_meta.ok_or_else(|| {
                DataFusionError::Internal(
                    "missing commit_meta action from writer output".to_string(),
                )
            })?;

            let skip_empty_commit = commit_meta.skip_empty_commit;
            let mut removed_data_file_paths = planned_removed_data_file_paths;
            removed_data_file_paths.extend(commit_meta.removed_data_file_paths);
            removed_data_file_paths.sort();
            removed_data_file_paths.dedup();
            let mut referenced_data_file_paths = planned_referenced_data_file_paths;
            referenced_data_file_paths.extend(commit_meta.referenced_data_file_paths);
            referenced_data_file_paths.extend(
                added_delete_files
                    .iter()
                    .filter_map(|df| df.referenced_data_file.clone()),
            );
            referenced_data_file_paths.sort();
            referenced_data_file_paths.dedup();

            let mut commit_info = IcebergCommitInfo {
                table_uri: commit_meta.table_uri,
                row_count: commit_meta.row_count,
                action_summary: commit_meta.action_summary,
                data_files: added_data_files,
                delete_files: added_delete_files,
                manifest_path: String::new(),
                manifest_list_path: String::new(),
                updates: vec![],
                requirements: commit_meta.requirements,
                table_properties: commit_meta.table_properties,
                snapshot_properties: commit_meta.snapshot_properties,
                lakehouse_table: commit_meta.lakehouse_table.or(lakehouse_table),
                snapshot_update_kind,
                commit_target: commit_target.clone(),
                dynamic_partition_overwrite,
                schema: commit_meta.schema,
                partition_spec: commit_meta.partition_spec,
            };
            if let Some(replacement) = table_replacement {
                crate::operations::replacement::commit_replacement(
                    &context,
                    &table_url,
                    &store_ctx,
                    replacement,
                    &commit_info,
                )
                .await?;
                return commit_output_batch(
                    schema,
                    &output,
                    commit_info.row_count,
                    added_data_files_count,
                    0,
                );
            }
            let uses_conflict_validation = dynamic_partition_overwrite
                || overwrite_filter.is_some()
                || row_level_conflict.is_some();
            if !uses_conflict_validation
                && let Some(requirement) =
                    expected_snapshot_requirement(expected_snapshot_id, &commit_target)
                && !commit_info.requirements.contains(&requirement)
            {
                commit_info.requirements.push(requirement);
            }
            if !snapshot_update_kind.is_targeted_rewrite()
                && (dynamic_partition_overwrite || !removed_data_file_paths.is_empty())
            {
                return Err(DataFusionError::Internal(
                    "scoped overwrite requires a copy-on-write snapshot update".to_string(),
                ));
            }
            if dynamic_partition_overwrite && !removed_data_file_paths.is_empty() {
                return Err(DataFusionError::Internal(
                    "dynamic partition overwrite cannot carry planned removal paths".to_string(),
                ));
            }
            let catalog_table = commit_info
                .lakehouse_table
                .as_ref()
                .map(|context| context.catalog_table().to_vec());
            let CatalogTableInfo {
                metadata_location: catalog_status_metadata_location,
                is_catalog_managed_iceberg_table: is_catalog_status_managed_iceberg_table,
            } = match catalog_table.as_ref() {
                Some(table) => Self::load_catalog_table_info(&context, table).await?,
                None => CatalogTableInfo::default(),
            };
            let catalog_table_info = CatalogTableInfo {
                metadata_location: catalog_status_metadata_location,
                is_catalog_managed_iceberg_table: is_catalog_status_managed_iceberg_table,
            };
            let catalog_commit_mode = IcebergCatalogCommitMode::resolve(
                commit_info.lakehouse_table.as_ref(),
                &catalog_table_info,
                &commit_info.table_properties,
            )?;
            let catalog_recorded_metadata_location =
                metadata_location_from_properties(&commit_info.table_properties)
                    .or_else(|| catalog_table_info.metadata_location.clone());
            // A catalog entry can precede the first metadata commit for a write planned without
            // a base table. Only that plan may initialize the catalog pointer with a CAS update.
            let initializes_catalog_metadata_pointer = initializes_catalog_metadata_pointer(
                expected_snapshot_id,
                catalog_commit_mode,
                catalog_recorded_metadata_location.as_deref(),
            );
            let catalog_metadata_location = if initializes_catalog_metadata_pointer {
                None
            } else {
                resolve_iceberg_metadata_location(
                    commit_info.lakehouse_table.as_ref(),
                    catalog_recorded_metadata_location.clone(),
                    catalog_table_info.is_catalog_managed_iceberg_table
                        || catalog_managed_iceberg_from_properties(&commit_info.table_properties),
                )?
            };

            // Managed external catalogs use the authoritative metadata-location.
            // Path tables may record metadata-location in the session catalog for display, but
            // their current state is discovered from the authoritative metadata directory listing.
            let latest_meta_res = if initializes_catalog_metadata_pointer {
                None
            } else {
                Some(match catalog_metadata_location.as_deref() {
                    Some(location) => Ok(metadata_location_to_object_path_string(location)?),
                    None => {
                        crate::table::find_latest_metadata_file(&object_store, &table_url).await
                    }
                })
            };
            if let Some(Err(error)) = &latest_meta_res
                && !is_missing_table_metadata(error)
            {
                return Err(DataFusionError::Plan(format!(
                    "cannot resolve Iceberg table metadata: {error}"
                )));
            }
            let catalog_metadata_table = catalog_table
                .as_ref()
                .filter(|_| catalog_commit_mode.uses_catalog_metadata());
            let catalog_commit_table = catalog_table
                .as_ref()
                .filter(|_| catalog_commit_mode.uses_catalog_commit());
            let catalog_metadata_update_table = catalog_table
                .as_ref()
                .filter(|_| catalog_commit_mode.uses_metadata_location_update());
            let catalog_registered_metadata_table = catalog_table
                .as_ref()
                .filter(|_| matches!(catalog_commit_mode, IcebergCatalogCommitMode::Filesystem));
            log::debug!(
                "Iceberg catalog commit context: table={:?}, metadata_location={:?}, mode={:?}",
                catalog_table,
                catalog_metadata_location,
                catalog_commit_mode
            );

            let initial_latest_meta = if let Some(Ok(path)) = latest_meta_res {
                path
            } else {
                Self::validate_requirements(None, &commit_info.requirements)?;
                if let Some(catalog_table) = catalog_metadata_update_table {
                    let bootstrap_result = bootstrap_new_table_with_style(
                        &table_url,
                        &store_ctx,
                        &commit_info,
                        NewTableMetadataStyle::Uuid,
                    )
                    .await?;
                    let new_metadata_location = bootstrap_result.metadata_location;
                    Self::update_catalog_metadata_location(
                        &context,
                        catalog_table,
                        &commit_info.table_properties,
                        None,
                        &new_metadata_location,
                        &bootstrap_result.table_metadata,
                    )
                    .await?;
                } else if catalog_commit_mode.uses_catalog_commit() {
                    return Err(DataFusionError::Plan(
                        "missing Iceberg metadata for catalog-authoritative table".to_string(),
                    ));
                } else {
                    // Bootstrap a new table using the Hadoop/path-table convention.
                    let base_codec = BaseMetadataCodec::capture(None)?;
                    let bootstrap_result = bootstrap_new_table_with_style(
                        &table_url,
                        &store_ctx,
                        &commit_info,
                        NewTableMetadataStyle::Hadoop,
                    )
                    .await?;
                    if let Some(catalog_table) = catalog_registered_metadata_table {
                        let new_metadata_location = bootstrap_result.metadata_location;
                        Self::publish_filesystem_metadata_location(
                            &context,
                            catalog_table,
                            catalog_recorded_metadata_location.as_deref(),
                            &new_metadata_location,
                        )
                        .await
                        .map_err(|error| {
                            MetadataFileStyle::Versioned(base_codec)
                                .catalog_publication_error(&bootstrap_result.metadata_file, error)
                        })?;
                    }
                }

                return commit_output_batch(
                    schema,
                    &output,
                    commit_info.row_count,
                    added_data_files_count,
                    0,
                );
            };

            let started = Instant::now();
            let mut attempt = 0;
            loop {
                attempt += 1;
                let catalog_metadata_location = if attempt == 1 {
                    catalog_metadata_location.clone()
                } else if let Some(catalog_table) = catalog_metadata_table {
                    Self::load_catalog_metadata_location(&context, catalog_table).await?
                } else {
                    catalog_metadata_location.clone()
                };
                let latest_meta = if attempt == 1 {
                    initial_latest_meta.clone()
                } else if let Some(location) = catalog_metadata_location.as_deref() {
                    metadata_location_to_object_path_string(location)?
                } else {
                    crate::table::find_latest_metadata_file(&object_store, &table_url).await?
                };

                let bytes = crate::table::metadata_loader::load_registered_metadata(
                    &context.runtime_env(),
                    &object_store,
                    catalog_metadata_location.as_deref(),
                    &latest_meta,
                )
                .await?;
                let mut table_meta = TableMetadata::from_json(&bytes)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if catalog_commit_mode.uses_catalog_metadata() {
                    validate_rest_table_uuid(commit_info.lakehouse_table.as_ref(), &table_meta)?;
                    validate_catalog_write_location(&table_url, &table_meta)?;
                }
                let retry_policy = CommitRetryPolicy::from_properties(&table_meta.properties);
                let base_codec = BaseMetadataCodec::capture(Some(&table_meta))?;
                Self::validate_requirements(Some(&table_meta), &commit_info.requirements)?;
                if dynamic_partition_overwrite {
                    let default_spec = table_meta.default_partition_spec().ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata has no default partition spec".to_string(),
                        )
                    })?;
                    let current_schema = table_meta.current_schema().ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata has no current schema".to_string(),
                        )
                    })?;
                    if let Some(starting_snapshot_id) = expected_snapshot_id {
                        validate_dynamic_partition_overwrite(
                            &store_ctx,
                            &table_meta,
                            &commit_target,
                            starting_snapshot_id,
                            &commit_info.data_files,
                            default_spec,
                            current_schema,
                        )
                        .await?;
                    }
                    let live_data_files =
                        Self::current_live_data_files(&store_ctx, &table_meta, &commit_target)
                            .await?;
                    removed_data_file_paths = Self::dynamic_partition_overwrite_paths(
                        &commit_info.data_files,
                        &live_data_files,
                        default_spec,
                        current_schema,
                    )?;
                } else if let Some(filter) = overwrite_filter.as_ref()
                    && let Some(starting_snapshot_id) = expected_snapshot_id
                {
                    let default_spec = table_meta.default_partition_spec().ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata has no default partition spec".to_string(),
                        )
                    })?;
                    let current_schema = table_meta.current_schema().ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata has no current schema".to_string(),
                        )
                    })?;
                    validate_predicate_overwrite(
                        &store_ctx,
                        &table_meta,
                        &commit_target,
                        starting_snapshot_id,
                        filter,
                        default_spec,
                        current_schema,
                    )
                    .await?;
                } else if let Some(row_level) = row_level_conflict.as_ref()
                    && let Some(starting_snapshot_id) = expected_snapshot_id
                {
                    validate_row_level_conflict(
                        &store_ctx,
                        &table_meta,
                        &commit_target,
                        starting_snapshot_id,
                        row_level,
                        &RowLevelCommitChanges {
                            snapshot_update_kind,
                            removed_data_file_paths: &removed_data_file_paths,
                            referenced_data_file_paths: &referenced_data_file_paths,
                            added_delete_files: &commit_info.delete_files,
                        },
                    )
                    .await?;
                }
                if (skip_empty_commit
                    || empty_rewrite_is_noop(snapshot_update_kind, dynamic_partition_overwrite))
                    && commit_info.data_files.is_empty()
                    && commit_info.delete_files.is_empty()
                    && removed_data_file_paths.is_empty()
                {
                    return commit_output_batch(schema, &output, commit_info.row_count, 0, 0);
                }
                let original_format_version = table_meta.format_version;
                let mut metadata_updates = Vec::new();
                if let Some(new_schema) = commit_info.schema.clone() {
                    let schema_id = new_schema.schema_id();
                    let should_add_schema = !table_meta
                        .schemas
                        .iter()
                        .any(|schema| schema.schema_id() == schema_id);
                    let should_set_current_schema = table_meta.current_schema_id != schema_id;
                    Self::apply_schema_update(&mut table_meta, new_schema.clone());
                    if should_add_schema {
                        metadata_updates.push(TableUpdate::AddSchema {
                            schema: Box::new(new_schema),
                        });
                    }
                    if should_set_current_schema {
                        metadata_updates.push(TableUpdate::SetCurrentSchema { schema_id });
                    }
                }
                let mut partition_spec_for_commit = table_meta
                    .default_partition_spec()
                    .cloned()
                    .unwrap_or_else(PartitionSpec::unpartitioned_spec);
                if let Some(new_spec) = commit_info.partition_spec.clone() {
                    let spec = new_spec;
                    let spec_id = spec.spec_id();
                    let should_add_spec = !table_meta
                        .partition_specs
                        .iter()
                        .any(|partition_spec| partition_spec.spec_id() == spec_id);
                    let should_set_default_spec = table_meta.default_spec_id != spec_id;
                    Self::apply_partition_spec_update(&mut table_meta, spec.clone())?;
                    partition_spec_for_commit = spec;
                    if should_add_spec {
                        metadata_updates.push(TableUpdate::AddSpec {
                            spec: Self::unbound_partition_spec(&partition_spec_for_commit),
                        });
                    }
                    if should_set_default_spec {
                        metadata_updates.push(TableUpdate::SetDefaultSpec { spec_id });
                    }
                }
                let maybe_snapshot =
                    crate::wap::target_snapshot(&table_meta, &commit_target)?.cloned();
                let schema_iceberg = table_meta.current_schema().cloned().ok_or_else(|| {
                    DataFusionError::Plan("No current schema in table metadata".to_string())
                })?;
                table_meta.format_version = table_meta
                    .format_version
                    .max(format_version_for_schema(&schema_iceberg));
                if table_meta.format_version > original_format_version {
                    metadata_updates.insert(
                        0,
                        TableUpdate::UpgradeFormatVersion {
                            format_version: table_meta.format_version,
                        },
                    );
                }
                let row_lineage_start_row_id = table_meta.row_lineage_start_row_id();

                let current_version = metadata_file_version_from_path(&latest_meta).unwrap_or(0);
                let next_version = current_version + 1;

                // Catalog commits are ordered by their expected metadata pointer, not
                // by unreferenced metadata objects left in the table directory.
                let existing_for_next = if catalog_commit_mode.uses_catalog_metadata() {
                    vec![]
                } else {
                    metadata_files_for_version(&store_ctx, next_version).await?
                };
                if !existing_for_next.is_empty() {
                    log::warn!(
                        "Detected existing metadata files for version {}: {:?}. Retrying attempt {}",
                        next_version,
                        existing_for_next,
                        attempt
                    );
                    if !retry_policy.wait_for_retry(attempt, started).await {
                        return Err(commit_conflict_error(attempt));
                    }
                    continue;
                }

                // If metadata exists but there is no current snapshot (e.g. from a CREATE TABLE),
                // prepare the first snapshot; otherwise build on top of the current snapshot.
                let mut prepared_snapshot = if let Some(snapshot) = maybe_snapshot {
                    let tx = Transaction::new(
                        table_url.to_string(),
                        snapshot,
                        table_meta.last_sequence_number,
                    );
                    let manifest_meta = tx.default_manifest_metadata(
                        &schema_iceberg,
                        &partition_spec_for_commit,
                        table_meta.format_version,
                    );
                    let metadata_location =
                        crate::physical_plan::write_location::resolve_same_store_metadata_location_from_properties(
                            &table_meta.properties,
                            &table_url,
                        )?;
                    SnapshotProducer::new(
                        &tx,
                        commit_info.data_files.clone(),
                        Some(store_ctx.clone()),
                        Some(manifest_meta),
                    )
                    .with_metadata_location(metadata_location)
                    .with_snapshot_properties(commit_info.snapshot_properties.clone())
                    .with_action_summary_properties(
                        commit_info
                            .action_summary
                            .as_ref()
                            .map(|summary| summary.properties())
                            .unwrap_or_default(),
                    )
                    .with_added_delete_files(commit_info.delete_files.clone())
                    .with_removed_data_file_paths(removed_data_file_paths.clone())
                    .with_added_data_sequence_number(match &output {
                        // A metadata-only upgrade can leave the pinned snapshot unchanged.
                        // V3 must inherit the new commit sequence even for a writer planned on V2.
                        CommitOutput::RewriteDataFiles {
                            starting_sequence_number,
                            ..
                        } if table_meta.format_version != crate::spec::FormatVersion::V3 => {
                            *starting_sequence_number
                        }
                        _ => None,
                    })
                    .with_partition_specs(table_meta.partition_specs.clone())
                    .with_row_lineage_start_row_id(row_lineage_start_row_id)
                    .mark_dynamic_partition_overwrite(dynamic_partition_overwrite)
                    .with_commit_target(commit_target.clone(), Some(&table_meta))
                    .prepare(commit_info.snapshot_update_kind)
                    .await
                    .map_err(DataFusionError::Execution)?
                } else {
                    prepare_bootstrap_snapshot(&table_url, &store_ctx, &commit_info, &table_meta)
                        .await?
                };

                // Apply updates (only handle the ones we emit: AddSnapshot, SetSnapshotRef)
                let action_requirements = prepared_snapshot.action_commit().requirements().to_vec();
                if let Err(error) =
                    Self::validate_requirements(Some(&table_meta), &action_requirements)
                {
                    prepared_snapshot.cleanup().await;
                    return Err(error);
                }
                let mut action_updates = prepared_snapshot.action_commit().updates().to_vec();
                let removed_delete_files_count = action_updates
                    .iter()
                    .find_map(|update| {
                        if let TableUpdate::AddSnapshot { snapshot } = update {
                            snapshot
                                .summary()
                                .additional_properties
                                .get("removed-delete-files")
                        } else {
                            None
                        }
                    })
                    .map(|count| count.parse::<usize>())
                    .transpose()
                    .map_err(|error| {
                        DataFusionError::Execution(format!("Invalid removed delete count: {error}"))
                    })?
                    .unwrap_or(0);
                for update in &mut action_updates {
                    if let TableUpdate::SetSnapshotRef {
                        ref_name,
                        reference,
                    } = update
                        && let Some(previous) = table_meta.refs.get(ref_name)
                    {
                        reference.retention = previous.retention.clone();
                    }
                }
                let mut catalog_fallback_table = catalog_metadata_update_table;
                if let Some(catalog_table) = catalog_commit_table {
                    let requirements = catalog_requirements(
                        &table_meta,
                        &commit_info.requirements,
                        &action_requirements,
                    );
                    let mut updates = metadata_updates.clone();
                    updates.extend(action_updates.clone());
                    let lakehouse_table = match commit_info.lakehouse_table.as_ref() {
                        Some(table) => table,
                        None => {
                            prepared_snapshot.cleanup().await;
                            return Err(DataFusionError::Internal(
                                "missing lakehouse context for Iceberg catalog commit".to_string(),
                            ));
                        }
                    };
                    prepared_snapshot.publication_started();
                    let catalog_outcome = match Self::try_commit_to_catalog(
                        &context,
                        catalog_table,
                        lakehouse_table,
                        requirements,
                        updates,
                    )
                    .await
                    {
                        Ok(outcome) => outcome,
                        Err(error) => return Err(error),
                    };
                    match catalog_outcome {
                        CatalogCommitOutcome::Committed(committed) => {
                            if let Some(metadata_location) = committed.metadata_location() {
                                log::debug!(
                                    "Iceberg catalog commit returned metadata-location={metadata_location}"
                                );
                            }
                            if committed.payload().is_some() {
                                log::trace!("Iceberg catalog commit returned a payload");
                            }
                            prepared_snapshot.commit_succeeded();
                            return commit_output_batch(
                                schema,
                                &output,
                                commit_info.row_count,
                                added_data_files_count,
                                removed_delete_files_count,
                            );
                        }
                        CatalogCommitOutcome::NotSupported
                            if matches!(
                                catalog_commit_mode,
                                IcebergCatalogCommitMode::CompatibilityCatalogCommit
                            ) =>
                        {
                            prepared_snapshot.publication_did_not_happen();
                            catalog_fallback_table = Some(catalog_table);
                        }
                        CatalogCommitOutcome::NotSupported => {
                            prepared_snapshot.publication_did_not_happen();
                            prepared_snapshot.cleanup().await;
                            return Err(DataFusionError::Plan(
                                "Iceberg catalog commit is not supported by the resolved catalog authority"
                                    .to_string(),
                            ));
                        }
                        CatalogCommitOutcome::Conflict => {
                            prepared_snapshot.publication_did_not_happen();
                            prepared_snapshot.cleanup().await;
                            if !retry_policy.wait_for_retry(attempt, started).await {
                                return Err(commit_conflict_error(attempt));
                            }
                            continue;
                        }
                    }
                }

                let style = if catalog_fallback_table.is_some() {
                    MetadataFileStyle::Unique
                } else {
                    MetadataFileStyle::Versioned(base_codec)
                };
                let prepared_metadata = apply_snapshot_updates(
                    &table_url,
                    &mut table_meta,
                    &action_updates,
                    catalog_metadata_location.as_deref().map_or(
                        PreviousMetadataFile::ObjectPath(&latest_meta),
                        PreviousMetadataFile::CatalogLocation,
                    ),
                )
                .and_then(|()| {
                    MetadataFileCommit::prepare(&table_url, &table_meta, next_version, style)
                });
                let prepared_metadata = match prepared_metadata {
                    Ok(metadata) => metadata,
                    Err(error) => {
                        prepared_snapshot.cleanup().await;
                        return Err(error);
                    }
                };
                prepared_snapshot.publication_started();
                match prepared_metadata.write(&store_ctx).await? {
                    MetadataWriteOutcome::Written => {}
                    MetadataWriteOutcome::Conflict => {
                        prepared_snapshot.publication_did_not_happen();
                        prepared_snapshot.cleanup().await;
                        if !retry_policy.wait_for_retry(attempt, started).await {
                            return Err(commit_conflict_error(attempt));
                        }
                        continue;
                    }
                }
                prepared_metadata.write_hint(&store_ctx).await;
                let metadata_location = prepared_metadata.location();

                if let Some(catalog_table) = catalog_fallback_table {
                    match Self::update_catalog_metadata_location(
                        &context,
                        catalog_table,
                        &commit_info.table_properties,
                        catalog_metadata_location.as_deref(),
                        metadata_location,
                        &table_meta,
                    )
                    .await
                    {
                        Ok(()) => {
                            prepared_snapshot.commit_succeeded();
                        }
                        Err(error) if is_catalog_conflict(&error) => {
                            prepared_snapshot.publication_did_not_happen();
                            prepared_snapshot.cleanup().await;
                            if let Err(delete_err) = prepared_metadata.delete(&store_ctx).await {
                                log::warn!(
                                    "Failed to clean up uncommitted Iceberg metadata {}: {delete_err}",
                                    prepared_metadata.path()
                                );
                            }
                            if !retry_policy.wait_for_retry(attempt, started).await {
                                return Err(commit_conflict_error(attempt));
                            }
                            continue;
                        }
                        Err(error) => {
                            return Err(prepared_metadata.catalog_publication_error(error));
                        }
                    }
                } else {
                    prepared_snapshot.commit_succeeded();
                    if let Some(catalog_table) = catalog_registered_metadata_table {
                        Self::publish_filesystem_metadata_location(
                            &context,
                            catalog_table,
                            catalog_recorded_metadata_location.as_deref(),
                            metadata_location,
                        )
                        .await
                        .map_err(|error| prepared_metadata.catalog_publication_error(error))?;
                    }
                }

                return commit_output_batch(
                    schema,
                    &output,
                    commit_info.row_count,
                    added_data_files_count,
                    removed_delete_files_count,
                );
            }
        };

        let stream = once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

impl DisplayAs for IcebergCommitExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "IcebergCommitExec(table_path={}{})",
                    self.table_url,
                    if self.table_replacement.is_some() {
                        ", replacement=true"
                    } else {
                        ""
                    }
                )
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: iceberg")?;
                write!(f, "table_path={}", self.table_url)
            }
        }
    }
}

fn commit_conflict_error(attempts: usize) -> DataFusionError {
    DataFusionError::Execution(format!(
        "Iceberg commit failed after {attempts} attempts due to concurrent metadata updates"
    ))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex};

    use bytes::Bytes;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::prelude::SessionContext;
    use futures::stream::BoxStream;
    use futures::{StreamExt, TryStreamExt};
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::io::{load_manifest, load_manifest_list};
    use crate::physical_plan::action_schema::{
        encode_add_data_files, encode_commit_meta, iceberg_action_schema,
    };
    use crate::spec::metadata::table_metadata::SnapshotLog;
    use crate::spec::transform::Transform;
    use crate::spec::types::values::{Literal, PrimitiveLiteral};
    use crate::spec::types::{NestedField, PrimitiveType, Type};
    use crate::spec::{
        DataContentType, DataFileFormat, FormatVersion, Operation, SnapshotBuilder,
        SnapshotReference, SnapshotRetention,
    };
    use crate::table::metadata_loader::{encode_metadata_file, load_metadata_file_bytes};

    #[test]
    fn catalog_pointer_initialization_requires_a_planned_new_table_and_cas_commit() {
        for commit_mode in [
            IcebergCatalogCommitMode::MetadataLocationCas,
            IcebergCatalogCommitMode::CompatibilityCatalogCommit,
        ] {
            assert!(initializes_catalog_metadata_pointer(
                None,
                commit_mode,
                None
            ));
            assert!(!initializes_catalog_metadata_pointer(
                Some(None),
                commit_mode,
                None
            ));
            assert!(!initializes_catalog_metadata_pointer(
                Some(Some(42)),
                commit_mode,
                None
            ));
            assert!(!initializes_catalog_metadata_pointer(
                None,
                commit_mode,
                Some("s3://bucket/table/metadata/00000.metadata.json")
            ));
        }

        assert!(!initializes_catalog_metadata_pointer(
            None,
            IcebergCatalogCommitMode::Filesystem,
            None
        ));
        assert!(!initializes_catalog_metadata_pointer(
            None,
            IcebergCatalogCommitMode::CatalogCommit,
            None
        ));
    }

    #[test]
    fn scoped_overwrite_initializes_lineage_after_schema_evolution() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/scoped-overwrite-v3/").expect("table URL");
            let memory = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = memory.clone();
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let initial_schema = IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("v2 schema");
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            crate::operations::bootstrap::bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                initial_schema,
                PartitionSpec::unpartitioned_spec(),
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap metadata");

            let evolved_schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "event_time",
                    Type::Primitive(PrimitiveType::TimestampNs),
                ))])
                .build()
                .expect("v3 schema");
            let action_schema = iceberg_action_schema().expect("action schema");
            let action_batch = encode_commit_meta(CommitMeta {
                table_uri: table_url.to_string(),
                row_count: 0,
                action_summary: None,
                removed_data_file_paths: vec![],
                referenced_data_file_paths: vec![],
                skip_empty_commit: false,
                requirements: vec![],
                table_properties,
                snapshot_properties: Default::default(),
                lakehouse_table: None,
                schema: Some(evolved_schema),
                partition_spec: None,
            })
            .expect("commit metadata action");
            let input = MemorySourceConfig::try_new_exec(
                &[vec![action_batch]],
                Arc::clone(&action_schema),
                None,
            )
            .expect("memory input");
            let commit = IcebergCommitExec::new(
                input,
                table_url.clone(),
                None,
                SnapshotUpdateKind::CopyOnWrite,
            );
            let context = SessionContext::new();
            context.runtime_env().register_object_store(
                &Url::parse("file:///").expect("file store URL"),
                memory.clone(),
            );

            let mut output = commit
                .execute(0, context.task_ctx())
                .expect("commit stream");
            output
                .next()
                .await
                .expect("commit result")
                .expect("v3 scoped overwrite");
            let store: Arc<dyn ObjectStore> = memory;
            let location = crate::table::find_latest_metadata_file(&store, &table_url)
                .await
                .expect("metadata location");
            let bytes = load_metadata_file_bytes(&store, &location)
                .await
                .expect("metadata bytes");
            let metadata = TableMetadata::from_json(&bytes).expect("metadata");
            assert_eq!(metadata.format_version, FormatVersion::V3);
            assert!(metadata.next_row_id.is_some());
        });
    }

    fn partitioned_data_file(path: &str, spec_id: i32, value: i32) -> DataFile {
        partitioned_data_file_with_literal(path, spec_id, PrimitiveLiteral::Int(value))
    }

    fn partitioned_data_file_with_literal(
        path: &str,
        spec_id: i32,
        value: PrimitiveLiteral,
    ) -> DataFile {
        DataFile {
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![Some(Literal::Primitive(value))],
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: spec_id,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }
    }

    fn identity_partition_spec() -> PartitionSpec {
        PartitionSpec::builder()
            .with_spec_id(3)
            .add_field(2, "part", Transform::Identity)
            .build()
    }

    fn identity_partition_schema(partition_type: PrimitiveType) -> IcebergSchema {
        IcebergSchema::builder()
            .with_fields([Arc::new(NestedField::optional(
                2,
                "part",
                Type::Primitive(partition_type),
            ))])
            .build()
            .expect("partition schema")
    }

    #[test]
    fn dynamic_partition_overwrite_removes_only_touched_live_partitions() {
        let spec = identity_partition_spec();
        let added = vec![partitioned_data_file("new-2.parquet", 3, 2)];
        let live = vec![
            partitioned_data_file("old-1.parquet", 3, 1),
            partitioned_data_file("old-2.parquet", 3, 2),
            partitioned_data_file("old-3.parquet", 3, 3),
        ];
        let schema = identity_partition_schema(PrimitiveType::Int);
        let paths =
            IcebergCommitExec::dynamic_partition_overwrite_paths(&added, &live, &spec, &schema)
                .expect("dynamic overwrite paths");
        assert_eq!(paths, vec!["old-2.parquet"]);
    }

    #[test]
    fn dynamic_partition_overwrite_matches_distinct_nan_payloads() {
        let spec = identity_partition_spec();
        let added = vec![partitioned_data_file_with_literal(
            "new-nan.parquet",
            3,
            PrimitiveLiteral::Float(ordered_float::OrderedFloat(f32::from_bits(0x7fc0_0001))),
        )];
        let live = vec![partitioned_data_file_with_literal(
            "old-nan.parquet",
            3,
            PrimitiveLiteral::Float(ordered_float::OrderedFloat(f32::from_bits(0xffc0_0042))),
        )];
        let schema = identity_partition_schema(PrimitiveType::Float);

        let paths =
            IcebergCommitExec::dynamic_partition_overwrite_paths(&added, &live, &spec, &schema)
                .expect("dynamic overwrite paths");

        assert_eq!(paths, vec!["old-nan.parquet"]);
    }

    #[test]
    fn dynamic_partition_overwrite_rejects_mismatched_partition_spec() {
        let spec = identity_partition_spec();
        let added = vec![partitioned_data_file("new.parquet", 4, 2)];
        let schema = identity_partition_schema(PrimitiveType::Int);
        let error =
            IcebergCommitExec::dynamic_partition_overwrite_paths(&added, &[], &spec, &schema)
                .expect_err("mismatched spec must fail");
        assert!(
            error
                .to_string()
                .contains("default Iceberg partition spec 3")
        );
    }

    #[test]
    fn empty_dynamic_overwrite_produces_no_removal_paths() {
        let spec = identity_partition_spec();
        let paths = IcebergCommitExec::dynamic_partition_overwrite_paths(
            &[],
            &[partitioned_data_file("old.parquet", 3, 1)],
            &spec,
            &identity_partition_schema(PrimitiveType::Int),
        )
        .expect("empty dynamic overwrite");
        assert!(paths.is_empty());
    }

    #[test]
    fn empty_predicate_overwrite_keeps_delete_intent() {
        assert!(!empty_rewrite_is_noop(
            SnapshotUpdateKind::CopyOnWrite,
            false
        ));
        assert!(empty_rewrite_is_noop(SnapshotUpdateKind::CopyOnWrite, true));
        assert!(empty_rewrite_is_noop(
            SnapshotUpdateKind::RewriteDataFiles,
            false
        ));
    }

    #[derive(Debug)]
    enum MetadataWriteFault {
        Conflict(Bytes),
        LostAcknowledgement,
    }

    #[derive(Debug)]
    struct FaultInjectingMetadataStore {
        memory_store: Arc<object_store::memory::InMemory>,
        fault: MetadataWriteFault,
        fault_injected: AtomicBool,
    }

    impl std::fmt::Display for FaultInjectingMetadataStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FaultInjectingMetadataStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FaultInjectingMetadataStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            if location.as_ref().ends_with("metadata/v2.metadata.json")
                && !self.fault_injected.swap(true, Ordering::SeqCst)
            {
                match &self.fault {
                    MetadataWriteFault::Conflict(metadata) => {
                        self.memory_store
                            .put(location, PutPayload::from(metadata.clone()))
                            .await?;
                    }
                    MetadataWriteFault::LostAcknowledgement => {
                        self.memory_store.put_opts(location, payload, opts).await?;
                        return Err(object_store::Error::Generic {
                            store: "fault injection",
                            source: std::io::Error::other("lost metadata write acknowledgement")
                                .into(),
                        });
                    }
                }
            }
            self.memory_store.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.memory_store.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.memory_store.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.memory_store.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.memory_store.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.memory_store.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.memory_store.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.memory_store.copy_opts(from, to, options).await
        }
    }

    fn table_metadata_at_snapshot(snapshot_id: Option<i64>) -> TableMetadata {
        TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: None,
            location: "file:///tmp/table".to_string(),
            last_sequence_number: 2,
            last_updated_ms: 0,
            last_column_id: 0,
            schemas: vec![],
            current_schema_id: 0,
            partition_specs: vec![],
            default_spec_id: 0,
            last_partition_id: 0,
            properties: HashMap::new(),
            current_snapshot_id: snapshot_id,
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
        }
    }

    #[test]
    fn planned_delete_snapshot_requirement_rejects_concurrent_branch_advance() {
        let metadata = Arc::new(Mutex::new(table_metadata_at_snapshot(Some(1))));
        let barrier = Arc::new(Barrier::new(2));
        let delete_metadata = Arc::clone(&metadata);
        let delete_barrier = Arc::clone(&barrier);
        let delete = std::thread::spawn(move || {
            let requirement = {
                let metadata = delete_metadata.lock().expect("metadata lock");
                expected_snapshot_requirement(
                    Some(metadata.current_snapshot_id),
                    &SnapshotCommitTarget::default(),
                )
                .expect("DELETE must capture its read snapshot")
            };
            delete_barrier.wait();
            delete_barrier.wait();
            let metadata = delete_metadata.lock().expect("metadata lock");
            IcebergCommitExec::validate_requirements(Some(&metadata), &[requirement])
        });

        barrier.wait();
        metadata.lock().expect("metadata lock").current_snapshot_id = Some(2);
        barrier.wait();

        let error = delete
            .join()
            .expect("DELETE validation thread")
            .expect_err("planned snapshot 1 must conflict with current snapshot 2");

        assert!(error.to_string().contains("expected snapshot Some(1)"));
        assert!(error.to_string().contains("found Some(2)"));
    }

    #[test]
    fn empty_read_snapshot_requirement_preserves_none() {
        let requirement =
            expected_snapshot_requirement(Some(None), &SnapshotCommitTarget::default())
                .expect("planned empty snapshot must produce a requirement");
        assert!(
            IcebergCommitExec::validate_requirements(
                Some(&table_metadata_at_snapshot(None)),
                std::slice::from_ref(&requirement),
            )
            .is_ok()
        );
        assert!(
            IcebergCommitExec::validate_requirements(
                Some(&table_metadata_at_snapshot(Some(2))),
                &[requirement],
            )
            .is_err()
        );
    }

    #[test]
    fn copy_on_write_commit_accumulates_partition_removals() {
        let mut accumulated = None;
        let first = CommitMeta {
            table_uri: "file:///tmp/cow/".to_string(),
            row_count: 1,
            removed_data_file_paths: vec!["first.parquet".to_string()],
            skip_empty_commit: true,
            ..Default::default()
        };
        let mut second = first.clone();
        second.row_count = 2;
        second.removed_data_file_paths = vec!["second.parquet".to_string()];
        IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, first.clone())
            .expect("first partition");
        IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, second)
            .expect("second partition");
        let expected = CommitMeta {
            row_count: 3,
            removed_data_file_paths: vec![
                "first.parquet".to_string(),
                "second.parquet".to_string(),
            ],
            ..first.clone()
        };
        assert_eq!(accumulated, Some(expected));
        let incompatible = CommitMeta {
            skip_empty_commit: false,
            ..first
        };
        assert!(
            IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, incompatible).is_err()
        );
    }

    #[test]
    fn partition_snapshot_properties_must_match_even_for_empty_partitions() {
        let first = CommitMeta {
            row_count: 1,
            snapshot_properties: std::collections::BTreeMap::from([(
                "run-id".to_string(),
                "first".to_string(),
            )]),
            ..Default::default()
        };
        let mut accumulated = Some(first.clone());
        let empty = CommitMeta {
            row_count: 0,
            ..first.clone()
        };
        IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, empty)
            .expect("matching empty partition");
        assert_eq!(accumulated, Some(first.clone()));
        for properties in [
            std::collections::BTreeMap::new(),
            std::collections::BTreeMap::from([("run-id".into(), "other".into())]),
            std::collections::BTreeMap::from([("another-key".into(), "first".into())]),
        ] {
            let incompatible = CommitMeta {
                row_count: 0,
                snapshot_properties: properties,
                ..first.clone()
            };
            assert!(
                IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, incompatible)
                    .is_err()
            );
            assert_eq!(accumulated, Some(first.clone()));
        }
    }

    #[test]
    fn commit_aggregates_action_summaries_before_comparing_metadata() -> Result<()> {
        use crate::operation_metrics::{IcebergActionSummary, IcebergOperation};
        let mut first_summary = IcebergActionSummary::new(IcebergOperation::Insert);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )?;
        first_summary.add_batch(&batch, None)?;
        let first = CommitMeta {
            table_uri: "file:///summary/".to_string(),
            action_summary: Some(first_summary.clone()),
            ..Default::default()
        };
        let empty = CommitMeta {
            action_summary: Some(IcebergActionSummary::new(IcebergOperation::Insert)),
            ..first.clone()
        };
        let mut accumulated = None;
        for partition in [first.clone(), empty, first.clone()] {
            let encoded = crate::physical_plan::action_schema::encode_commit_meta(partition)?;
            let (_, _, decoded) = decode_actions_and_meta_from_batch(&encoded)?;
            for meta in decoded {
                IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, meta)?;
            }
        }
        assert_eq!(
            accumulated
                .as_ref()
                .and_then(|meta| meta.action_summary.as_ref()),
            Some(&first_summary.checked_add(&first_summary)?)
        );
        let different = CommitMeta {
            action_summary: Some(IcebergActionSummary::new(IcebergOperation::Merge)),
            ..first.clone()
        };
        assert!(IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, different).is_err());
        let missing = CommitMeta {
            action_summary: None,
            ..first
        };
        assert!(IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, missing).is_err());
        Ok(())
    }

    #[test]
    fn snapshot_annotations_coexist_with_action_metrics_across_bootstrap_and_append() {
        use crate::operation_metrics::{IcebergActionSummary, IcebergOperation};

        for existing_empty_table in [false, true] {
            futures::executor::block_on(async {
                let table_url = Url::parse("file:///tmp/annotated-metrics/").expect("table URL");
                let memory = Arc::new(object_store::memory::InMemory::new());
                let store: Arc<dyn ObjectStore> = memory.clone();
                let store_ctx =
                    StoreContext::new(store.clone(), &table_url).expect("store context");
                let iceberg_schema = IcebergSchema::builder()
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    ))])
                    .build()
                    .expect("schema");
                let table_properties = vec![
                    ("format-version".to_string(), "2".to_string()),
                    ("run-id".to_string(), "table-value".to_string()),
                ];
                if existing_empty_table {
                    crate::operations::bootstrap::bootstrap_empty_table_metadata(
                        &table_url,
                        &store_ctx,
                        iceberg_schema.clone(),
                        PartitionSpec::unpartitioned_spec(),
                        &table_properties,
                        NewTableMetadataStyle::Hadoop,
                    )
                    .await
                    .expect("empty table metadata");
                }
                let context = SessionContext::new();
                context.runtime_env().register_object_store(
                    &Url::parse("file:///").expect("file store URL"),
                    memory,
                );
                let mut previous_snapshot = None;
                for write_index in 1..=2 {
                    let snapshot_properties = if write_index == 1 {
                        std::collections::BTreeMap::from([
                            ("run-id".to_string(), "write-value".to_string()),
                            ("empty".to_string(), String::new()),
                            (
                                "spark.insert.num-inserted-rows".to_string(),
                                "999".to_string(),
                            ),
                        ])
                    } else {
                        Default::default()
                    };
                    let mut actions = Vec::new();
                    for (partition, rows) in [1, 0, 2].into_iter().enumerate() {
                        let batch = RecordBatch::try_new(
                            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                            vec![Arc::new(Int64Array::from(vec![1; rows]))],
                        )
                        .expect("writer input");
                        let mut action_summary =
                            IcebergActionSummary::new(IcebergOperation::Insert);
                        action_summary
                            .add_batch(&batch, None)
                            .expect("action summary");
                        if rows > 0 {
                            let path = format!("{table_url}data/{write_index}-{partition}.parquet");
                            actions.push(
                                encode_add_data_files(vec![DataFile {
                                    partition: vec![],
                                    record_count: rows as u64,
                                    ..partitioned_data_file(&path, 0, 0)
                                }])
                                .expect("data file action"),
                            );
                        }
                        actions.push(
                            encode_commit_meta(CommitMeta {
                                table_uri: table_url.to_string(),
                                row_count: rows as u64,
                                action_summary: Some(action_summary),
                                table_properties: table_properties.clone(),
                                snapshot_properties: snapshot_properties.clone(),
                                schema: Some(iceberg_schema.clone()),
                                partition_spec: Some(PartitionSpec::unpartitioned_spec()),
                                ..Default::default()
                            })
                            .expect("commit metadata action"),
                        );
                    }
                    let input = MemorySourceConfig::try_new_exec(
                        &[actions],
                        iceberg_action_schema().expect("action schema"),
                        None,
                    )
                    .expect("memory input");
                    let commit = IcebergCommitExec::new(
                        input,
                        table_url.clone(),
                        None,
                        SnapshotUpdateKind::FastAppend,
                    );
                    let output = commit
                        .execute(0, context.task_ctx())
                        .expect("commit stream")
                        .try_collect::<Vec<_>>()
                        .await
                        .expect("commit");
                    assert_eq!(output.len(), 1);
                    assert_eq!(output[0].column(0).as_ref(), &Int64Array::from(vec![3]));
                    let location = crate::table::find_latest_metadata_file(&store, &table_url)
                        .await
                        .expect("metadata location");
                    let bytes = load_metadata_file_bytes(&store, &location)
                        .await
                        .expect("metadata bytes");
                    let metadata = TableMetadata::from_json(&bytes).expect("metadata");
                    assert_eq!(
                        metadata.properties,
                        HashMap::from([("run-id".to_string(), "table-value".to_string()),])
                    );
                    let snapshot = metadata.current_snapshot().expect("current snapshot");
                    assert_eq!(snapshot.summary().operation, Operation::Append);
                    let properties = &snapshot.summary().additional_properties;
                    assert_eq!(properties["spark.insert.num-inserted-rows"], "3");
                    assert_eq!(properties["added-records"], "3");
                    assert_eq!(properties["total-records"], (3 * write_index).to_string());
                    assert_eq!(properties["added-data-files"], "2");
                    assert_eq!(
                        properties["total-data-files"],
                        (2 * write_index).to_string()
                    );
                    assert_eq!(
                        properties.get("run-id").map(String::as_str),
                        (write_index == 1).then_some("write-value")
                    );
                    assert_eq!(
                        properties.get("empty").map(String::as_str),
                        (write_index == 1).then_some("")
                    );
                    if let Some(previous) = &previous_snapshot {
                        assert!(metadata.snapshots.contains(previous));
                    }
                    previous_snapshot = Some(snapshot.clone());
                }
            });
        }
    }

    #[test]
    fn empty_targeted_rewrite_validates_expected_snapshot_without_creating_artifacts() {
        for (kind, skip_empty_commit) in [
            (SnapshotUpdateKind::CopyOnWrite, false),
            (SnapshotUpdateKind::CopyOnWrite, true),
            (SnapshotUpdateKind::RewriteDataFiles, false),
            (SnapshotUpdateKind::RewriteDataFiles, true),
        ] {
            futures::executor::block_on(async {
                let table_url =
                    Url::parse("file:///tmp/empty-predicate-overwrite/").expect("table URL");
                let memory = Arc::new(object_store::memory::InMemory::new());
                let store: Arc<dyn ObjectStore> = memory.clone();
                let store_ctx = StoreContext::new(store, &table_url).expect("store context");
                let iceberg_schema = IcebergSchema::builder()
                    .with_schema_id(1)
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Int),
                    ))])
                    .build()
                    .expect("schema");
                let table_properties = vec![("format-version".to_string(), "2".to_string())];
                crate::operations::bootstrap::bootstrap_empty_table_metadata(
                    &table_url,
                    &store_ctx,
                    iceberg_schema,
                    PartitionSpec::unpartitioned_spec(),
                    &table_properties,
                    NewTableMetadataStyle::Hadoop,
                )
                .await
                .expect("bootstrap metadata");

                let action_schema = iceberg_action_schema().expect("action schema");
                let action_batch = encode_commit_meta(CommitMeta {
                    table_uri: table_url.to_string(),
                    row_count: 0,
                    action_summary: None,
                    removed_data_file_paths: vec![],
                    referenced_data_file_paths: vec![],
                    skip_empty_commit,
                    requirements: vec![],
                    table_properties,
                    snapshot_properties: Default::default(),
                    lakehouse_table: None,
                    schema: None,
                    partition_spec: None,
                })
                .expect("commit metadata action");
                let input = MemorySourceConfig::try_new_exec(
                    &[vec![action_batch]],
                    Arc::clone(&action_schema),
                    None,
                )
                .expect("memory input");
                let before_objects = store_ctx
                    .prefixed
                    .list(None)
                    .map(|result| result.expect("list initial objects"))
                    .collect::<Vec<_>>()
                    .await;
                let commit = IcebergCommitExec::new(input, table_url, None, kind)
                    .with_expected_snapshot_id(Some(Some(99)));
                let context = SessionContext::new();
                context.runtime_env().register_object_store(
                    &Url::parse("file:///").expect("file store URL"),
                    memory,
                );

                let mut output = commit
                    .execute(0, context.task_ctx())
                    .expect("commit stream");
                let error = output
                    .next()
                    .await
                    .expect("commit result")
                    .expect_err("stale empty overwrite must conflict");
                assert!(error.to_string().contains("expected snapshot Some(99)"));
                let after_objects = store_ctx
                    .prefixed
                    .list(None)
                    .map(|result| result.expect("list remaining objects"))
                    .collect::<Vec<_>>()
                    .await;
                assert_eq!(after_objects, before_objects);
            });
        }
    }

    #[test]
    fn replayed_commit_keeps_files_published_by_the_previous_attempt() {
        for lose_acknowledgement in [false, true] {
            futures::executor::block_on(async {
                let table_url = Url::parse("file:///tmp/replayed-commit/").expect("table URL");
                let memory = Arc::new(object_store::memory::InMemory::new());
                let store: Arc<dyn ObjectStore> = memory.clone();
                let store_ctx = StoreContext::new(store, &table_url).expect("store context");
                let iceberg_schema = IcebergSchema::builder()
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Int),
                    ))])
                    .build()
                    .expect("schema");
                let table_properties = vec![("format-version".to_string(), "2".to_string())];
                crate::operations::bootstrap::bootstrap_empty_table_metadata(
                    &table_url,
                    &store_ctx,
                    iceberg_schema,
                    PartitionSpec::unpartitioned_spec(),
                    &table_properties,
                    NewTableMetadataStyle::Hadoop,
                )
                .await
                .expect("bootstrap metadata");
                let task_path = Path::from("data/task.parquet");
                store_ctx
                    .prefixed
                    .put(&task_path, Bytes::from_static(b"task data").into())
                    .await
                    .expect("write task file");
                let mut data_file = partitioned_data_file("data/task.parquet", 0, 0);
                data_file.partition.clear();
                let action_schema = iceberg_action_schema().expect("action schema");
                let actions = datafusion::arrow::compute::concat_batches(
                    &action_schema,
                    &[
                        encode_add_data_files(vec![data_file]).expect("add action"),
                        encode_commit_meta(CommitMeta {
                            table_uri: table_url.to_string(),
                            row_count: 1,
                            table_properties,
                            ..Default::default()
                        })
                        .expect("commit metadata"),
                    ],
                )
                .expect("writer actions");
                let input = MemorySourceConfig::try_new_exec(&[vec![actions]], action_schema, None)
                    .expect("replayable writer output");
                let commit = IcebergCommitExec::new(
                    input,
                    table_url.clone(),
                    None,
                    SnapshotUpdateKind::CopyOnWrite,
                )
                .with_expected_snapshot_id(Some(None));
                let context = SessionContext::new();
                let publication_store: Arc<dyn ObjectStore> = if lose_acknowledgement {
                    Arc::new(FaultInjectingMetadataStore {
                        memory_store: memory.clone(),
                        fault: MetadataWriteFault::LostAcknowledgement,
                        fault_injected: AtomicBool::new(false),
                    })
                } else {
                    memory.clone()
                };
                context.runtime_env().register_object_store(
                    &Url::parse("file:///").expect("file store URL"),
                    publication_store,
                );
                let result = commit
                    .execute(0, context.task_ctx())
                    .expect("first attempt")
                    .try_collect::<Vec<_>>()
                    .await;
                let batches =
                    result.expect("published first attempt, reconciled by exact readback");
                assert_eq!(batches[0].num_rows(), 1);
                store_ctx
                    .prefixed
                    .head(&task_path)
                    .await
                    .expect("publication errors must retain possibly committed task files");

                let error = commit
                    .execute(0, context.task_ctx())
                    .expect("replayed attempt")
                    .try_collect::<Vec<_>>()
                    .await
                    .expect_err("replayed overwrite has a stale snapshot");
                assert!(error.to_string().contains("expected snapshot None"));
                store_ctx
                    .prefixed
                    .head(&task_path)
                    .await
                    .expect("a rejected retry must retain the published task file");
                let store: Arc<dyn ObjectStore> = memory;
                let location = crate::table::find_latest_metadata_file(&store, &table_url)
                    .await
                    .expect("committed metadata location");
                let bytes = load_metadata_file_bytes(&store, &location)
                    .await
                    .expect("committed metadata bytes");
                let metadata = TableMetadata::from_json(&bytes).expect("committed metadata");
                assert_eq!(metadata.snapshots.len(), 1);
                let snapshot = &metadata.snapshots[0];
                let manifests = load_manifest_list(&store_ctx, snapshot.manifest_list())
                    .await
                    .expect("committed manifest list");
                let manifest = load_manifest(&store_ctx, &manifests.entries()[0].manifest_path)
                    .await
                    .expect("committed manifest");
                assert_eq!(
                    manifest.entries()[0].data_file.file_path,
                    "data/task.parquet"
                );
            });
        }
    }

    #[test]
    fn v2_planned_rewrite_uses_commit_sequence_after_metadata_only_v3_upgrade() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/rewrite-format-upgrade/").expect("URL");
            let memory = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = memory.clone();
            let store_ctx = StoreContext::new(store.clone(), &table_url).expect("store context");
            let iceberg_schema = IcebergSchema::builder()
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            crate::operations::bootstrap::bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                iceberg_schema.clone(),
                PartitionSpec::unpartitioned_spec(),
                &[("format-version".to_string(), "2".to_string())],
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap V2");
            let writer_input = |path: &str| {
                let mut file = partitioned_data_file(path, 0, 0);
                file.partition.clear();
                let schema = iceberg_action_schema().expect("action schema");
                let actions = datafusion::arrow::compute::concat_batches(
                    &schema,
                    &[
                        encode_add_data_files(vec![file]).expect("file action"),
                        encode_commit_meta(CommitMeta {
                            table_uri: table_url.to_string(),
                            row_count: 1,
                            requirements: vec![TableRequirement::CurrentSchemaIdMatch {
                                current_schema_id: iceberg_schema.schema_id(),
                            }],
                            ..Default::default()
                        })
                        .expect("commit metadata"),
                    ],
                )
                .expect("actions");
                MemorySourceConfig::try_new_exec(&[vec![actions]], schema, None)
                    .expect("writer input")
            };
            let context = SessionContext::new();
            context
                .runtime_env()
                .register_object_store(&Url::parse("file:///").expect("store URL"), memory);
            IcebergCommitExec::new(
                writer_input("data/original.parquet"),
                table_url.clone(),
                None,
                SnapshotUpdateKind::FastAppend,
            )
            .execute(0, context.task_ctx())
            .expect("append stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("append V2 snapshot");
            let location = crate::table::find_latest_metadata_file(&store, &table_url)
                .await
                .expect("V2 location");
            let bytes = load_metadata_file_bytes(&store, &location)
                .await
                .expect("V2 bytes");
            let before = TableMetadata::from_json(&bytes).expect("V2 metadata");
            let starting = before.current_snapshot().expect("starting snapshot");
            let output_schema = Arc::new(Schema::new(vec![
                Field::new("rewritten_data_files_count", DataType::Int32, false),
                Field::new("added_data_files_count", DataType::Int32, false),
                Field::new("rewritten_bytes_count", DataType::Int64, false),
                Field::new("failed_data_files_count", DataType::Int32, false),
                Field::new("removed_delete_files_count", DataType::Int32, false),
            ]));
            let planned = IcebergCommitExec::new(
                writer_input("data/replacement.parquet"),
                table_url.clone(),
                None,
                SnapshotUpdateKind::RewriteDataFiles,
            )
            .with_expected_snapshot_id(Some(Some(starting.snapshot_id())))
            .with_removed_data_file_paths(vec!["data/original.parquet".to_string()])
            .with_rewrite_data_files_output(
                output_schema,
                1,
                1,
                Some(starting.sequence_number()),
            );
            // The worker output and sequence policy are pinned before this metadata-only upgrade.
            let mut upgraded = before.clone();
            upgraded.format_version = FormatVersion::V3;
            upgraded.next_row_id = Some(0);
            assert_eq!(upgraded.current_snapshot_id, before.current_snapshot_id);
            assert_eq!(upgraded.current_schema_id, before.current_schema_id);
            let next_version = metadata_file_version_from_path(&location).expect("version") + 1;
            let publication = MetadataFileCommit::prepare(
                &table_url,
                &upgraded,
                next_version,
                MetadataFileStyle::Versioned(
                    BaseMetadataCodec::capture(Some(&before)).expect("base codec"),
                ),
            )
            .expect("upgrade metadata")
            .write(&store_ctx)
            .await
            .expect("publish upgrade");
            assert!(matches!(publication, MetadataWriteOutcome::Written));
            let result = planned
                .execute(0, context.task_ctx())
                .expect("rewrite stream")
                .try_collect::<Vec<_>>()
                .await
                .expect("commit planned V2 rewrite after upgrade");
            assert_eq!(result[0].num_rows(), 1);
            let location = crate::table::find_latest_metadata_file(&store, &table_url)
                .await
                .expect("rewrite location");
            let bytes = load_metadata_file_bytes(&store, &location)
                .await
                .expect("rewrite bytes");
            let after = TableMetadata::from_json(&bytes).expect("rewrite metadata");
            let committed = after.current_snapshot().expect("rewrite snapshot");
            assert_eq!(committed.sequence_number(), starting.sequence_number() + 1);
            assert_eq!(after.format_version, FormatVersion::V3);
            assert_eq!(after.next_row_id, Some(1));
            let entries =
                crate::table::files::collect_live_entries(&store_ctx, &after, 1, |entry| {
                    Ok(Some(entry))
                })
                .await
                .expect("resolved live entries");
            assert_eq!(entries.len(), 1);
            let entry = &entries[0];
            assert_eq!(entry.data_file.file_path, "data/replacement.parquet");
            assert_eq!(entry.sequence_number, Some(committed.sequence_number()));
            assert_eq!(
                entry.file_sequence_number,
                Some(committed.sequence_number())
            );
            assert_eq!(entry.data_file.first_row_id, Some(0));
            // A V2-planned writer emits no lineage columns: nulls inherit the assigned ID and new sequence.
            let lineage_batch = RecordBatch::try_new(
                Arc::new(Schema::new(crate::row_lineage::lineage_fields().to_vec())),
                vec![
                    Arc::new(Int64Array::from(vec![None::<i64>])),
                    Arc::new(Int64Array::from(vec![None::<i64>])),
                ],
            )
            .expect("null lineage batch");
            let columns = crate::row_lineage::materialize_lineage(
                &lineage_batch,
                crate::row_lineage::RowLineage {
                    first_row_id: entry.data_file.first_row_id,
                    data_sequence_number: entry.sequence_number.expect("resolved sequence"),
                },
                &Int64Array::from(vec![0]),
            )
            .expect("inherited lineage");
            assert_eq!(
                columns[0].as_ref(),
                &Int64Array::from(vec![0]) as &dyn datafusion::arrow::array::Array
            );
            assert_eq!(
                columns[1].as_ref(),
                &Int64Array::from(vec![committed.sequence_number()])
                    as &dyn datafusion::arrow::array::Array
            );
        });
    }

    #[test]
    fn metadata_conflict_refreshes_listing_and_commits_the_next_version() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/commit-conflict/").expect("table URL");
            let memory = Arc::new(object_store::memory::InMemory::new());
            let base_store: Arc<dyn ObjectStore> = memory.clone();
            let store_ctx = StoreContext::new(base_store, &table_url).expect("store context");
            let iceberg_schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let partition_spec = PartitionSpec::builder().with_spec_id(1).build();
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            let bootstrap = crate::operations::bootstrap::bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                iceberg_schema.clone(),
                partition_spec.clone(),
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap metadata");

            let current_snapshot = SnapshotBuilder::new()
                .with_snapshot_id(17)
                .with_sequence_number(1)
                .with_timestamp_ms(123)
                .with_manifest_list("")
                .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
                .with_schema_id(iceberg_schema.schema_id())
                .build()
                .expect("current snapshot");
            let mut current_metadata = bootstrap.table_metadata;
            current_metadata.last_sequence_number = current_snapshot.sequence_number();
            current_metadata.current_snapshot_id = Some(current_snapshot.snapshot_id());
            current_metadata.snapshots = vec![current_snapshot.clone()];
            current_metadata.snapshot_log = vec![SnapshotLog {
                timestamp_ms: current_snapshot.timestamp_ms,
                snapshot_id: current_snapshot.snapshot_id(),
            }];
            current_metadata.refs.insert(
                MAIN_BRANCH.to_string(),
                SnapshotReference {
                    snapshot_id: current_snapshot.snapshot_id(),
                    retention: SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                },
            );
            let metadata_json = current_metadata.to_json().expect("metadata JSON");
            let metadata_bytes = Bytes::from(
                encode_metadata_file(&bootstrap.metadata_file, &metadata_json)
                    .expect("metadata bytes"),
            );
            store_ctx
                .prefixed
                .put(
                    &Path::from(bootstrap.metadata_file.as_str()),
                    PutPayload::from(metadata_bytes.clone()),
                )
                .await
                .expect("overwrite current metadata");

            let task_file_path = Path::from("data/task.parquet");
            store_ctx
                .prefixed
                .put(
                    &task_file_path,
                    PutPayload::from(Bytes::from_static(b"task-data")),
                )
                .await
                .expect("task file");
            let data_file = DataFile {
                content: DataContentType::Data,
                file_path: "file:///tmp/commit-conflict/data/task.parquet".to_string(),
                file_format: DataFileFormat::Parquet,
                partition: vec![],
                record_count: 1,
                file_size_in_bytes: 9,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                block_size_in_bytes: None,
                key_metadata: None,
                split_offsets: vec![],
                equality_ids: vec![],
                sort_order_id: None,
                first_row_id: None,
                partition_spec_id: partition_spec.spec_id(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            };
            let action_schema = iceberg_action_schema().expect("action schema");
            let action_batch = datafusion::arrow::compute::concat_batches(
                &action_schema,
                &[
                    encode_add_data_files(vec![data_file]).expect("add action"),
                    encode_commit_meta(CommitMeta {
                        table_uri: table_url.to_string(),
                        row_count: 1,
                        action_summary: None,
                        removed_data_file_paths: vec![],
                        referenced_data_file_paths: vec![],
                        skip_empty_commit: false,
                        requirements: vec![],
                        table_properties,
                        snapshot_properties: std::collections::BTreeMap::from([
                            ("run-id".into(), "retry-value".into()),
                            ("empty".into(), "".into()),
                        ]),
                        lakehouse_table: None,
                        schema: None,
                        partition_spec: None,
                    })
                    .expect("commit metadata action"),
                ],
            )
            .expect("action batch");
            let input = MemorySourceConfig::try_new_exec(
                &[vec![action_batch]],
                Arc::clone(&action_schema),
                None,
            )
            .expect("memory input");
            let commit =
                IcebergCommitExec::new(input, table_url, None, SnapshotUpdateKind::FastAppend);
            let conflict_store = Arc::new(FaultInjectingMetadataStore {
                memory_store: Arc::clone(&memory),
                fault: MetadataWriteFault::Conflict(metadata_bytes),
                fault_injected: AtomicBool::new(false),
            });
            let context = SessionContext::new();
            context.runtime_env().register_object_store(
                &Url::parse("file:///").expect("file store URL"),
                conflict_store.clone(),
            );

            let mut output = commit
                .execute(0, context.task_ctx())
                .expect("commit stream");
            let batch = output
                .next()
                .await
                .expect("commit result")
                .expect("commit must retry from the authoritative metadata listing");

            assert_eq!(batch.num_rows(), 1);
            assert!(conflict_store.fault_injected.load(Ordering::SeqCst));
            let committed_bytes = store_ctx
                .prefixed
                .get(&Path::from("metadata/v3.metadata.json"))
                .await
                .expect("committed metadata")
                .bytes()
                .await
                .expect("metadata bytes");
            let committed = TableMetadata::from_json(&committed_bytes).expect("metadata JSON");
            let summary = &committed
                .current_snapshot()
                .expect("current snapshot")
                .summary
                .additional_properties;
            assert_eq!(
                summary.get("run-id").map(String::as_str),
                Some("retry-value")
            );
            assert_eq!(summary.get("empty").map(String::as_str), Some(""));
            assert_eq!(summary.get("added-records").map(String::as_str), Some("1"));
            assert_eq!(
                committed
                    .snapshots
                    .iter()
                    .find(|snapshot| snapshot.snapshot_id() == 17),
                Some(&current_snapshot)
            );
            assert!(!committed.properties.contains_key("run-id"));
            let metadata_prefix = Path::from("tmp/commit-conflict/metadata");
            let metadata_objects = memory
                .list(Some(&metadata_prefix))
                .try_collect::<Vec<_>>()
                .await
                .expect("metadata listing");
            let metadata_paths = metadata_objects
                .iter()
                .map(|object| object.location.as_ref())
                .collect::<Vec<_>>();
            assert!(
                metadata_paths
                    .iter()
                    .any(|path| path.ends_with("metadata/v2.metadata.json"))
            );
            assert!(
                metadata_paths
                    .iter()
                    .any(|path| path.ends_with("metadata/v3.metadata.json"))
            );
            store_ctx
                .prefixed
                .head(&task_file_path)
                .await
                .expect("successfully committed task file");
        });
    }

    #[derive(Clone, Copy)]
    enum UnreadableGetKind {
        IoError,
        NotFound,
    }

    enum CommitFaultKind {
        PutThenAlreadyExists,
        CompeteWith(Vec<(Path, Bytes)>),
        AlreadyExistsUnreadable {
            write_first: bool,
            read_kind: UnreadableGetKind,
        },
    }

    struct CommitFaultStore {
        memory_store: Arc<object_store::memory::InMemory>,
        target_suffix: String,
        fault: Mutex<Option<CommitFaultKind>>,
        deletes: Arc<Mutex<Vec<Path>>>,
        puts: Mutex<Vec<Path>>,
        gets: Mutex<Vec<Path>>,
    }

    impl CommitFaultStore {
        fn new(
            memory_store: Arc<object_store::memory::InMemory>,
            target_suffix: impl Into<String>,
            fault: CommitFaultKind,
        ) -> Self {
            Self {
                memory_store,
                target_suffix: target_suffix.into(),
                fault: Mutex::new(Some(fault)),
                deletes: Arc::new(Mutex::new(Vec::new())),
                puts: Mutex::new(Vec::new()),
                gets: Mutex::new(Vec::new()),
            }
        }

        fn deletes(&self) -> Vec<Path> {
            self.deletes.lock().expect("deletes lock").clone()
        }

        fn gets(&self) -> Vec<Path> {
            self.gets.lock().expect("gets lock").clone()
        }

        fn puts(&self) -> Vec<Path> {
            self.puts.lock().expect("puts lock").clone()
        }
    }

    impl std::fmt::Debug for CommitFaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CommitFaultStore({})", self.target_suffix)
        }
    }

    impl std::fmt::Display for CommitFaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CommitFaultStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CommitFaultStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts.lock().expect("puts lock").push(location.clone());
            let fault = if location.as_ref().ends_with(&self.target_suffix) {
                self.fault.lock().expect("fault lock").take()
            } else {
                None
            };
            if let Some(fault) = fault {
                match fault {
                    CommitFaultKind::PutThenAlreadyExists => {
                        self.memory_store
                            .put_opts(location, payload.clone(), opts.clone())
                            .await?;
                        // Simulate object_store retry after 503 seeing 412 / AlreadyExists.
                        return self.memory_store.put_opts(location, payload, opts).await;
                    }
                    CommitFaultKind::CompeteWith(competitor_objects) => {
                        for (path, bytes) in competitor_objects {
                            self.memory_store
                                .put(&path, PutPayload::from(bytes))
                                .await?;
                        }
                        return self.memory_store.put_opts(location, payload, opts).await;
                    }
                    CommitFaultKind::AlreadyExistsUnreadable {
                        write_first,
                        read_kind,
                    } => {
                        if write_first {
                            self.memory_store.put_opts(location, payload, opts).await?;
                        }
                        *self.fault.lock().expect("fault lock") =
                            Some(CommitFaultKind::AlreadyExistsUnreadable {
                                write_first: false,
                                read_kind,
                            });
                        return Err(object_store::Error::AlreadyExists {
                            path: location.to_string(),
                            source: Box::new(std::io::Error::other(
                                "injected 412 AlreadyExists on retry",
                            )),
                        });
                    }
                }
            }
            self.memory_store.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.memory_store.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.gets.lock().expect("gets lock").push(location.clone());
            let unreadable = if location.as_ref().ends_with(&self.target_suffix) {
                match &*self.fault.lock().expect("fault lock") {
                    Some(CommitFaultKind::AlreadyExistsUnreadable { read_kind, .. }) => {
                        Some(*read_kind)
                    }
                    _ => None,
                }
            } else {
                None
            };
            if let Some(read_kind) = unreadable {
                return match read_kind {
                    UnreadableGetKind::IoError => Err(object_store::Error::Generic {
                        store: "CommitFaultStore",
                        source: Box::new(std::io::Error::other("503 while reading back metadata")),
                    }),
                    UnreadableGetKind::NotFound => Err(object_store::Error::NotFound {
                        path: location.to_string(),
                        source: Box::new(std::io::Error::other("404 while reading back metadata")),
                    }),
                };
            }
            self.memory_store.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.memory_store.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            let inner = Arc::clone(&self.memory_store);
            let deletes = Arc::clone(&self.deletes);
            let tracked = locations.map(move |res| {
                if let Ok(path) = &res {
                    deletes.lock().expect("deletes lock").push(path.clone());
                }
                res
            });
            inner.delete_stream(Box::pin(tracked))
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.memory_store.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.memory_store.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.memory_store.copy_opts(from, to, options).await
        }
    }

    async fn write_test_parquet_file(
        store_ctx: &StoreContext,
        table_url: &Url,
        rel_path: &str,
        values: Vec<i64>,
    ) -> DataFile {
        use parquet::arrow::ArrowWriter;

        let field = Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())]));
        let arrow_schema = Arc::new(Schema::new(vec![field]));
        let count = values.len() as u64;
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(Int64Array::from(values))],
        )
        .expect("record batch");
        let mut writer =
            ArrowWriter::try_new(Vec::new(), arrow_schema, None).expect("parquet writer");
        writer.write(&batch).expect("write batch");
        let parquet_bytes = writer.into_inner().expect("parquet bytes");
        let file_size = parquet_bytes.len() as u64;
        store_ctx
            .prefixed
            .put(&Path::from(rel_path), Bytes::from(parquet_bytes).into())
            .await
            .expect("put parquet file");
        let mut file = partitioned_data_file(&format!("{table_url}{rel_path}"), 0, 0);
        file.partition.clear();
        file.record_count = count;
        file.file_size_in_bytes = file_size;
        file
    }

    fn make_fast_append_exec(
        table_url: &Url,
        data_file: DataFile,
        expected_snapshot_id: Option<Option<i64>>,
    ) -> IcebergCommitExec {
        let action_schema = iceberg_action_schema().expect("action schema");
        let actions = datafusion::arrow::compute::concat_batches(
            &action_schema,
            &[
                encode_add_data_files(vec![data_file]).expect("add action"),
                encode_commit_meta(CommitMeta {
                    table_uri: table_url.to_string(),
                    row_count: 1,
                    table_properties: vec![("format-version".to_string(), "2".to_string())],
                    ..Default::default()
                })
                .expect("commit meta"),
            ],
        )
        .expect("concat batches");
        let input = MemorySourceConfig::try_new_exec(&[vec![actions]], action_schema, None)
            .expect("memory source");
        IcebergCommitExec::new(
            input,
            table_url.clone(),
            None,
            SnapshotUpdateKind::FastAppend,
        )
        .with_expected_snapshot_id(expected_snapshot_id)
    }

    async fn setup_two_version_table(
        table_url: &Url,
        memory: &Arc<object_store::memory::InMemory>,
    ) -> (StoreContext, i64) {
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store.clone(), table_url).expect("store context");
        let iceberg_schema = IcebergSchema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        crate::operations::bootstrap::bootstrap_empty_table_metadata(
            table_url,
            &store_ctx,
            iceberg_schema,
            PartitionSpec::unpartitioned_spec(),
            &[("format-version".to_string(), "2".to_string())],
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("bootstrap empty table");
        let file1 =
            write_test_parquet_file(&store_ctx, table_url, "data/file1.parquet", vec![1]).await;
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(table_url, memory.clone());
        make_fast_append_exec(table_url, file1, Some(None))
            .execute(0, ctx.task_ctx())
            .expect("v2 commit stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("v2 commit");
        let location = crate::table::find_latest_metadata_file(&store, table_url)
            .await
            .expect("v2 metadata path");
        assert!(location.ends_with("metadata/v2.metadata.json"));
        let bytes = load_metadata_file_bytes(&store, &location)
            .await
            .expect("v2 bytes");
        let meta = TableMetadata::from_json(&bytes).expect("v2 metadata");
        let snap1 = meta.current_snapshot().expect("v2 snapshot").snapshot_id();
        (store_ctx, snap1)
    }

    #[tokio::test]
    async fn retried_already_exists_with_own_metadata_succeeds_without_deleting_snapshot_files() {
        let table_url = Url::parse("file:///tmp/issue-2735-self-412/").expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let (store_ctx, snap1) = setup_two_version_table(&table_url, &memory).await;
        let file2 =
            write_test_parquet_file(&store_ctx, &table_url, "data/file2.parquet", vec![2]).await;

        let fault_store = Arc::new(CommitFaultStore::new(
            Arc::clone(&memory),
            "metadata/v3.metadata.json",
            CommitFaultKind::PutThenAlreadyExists,
        ));
        let context = SessionContext::new();
        context.runtime_env().register_object_store(
            &Url::parse("file:///").expect("root URL"),
            fault_store.clone(),
        );

        let batches = make_fast_append_exec(&table_url, file2, Some(Some(snap1)))
            .execute(0, context.task_ctx())
            .expect("v3 commit stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("v3 commit should reconcile AlreadyExists via exact readback");
        assert_eq!(batches[0].num_rows(), 1);
        assert!(
            fault_store.deletes().is_empty(),
            "reconciled self-write must not delete manifest list, manifests, metadata, or data files"
        );
        assert!(
            fault_store
                .gets()
                .iter()
                .any(|path| path.as_ref().ends_with("metadata/v3.metadata.json")),
            "AlreadyExists must trigger metadata readback"
        );
        assert_eq!(
            fault_store
                .puts()
                .iter()
                .filter(|path| path.as_ref().ends_with("metadata/v3.metadata.json"))
                .count(),
            1
        );

        let reader: Arc<dyn ObjectStore> = memory;
        let latest = crate::table::find_latest_metadata_file(&reader, &table_url)
            .await
            .expect("latest metadata");
        assert!(latest.ends_with("metadata/v3.metadata.json"));
        let v3_bytes = load_metadata_file_bytes(&reader, &latest)
            .await
            .expect("load v3");
        let v3_meta = TableMetadata::from_json(&v3_bytes).expect("parse v3");
        assert_eq!(v3_meta.snapshots.len(), 2);

        let current_snap = v3_meta.current_snapshot().expect("v3 current snapshot");
        let list = load_manifest_list(&store_ctx, current_snap.manifest_list())
            .await
            .expect("v3 manifest list must remain intact");
        assert_eq!(list.entries().len(), 2);
        for entry in list.entries() {
            load_manifest(&store_ctx, &entry.manifest_path)
                .await
                .expect("manifest must remain intact");
        }
        let live_entries =
            crate::table::files::collect_live_entries(&store_ctx, &v3_meta, 1, |e| Ok(Some(e)))
                .await
                .expect("live entries across snapshots");
        let mut live_paths = live_entries
            .into_iter()
            .map(|e| e.data_file.file_path)
            .collect::<Vec<_>>();
        live_paths.sort();
        assert_eq!(
            live_paths,
            vec![
                format!("{table_url}data/file1.parquet"),
                format!("{table_url}data/file2.parquet"),
            ]
        );
        store_ctx
            .prefixed
            .head(&Path::from("data/file1.parquet"))
            .await
            .expect("file1 intact");
        store_ctx
            .prefixed
            .head(&Path::from("data/file2.parquet"))
            .await
            .expect("file2 intact");
    }

    #[tokio::test]
    async fn real_already_exists_conflict_cleans_only_own_manifests_and_retries() {
        let table_url = Url::parse("file:///tmp/issue-2735-other-writer-412/").expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let (store_ctx, snap1) = setup_two_version_table(&table_url, &memory).await;

        // Prepare a genuine competing v3.metadata.json commit (with its own manifest, manifest list, and data file)
        // in memory without placing it in `memory` yet, then inject it when our writer attempts v3 PUT.
        let staging_mem = Arc::new(object_store::memory::InMemory::new());
        let (staging_ctx, _) = {
            for obj in memory
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list")
            {
                let bytes = memory
                    .get(&obj.location)
                    .await
                    .expect("get")
                    .bytes()
                    .await
                    .expect("bytes");
                staging_mem
                    .put(&obj.location, PutPayload::from(bytes))
                    .await
                    .expect("seed staging");
            }
            let staging_ctx =
                StoreContext::new(staging_mem.clone(), &table_url).expect("staging ctx");
            let comp_file = write_test_parquet_file(
                &staging_ctx,
                &table_url,
                "data/competitor.parquet",
                vec![99],
            )
            .await;
            let comp_session = SessionContext::new();
            comp_session.runtime_env().register_object_store(
                &Url::parse("file:///").expect("root URL"),
                staging_mem.clone(),
            );
            make_fast_append_exec(&table_url, comp_file, Some(Some(snap1)))
                .execute(0, comp_session.task_ctx())
                .expect("competitor v3 stream")
                .try_collect::<Vec<_>>()
                .await
                .expect("competitor v3 commit");
            (staging_ctx, ())
        };
        let _ = staging_ctx;
        let existing_keys: HashSet<Path> = memory
            .list(None)
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .expect("existing keys");
        let mut competitor_objects = Vec::new();
        for obj in staging_mem
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list staging")
        {
            if !existing_keys.contains(&obj.location) {
                let bytes = staging_mem
                    .get(&obj.location)
                    .await
                    .expect("get comp obj")
                    .bytes()
                    .await
                    .expect("comp bytes");
                competitor_objects.push((obj.location, bytes));
            }
        }
        assert!(
            competitor_objects
                .iter()
                .any(|(p, _)| p.as_ref().ends_with("metadata/v3.metadata.json"))
        );

        let our_file =
            write_test_parquet_file(&store_ctx, &table_url, "data/ours.parquet", vec![42]).await;
        let fault_store = Arc::new(CommitFaultStore::new(
            Arc::clone(&memory),
            "metadata/v3.metadata.json",
            CommitFaultKind::CompeteWith(competitor_objects),
        ));
        let context = SessionContext::new();
        context.runtime_env().register_object_store(
            &Url::parse("file:///").expect("root URL"),
            fault_store.clone(),
        );

        let batches = make_fast_append_exec(&table_url, our_file, None)
            .execute(0, context.task_ctx())
            .expect("writer retry stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("real conflict should clean own uncommitted manifests and commit v4");
        assert_eq!(batches[0].num_rows(), 1);

        let deletes = fault_store.deletes();
        assert!(
            !deletes.is_empty(),
            "conflicted attempt must clean up its own uncommitted manifest/manifest-list"
        );
        assert!(
            deletes.iter().all(|path| path.as_ref().ends_with(".avro")),
            "conflict cleanup may only delete this attempt's .avro artifacts, got {deletes:?}"
        );

        let reader: Arc<dyn ObjectStore> = memory;
        let latest = crate::table::find_latest_metadata_file(&reader, &table_url)
            .await
            .expect("latest metadata");
        assert!(latest.ends_with("metadata/v4.metadata.json"));
        let v4_bytes = load_metadata_file_bytes(&reader, &latest)
            .await
            .expect("load v4");
        let v4_meta = TableMetadata::from_json(&v4_bytes).expect("parse v4");
        assert_eq!(v4_meta.snapshots.len(), 3);

        let live_entries =
            crate::table::files::collect_live_entries(&store_ctx, &v4_meta, 1, |e| Ok(Some(e)))
                .await
                .expect("live entries after retry");
        let mut live_paths = live_entries
            .into_iter()
            .map(|e| e.data_file.file_path)
            .collect::<Vec<_>>();
        live_paths.sort();
        assert_eq!(
            live_paths,
            vec![
                format!("{table_url}data/competitor.parquet"),
                format!("{table_url}data/file1.parquet"),
                format!("{table_url}data/ours.parquet"),
            ]
        );
    }

    #[tokio::test]
    async fn already_exists_with_unreadable_metadata_fails_cleanly_without_deleting_files() {
        for (write_first, read_kind) in [
            (true, UnreadableGetKind::IoError),
            (false, UnreadableGetKind::NotFound),
        ] {
            let table_url =
                Url::parse("file:///tmp/issue-2735-unreadable-412/").expect("table URL");
            let memory = Arc::new(object_store::memory::InMemory::new());
            let (store_ctx, snap1) = setup_two_version_table(&table_url, &memory).await;
            let file2 =
                write_test_parquet_file(&store_ctx, &table_url, "data/file2.parquet", vec![2])
                    .await;

            let fault_store = Arc::new(CommitFaultStore::new(
                Arc::clone(&memory),
                "metadata/v3.metadata.json",
                CommitFaultKind::AlreadyExistsUnreadable {
                    write_first,
                    read_kind,
                },
            ));
            let context = SessionContext::new();
            context.runtime_env().register_object_store(
                &Url::parse("file:///").expect("root URL"),
                fault_store.clone(),
            );

            let error = make_fast_append_exec(&table_url, file2, Some(Some(snap1)))
                .execute(0, context.task_ctx())
                .expect("stream")
                .try_collect::<Vec<_>>()
                .await
                .expect_err(
                    "unreadable metadata on AlreadyExists must fail with unknown commit state",
                );
            crate::io::test_store::assert_commit_retryability(&error, true);

            tokio::task::yield_now().await;
            assert!(
                fault_store.deletes().is_empty(),
                "unknown commit state must never delete manifest list, manifests, metadata, or data files"
            );

            // Both v2 metadata and the new snapshot/data artifacts remain intact on storage.
            let reader: Arc<dyn ObjectStore> = memory.clone();
            let v2_bytes =
                load_metadata_file_bytes(&reader, &format!("{table_url}metadata/v2.metadata.json"))
                    .await
                    .expect("v2 metadata remains readable");
            let v2_meta = TableMetadata::from_json(&v2_bytes).expect("parse v2");
            let v2_live =
                crate::table::files::collect_live_entries(&store_ctx, &v2_meta, 1, |e| Ok(Some(e)))
                    .await
                    .expect("v2 table remains readable");
            assert_eq!(v2_live.len(), 1);
            assert_eq!(
                v2_live[0].data_file.file_path,
                format!("{table_url}data/file1.parquet")
            );
            store_ctx
                .prefixed
                .head(&Path::from("data/file2.parquet"))
                .await
                .expect("file2 remains intact");
            if write_first {
                let v3_bytes = load_metadata_file_bytes(
                    &reader,
                    &format!("{table_url}metadata/v3.metadata.json"),
                )
                .await
                .expect("persisted v3 remains intact");
                let v3_meta = TableMetadata::from_json(&v3_bytes).expect("parse v3");
                let v3_snap = v3_meta.current_snapshot().expect("v3 snapshot");
                load_manifest_list(&store_ctx, v3_snap.manifest_list())
                    .await
                    .expect("v3 manifest list must remain intact");
            }
        }
    }

    struct MockHttpS3State {
        objects: Mutex<HashMap<String, Bytes>>,
        puts: Mutex<HashMap<String, usize>>,
        gets: Mutex<HashMap<String, usize>>,
        deletes: Mutex<Vec<String>>,
        fault_injected: AtomicBool,
    }

    struct MockHttpS3Server {
        state: Arc<MockHttpS3State>,
        port: u16,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for MockHttpS3Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn percent_decode_str(input: &str) -> String {
        let bytes = input.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%'
                && i + 2 < bytes.len()
                && let Ok(byte) = u8::from_str_radix(&input[i + 1..i + 3], 16)
            {
                out.push(byte);
                i += 3;
                continue;
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    async fn read_http_request(
        stream: &mut tokio::net::TcpStream,
    ) -> std::io::Result<Option<(String, String, HashMap<String, String>, Bytes)>> {
        use tokio::io::AsyncReadExt;

        let mut buf = Vec::new();
        let mut chunk = [0_u8; 4096];
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return Ok(None);
            }
            buf.extend_from_slice(&chunk[..n]);
        };
        let header_text = String::from_utf8_lossy(&buf[..header_end]);
        let mut lines = header_text.split("\r\n");
        let request_line = lines.next().unwrap_or("");
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }
        let content_length = headers
            .get("content-length")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let body_start = header_end + 4;
        while buf.len() < body_start + content_length {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let body = Bytes::copy_from_slice(&buf[body_start..body_start + content_length]);
        Ok(Some((method, target, headers, body)))
    }

    async fn write_http_response(
        stream: &mut tokio::net::TcpStream,
        status: &str,
        extra_headers: &[(&str, String)],
        body: &[u8],
    ) {
        use tokio::io::AsyncWriteExt;

        let mut head = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        for (k, v) in extra_headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        head.push_str("\r\n");
        let _ = stream.write_all(head.as_bytes()).await;
        if !body.is_empty() {
            let _ = stream.write_all(body).await;
        }
        let _ = stream.flush().await;
    }

    async fn handle_mock_s3_connection(
        mut stream: tokio::net::TcpStream,
        state: Arc<MockHttpS3State>,
    ) {
        let Ok(Some((method, target, headers, body))) = read_http_request(&mut stream).await else {
            return;
        };
        let (raw_path, raw_query) = target.split_once('?').unwrap_or((&target, ""));
        let decoded_path = percent_decode_str(raw_path);
        let key = decoded_path
            .strip_prefix("/test-bucket/")
            .or_else(|| decoded_path.strip_prefix("/test-bucket"))
            .unwrap_or("")
            .trim_start_matches('/')
            .to_string();

        if method == "GET" && raw_query.contains("list-type=2") {
            let prefix = raw_query
                .split('&')
                .find_map(|pair| pair.strip_prefix("prefix="))
                .map(percent_decode_str)
                .unwrap_or_default();
            let mut keys = {
                let objects = state.objects.lock().expect("objects");
                objects
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, v)| (k.clone(), v.len()))
                    .collect::<Vec<_>>()
            };
            keys.sort_by(|a, b| a.0.cmp(&b.0));
            let mut xml = String::from(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <Name>test-bucket</Name><IsTruncated>false</IsTruncated>",
            );
            for (k, size) in keys {
                xml.push_str(&format!(
                    "<Contents><Key>{k}</Key><LastModified>2025-01-01T00:00:00Z</LastModified>\
                     <ETag>\"etag-{size}\"</ETag><Size>{size}</Size></Contents>"
                ));
            }
            xml.push_str("</ListBucketResult>");
            write_http_response(
                &mut stream,
                "200 OK",
                &[("Content-Type", "application/xml".into())],
                xml.as_bytes(),
            )
            .await;
            return;
        }

        if method == "POST" && raw_query.contains("delete") {
            let body_str = String::from_utf8_lossy(&body);
            let xml = {
                let mut objects = state.objects.lock().expect("objects");
                let mut deletes = state.deletes.lock().expect("deletes");
                let mut deleted_xml = String::new();
                let mut rest = body_str.as_ref();
                while let Some(start) = rest.find("<Key>") {
                    let after = &rest[start + 5..];
                    if let Some(end) = after.find("</Key>") {
                        let deleted_key = &after[..end];
                        deletes.push(deleted_key.to_string());
                        objects.remove(deleted_key);
                        deleted_xml
                            .push_str(&format!("<Deleted><Key>{deleted_key}</Key></Deleted>"));
                        rest = &after[end + 6..];
                    } else {
                        break;
                    }
                }
                format!(
                    "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{deleted_xml}</DeleteResult>"
                )
            };
            write_http_response(
                &mut stream,
                "200 OK",
                &[("Content-Type", "application/xml".into())],
                xml.as_bytes(),
            )
            .await;
            return;
        }

        if method == "DELETE" {
            state.deletes.lock().expect("deletes").push(key.clone());
            state.objects.lock().expect("objects").remove(&key);
            write_http_response(&mut stream, "204 No Content", &[], b"").await;
            return;
        }

        if method == "PUT" {
            *state
                .puts
                .lock()
                .expect("puts")
                .entry(key.clone())
                .or_default() += 1;
            let if_none_match = headers.get("if-none-match").map(String::as_str);
            let conflict = {
                let mut objects = state.objects.lock().expect("objects");
                if if_none_match == Some("*") && objects.contains_key(&key) {
                    true
                } else {
                    objects.insert(key.clone(), body.clone());
                    false
                }
            };
            if conflict {
                let err_xml = b"<Error><Code>PreconditionFailed</Code>\
                                <Message>At least one pre-condition you specified did not hold</Message></Error>";
                write_http_response(
                    &mut stream,
                    "412 Precondition Failed",
                    &[("Content-Type", "application/xml".into())],
                    err_xml,
                )
                .await;
                return;
            }
            if key.ends_with("metadata/v3.metadata.json")
                && !state.fault_injected.swap(true, Ordering::SeqCst)
            {
                let err_xml = b"<Error><Code>SlowDown</Code>\
                                <Message>Please reduce your request rate.</Message></Error>";
                write_http_response(
                    &mut stream,
                    "503 Service Unavailable",
                    &[("Content-Type", "application/xml".into())],
                    err_xml,
                )
                .await;
                return;
            }
            let etag = format!("\"etag-{}\"", body.len());
            write_http_response(&mut stream, "200 OK", &[("ETag", etag)], b"").await;
            return;
        }

        if method == "GET" || method == "HEAD" {
            if method == "GET" {
                *state
                    .gets
                    .lock()
                    .expect("gets")
                    .entry(key.clone())
                    .or_default() += 1;
            }
            let stored = state.objects.lock().expect("objects").get(&key).cloned();
            let Some(data) = stored else {
                write_http_response(
                    &mut stream,
                    "404 Not Found",
                    &[("Content-Type", "application/xml".into())],
                    b"<Error><Code>NoSuchKey</Code></Error>",
                )
                .await;
                return;
            };
            let etag = format!("\"etag-{}\"", data.len());
            if let Some(range_hdr) = headers.get("range").and_then(|v| v.strip_prefix("bytes="))
                && let Some((start_s, end_s)) = range_hdr.split_once('-')
                && let (Ok(start), Ok(end)) = (start_s.parse::<usize>(), end_s.parse::<usize>())
                && start <= end
                && end < data.len()
            {
                let slice = &data[start..=end];
                let content_range = format!("bytes {start}-{end}/{}", data.len());
                write_http_response(
                    &mut stream,
                    "206 Partial Content",
                    &[
                        ("ETag", etag),
                        ("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT".into()),
                        ("Content-Range", content_range),
                    ],
                    if method == "HEAD" { b"" } else { slice },
                )
                .await;
                return;
            }
            write_http_response(
                &mut stream,
                "200 OK",
                &[
                    ("ETag", etag),
                    ("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT".into()),
                ],
                if method == "HEAD" { b"" } else { &data },
            )
            .await;
            return;
        }

        write_http_response(&mut stream, "405 Method Not Allowed", &[], b"").await;
    }

    async fn start_mock_s3_server() -> MockHttpS3Server {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock S3 listener");
        let port = listener.local_addr().expect("local addr").port();
        let state = Arc::new(MockHttpS3State {
            objects: Mutex::new(HashMap::new()),
            puts: Mutex::new(HashMap::new()),
            gets: Mutex::new(HashMap::new()),
            deletes: Mutex::new(Vec::new()),
            fault_injected: AtomicBool::new(false),
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_state = Arc::clone(&accept_state);
                tokio::spawn(handle_mock_s3_connection(stream, conn_state));
            }
        });
        MockHttpS3Server { state, port, task }
    }

    #[tokio::test]
    async fn s3_http_503_after_put_then_412_succeeds_without_deleting_snapshot_files() {
        use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
        use object_store::{BackoffConfig, RetryConfig};

        let server = start_mock_s3_server().await;
        let s3 = Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(format!("http://127.0.0.1:{}", server.port))
                .with_bucket_name("test-bucket")
                .with_region("us-east-1")
                .with_allow_http(true)
                .with_skip_signature(true)
                .with_virtual_hosted_style_request(false)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_retry(RetryConfig {
                    backoff: BackoffConfig {
                        init_backoff: std::time::Duration::from_millis(1),
                        max_backoff: std::time::Duration::from_millis(5),
                        base: 2.0,
                    },
                    max_retries: 3,
                    retry_timeout: std::time::Duration::from_secs(10),
                })
                .build()
                .expect("build AmazonS3 store"),
        );
        let s3_store: Arc<dyn ObjectStore> = s3;
        let table_url = Url::parse("s3://test-bucket/warehouse/issue2735/").expect("table URL");
        let store_ctx = StoreContext::new(s3_store.clone(), &table_url).expect("store context");

        let iceberg_schema = IcebergSchema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        crate::operations::bootstrap::bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            iceberg_schema,
            PartitionSpec::unpartitioned_spec(),
            &[("format-version".to_string(), "2".to_string())],
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("bootstrap v1 over mock S3");

        let context = SessionContext::new();
        context
            .runtime_env()
            .register_object_store(&table_url, s3_store.clone());

        let file1 =
            write_test_parquet_file(&store_ctx, &table_url, "data/file1.parquet", vec![10]).await;
        make_fast_append_exec(&table_url, file1, Some(None))
            .execute(0, context.task_ctx())
            .expect("v2 commit stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("v2 commit over mock S3");
        let v2_bytes =
            load_metadata_file_bytes(&s3_store, &format!("{table_url}metadata/v2.metadata.json"))
                .await
                .expect("v2 bytes");
        let snap1 = TableMetadata::from_json(&v2_bytes)
            .expect("v2 meta")
            .current_snapshot()
            .expect("v2 snap")
            .snapshot_id();

        let file2 =
            write_test_parquet_file(&store_ctx, &table_url, "data/file2.parquet", vec![20]).await;
        let batches = make_fast_append_exec(&table_url, file2, Some(Some(snap1)))
            .execute(0, context.task_ctx())
            .expect("v3 commit stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("503 after v3 PUT -> 412 retry -> GET verification must succeed");
        assert_eq!(batches[0].num_rows(), 1);
        assert!(server.state.fault_injected.load(Ordering::SeqCst));
        assert_eq!(
            server
                .state
                .puts
                .lock()
                .expect("puts")
                .get("warehouse/issue2735/metadata/v3.metadata.json")
                .copied(),
            Some(2),
            "object_store must retry v3 PUT once after 503 and hit 412"
        );
        assert!(
            server
                .state
                .gets
                .lock()
                .expect("gets")
                .get("warehouse/issue2735/metadata/v3.metadata.json")
                .copied()
                .unwrap_or(0)
                >= 1,
            "MetadataFileCommit must read back v3 after 412 AlreadyExists"
        );
        assert!(
            server.state.deletes.lock().expect("deletes").is_empty(),
            "zero S3 DELETE requests may be issued"
        );

        let latest = crate::table::find_latest_metadata_file(&s3_store, &table_url)
            .await
            .expect("latest metadata over S3");
        assert!(latest.ends_with("metadata/v3.metadata.json"));
        let v3_bytes = load_metadata_file_bytes(&s3_store, &latest)
            .await
            .expect("load v3 over S3");
        let v3_meta = TableMetadata::from_json(&v3_bytes).expect("parse v3");
        let live =
            crate::table::files::collect_live_entries(&store_ctx, &v3_meta, 1, |e| Ok(Some(e)))
                .await
                .expect("read live entries over S3 after v3 recovery");
        let mut live_paths = live
            .into_iter()
            .map(|e| e.data_file.file_path)
            .collect::<Vec<_>>();
        live_paths.sort();
        assert_eq!(
            live_paths,
            vec![
                format!("{table_url}data/file1.parquet"),
                format!("{table_url}data/file2.parquet"),
            ]
        );
    }
}
