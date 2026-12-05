// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DataFusionError, Result, not_impl_err, plan_err};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use datafusion_expr::expr::Sort;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, Extension, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common_datafusion::catalog::delta::{
    DELTA_UNITY_TABLE_ID_KEY, DELTA_UNITY_TABLE_ID_LEGACY_KEY, DeltaCatalogManaged,
    DeltaCreatedVersion, DeltaMetadataInfo, DeltaProtocolInfo, unity_table_id_value,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CatalogTableColumnIdentity, CommitAuthority, ExistingCatalogSchema,
    LakehouseExecutionContext, LakehouseOperation, ReplacementAuthority, TableReplacement,
};
use sail_common_datafusion::column_features::{
    ColumnFeatureKey, ColumnFeatures, SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    BucketBy, CATALOG_TABLE_OPTION, DataSource, DeltaCheckConstraintExpr, DeltaConstraintViolation,
    LakeSnapshotPins, OptionLayer, PhysicalSinkMode, SinkInfo, SinkMode, SourceInfo,
    create_sort_order, find_path_in_options,
};
use sail_common_datafusion::lakesource::{
    LakeSource, LakeSourceAlterTableOperation, LakeSourceCreateTableColumn,
    LakeSourceCreateTableInfo, LakeSourceCreateTableResult, LakeSourceMetadata, RowLevelOperation,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::streaming::event::schema::is_flow_event_schema;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::with_variant_extension_if_marked_storage;
use sail_data_source::options::ResolveOptions;
use sail_data_source::resolve_table_url;
use sail_logical_plan::check_constraints::apply_delta_check_constraint_filter;
use url::Url;

use crate::catalog_managed::{metadata_with_catalog_managed, protocol_with_catalog_managed};
use crate::datasource::actions::adds_to_remove_actions;
use crate::delta_log::{
    HeaderLoadMode, StorageConfig, get_actions, has_contiguous_commit_entries_after,
    in_commit_timestamp_from_actions,
};
use crate::options::r#gen::{DeltaReadOptions, DeltaWriteOptions};
use crate::options::session_replace_where_constraint_check;
use crate::physical_plan::DeltaTableReplacement;
use crate::physical_plan::planner::{DeltaPhysicalPlanner, DeltaPlannerConfig, PlannerContext};
use crate::schema::manager::{canonicalize_partition_columns, is_check_constraint_property};
use crate::schema::type_widening::alter_column_type as alter_delta_column_type;
use crate::schema::{
    ColumnMappingBase, add_type_widening_metadata, assign_column_mapping, collect_type_changes,
    column_mapping_mode, compute_max_column_id, evolve_schema, format_type_change_path,
    inject_default_expressions, inject_generation_expressions, inject_identity_columns,
    is_supported_type_change_for_write, metadata_for_create_with_struct_type,
    normalize_delta_schema, protocol_can_write_type_widening, protocol_for_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    Action, ColumnMappingMode, ColumnMetadataKey, CommitAction, DataType as DeltaDataType,
    DeltaOperation, Metadata, MetadataValue, Protocol, SaveMode, StructField, StructType,
    TableFeature, TableProperties, canonicalize_and_validate_table_properties,
    route_table_property_key,
};
use crate::table::{
    DeltaPinKey, DeltaSnapshot, PinnedSnapshotReload, catalog_managed_commit_context,
    create_delta_table_with_object_store, create_logstore_with_object_store,
    infer_delta_logical_metadata, infer_delta_logical_schema, open_catalog_table,
    open_catalog_table_authoritative, open_table_error,
    open_table_with_object_store_and_table_config, pinned_version_unavailable_error,
    reload_pinned_snapshot,
};
use crate::transaction::{CommitBuilder, CommitProperties};
use crate::{DeltaTableError, create_delta_source};

/// Delta Lake implementation of [`LakeSource`].
#[derive(Debug)]
pub struct DeltaLakeSource;

#[async_trait]
impl DataSource for DeltaLakeSource {
    fn name(&self) -> &str {
        "delta"
    }

    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        Some(self)
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints: _,
            partition_by: _,
            bucket_by: _,
            sort_order: _,
            options,
            read_case_sensitive: _,
            snapshot_pins,
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        create_delta_source(
            ctx,
            table_url,
            schema,
            options,
            lakehouse_table,
            snapshot_pins.as_deref(),
        )
        .await
    }

    async fn infer_schema(&self, ctx: &dyn Session, info: SourceInfo) -> Result<SchemaRef> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints: _,
            partition_by: _,
            bucket_by: _,
            sort_order: _,
            options,
            read_case_sensitive: _,
            snapshot_pins,
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        infer_delta_logical_schema(
            ctx,
            table_url,
            schema,
            options,
            lakehouse_table,
            snapshot_pins.as_deref(),
        )
        .await
    }

    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        let path = match find_path_in_options(&info.options) {
            Some(path) => path,
            None => match &info.mode {
                SinkMode::ReplaceTable(replacement) => replacement.location.clone(),
                SinkMode::CreateStagedTable { info: create, .. } => create.path.clone(),
                _ => return plan_err!("missing path in Delta table options"),
            },
        };
        let SinkInfo {
            input,
            identity_columns_to_track,
            sql_insert,
            replace_table,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            options,
            mut lakehouse_table,
            snapshot_pins,
        } = info;
        if let SinkMode::ReplaceTable(ref replacement) = mode
            && !matches!(
                replacement.authority,
                ReplacementAuthority::DeltaInPlaceReplace { .. }
            )
        {
            return plan_err!(
                "staged table replacement requires a Delta in-place replacement authority"
            );
        }
        if let SinkMode::CreateStagedTable {
            info: ref create, ..
        } = mode
            && let Some(ref mut context) = lakehouse_table
            && context.table_identity.table_id.is_none()
        {
            context.table_identity.table_id = create.staging_table_id.clone();
        }
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Delta format");
        }
        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for Delta format");
        }
        // Capture the session setting in the incoming plan, before the writer adds
        // retained old rows or CDF branches. Workers only execute the assertion.
        let input = match &mode {
            SinkMode::OverwriteIf { condition }
                if session_replace_where_constraint_check(ctx.config())? =>
            {
                apply_delta_check_constraint_filter(
                    input,
                    &replace_where_constraints(condition),
                    None,
                )?
            }
            _ => input,
        };
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(DeltaWriteNode::new(
                Arc::new(input),
                DeltaWriteNodeOptions {
                    identity_columns_to_track,
                    output: if sql_insert {
                        CommandOutput::Empty
                    } else {
                        CommandOutput::Count
                    },
                    path,
                    mode,
                    replace_table,
                    partition_by,
                    bucket_by,
                    sort_order,
                    options,
                    lakehouse_table,
                    snapshot_pins,
                },
            )),
        }))
    }
}

fn replace_where_constraints(condition: &ExprWithSource) -> Vec<DeltaCheckConstraintExpr> {
    // Delta's extractConstraints ignores constant-only top-level conjuncts, not
    // constants nested within column-bearing expressions (such as OR).
    split_conjunction(&condition.expr)
        .into_iter()
        .filter(|expr| expr.any_column_refs())
        .map(|expr| DeltaCheckConstraintExpr {
            name: "replaceWhere".to_string(),
            expression: condition
                .source
                .clone()
                .unwrap_or_else(|| condition.expr.to_string()),
            expr: expr.clone(),
            violation: DeltaConstraintViolation::ReplaceWhere,
        })
        .collect()
}

#[async_trait]
impl LakeSource for DeltaLakeSource {
    fn selects_table_version(&self, options: &[(String, String)]) -> bool {
        let Ok(resolved) = DeltaReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }]) else {
            return false;
        };
        resolved.version_as_of.is_some()
            || resolved.timestamp_as_of.is_some()
            || (resolved.read_change_feed
                && (resolved.ending_version.is_some() || resolved.ending_timestamp.is_some()))
    }

    fn pins_snapshot(&self, options: &[(String, String)]) -> bool {
        let Ok(resolved) = DeltaReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }]) else {
            return false;
        };
        resolved.version_as_of.is_none()
            && resolved.timestamp_as_of.is_none()
            && !resolved.read_change_feed
    }

    async fn prepare_shallow_clone(
        &self,
        ctx: &datafusion::execution::TaskContext,
        source: futures::future::BoxFuture<'_, Result<String>>,
        destination: &str,
        mode: sail_common::spec::CreateTableMode,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceClone> {
        crate::clone::prepare(ctx, source, destination, mode).await
    }

    fn procedure_provider(
        self: Arc<Self>,
    ) -> Option<Arc<dyn sail_common_datafusion::lakeprocedure::LakeProcedureProvider>> {
        Some(self)
    }

    async fn table_properties(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Vec<(String, String)>> {
        let table_url = Self::parse_table_url(ctx, info.paths).await?;
        let storage_options: Vec<_> = info
            .options
            .iter()
            .filter_map(|layer| match layer {
                OptionLayer::TablePropertyList { items } => Some(items),
                _ => None,
            })
            .flatten()
            .filter(|(key, _)| {
                key.strip_prefix("option.")
                    .is_some_and(|key| !key.to_ascii_lowercase().starts_with("fs."))
            })
            .cloned()
            .collect();
        let options = DeltaReadOptions::resolve(ctx, info.options)?;
        let mut properties =
            crate::table::delta_table_properties(ctx, table_url, options, info.lakehouse_table)
                .await?;
        properties.extend(storage_options);
        Ok(properties)
    }

    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints: _,
            partition_by: _,
            bucket_by: _,
            sort_order: _,
            options,
            read_case_sensitive: _,
            snapshot_pins,
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        infer_delta_logical_metadata(
            ctx,
            table_url,
            schema,
            options,
            lakehouse_table,
            snapshot_pins.as_deref(),
        )
        .await
    }

    async fn replace_empty_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        replacement: TableReplacement,
    ) -> Result<()> {
        let ReplacementAuthority::DeltaInPlaceReplace {
            execution,
            existing_catalog_schema,
            ..
        } = replacement.authority
        else {
            return plan_err!(
                "empty Delta table replacement requires a Delta in-place replacement authority"
            );
        };
        let mut comment = None;
        let mut properties = Vec::with_capacity(replacement.property_updates.len());
        for (key, value) in replacement.property_updates {
            if key.eq_ignore_ascii_case("comment") {
                comment = Some(value);
            } else {
                properties.push((key, value));
            }
        }
        let columns = replacement
            .columns
            .into_iter()
            .map(|(name, data_type, nullable, metadata)| {
                let mut field = Field::new(&name, data_type.clone(), nullable);
                if !metadata.is_empty() {
                    field = field.with_metadata(
                        metadata
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect::<HashMap<_, _>>(),
                    );
                }
                let features = ColumnFeatures::from_field(&field);
                let comment = metadata
                    .get("comment")
                    .or_else(|| metadata.get("doc"))
                    .cloned();
                LakeSourceCreateTableColumn {
                    metadata,
                    name,
                    data_type,
                    nullable,
                    comment,
                    default: features.current_default(),
                    generated_always_as: features.generation_expression(),
                    identity: features.identity(),
                }
            })
            .collect();
        let info = LakeSourceCreateTableInfo {
            path: replacement.location,
            columns,
            comment,
            partition_by: replacement.partition_by,
            properties,
            replace: true,
            lakehouse_table: Some(execution),
            staging_table_id: None,
            required_protocol: None,
        };
        self.create_table_metadata_inner(
            ctx.runtime_env(),
            ctx.session_config(),
            info,
            existing_catalog_schema.as_ref(),
        )
        .await?;
        Ok(())
    }

    async fn create_table_metadata(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        config: &SessionConfig,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        self.create_table_metadata_inner(runtime_env, config, info, None)
            .await
    }

    async fn plan_row_level_operation(
        &self,
        _ctx: &dyn Session,
        operation: RowLevelOperation,
    ) -> Result<LogicalPlan> {
        match operation {
            RowLevelOperation::Truncate {
                target_plan,
                target,
            } => {
                let mode = sail_common_datafusion::datasource::RowLevelWriteMode::CopyOnWrite;
                Ok(LogicalPlan::Extension(datafusion_expr::Extension {
                    node: Arc::new(
                        sail_logical_plan::row_level::RowLevelWriteNode::new_truncate(
                            target_plan,
                            mode,
                            *target,
                        )?,
                    ),
                }))
            }
            RowLevelOperation::Delete(info) => crate::logical::delete::expand_delete_node(*info),
            RowLevelOperation::Update(info) => crate::logical::update::expand_update_node(*info),
            RowLevelOperation::Merge(info) => crate::logical::merge::expand_merge_node(*info),
        }
    }

    async fn alter_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        operation: LakeSourceAlterTableOperation,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
        reject_catalog_managed_delta_alter(lakehouse_table.as_ref(), &operation)?;
        let catalog_updated = match operation {
            LakeSourceAlterTableOperation::AlterSnapshotReference { .. } => {
                not_impl_err!("Snapshot references require an Iceberg table")
            }
            LakeSourceAlterTableOperation::AlterIdentifierFields { .. } => {
                not_impl_err!("Identifier fields require an Iceberg table")
            }
            LakeSourceAlterTableOperation::AlterPartitionSpec { .. }
            | LakeSourceAlterTableOperation::SetPartitioning { .. } => {
                return not_impl_err!("Partition spec evolution requires an Iceberg table");
            }
            LakeSourceAlterTableOperation::SetWriteOrder { .. } => {
                return not_impl_err!("WRITE ORDERED BY requires an Iceberg table");
            }
            LakeSourceAlterTableOperation::SetLocation { location } => {
                return crate::ddl::set_location(ctx, path, lakehouse_table.as_ref(), &location)
                    .await;
            }
            LakeSourceAlterTableOperation::ReplaceColumns {
                schema,
                case_sensitive,
            } => {
                return crate::ddl::replace_columns(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &schema,
                    case_sensitive,
                )
                .await;
            }
            LakeSourceAlterTableOperation::AlterColumns {
                changes,
                case_sensitive,
            } => {
                return crate::ddl::alter_columns(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &changes,
                    case_sensitive,
                )
                .await;
            }
            LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
                self.alter_table_properties(ctx, path, lakehouse_table.as_ref(), changes, if_exists)
                    .await
            }
            LakeSourceAlterTableOperation::AlterColumnType {
                column_path,
                data_type,
                ..
            } => {
                self.alter_table_column_type(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    column_path,
                    data_type,
                )
                .await
            }
            LakeSourceAlterTableOperation::AlterColumnDefault {
                column_path,
                default,
            } => {
                self.alter_table_column_default(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    column_path,
                    default,
                )
                .await
            }
            LakeSourceAlterTableOperation::DropCheckConstraint { name, if_exists } => {
                crate::ddl::drop_check_constraint(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    name,
                    if_exists,
                )
                .await
            }
            LakeSourceAlterTableOperation::AddCheckConstraint { name, expression } => {
                let commit_properties =
                    CommitProperties::from_session_config(ctx.session_config())?;
                self.add_check_constraint(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &name,
                    &expression,
                    commit_properties,
                )
                .await
                .map(|()| false)
            }
        }?;
        Ok(
            sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                catalog_updated,
                ..Default::default()
            },
        )
    }
}

fn reject_catalog_managed_delta_alter(
    lakehouse_table: Option<&LakehouseExecutionContext>,
    operation: &LakeSourceAlterTableOperation,
) -> Result<()> {
    let Some(context) = lakehouse_table else {
        return Ok(());
    };
    // Only reject early when the catalog has confirmed the table is catalog-managed.
    // Non-catalog-managed UC tables (`No`) proceed directly to `_delta_log`, and
    // `Undetermined` tables check `snapshot.protocol().is_catalog_managed()` once opened.
    if context.commit == CommitAuthority::DeltaRatifiedCommit
        && context
            .delta
            .as_ref()
            .is_some_and(|state| state.catalog_managed == DeltaCatalogManaged::Yes)
        && matches!(
            operation,
            LakeSourceAlterTableOperation::AddCheckConstraint { .. }
        )
    {
        return not_impl_err!(
            "{} is not yet supported for catalog-managed Delta tables",
            delta_alter_operation_name(operation)
        );
    }
    Ok(())
}

fn delta_alter_operation_name(operation: &LakeSourceAlterTableOperation) -> &'static str {
    match operation {
        LakeSourceAlterTableOperation::AlterSnapshotReference { .. } => {
            "ALTER TABLE SNAPSHOT REFERENCE"
        }
        LakeSourceAlterTableOperation::AlterIdentifierFields { .. } => {
            "ALTER TABLE IDENTIFIER FIELDS"
        }
        LakeSourceAlterTableOperation::AlterPartitionSpec { .. }
        | LakeSourceAlterTableOperation::SetPartitioning { .. } => "ALTER TABLE PARTITION FIELD",
        LakeSourceAlterTableOperation::SetWriteOrder { .. } => "ALTER TABLE WRITE",
        LakeSourceAlterTableOperation::SetLocation { .. } => "ALTER TABLE SET LOCATION",
        LakeSourceAlterTableOperation::ReplaceColumns { .. } => "ALTER TABLE REPLACE COLUMNS",
        LakeSourceAlterTableOperation::AlterColumns { .. } => "ALTER TABLE COLUMNS",
        LakeSourceAlterTableOperation::SetTableProperties { .. } => {
            "ALTER TABLE SET/UNSET TBLPROPERTIES"
        }
        LakeSourceAlterTableOperation::AlterColumnType { .. } => "ALTER TABLE ALTER COLUMN TYPE",
        LakeSourceAlterTableOperation::AlterColumnDefault { .. } => {
            "ALTER TABLE ALTER COLUMN DEFAULT"
        }
        LakeSourceAlterTableOperation::AddCheckConstraint { .. } => "ALTER TABLE ADD CONSTRAINT",
        LakeSourceAlterTableOperation::DropCheckConstraint { .. } => "ALTER TABLE DROP CONSTRAINT",
    }
}

#[derive(Clone, Educe)]
#[educe(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct DeltaWriteNodeOptions {
    pub identity_columns_to_track: Vec<String>,
    pub output: CommandOutput,
    pub path: String,
    pub mode: SinkMode,
    pub replace_table: bool,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    #[educe(PartialEq(ignore), Hash(ignore), PartialOrd(ignore))]
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    #[educe(Debug(ignore), PartialEq(ignore), Hash(ignore), PartialOrd(ignore))]
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash, PartialOrd)]
pub struct DeltaWriteNode {
    input: Arc<LogicalPlan>,
    options: DeltaWriteNodeOptions,
    #[educe(PartialOrd(ignore))]
    schema: datafusion_common::DFSchemaRef,
}

impl DeltaWriteNode {
    pub fn new(input: Arc<LogicalPlan>, options: DeltaWriteNodeOptions) -> Self {
        Self {
            input,
            schema: options.output.df_schema(),
            options,
        }
    }

    pub fn options(&self) -> &DeltaWriteNodeOptions {
        &self.options
    }
}

impl UserDefinedLogicalNodeCore for DeltaWriteNode {
    fn name(&self) -> &str {
        "DeltaWrite"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &datafusion_common::DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DeltaWrite: options={:?}", self.options)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Ok(Self {
            input: Arc::new(inputs.one()?),
            options: self.options.clone(),
            schema: self.schema.clone(),
        })
    }
}

fn run_write_node_access_cleanups(options: &DeltaWriteNodeOptions) {
    if let Some(cleanup) = options
        .lakehouse_table
        .as_ref()
        .and_then(|execution| execution.access_cleanup.as_ref())
    {
        cleanup.run_now();
    }
    match &options.mode {
        SinkMode::ReplaceTable(replacement) => {
            if let Some(cleanup) = replacement
                .authority
                .execution()
                .and_then(|execution| execution.access_cleanup.as_ref())
            {
                cleanup.run_now();
            }
        }
        SinkMode::CreateStagedTable { info, .. } => {
            if let Some(cleanup) = info
                .lakehouse_table
                .as_ref()
                .and_then(|execution| execution.access_cleanup.as_ref())
            {
                cleanup.run_now();
            }
        }
        _ => {}
    }
}

pub(crate) async fn plan_delta_write(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &DeltaWriteNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let result = plan_delta_write_inner(ctx, logical_input, physical_input, node).await;
    if result.is_err() {
        run_write_node_access_cleanups(node.options());
    }
    result
}

async fn plan_delta_write_inner(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &DeltaWriteNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let DeltaWriteNodeOptions {
        identity_columns_to_track,
        output,
        path,
        mode,
        replace_table,
        partition_by,
        bucket_by: _,
        sort_order,
        options,
        mut lakehouse_table,
        snapshot_pins,
    } = node.options().clone();

    if is_flow_event_schema(logical_input.schema().as_arrow()) {
        return not_impl_err!("writing streaming data to Delta table");
    }

    let mut replace_table_metadata = false;
    let mut in_place_replace = false;
    let mut existing_catalog_schema: Option<ExistingCatalogSchema> = None;
    let mut create_table: Option<Box<LakeSourceCreateTableInfo>> = None;
    let mut mode = match mode {
        SinkMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
        SinkMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        SinkMode::Append => PhysicalSinkMode::Append,
        SinkMode::Overwrite => PhysicalSinkMode::Overwrite,
        SinkMode::OverwriteIf { condition } => {
            let source = condition.source.clone();
            PhysicalSinkMode::OverwriteIf {
                condition: Some(condition),
                source,
            }
        }
        SinkMode::OverwritePartitions => PhysicalSinkMode::OverwritePartitions,
        SinkMode::ReplaceTable(replacement) => match replacement.authority {
            ReplacementAuthority::DeltaInPlaceReplace {
                replace_metadata,
                execution,
                existing_catalog_schema: fallback_schema,
            } => {
                in_place_replace = true;
                replace_table_metadata = replace_metadata;
                lakehouse_table = Some(execution);
                existing_catalog_schema = fallback_schema;
                PhysicalSinkMode::Overwrite
            }
            _ => {
                return plan_err!(
                    "staged table replacement requires a Delta in-place replacement authority"
                );
            }
        },
        SinkMode::CreateStagedTable {
            info,
            ignore_if_exists,
        } => {
            if let Some(ref mut context) = lakehouse_table
                && context.table_identity.table_id.is_none()
            {
                context.table_identity.table_id = info.staging_table_id.clone();
            }
            create_table = Some(info);
            if ignore_if_exists {
                PhysicalSinkMode::IgnoreIfExists
            } else {
                PhysicalSinkMode::ErrorIfExists
            }
        }
    };
    let physical_sort = create_sort_order(ctx, sort_order, logical_input.schema())?;
    let requested_partition_columns = partition_by
        .into_iter()
        .map(|field| field.column)
        .collect::<Vec<_>>();

    let table_url = DeltaLakeSource::parse_table_url(ctx, vec![path]).await?;
    let (options, table_properties) = split_delta_write_options_and_table_properties(options)?;
    let mut delta_options = DeltaWriteOptions::resolve(ctx, options)?;
    let is_replace_table = replace_table_metadata || replace_table;
    match delta_options
        .partition_overwrite_mode
        .to_ascii_lowercase()
        .as_str()
    {
        "static" => {}
        "dynamic" if matches!(mode, PhysicalSinkMode::Overwrite) && !is_replace_table => {
            mode = PhysicalSinkMode::OverwritePartitions
        }
        "dynamic" => {}
        other => return plan_err!("Invalid partitionOverwriteMode: {other}"),
    }
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(&table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let initial_catalog_managed = catalog_managed_commit_context(lakehouse_table.as_ref())
        .is_some_and(|context| {
            context.table_identity.table_id.is_some()
                && !matches!(
                    context.operation,
                    LakehouseOperation::Create | LakehouseOperation::Register
                )
        });
    // A committing write that reads its own table writes on the snapshot that the statement read,
    // as one Delta transaction does, so that it removes the files that it read and commits on the
    // version that it read. Reads that travel in time do not record their snapshots.
    // Non-committing existence-check modes (`ErrorIfExists`, `IgnoreIfExists`) never commit
    // against an existing table, so they inspect the current target directly.
    let commits_existing_table = matches!(
        mode,
        PhysicalSinkMode::Append
            | PhysicalSinkMode::Overwrite
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions
    );
    let pinned = if commits_existing_table {
        match snapshot_pins.as_deref() {
            Some(pins) => {
                let pin_key = DeltaPinKey {
                    table_url: table_url.clone(),
                    catalog_managed: initial_catalog_managed,
                };
                pins.get::<DeltaPinKey, DeltaSnapshot>(&pin_key)?
            }
            None => None,
        }
    } else {
        None
    };
    // A committing write that reads its own target table at the current snapshot (whether
    // through the same catalog-managed mode or by path) is not a blind append. Time-travel
    // and change-feed reads do not record snapshot pins, matching Delta Spark's
    // `PrepareDeltaScan` behavior.
    let reads_target_table = pinned.is_some()
        || (commits_existing_table
            && match snapshot_pins.as_deref() {
                Some(pins) => pins
                    .get::<DeltaPinKey, DeltaSnapshot>(&DeltaPinKey {
                        table_url: table_url.clone(),
                        catalog_managed: !initial_catalog_managed,
                    })?
                    .is_some(),
                None => false,
            });

    // Only refresh catalog commits when the statement did NOT read its own target table
    // (`pinned.is_none()`). Refreshing when `pinned.is_some()` would advance the write
    // base past the read snapshot and silently lose concurrent commits on self-overwrites.
    let lakehouse_table = match lakehouse_table {
        Some(context)
            if pinned.is_none()
                && matches!(
                    mode,
                    PhysicalSinkMode::Overwrite
                        | PhysicalSinkMode::OverwriteIf { .. }
                        | PhysicalSinkMode::OverwritePartitions
                )
                && context.table_identity.table_id.is_some()
                && !matches!(
                    context.operation,
                    LakehouseOperation::Create | LakehouseOperation::Register
                ) =>
        {
            Some(crate::table::refresh_catalog_managed_commits(&ctx, context).await?)
        }
        context => context,
    };
    let lakehouse_planning_context = catalog_managed_commit_context(lakehouse_table.as_ref())
        .filter(|context| {
            context.table_identity.table_id.is_some()
                && !matches!(
                    context.operation,
                    LakehouseOperation::Create | LakehouseOperation::Register
                )
        });

    let table_snapshot = match pinned {
        Some(pinned) => Some(
            open_delta_write_base_snapshot(
                ctx,
                table_url.clone(),
                object_store,
                lakehouse_planning_context,
                pinned,
                &mode,
                delta_options.txn_app_id.as_deref(),
                delta_options.txn_version,
            )
            .await?,
        ),
        None => {
            let require_transactions = delta_options.txn_app_id.is_some();
            let header_mode = if require_transactions {
                HeaderLoadMode::AuthoritativeLogOnly
            } else {
                HeaderLoadMode::AllowChecksumFastPath
            };
            match open_delta_write_planning_snapshot(
                ctx,
                table_url.clone(),
                object_store,
                lakehouse_planning_context,
                require_transactions,
                header_mode,
            )
            .await
            {
                Ok(snapshot) => Some(snapshot),
                Err(DeltaTableError::InvalidTableLocation(_))
                | Err(DeltaTableError::FileNotFound(_)) => None,
                Err(err) => return Err(open_table_error(err)),
            }
        }
    };
    let table_exists = table_snapshot.is_some();
    let snapshot_is_catalog_managed = table_snapshot
        .as_ref()
        .is_some_and(|snapshot| snapshot.protocol().is_catalog_managed());
    let catalog_managed_write = lakehouse_planning_context.is_some() && snapshot_is_catalog_managed;
    if let (Some(snapshot), Some(app_id), Some(version)) = (
        &table_snapshot,
        &delta_options.txn_app_id,
        delta_options.txn_version,
    ) && snapshot
        .transaction_version(app_id)?
        .is_some_and(|recorded| recorded >= version)
    {
        return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
            output.schema(),
        )));
    }
    let table_properties = table_properties.into_iter().collect::<HashMap<_, _>>();
    // New table declarations retain Sail's option aliases; an existing table's custom
    // properties must not be reinterpreted when planning subsequent writes.
    let metadata_configuration = if table_exists {
        resolve_delta_metadata_configuration(&table_properties)
    } else {
        canonicalize_and_validate_table_properties(&table_properties)
    }
    .map_err(|e| DataFusionError::External(Box::new(e)))?;

    if !table_exists {
        validate_delta_retention_properties(ctx.config(), &metadata_configuration)?;
    }
    // The first commit of the write creates the table that the catalog staged, with the
    // protocol and the metadata of the table definition.
    let create_actions = match create_table.as_deref() {
        Some(_) if table_exists => {
            return plan_err!(
                "Delta table already exists at the location that the catalog staged: {table_url}"
            );
        }
        Some(table) => Some(staged_table_protocol_and_metadata(ctx.config(), table)?),
        None => None,
    };
    let metadata_configuration = match &create_actions {
        Some((_, metadata)) => metadata.configuration().clone(),
        None => metadata_configuration,
    };

    match mode {
        PhysicalSinkMode::ErrorIfExists if table_exists => {
            return plan_err!("Delta table already exists at path: {table_url}");
        }
        PhysicalSinkMode::IgnoreIfExists if table_exists => {
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                output.schema(),
            )));
        }
        _ => {}
    }
    // The table is rejected here, before the write produces any data file.
    if let Some(snapshot) = &table_snapshot {
        crate::transaction::PROTOCOL
            .can_write_to_protocol(snapshot.protocol())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    }

    // A statement that replaces an existing Unity Delta table (`REPLACE TABLE`, or
    // `createOrReplace` of a DataFrame) gives the table the definition of the statement in
    // the commit that overwrites the data, as Delta Spark does: the properties and the
    // comment of the statement (and, for catalog-managed tables, the schema and the
    // partitioning of the query). The statement replaces the table as a whole, so it never
    // overwrites partitions dynamically.
    let replaces_table = replace_table_metadata
        && table_exists
        && matches!(
            mode,
            PhysicalSinkMode::Overwrite | PhysicalSinkMode::OverwritePartitions
        );
    if replaces_table {
        mode = PhysicalSinkMode::Overwrite;
        if catalog_managed_write {
            delta_options.overwrite_schema = true;
        }
    }

    let partition_by = if requested_partition_columns.is_empty() {
        requested_partition_columns
    } else {
        let normalized_write_schema = normalize_delta_schema(&physical_input.schema());
        let delta_write_schema = StructType::try_from(normalized_write_schema.as_ref())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        canonicalize_partition_columns(&delta_write_schema, requested_partition_columns)
            .map_err(|error| DataFusionError::External(Box::new(error)))?
    };

    let existing_partition_columns = table_snapshot
        .as_ref()
        .map(|snapshot| snapshot.metadata().partition_columns().clone());

    if in_place_replace && let Some(lakehouse) = lakehouse_table.as_ref() {
        if let Some(snapshot) = &table_snapshot {
            if !snapshot_is_catalog_managed
                && (replace_table_metadata
                    || delta_options.overwrite_schema
                    || delta_options.merge_schema)
            {
                let merge_subset_only = delta_options.merge_schema
                    && !replace_table_metadata
                    && !delta_options.overwrite_schema;
                let effective_partitions = if partition_by.is_empty() && merge_subset_only {
                    snapshot.metadata().partition_columns().as_slice()
                } else {
                    partition_by.as_slice()
                };
                ensure_non_catalog_managed_replace_keeps_schema(
                    lakehouse,
                    NonCatalogManagedBaseline::Snapshot(snapshot),
                    &physical_input.schema(),
                    effective_partitions,
                    delta_options.overwrite_schema,
                    merge_subset_only,
                )?;
            }
        } else if let Some(catalog_schema) = existing_catalog_schema.as_ref() {
            ensure_non_catalog_managed_replace_keeps_schema(
                lakehouse,
                NonCatalogManagedBaseline::CatalogFallback(catalog_schema),
                &physical_input.schema(),
                partition_by.as_slice(),
                delta_options.overwrite_schema,
                false,
            )?;
        }
    }

    if existing_partition_columns
        .as_ref()
        .is_none_or(Vec::is_empty)
    {
        if matches!(mode, PhysicalSinkMode::OverwritePartitions) {
            mode = PhysicalSinkMode::Overwrite;
        }
    } else if delta_options
        .partition_overwrite_mode
        .eq_ignore_ascii_case("dynamic")
        && matches!(mode, PhysicalSinkMode::OverwriteIf { .. })
    {
        return plan_err!("Cannot combine dynamic partition overwrite with replaceWhere");
    }
    if matches!(mode, PhysicalSinkMode::OverwritePartitions) && delta_options.overwrite_schema {
        return plan_err!("Cannot use overwriteSchema with dynamic partition overwrite");
    }

    if let Some(existing_partitions) = &existing_partition_columns
        && !partition_by.is_empty()
        && partition_by != *existing_partitions
    {
        match mode {
            PhysicalSinkMode::Append => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Cannot change partitioning on append.",
                    existing_partitions,
                    partition_by
                );
            }
            PhysicalSinkMode::OverwriteIf { .. } | PhysicalSinkMode::OverwritePartitions => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Cannot change partitioning with replaceWhere or conditional overwrite.",
                    existing_partitions,
                    partition_by
                );
            }
            PhysicalSinkMode::Overwrite if !delta_options.overwrite_schema => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Set overwriteSchema=true to change partitioning.",
                    existing_partitions,
                    partition_by
                );
            }
            _ => {}
        }
    }

    let partition_columns = match (&existing_partition_columns, &mode) {
        (
            Some(existing_partitions),
            PhysicalSinkMode::Append
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions,
        ) if partition_by.is_empty() => existing_partitions.clone(),
        (Some(existing_partitions), PhysicalSinkMode::Overwrite)
            if partition_by.is_empty() && !delta_options.overwrite_schema =>
        {
            existing_partitions.clone()
        }
        _ => partition_by,
    };

    if matches!(mode, PhysicalSinkMode::OverwritePartitions) && partition_columns.is_empty() {
        mode = PhysicalSinkMode::Overwrite;
    }
    let replacement = match &table_snapshot {
        Some(snapshot) if replaces_table => {
            Some(delta_write_replacement(ctx, snapshot, &table_properties)?)
        }
        _ => None,
    };
    let logical_schema = logical_input.schema();
    let table_config = DeltaPlannerConfig::new(
        table_url,
        delta_options,
        metadata_configuration,
        partition_columns,
        None,
        table_exists,
    )
    .with_output(output)
    .with_generation_expressions(extract_generation_expressions(Some(logical_schema)))
    .with_default_expressions(extract_default_expressions(Some(logical_schema)))
    .with_target_nullability(extract_target_nullability(Some(logical_schema)))
    .with_metadata_schema(extract_metadata_schema(Some(logical_schema)))
    .with_identity_columns(extract_identity_columns(Some(logical_schema)))
    .with_identity_columns_to_track(identity_columns_to_track)
    .with_table_snapshot(table_snapshot)
    .with_lakehouse_table(lakehouse_table)
    .with_replacement(replacement)
    .with_replace_table(
        is_replace_table && table_exists && matches!(mode, PhysicalSinkMode::Overwrite),
    )
    .with_create_actions(create_actions)
    .with_reads_target_table(reads_target_table);
    let planner_ctx = PlannerContext::new(ctx, table_config);
    let planner = DeltaPhysicalPlanner::new(planner_ctx);
    planner
        .create_plan(physical_input, mode, physical_sort)
        .await
}

async fn open_delta_write_planning_snapshot(
    ctx: &dyn Session,
    table_url: Url,
    object_store: Arc<dyn object_store::ObjectStore>,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    require_transactions: bool,
    header_mode: HeaderLoadMode,
) -> std::result::Result<Arc<DeltaSnapshot>, DeltaTableError> {
    // Only partition columns and table existence are needed at planning time;
    // skip replaying Add/Remove file actions unless a later physical plan needs them.
    // Checksums may omit setTransactions. Replay the log for idempotent writes.
    let table_config = DeltaSnapshotConfig {
        require_files: false,
        require_transactions,
        ..Default::default()
    };
    let log_store = create_logstore_with_object_store(object_store, table_url, StorageConfig)?;
    let table = match header_mode {
        HeaderLoadMode::AllowChecksumFastPath => {
            open_catalog_table(&ctx, lakehouse_table, log_store, table_config, None).await?
        }
        HeaderLoadMode::AuthoritativeLogOnly => {
            open_catalog_table_authoritative(&ctx, lakehouse_table, log_store, table_config, None)
                .await?
        }
    };
    Ok(Arc::clone(table.snapshot()?))
}

/// Authoritatively reloads the version of the table that the statement read, with the commits
/// that the catalog ratified for the read. For blind appends when transaction actions are not
/// required, if checkpoint log cleanup has already removed that version or an intervening commit
/// on the same table with unchanged metadata and protocol, advances to the latest authoritative
/// snapshot instead of failing. For other committing storage-managed write modes, fails cleanly
/// at planning time if an intervening commit is missing so no orphan Parquet files are written.
async fn open_delta_write_base_snapshot(
    ctx: &dyn Session,
    table_url: Url,
    object_store: Arc<dyn object_store::ObjectStore>,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    pinned: Arc<DeltaSnapshot>,
    mode: &PhysicalSinkMode,
    txn_app_id: Option<&str>,
    txn_version: Option<i64>,
) -> Result<Arc<DeltaSnapshot>> {
    debug_assert!(matches!(
        mode,
        PhysicalSinkMode::Append
            | PhysicalSinkMode::Overwrite
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions
    ));
    let is_append = matches!(mode, PhysicalSinkMode::Append);
    let require_transactions = txn_app_id.is_some();
    let table_config = DeltaSnapshotConfig {
        require_files: false,
        require_transactions,
        catalog_managed_commits: pinned.load_config().catalog_managed_commits.clone(),
        ..Default::default()
    };
    let log_store = create_logstore_with_object_store(
        Arc::clone(&object_store),
        table_url.clone(),
        StorageConfig,
    )?;

    match reload_pinned_snapshot(&log_store, table_config, &pinned).await {
        PinnedSnapshotReload::Matched(snapshot) => {
            let already_executed = match (txn_app_id, txn_version) {
                (Some(app_id), Some(version)) => snapshot
                    .transaction_version(app_id)?
                    .is_some_and(|recorded| recorded >= version),
                _ => false,
            };
            // Storage-managed committing writes run WinningCommitSummary over
            // (base_version + 1)..=latest. If non-atomic checkpoint cleanup deleted an
            // intervening commit while keeping base_version, staying on base_version would
            // write orphan Parquet files before failing at commit time. Catalog-managed
            // tables do not use WinningCommitSummary (they refresh or compare against
            // catalog latest_table_version directly).
            if !already_executed && pinned.load_config().catalog_managed_commits.is_none() {
                let contiguous =
                    has_contiguous_commit_entries_after(log_store.as_ref(), snapshot.version())
                        .await?;
                if !contiguous {
                    if is_append && !require_transactions {
                        return advance_append_base_to_latest(
                            ctx,
                            table_url,
                            object_store,
                            lakehouse_table,
                            &pinned,
                            DeltaTableError::MissingVersion,
                        )
                        .await;
                    }
                    return Err(pinned_version_unavailable_error(
                        &table_url,
                        pinned.version(),
                        Some(&DeltaTableError::MissingVersion),
                    ));
                }
            }
            Ok(snapshot)
        }
        PinnedSnapshotReload::Mismatched => Err(pinned_version_unavailable_error(
            &table_url,
            pinned.version(),
            None,
        )),
        PinnedSnapshotReload::Unavailable(err) => {
            if is_append && !require_transactions {
                advance_append_base_to_latest(
                    ctx,
                    table_url,
                    object_store,
                    lakehouse_table,
                    &pinned,
                    err,
                )
                .await
            } else {
                Err(pinned_version_unavailable_error(
                    &table_url,
                    pinned.version(),
                    Some(&err),
                ))
            }
        }
    }
}

async fn advance_append_base_to_latest(
    ctx: &dyn Session,
    table_url: Url,
    object_store: Arc<dyn object_store::ObjectStore>,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    pinned: &DeltaSnapshot,
    cause: DeltaTableError,
) -> Result<Arc<DeltaSnapshot>> {
    let latest = open_delta_write_planning_snapshot(
        ctx,
        table_url.clone(),
        object_store,
        lakehouse_table,
        false,
        HeaderLoadMode::AuthoritativeLogOnly,
    )
    .await
    .ok();
    if let Some(latest) = latest
        && latest.version() > pinned.version()
        && latest.metadata() == pinned.metadata()
        && latest.protocol() == pinned.protocol()
    {
        Ok(latest)
    } else {
        Err(pinned_version_unavailable_error(
            &table_url,
            pinned.version(),
            Some(&cause),
        ))
    }
}

impl DeltaLakeSource {
    async fn create_table_metadata_inner(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        config: &SessionConfig,
        info: LakeSourceCreateTableInfo,
        existing_catalog_schema: Option<&ExistingCatalogSchema>,
    ) -> Result<LakeSourceCreateTableResult> {
        let LakeSourceCreateTableInfo {
            path,
            columns,
            comment,
            partition_by,
            properties,
            replace,
            lakehouse_table,
            staging_table_id: _,
            required_protocol,
        } = info;
        let unity_required_protocol = required_protocol
            .map(parse_unity_required_protocol)
            .transpose()?;

        // A new table gets its id from the properties of the staged table, and a
        // replaced table keeps the id that it has in the catalog.
        let catalog_managed_table_id = if catalog_managed_commit_context(lakehouse_table.as_ref())
            .is_some()
        {
            Some(
                unity_table_id_value(
                    properties
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                )
                .or_else(|| {
                    lakehouse_table
                        .as_ref()
                        .and_then(|context| context.table_identity.table_id.as_deref())
                })
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "catalog-managed Delta CREATE TABLE requires a Unity table id".to_string(),
                    )
                })?
                .to_string(),
            )
        } else {
            None
        };

        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for Delta CREATE TABLE");
        }

        let table_url = parse_location_to_url(&path)?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // The replacement of a table that exists in the catalog reads the commits that
        // the catalog ratified.
        let replace_context =
            catalog_managed_commit_context(lakehouse_table.as_ref()).filter(|context| {
                replace
                    && context.table_identity.table_id.is_some()
                    && !matches!(
                        context.operation,
                        LakehouseOperation::Create | LakehouseOperation::Register
                    )
            });
        let task_context = datafusion::execution::TaskContext::default()
            .with_session_config(config.clone())
            .with_runtime(runtime_env.clone());
        let existing_table = if replace_context.is_some() {
            Some(crate::ddl::open_table_with_files(&task_context, &path, replace_context).await?)
        } else {
            match open_table_with_object_store_and_table_config(
                table_url.clone(),
                object_store.clone(),
                Default::default(),
                DeltaSnapshotConfig {
                    require_files: replace,
                    ..Default::default()
                },
            )
            .await
            {
                Ok(table) => Some(table),
                Err(DeltaTableError::InvalidTableLocation(_))
                | Err(DeltaTableError::FileNotFound(_)) => None,
                Err(err) => return Err(DataFusionError::External(Box::new(err))),
            }
        };

        let declared_schema = delta_create_table_arrow_schema(&columns)?;
        if let Some(table) = existing_table.as_ref() {
            if replace {
                if declared_schema.fields().is_empty() {
                    return plan_err!("schema is not provided");
                }
            } else {
                if !declared_schema.fields().is_empty() {
                    let snapshot = table
                        .snapshot()
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let existing_schema = snapshot
                        .logical_arrow_schema()
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    validate_existing_delta_create_table_schema(
                        existing_schema.as_ref(),
                        declared_schema.as_ref(),
                        &path,
                    )?;
                    let declared_partitions = partition_by
                        .iter()
                        .map(|field| field.column.clone())
                        .collect::<Vec<_>>();
                    let existing_partitions = snapshot.metadata().partition_columns();
                    if existing_partitions.as_slice() != declared_partitions.as_slice() {
                        return plan_err!(
                            "Delta table already exists at {path} with different partition columns: \
                             existing {existing_partitions:?}, declared {declared_partitions:?}"
                        );
                    }
                }
                let snapshot = table
                    .snapshot()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                return Ok(LakeSourceCreateTableResult {
                    schema: Some(
                        snapshot
                            .logical_arrow_schema()
                            .map_err(|error| DataFusionError::External(Box::new(error)))?,
                    ),
                    partition_by: Some(sail_common_datafusion::catalog::identity_partition_fields(
                        snapshot.metadata().partition_columns(),
                    )),
                    ..Default::default()
                });
            }
        }

        if declared_schema.fields().is_empty() {
            if replace {
                return plan_err!("schema is not provided");
            } else {
                return plan_err!(
                    "Delta CREATE TABLE requires at least one column when no existing Delta metadata is present"
                );
            }
        }

        let replace_snapshot = if let Some(table) = existing_table.as_ref() {
            Some(
                table
                    .snapshot()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                    .clone(),
            )
        } else {
            None
        };

        // A catalog-managed table is replaced with a commit to the catalog. Any other
        // table is replaced with a commit to the file system, which is not allowed for
        // a table with the catalog-managed protocol.
        let replace_context = replace_context.filter(|_| {
            replace_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.protocol().is_catalog_managed())
        });
        if let Some(snapshot) = replace_snapshot.as_ref()
            && replace_context.is_none()
        {
            ensure_not_catalog_managed_delta(snapshot, "REPLACE TABLE without the catalog")?;
            if replace && let Some(lakehouse) = lakehouse_table.as_ref() {
                let declared_partitions = partition_by
                    .iter()
                    .map(|field| field.column.clone())
                    .collect::<Vec<_>>();
                ensure_non_catalog_managed_replace_keeps_schema(
                    lakehouse,
                    NonCatalogManagedBaseline::Snapshot(snapshot),
                    &declared_schema,
                    &declared_partitions,
                    true,
                    false,
                )?;
            }
        } else if replace
            && replace_snapshot.is_none()
            && let Some(lakehouse) = lakehouse_table.as_ref()
            && let Some(catalog_schema) = existing_catalog_schema
        {
            let declared_partitions = partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect::<Vec<_>>();
            ensure_non_catalog_managed_replace_keeps_schema(
                lakehouse,
                NonCatalogManagedBaseline::CatalogFallback(catalog_schema),
                &declared_schema,
                &declared_partitions,
                true,
                false,
            )?;
        }

        let (protocol, metadata) = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config,
            declared_schema: &declared_schema,
            columns: &columns,
            comment,
            partition_by: &partition_by,
            properties,
            catalog_managed_table_id: catalog_managed_table_id.as_deref(),
            unity_required_protocol: unity_required_protocol.as_ref(),
            replace_snapshot: replace_snapshot.as_deref(),
            catalog_replace: replace_context.is_some(),
        })?;

        let report_create_commit = unity_required_protocol.is_some() && replace_snapshot.is_none();
        let log_store = if let Some(table) = existing_table.as_ref() {
            table.log_store()
        } else {
            create_delta_table_with_object_store(
                table_url.clone(),
                object_store,
                Default::default(),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .log_store()
        };
        let operation = DeltaOperation::Create {
            mode: if replace {
                SaveMode::Overwrite
            } else {
                SaveMode::ErrorIfExists
            },
            location: table_url.to_string(),
            protocol: Box::new(protocol.clone()),
            metadata: Box::new(metadata.clone()),
        };

        let mut actions = Vec::new();
        if let Some(snapshot) = replace_snapshot.as_ref() {
            let desired_protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
                snapshot.protocol(),
                &protocol,
                metadata.configuration(),
            );
            let (merged_protocol, protocol_upgraded) =
                merge_protocol_for_upgrade(snapshot.protocol(), &desired_protocol);
            if protocol_upgraded {
                actions.push(CommitAction::Protocol(merged_protocol));
            }
        } else {
            actions.push(CommitAction::Protocol(protocol));
        }
        actions.push(CommitAction::Metadata(metadata));
        if let Some(snapshot) = replace_snapshot.as_ref() {
            actions.extend(
                adds_to_remove_actions(snapshot.adds().to_vec())
                    .into_iter()
                    .map(CommitAction::Remove),
            );
        }

        if let (Some(context), Some(snapshot)) = (replace_context, replace_snapshot.as_ref()) {
            crate::ddl::commit(
                &task_context,
                Some(context),
                snapshot.clone(),
                log_store,
                actions,
                operation,
            )
            .await?;
            return Ok(LakeSourceCreateTableResult::default());
        }
        CommitBuilder::from(CommitProperties::from_session_config(config)?)
            .with_actions(actions)
            .build(replace_snapshot, log_store.clone(), operation)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut result = LakeSourceCreateTableResult::default();
        if report_create_commit {
            result.created_metadata = Some(unity_create_commit(log_store.as_ref()).await?);
        }
        Ok(result)
    }

    async fn alter_table_properties(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    ) -> Result<bool> {
        if let Some((key, _)) = changes
            .iter()
            .find(|(key, _)| is_check_constraint_property(key))
        {
            return plan_err!(
                "[DELTA_ADD_CONSTRAINTS] Please use ALTER TABLE ADD CONSTRAINT to add CHECK constraints. Invalid property: {key}"
            );
        }

        if catalog_managed_commit_context(lakehouse_table).is_some()
            && changes.iter().any(|(key, _)| {
                [
                    "io.unitycatalog.tableId",
                    "delta.feature.catalogManaged",
                    "delta.enableInCommitTimestamps",
                ]
                .iter()
                .any(|reserved| key.eq_ignore_ascii_case(reserved))
            })
        {
            return plan_err!("Cannot alter managed Delta coordination properties");
        }

        // Parse the location into a URL. Handles both absolute filesystem paths
        // (e.g. `/tmp/table`) and fully-qualified URLs (`file://`, `s3://`, ...).
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        if catalog_managed_commit_context(lakehouse_table).is_none() {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE SET/UNSET TBLPROPERTIES")?;
        }

        // Split `SET` and `UNSET` changes.
        let (set_changes, unset_changes): (Vec<_>, Vec<_>) =
            changes.into_iter().partition(|(_, v)| v.is_some());
        let set_pairs: Vec<(&str, &str)> = set_changes
            .iter()
            .filter_map(|(k, v)| v.as_deref().map(|val| (k.as_str(), val)))
            .collect();
        let allow_arbitrary_key = "spark.databricks.delta.allowArbitraryProperties.enabled";
        let allow_arbitrary = ctx
            .session_config()
            .get_extension::<SessionConfigService>()
            .map(|service| service.get_option(allow_arbitrary_key))
            .transpose()?
            .flatten()
            .map(|value| {
                value.to_ascii_lowercase().parse::<bool>().map_err(|_| {
                    DataFusionError::Plan(format!("{allow_arbitrary_key} must be a boolean"))
                })
            })
            .transpose()?
            .unwrap_or(false);
        let validated_sets =
            crate::spec::properties::canonicalize_and_validate_alter_table_properties(
                &set_pairs,
                allow_arbitrary,
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let canonical_unsets: Vec<String> = unset_changes
            .iter()
            .map(|(key, _)| crate::spec::properties::canonicalize_alter_table_property_key(key))
            .collect();
        validate_delta_retention_properties(ctx.session_config(), &validated_sets)?;

        let existing_config = snapshot.metadata().configuration().clone();
        if catalog_managed_commit_context(lakehouse_table).is_some()
            && snapshot.protocol().is_catalog_managed()
        {
            ensure_unity_fixed_properties_kept(
                &existing_config,
                validated_sets
                    .iter()
                    .map(|(key, value)| (key.as_str(), Some(value.as_str())))
                    .chain(canonical_unsets.iter().map(|key| (key.as_str(), None))),
            )?;
        }

        // Enforce existence of UNSET keys unless `IF EXISTS` was specified.
        if !if_exists {
            for key in &canonical_unsets {
                if !existing_config.contains_key(key)
                    && !(key == "comment" && snapshot.metadata().description().is_some())
                {
                    return plan_err!(
                        "cannot remove property '{key}' because it is not set on the table"
                    );
                }
            }
        }

        // Build new metadata by applying changes.
        let mut new_metadata = snapshot.metadata().clone();
        for (key, value) in &validated_sets {
            if key == "comment" {
                new_metadata = new_metadata
                    .with_description(Some(value.clone()))
                    .remove_config_key(key);
            } else {
                new_metadata = new_metadata.add_config_key(key.clone(), value.clone());
            }
        }
        for key in &canonical_unsets {
            if key == "comment" {
                new_metadata = new_metadata.with_description(None);
            }
            new_metadata = new_metadata.remove_config_key(key);
        }

        let mode_key = "delta.columnMapping.mode";
        if validated_sets.contains_key(mode_key) || canonical_unsets.iter().any(|k| k == mode_key) {
            let old_mode = snapshot.effective_column_mapping_mode();
            let new_mode = new_metadata
                .configuration()
                .get(mode_key)
                .map(|value| ColumnMappingMode::try_from(value.as_str()))
                .transpose()?
                .unwrap_or_default();
            if old_mode != new_mode {
                if (old_mode, new_mode) != (ColumnMappingMode::None, ColumnMappingMode::Name) {
                    return plan_err!(
                        "Changing column mapping mode from {} to {} is not supported",
                        old_mode.as_ref(),
                        new_mode.as_ref()
                    );
                }
                let schema =
                    crate::schema::mapping::annotate_existing_schema(&new_metadata.parse_schema()?);
                new_metadata = new_metadata.with_schema(&schema)?.add_config_key(
                    "delta.columnMapping.maxColumnId".into(),
                    compute_max_column_id(&schema).to_string(),
                );
            }
        }

        // Derive the desired protocol from the new configuration and merge it with the
        // existing protocol. Features already supported by the table are preserved;
        // equivalent legacy protocol representations may use lower version numbers.
        let desired_protocol = protocol_for_metadata(&new_metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let desired_protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            snapshot.protocol(),
            &desired_protocol,
            new_metadata.configuration(),
        );

        let existing_protocol = snapshot.protocol();
        let desired_protocol = append_only_protocol_for_existing_table(
            existing_protocol,
            &desired_protocol,
            &new_metadata,
        );
        // Version properties request the corresponding implicit feature set, not metadata keys.
        let reader_version = validated_sets
            .get("delta.minReaderVersion")
            .map(|value| value.parse::<i32>())
            .transpose()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .unwrap_or(existing_protocol.min_reader_version());
        let writer_version = validated_sets
            .get("delta.minWriterVersion")
            .map(|value| value.parse::<i32>())
            .transpose()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .unwrap_or(existing_protocol.min_writer_version());
        // Validate the requested pair before merging can hide an invalid reader/writer dependency.
        if reader_version >= 3 && writer_version < 7 {
            return plan_err!("minReaderVersion 3 requires minWriterVersion 7");
        }
        let version_requirements = Protocol::new(
            reader_version,
            writer_version,
            (reader_version >= 3).then(Vec::new),
            (writer_version >= 7).then(Vec::new),
        );
        let merged_protocol = existing_protocol
            .merge_upgrade_requirements(&version_requirements)
            .merge_upgrade_requirements(&desired_protocol);
        let has_protocol_request = validated_sets.keys().any(|key| {
            matches!(
                key.as_str(),
                "delta.minReaderVersion" | "delta.minWriterVersion"
            ) || key.starts_with("delta.feature.")
        });
        let merged_protocol = if has_protocol_request {
            merged_protocol.normalize_for_alter()
        } else {
            merged_protocol
        };
        crate::transaction::PROTOCOL
            .can_write_to_protocol(&merged_protocol)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol_upgraded = merged_protocol != *existing_protocol;
        let protocol_keys: Vec<_> = new_metadata
            .configuration()
            .keys()
            .filter(|key| {
                matches!(
                    key.as_str(),
                    "delta.minReaderVersion" | "delta.minWriterVersion"
                ) || key.to_ascii_lowercase().starts_with("delta.feature.")
            })
            .cloned()
            .collect();
        for key in protocol_keys {
            new_metadata = new_metadata.remove_config_key(&key);
        }

        let mut actions: Vec<CommitAction> = Vec::new();
        if protocol_upgraded {
            actions.push(CommitAction::Protocol(merged_protocol));
        }
        actions.push(CommitAction::Metadata(new_metadata));

        let operation = match (validated_sets.is_empty(), canonical_unsets.is_empty()) {
            (false, true) => DeltaOperation::SetTableProperties {
                properties: validated_sets,
            },
            (true, false) => DeltaOperation::UnsetTableProperties {
                properties: canonical_unsets,
            },
            _ => DeltaOperation::SetTableProperties {
                properties: validated_sets,
            },
        };

        crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            operation,
        )
        .await
    }

    async fn add_check_constraint(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        name: &str,
        expression: &str,
        commit_properties: CommitProperties,
    ) -> Result<()> {
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE ADD CONSTRAINT")?;
        let key = format!("delta.constraints.{}", name.to_lowercase());
        if snapshot
            .metadata()
            .configuration()
            .keys()
            .any(|existing| existing.to_lowercase() == key)
        {
            return plan_err!("Delta constraint '{name}' already exists");
        }

        let new_metadata = snapshot
            .metadata()
            .clone()
            .add_config_key(key, expression.to_string());
        let desired_protocol = protocol_for_metadata(&new_metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let desired_protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            snapshot.protocol(),
            &desired_protocol,
            new_metadata.configuration(),
        );
        let (merged_protocol, protocol_upgraded) =
            merge_protocol_for_upgrade(snapshot.protocol(), &desired_protocol);

        let mut actions = Vec::new();
        if protocol_upgraded {
            actions.push(CommitAction::Protocol(merged_protocol));
        }
        actions.push(CommitAction::Metadata(new_metadata));

        CommitBuilder::from(commit_properties)
            .with_actions(actions)
            .build(
                Some(snapshot),
                table.log_store(),
                DeltaOperation::AddConstraint {
                    name: name.to_string(),
                    expr: expression.to_string(),
                },
            )
            .await
            .map(|_| ())
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    async fn alter_table_column_type(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        column_path: Vec<String>,
        data_type: ArrowDataType,
    ) -> Result<bool> {
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        if catalog_managed_commit_context(lakehouse_table).is_none() {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE ALTER COLUMN TYPE")?;
        }
        let current_metadata = snapshot.metadata();
        let current_kernel = StructType::try_from(snapshot.schema())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let target_type = DeltaDataType::try_from(&data_type)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let candidate_kernel =
            alter_delta_column_type(&current_kernel, &column_path, &column_path, target_type)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let type_changes = collect_type_changes(&current_kernel, &candidate_kernel)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        if type_changes.is_empty() {
            return Ok(false);
        }
        if !snapshot.table_properties().enable_type_widening() {
            return plan_err!(
                "Delta ALTER COLUMN TYPE requires table property delta.enableTypeWidening=true"
            );
        }
        if !protocol_can_write_type_widening(snapshot.protocol()) {
            return plan_err!(
                "Delta ALTER COLUMN TYPE requires the typeWidening reader and writer table features"
            );
        }
        for (field_path, change) in &type_changes {
            if !is_supported_type_change_for_write(
                snapshot.protocol(),
                &change.from_type,
                &change.to_type,
            ) {
                return plan_err!(
                    "Delta ALTER COLUMN TYPE change at {} is not supported by Iceberg-compatible Delta tables: {} -> {}",
                    format_type_change_path(field_path, &change.field_path),
                    change.from_type,
                    change.to_type
                );
            }
        }

        let operation_column = operation_column_json(&candidate_kernel, &column_path)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let candidate_kernel = add_type_widening_metadata(&current_kernel, &candidate_kernel)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let kmode = snapshot.effective_column_mapping_mode();
        let (_final_kernel, updated_metadata) =
            evolve_schema(&current_kernel, &candidate_kernel, current_metadata, kmode)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let actions = vec![CommitAction::Metadata(updated_metadata)];
        crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            DeltaOperation::AlterColumn {
                column: operation_column,
                position: None,
            },
        )
        .await
    }

    async fn alter_table_column_default(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        column_path: Vec<String>,
        default: Option<String>,
    ) -> Result<bool> {
        if column_path.len() != 1 {
            return plan_err!("ALTER COLUMN DEFAULT only supports top-level columns");
        }
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        if catalog_managed_commit_context(lakehouse_table).is_none() {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE ALTER COLUMN DEFAULT")?;
        }
        let current_kernel = StructType::try_from(snapshot.schema())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let candidate_kernel =
            alter_delta_column_default(&current_kernel, &column_path, default.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if candidate_kernel == current_kernel {
            return Ok(false);
        }

        let updated_metadata = snapshot
            .metadata()
            .clone()
            .with_schema(&candidate_kernel)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let desired_protocol = protocol_for_metadata(&updated_metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let desired_protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            snapshot.protocol(),
            &desired_protocol,
            updated_metadata.configuration(),
        );
        let (merged_protocol, protocol_upgraded) =
            merge_protocol_for_upgrade(snapshot.protocol(), &desired_protocol);

        let operation_column = operation_column_json(&candidate_kernel, &column_path)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut actions = Vec::new();
        if protocol_upgraded {
            actions.push(CommitAction::Protocol(merged_protocol));
        }
        actions.push(CommitAction::Metadata(updated_metadata));

        crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            DeltaOperation::AlterColumn {
                column: operation_column,
                position: None,
            },
        )
        .await
    }
}

fn alter_delta_column_default(
    schema: &StructType,
    column_path: &[String],
    default: Option<String>,
) -> crate::spec::DeltaResult<StructType> {
    let Some((name, nested_path)) = column_path.split_first() else {
        return Err(DeltaTableError::schema(
            "ALTER COLUMN DEFAULT requires a column name",
        ));
    };
    let mut found = false;
    StructType::try_from_results(schema.fields().map(|field| {
        if field.name() == name {
            found = true;
            if nested_path.is_empty() {
                Ok(apply_default_to_field(field, default.clone()))
            } else {
                alter_nested_delta_column_default(field, nested_path, column_path, default.clone())
            }
        } else {
            Ok(field.clone())
        }
    }))
    .and_then(|schema| {
        if found {
            Ok(schema)
        } else {
            Err(DeltaTableError::missing_column(column_path.join(".")))
        }
    })
}

fn alter_nested_delta_column_default(
    field: &StructField,
    nested_path: &[String],
    full_path: &[String],
    default: Option<String>,
) -> crate::spec::DeltaResult<StructField> {
    match field.data_type() {
        DeltaDataType::Struct(struct_type) => {
            let data_type = DeltaDataType::from(alter_delta_column_default(
                struct_type,
                nested_path,
                default,
            )?);
            Ok(StructField {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
                metadata: field.metadata().clone(),
            })
        }
        other => Err(DeltaTableError::schema(format!(
            "cannot resolve ALTER COLUMN DEFAULT path '{}' through {other}",
            full_path.join(".")
        ))),
    }
}

fn apply_default_to_field(field: &StructField, default: Option<String>) -> StructField {
    let mut metadata = field.metadata().clone();
    match default {
        Some(expr) => {
            metadata.insert(
                ColumnMetadataKey::CurrentDefault.as_ref().to_string(),
                MetadataValue::String(expr),
            );
        }
        None => {
            metadata.remove(ColumnMetadataKey::CurrentDefault.as_ref());
        }
    }
    StructField {
        name: field.name().clone(),
        data_type: field.data_type().clone(),
        nullable: field.is_nullable(),
        metadata,
    }
}

pub(crate) fn operation_column_json(
    schema: &StructType,
    column_path: &[String],
) -> crate::spec::DeltaResult<serde_json::Value> {
    let field = resolve_operation_column_field(schema, column_path)?;
    let metadata = serde_json::to_value(field.metadata()).map_err(DeltaTableError::generic_err)?;
    Ok(serde_json::json!({
        "name": column_path.join("."),
        "type": field.data_type().to_string(),
        "nullable": field.is_nullable(),
        "metadata": metadata,
    }))
}

pub(crate) fn ensure_not_catalog_managed_delta(
    snapshot: &crate::table::DeltaSnapshot,
    operation: &str,
) -> Result<()> {
    if snapshot.protocol().is_catalog_managed() {
        return not_impl_err!("{operation} is not yet supported for catalog-managed Delta tables");
    }
    Ok(())
}

fn resolve_operation_column_field(
    schema: &StructType,
    column_path: &[String],
) -> crate::spec::DeltaResult<StructField> {
    let Some((name, nested_path)) = column_path.split_first() else {
        return Err(DeltaTableError::schema(
            "ALTER COLUMN TYPE requires a column name",
        ));
    };
    let field = schema
        .fields()
        .find(|field| field.name().eq_ignore_ascii_case(name))
        .ok_or_else(|| DeltaTableError::missing_column(column_path.join(".")))?;
    if nested_path.is_empty() {
        Ok(field.clone())
    } else {
        resolve_operation_nested_field(field.data_type(), nested_path, column_path)
    }
}

fn resolve_operation_nested_field(
    data_type: &DeltaDataType,
    path: &[String],
    full_path: &[String],
) -> crate::spec::DeltaResult<StructField> {
    let Some((name, nested_path)) = path.split_first() else {
        return Err(DeltaTableError::schema(
            "ALTER COLUMN TYPE requires a column name",
        ));
    };

    match data_type {
        DeltaDataType::Struct(struct_type) => {
            let field = struct_type
                .fields()
                .find(|field| field.name().eq_ignore_ascii_case(name))
                .ok_or_else(|| DeltaTableError::missing_column(full_path.join(".")))?;
            if nested_path.is_empty() {
                Ok(field.clone())
            } else {
                resolve_operation_nested_field(field.data_type(), nested_path, full_path)
            }
        }
        DeltaDataType::Array(array) if name == "element" => synthetic_operation_field(
            name,
            array.element_type(),
            array.contains_null(),
            nested_path,
            full_path,
        ),
        DeltaDataType::Map(map) if name == "key" => {
            synthetic_operation_field(name, map.key_type(), false, nested_path, full_path)
        }
        DeltaDataType::Map(map) if name == "value" => synthetic_operation_field(
            name,
            map.value_type(),
            map.value_contains_null(),
            nested_path,
            full_path,
        ),
        DeltaDataType::Array(_) => Err(DeltaTableError::schema(format!(
            "expected 'element' for array column path, found '{name}'"
        ))),
        DeltaDataType::Map(_) => Err(DeltaTableError::schema(format!(
            "expected 'key' or 'value' for map column path, found '{name}'"
        ))),
        other => Err(DeltaTableError::schema(format!(
            "cannot resolve ALTER COLUMN TYPE path segment '{name}' through {other}"
        ))),
    }
}

fn synthetic_operation_field(
    name: &str,
    data_type: &DeltaDataType,
    nullable: bool,
    nested_path: &[String],
    full_path: &[String],
) -> crate::spec::DeltaResult<StructField> {
    if nested_path.is_empty() {
        Ok(StructField::new(name, data_type.clone(), nullable))
    } else {
        resolve_operation_nested_field(data_type, nested_path, full_path)
    }
}

fn protocol_without_feature(protocol: &Protocol, feature: TableFeature) -> Protocol {
    let reader_features = protocol.reader_features().map(|features| {
        features
            .iter()
            .filter(|item| **item != feature)
            .cloned()
            .collect::<Vec<_>>()
    });
    let writer_features = protocol.writer_features().map(|features| {
        features
            .iter()
            .filter(|item| **item != feature)
            .cloned()
            .collect::<Vec<_>>()
    });
    Protocol::new(
        protocol.min_reader_version(),
        protocol.min_writer_version(),
        reader_features,
        writer_features,
    )
}

pub(crate) fn avoid_stable_type_widening_auto_upgrade_for_preview_tables(
    existing: &Protocol,
    desired: &Protocol,
    configuration: &HashMap<String, String>,
) -> Protocol {
    let existing_supports_preview = existing.has_reader_feature(&TableFeature::TypeWideningPreview)
        || existing.has_writer_feature(&TableFeature::TypeWideningPreview);
    let stable_explicitly_requested = configuration
        .keys()
        .any(|key| key.eq_ignore_ascii_case("delta.feature.typeWidening"));

    let desired = if existing_supports_preview && !stable_explicitly_requested {
        protocol_without_feature(desired, TableFeature::TypeWidening)
    } else {
        desired.clone()
    };
    preserve_existing_variant_features(existing, &desired, configuration)
}

fn preserve_existing_variant_features(
    existing: &Protocol,
    desired: &Protocol,
    configuration: &HashMap<String, String>,
) -> Protocol {
    let explicitly_requested = |feature: &str| {
        configuration
            .keys()
            .any(|key| key.eq_ignore_ascii_case(feature))
    };
    let mut desired = desired.clone();
    if existing.has_reader_feature(&TableFeature::VariantTypePreview)
        && !explicitly_requested("delta.feature.variantType")
        && !explicitly_requested("delta.feature.variantShredding")
    {
        desired = protocol_without_feature(&desired, TableFeature::VariantType);
    }
    // Existing stable shredding must not acquire the default preview feature on metadata updates.
    if existing.has_reader_feature(&TableFeature::VariantShredding)
        && !explicitly_requested("delta.feature.variantShredding-preview")
    {
        desired = protocol_without_feature(&desired, TableFeature::VariantShreddingPreview);
    }
    desired
}

fn append_only_protocol_for_existing_table(
    existing: &Protocol,
    desired: &Protocol,
    metadata: &crate::spec::Metadata,
) -> Protocol {
    let append_only = TableProperties::from(metadata.configuration().iter()).append_only();
    let needs_explicit_feature = existing.min_writer_version() < 2
        || existing.min_writer_version() >= 7
        || desired.min_writer_version() >= 7;
    if !append_only
        || !needs_explicit_feature
        || desired.has_writer_feature(&TableFeature::AppendOnly)
    {
        return desired.clone();
    }

    let mut writer_features = desired.writer_features().unwrap_or(&[]).to_vec();
    writer_features.push(TableFeature::AppendOnly);
    Protocol::new(
        desired.min_reader_version(),
        desired.min_writer_version().max(7),
        desired.reader_features().map(<[_]>::to_vec),
        Some(writer_features),
    )
}

/// Merge an existing protocol with a desired one. The result preserves every feature and
/// version already present on the table, and adds anything additionally required by
/// `desired`. Returns `(merged, upgraded)` where `upgraded` indicates whether the merged
/// protocol differs from `existing` and therefore needs to be written as a new action.
fn merge_protocol_for_upgrade(
    existing: &crate::spec::Protocol,
    desired: &crate::spec::Protocol,
) -> (crate::spec::Protocol, bool) {
    let merged = existing.merge_upgrade_requirements(desired);
    let upgraded = merged != *existing;
    (merged, upgraded)
}

/// Parse a location string into a [`Url`]. Accepts both fully-qualified URLs and
/// local absolute file system paths.
pub(crate) fn parse_location_to_url(path: &str) -> Result<Url> {
    if let Ok(url) = Url::parse(path) {
        // Reject "scheme-like" strings on Windows such as `c:/foo` that `Url::parse`
        // accepts as opaque URLs.
        if url.scheme().len() > 1 {
            return Ok(url);
        }
    }
    if std::path::Path::new(path).is_absolute() {
        return Url::from_file_path(path)
            .map_err(|_| DataFusionError::Plan(format!("invalid file path: {path}")));
    }
    Err(DataFusionError::Plan(format!(
        "table location must be an absolute path or URL: {path}"
    )))
}

impl DeltaLakeSource {
    pub async fn parse_table_url(_ctx: &dyn Session, mut paths: Vec<String>) -> Result<Url> {
        let Some(path) = paths.pop().filter(|_| paths.is_empty()) else {
            return plan_err!("expected a single path for Delta table sink");
        };
        resolve_table_url(path)
    }
}

fn delta_create_table_arrow_schema(columns: &[LakeSourceCreateTableColumn]) -> Result<SchemaRef> {
    let fields = columns
        .iter()
        .map(|column| {
            let mut metadata = HashMap::new();
            if let Some(comment) = &column.comment {
                metadata.insert("comment".to_string(), comment.clone());
            }
            let mut field = Field::new(
                column.name.clone(),
                column.data_type.clone(),
                column.nullable,
            );
            if !metadata.is_empty() {
                field = field.with_metadata(metadata);
            }
            field = with_variant_extension_if_marked_storage(field);
            Ok(field)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn delta_create_table_generation_expressions(
    columns: &[LakeSourceCreateTableColumn],
) -> HashMap<String, String> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .generated_always_as
                .as_ref()
                .map(|expr| (column.name.clone(), expr.clone()))
        })
        .collect()
}

fn delta_create_table_default_expressions(
    columns: &[LakeSourceCreateTableColumn],
) -> HashMap<String, String> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .default
                .as_ref()
                .map(|expr| (column.name.clone(), expr.clone()))
        })
        .collect()
}

fn delta_create_table_identity_columns(
    columns: &[LakeSourceCreateTableColumn],
) -> HashMap<String, CatalogTableColumnIdentity> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .identity
                .as_ref()
                .map(|identity| (column.name.clone(), identity.clone()))
        })
        .collect()
}

fn validate_delta_retention_properties(
    config: &SessionConfig,
    properties: &HashMap<String, String>,
) -> Result<()> {
    if !properties.contains_key("delta.logRetentionDuration")
        && !properties.contains_key("delta.deletedFileRetentionDuration")
    {
        return Ok(());
    }
    let key =
        "spark.databricks.delta.vacuum.enforceDeletedFileAndLogRetentionDurationCompatibility";
    let enabled = config
        .get_extension::<SessionConfigService>()
        .map(|service| service.get_option(key))
        .transpose()?
        .flatten()
        .map(|value| {
            value
                .to_ascii_lowercase()
                .parse::<bool>()
                .map_err(|_| DataFusionError::Plan(format!("{key} must be a boolean")))
        })
        .transpose()?
        .unwrap_or(true);
    // Delta validates the supplied properties, using defaults for omitted keys.
    let properties = TableProperties::from(properties.iter());
    if enabled
        && properties.log_retention_duration().as_millis()
            < properties.deleted_file_retention_duration().as_millis()
    {
        return plan_err!(
            "delta.logRetentionDuration must be greater than or equal to delta.deletedFileRetentionDuration"
        );
    }
    Ok(())
}

/// Merges explicit `TBLPROPERTIES` over option-derived Delta table properties.
///
/// Any option-derived entry whose ASCII-lowercased key matches an explicit
/// table property is removed before inserting the explicit entries verbatim, so
/// `TBLPROPERTIES` always takes deterministic precedence over `OPTIONS` without
/// collapsing distinct-case explicit table properties.
fn merge_explicit_table_properties(
    option_properties: &mut HashMap<String, String>,
    explicit_properties: impl IntoIterator<Item = (String, String)>,
) {
    if option_properties.is_empty() {
        option_properties.extend(explicit_properties);
        return;
    }
    let explicit_properties: Vec<(String, String)> = explicit_properties.into_iter().collect();
    if explicit_properties.is_empty() {
        return;
    }
    let explicit_lower: HashSet<String> = explicit_properties
        .iter()
        .map(|(key, _)| key.to_ascii_lowercase())
        .collect();
    option_properties.retain(|key, _| !explicit_lower.contains(&key.to_ascii_lowercase()));
    option_properties.extend(explicit_properties);
}

/// Returns the configuration of the metadata of a table that is created with the given
/// properties of the catalog.
///
/// A write option (`option.<key>`) that sets a Delta table property, such as
/// `delta.appendOnly`, is a property of the table, as it is when the writer creates the
/// table, and as in Delta Spark. A table property with the same name takes precedence.
/// The other write options are not part of the table.
fn delta_create_table_metadata_configuration(
    properties: Vec<(String, String)>,
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    let (options, properties): (Vec<_>, Vec<_>) = properties
        .into_iter()
        .partition(|(key, _)| key.starts_with("option."));
    let mut configuration = canonicalize_and_validate_table_properties(
        options.into_iter().filter_map(|(key, value)| {
            let key = key
                .strip_prefix("option.")
                .and_then(route_table_property_key)?;
            Some((key, value))
        }),
    )?;
    merge_explicit_table_properties(
        &mut configuration,
        canonicalize_and_validate_table_properties(properties)?,
    );
    Ok(configuration)
}

/// Converts the Delta protocol required by Unity Catalog for a staged managed table.
/// The protocol must be valid as it is, since the table features that do not match the
/// protocol versions would be dropped when the protocol of the table is merged with it.
/// The table features are validated after the protocol of the table is merged with it.
fn parse_unity_required_protocol(protocol: DeltaProtocolInfo) -> Result<Protocol> {
    let invalid = |e: String| {
        DataFusionError::Plan(format!(
            "invalid Delta protocol required by Unity Catalog: {e}"
        ))
    };
    let protocol: Protocol = serde_json::to_value(protocol)
        .and_then(serde_json::from_value)
        .map_err(|e| invalid(e.to_string()))?;
    crate::transaction::PROTOCOL
        .validate_feature_lists(&protocol)
        .map_err(|e| invalid(e.to_string()))?;
    Ok(protocol)
}

/// Validates that the Delta protocol of a Unity Catalog managed table can be read and written.
fn validate_unity_required_protocol(protocol: &Protocol) -> Result<()> {
    let mut unsupported = crate::transaction::PROTOCOL
        .unsupported_reader_features(protocol)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    for feature in crate::transaction::PROTOCOL
        .unsupported_writer_features(protocol)
        .map_err(|e| DataFusionError::External(Box::new(e)))?
    {
        if !unsupported.contains(&feature) {
            unsupported.push(feature);
        }
    }
    if unsupported.is_empty() {
        return Ok(());
    }
    let mut unsupported = unsupported
        .iter()
        .map(|feature| feature.as_str().to_string())
        .collect::<Vec<_>>();
    unsupported.sort();
    not_impl_err!(
        "Delta table features required by Unity Catalog: {}",
        unsupported.join(", ")
    )
}

/// Builds the protocol and the metadata of version 0 of a table that the catalog staged,
/// which the first commit of a write creates.
fn staged_table_protocol_and_metadata(
    config: &SessionConfig,
    table: &LakeSourceCreateTableInfo,
) -> Result<(Protocol, Metadata)> {
    if table
        .partition_by
        .iter()
        .any(|field| field.transform.is_some())
    {
        return not_impl_err!("partition transforms for Delta CREATE TABLE");
    }
    let declared_schema = delta_create_table_arrow_schema(&table.columns)?;
    if declared_schema.fields().is_empty() {
        return plan_err!(
            "Delta CREATE TABLE requires at least one column when no existing Delta metadata is present"
        );
    }
    let table_id = unity_table_id_value(
        table
            .properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .ok_or_else(|| {
        DataFusionError::Plan(
            "catalog-managed Delta CREATE TABLE requires a Unity table id".to_string(),
        )
    })?;
    let required_protocol = table
        .required_protocol
        .clone()
        .map(parse_unity_required_protocol)
        .transpose()?;
    create_table_protocol_and_metadata(CreateTableMetadataSpec {
        config,
        declared_schema: &declared_schema,
        columns: &table.columns,
        comment: table.comment.clone(),
        partition_by: &table.partition_by,
        properties: table.properties.clone(),
        catalog_managed_table_id: Some(table_id),
        unity_required_protocol: required_protocol.as_ref(),
        replace_snapshot: None,
        catalog_replace: false,
    })
}

struct CreateTableMetadataSpec<'a> {
    config: &'a SessionConfig,
    declared_schema: &'a SchemaRef,
    columns: &'a [LakeSourceCreateTableColumn],
    comment: Option<String>,
    partition_by: &'a [CatalogPartitionField],
    properties: Vec<(String, String)>,
    catalog_managed_table_id: Option<&'a str>,
    unity_required_protocol: Option<&'a Protocol>,
    replace_snapshot: Option<&'a DeltaSnapshot>,
    catalog_replace: bool,
}

/// Builds the protocol and the metadata of a Delta table that is created, or that replaces
/// the table of the snapshot.
fn create_table_protocol_and_metadata(
    spec: CreateTableMetadataSpec<'_>,
) -> Result<(Protocol, Metadata)> {
    let CreateTableMetadataSpec {
        config,
        declared_schema,
        columns,
        comment,
        partition_by,
        properties,
        catalog_managed_table_id,
        unity_required_protocol,
        replace_snapshot,
        catalog_replace,
    } = spec;
    let is_catalog_managed_table = if replace_snapshot.is_some() {
        catalog_replace
    } else {
        catalog_managed_table_id.is_some()
    };
    let (comment, properties) = if is_catalog_managed_table {
        let mut extracted_comment = None;
        let mut remaining = Vec::with_capacity(properties.len());
        for (key, value) in properties {
            if key.eq_ignore_ascii_case("comment") {
                extracted_comment = Some(value);
            } else {
                remaining.push((key, value));
            }
        }
        (
            comment.or(extracted_comment),
            delta_catalog_managed_create_table_properties(remaining),
        )
    } else {
        (comment, properties)
    };
    let mut metadata_configuration = delta_create_table_metadata_configuration(properties)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    validate_delta_retention_properties(config, &metadata_configuration)?;
    if let Some(snapshot) = replace_snapshot {
        metadata_configuration =
            delta_replace_configuration(snapshot, catalog_replace, metadata_configuration)?;
    }
    let normalized_schema = normalize_delta_schema(declared_schema);
    let mut kernel_schema = StructType::try_from(normalized_schema.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    kernel_schema = inject_generation_expressions(
        kernel_schema,
        &delta_create_table_generation_expressions(columns),
    );
    kernel_schema = inject_default_expressions(
        kernel_schema,
        &delta_create_table_default_expressions(columns),
    );
    kernel_schema =
        inject_identity_columns(kernel_schema, &delta_create_table_identity_columns(columns));

    let effective_mode = column_mapping_mode(&metadata_configuration);

    let mut configuration = metadata_configuration;
    let metadata_schema = if !matches!(effective_mode, ColumnMappingMode::None) {
        // A replaced table gets new physical names, and column IDs after the IDs
        // that the table has used.
        let base = replace_snapshot
            .map(ColumnMappingBase::replacing)
            .transpose()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .flatten()
            .unwrap_or(ColumnMappingBase::After(0));
        assign_column_mapping(&kernel_schema, effective_mode, base, &mut configuration)
    } else {
        kernel_schema
    };

    let partition_columns = partition_by
        .iter()
        .map(|field| field.column.clone())
        .collect::<Vec<_>>();
    let mut metadata = metadata_for_create_with_struct_type(
        metadata_schema,
        partition_columns,
        Utc::now().timestamp_millis(),
        configuration,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if let Some(comment) = comment {
        metadata = metadata.with_description(Some(comment));
    }
    let mut protocol =
        protocol_for_metadata(&metadata).map_err(|e| DataFusionError::External(Box::new(e)))?;
    // A replaced table keeps the protocol and the catalog properties that it has.
    if let Some(table_id) = catalog_managed_table_id.filter(|_| replace_snapshot.is_none()) {
        protocol = protocol_with_catalog_managed(&protocol);
        metadata = metadata_with_catalog_managed(metadata, table_id);
    }
    if let Some(required_protocol) = unity_required_protocol {
        protocol = protocol.merge_upgrade_requirements(required_protocol);
        validate_unity_required_protocol(&protocol)?;
        // The table features are creation-time directives that belong to the protocol,
        // so they are not written to the table configuration.
        let feature_keys = metadata
            .configuration()
            .keys()
            .filter(|key| key.to_ascii_lowercase().starts_with("delta.feature."))
            .cloned()
            .collect::<Vec<_>>();
        for key in feature_keys {
            metadata = metadata.remove_config_key(&key);
        }
    }
    Ok((protocol, metadata))
}

/// Reads version 0 of a staged Unity Catalog managed table to report it to the catalog.
pub(crate) async fn unity_create_commit(
    log_store: &dyn crate::delta_log::LogStore,
) -> Result<DeltaCreatedVersion> {
    let external = |e| DataFusionError::External(Box::new(e));
    let commit = log_store
        .read_commit_entry(0)
        .await
        .map_err(external)?
        .ok_or_else(|| {
            DataFusionError::Internal("Delta table version 0 is missing after CREATE TABLE".into())
        })?;
    let actions = get_actions(0, &commit).map_err(external)?;
    let protocol = actions.iter().find_map(|action| match action {
        Action::Protocol(protocol) => Some(protocol),
        _ => None,
    });
    let metadata = actions.iter().find_map(|action| match action {
        Action::Metadata(metadata) => Some(metadata),
        _ => None,
    });
    let (Some(protocol), Some(metadata), Some(in_commit_timestamp)) = (
        protocol,
        metadata,
        in_commit_timestamp_from_actions(&actions),
    ) else {
        return Err(DataFusionError::Internal(
            "Delta table version 0 is missing the protocol, metadata, or in-commit timestamp"
                .to_string(),
        ));
    };
    Ok(DeltaCreatedVersion {
        protocol: delta_protocol_info(protocol),
        metadata: delta_metadata_info(metadata),
        in_commit_timestamp,
        row_id_high_water_mark: row_id_high_water_mark(&actions)?,
        clustering_columns: clustering_columns(&actions)?,
    })
}

/// Returns the protocol in the form that a catalog keeps.
pub(crate) fn delta_protocol_info(protocol: &Protocol) -> DeltaProtocolInfo {
    DeltaProtocolInfo {
        min_reader_version: protocol.min_reader_version(),
        min_writer_version: protocol.min_writer_version(),
        reader_features: delta_feature_names(protocol.reader_features()),
        writer_features: delta_feature_names(protocol.writer_features()),
    }
}

/// Returns the table metadata in the form that a catalog keeps.
pub(crate) fn delta_metadata_info(metadata: &Metadata) -> DeltaMetadataInfo {
    DeltaMetadataInfo {
        schema_string: metadata.schema_string().to_string(),
        partition_columns: metadata.partition_columns().clone(),
        configuration: metadata
            .configuration()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        description: metadata.description().map(str::to_string),
    }
}

/// The clustering columns that the actions of a commit set.
fn clustering_columns(actions: &[Action]) -> Result<Option<Vec<Vec<String>>>> {
    let Some(domain) = actions.iter().rev().find_map(|action| match action {
        Action::DomainMetadata(domain)
            if domain.domain == crate::transaction::clustering::CLUSTERING_DOMAIN =>
        {
            Some(domain)
        }
        _ => None,
    }) else {
        return Ok(None);
    };
    if domain.removed {
        return Ok(Some(vec![]));
    }
    crate::transaction::clustering::parse_clustering_columns(&domain.configuration)
        .map(Some)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// The row ID high-water mark that the actions of a commit set.
fn row_id_high_water_mark(actions: &[Action]) -> Result<Option<i64>> {
    actions
        .iter()
        .find_map(|action| match action {
            Action::DomainMetadata(domain)
                if domain.domain == crate::transaction::row_tracking::ROW_TRACKING_DOMAIN
                    && !domain.removed =>
            {
                Some(&domain.configuration)
            }
            _ => None,
        })
        .map(|configuration| {
            crate::transaction::row_tracking::committed_row_id_high_water_mark(configuration)
                .map_err(|e| DataFusionError::External(Box::new(e)))
        })
        .transpose()
}

fn delta_feature_names(features: Option<&[TableFeature]>) -> Option<Vec<String>> {
    features.map(|features| {
        features
            .iter()
            .map(|feature| feature.as_str().to_string())
            .collect()
    })
}

/// The properties with fixed values that Unity Catalog requires for managed tables.
/// The catalog does not check them again unless the protocol changes.
const UNITY_FIXED_PROPERTIES: [&str; 5] = [
    "delta.enableInCommitTimestamps",
    "delta.enableDeletionVectors",
    "delta.checkpointPolicy",
    "delta.checkpoint.writeStatsAsStruct",
    "delta.checkpoint.writeStatsAsJson",
];

/// The configuration that a REPLACE gives an existing table, from the configuration of
/// the statement.
fn delta_replace_configuration(
    snapshot: &crate::table::DeltaSnapshot,
    catalog_managed: bool,
    mut configuration: HashMap<String, String>,
) -> Result<HashMap<String, String>> {
    if catalog_managed {
        ensure_unity_fixed_properties_kept(
            snapshot.metadata().configuration(),
            configuration
                .iter()
                .map(|(key, value)| (key.as_str(), Some(value.as_str()))),
        )?;
        // A catalog-managed table keeps its identity in the catalog, the catalog
        // coordination, and the in-commit timestamps that the coordination requires,
        // as Delta Spark retains them on REPLACE. It also keeps the properties that
        // Unity Catalog requires for managed tables, which the catalog does not check
        // again unless the protocol changes. All other properties (such as
        // `delta.appendOnly` or `delta.enableChangeDataFeed`) are replaced by the
        // ones of the statement, matching Delta Spark `CreateDeltaTableCommand`.
        for (key, value) in snapshot.metadata().configuration() {
            if is_delta_replace_retained_property(key)
                && !configuration
                    .keys()
                    .any(|existing_key| existing_key.eq_ignore_ascii_case(key))
            {
                configuration.insert(key.clone(), value.clone());
            }
        }
    }
    crate::transaction::row_tracking::retain_for_replace(
        snapshot.protocol(),
        snapshot.metadata().configuration(),
        &mut configuration,
    );
    Ok(configuration)
}

/// Whether REPLACE keeps a property of a catalog-managed table that the statement
/// does not set.
fn is_delta_replace_retained_property(key: &str) -> bool {
    [
        DELTA_UNITY_TABLE_ID_KEY,
        DELTA_UNITY_TABLE_ID_LEGACY_KEY,
        "delta.feature.catalogManaged",
        "delta.inCommitTimestampEnablementVersion",
        "delta.inCommitTimestampEnablementTimestamp",
    ]
    .iter()
    .chain(UNITY_FIXED_PROPERTIES.iter())
    .any(|retained| key.eq_ignore_ascii_case(retained))
}

fn unity_fixed_property_matches(value: &str, required: &str) -> bool {
    value == required
        || ((required.eq_ignore_ascii_case("true") || required.eq_ignore_ascii_case("false"))
            && value.eq_ignore_ascii_case(required))
}

/// Fails if the changes to the properties of a catalog-managed table set a property
/// with a fixed value that the table has to another value, or remove it.
/// A removal is a change with no value.
fn ensure_unity_fixed_properties_kept<'a>(
    existing: &HashMap<String, String>,
    changes: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
) -> Result<()> {
    for (key, value) in changes {
        if !UNITY_FIXED_PROPERTIES
            .iter()
            .any(|fixed| key.eq_ignore_ascii_case(fixed))
        {
            continue;
        }
        let Some((key, required)) = existing.iter().find(|(k, _)| k.eq_ignore_ascii_case(key))
        else {
            continue;
        };
        match value {
            Some(value) if unity_fixed_property_matches(value, required) => {}
            Some(value) => {
                return plan_err!(
                    "Unity Catalog requires the table property {key}={required} \
                     for managed Delta tables, but it is set to {value}"
                );
            }
            None => {
                return plan_err!(
                    "Unity Catalog requires the table property {key}={required} \
                     for managed Delta tables"
                );
            }
        }
    }
    Ok(())
}

fn delta_catalog_managed_create_table_properties(
    properties: Vec<(String, String)>,
) -> Vec<(String, String)> {
    properties
        .into_iter()
        .filter(|(key, _)| {
            let lower = key.to_ascii_lowercase();
            !matches!(
                lower.as_str(),
                "comment"
                    | "created_at"
                    | "created_by"
                    | "owner"
                    | "table_type"
                    | "updated_at"
                    | "updated_by"
            ) && !key.eq_ignore_ascii_case(DELTA_UNITY_TABLE_ID_KEY)
                && !key.eq_ignore_ascii_case(DELTA_UNITY_TABLE_ID_LEGACY_KEY)
        })
        .collect()
}

fn validate_existing_delta_create_table_schema(
    existing: &Schema,
    declared: &Schema,
    path: &str,
) -> Result<()> {
    let existing_fields = existing.fields();
    let declared_fields = declared.fields();
    if existing_fields.len() != declared_fields.len() {
        return plan_err!(
            "Delta table already exists at {path} with a different schema: \
             existing has {} fields, declared has {} fields",
            existing_fields.len(),
            declared_fields.len()
        );
    }
    for (existing_field, declared_field) in existing_fields.iter().zip(declared_fields.iter()) {
        if existing_field.name() != declared_field.name()
            || existing_field.data_type() != declared_field.data_type()
            || existing_field.is_nullable() != declared_field.is_nullable()
        {
            return plan_err!(
                "Delta table already exists at {path} with a different schema for field '{}': \
                 existing {:?} nullable={}, declared {:?} nullable={}",
                declared_field.name(),
                existing_field.data_type(),
                existing_field.is_nullable(),
                declared_field.data_type(),
                declared_field.is_nullable()
            );
        }
    }
    Ok(())
}

fn extract_generation_expressions(logical_schema: Option<&DFSchema>) -> HashMap<String, String> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            ColumnFeatures::from_field(field)
                .generation_expression()
                .map(|expr| (field.name().clone(), expr))
        })
        .collect()
}

fn extract_default_expressions(logical_schema: Option<&DFSchema>) -> HashMap<String, String> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            ColumnFeatures::from_field(field)
                .current_default()
                .map(|expr| (field.name().clone(), expr))
        })
        .collect()
}

fn extract_target_nullability(logical_schema: Option<&DFSchema>) -> HashMap<String, bool> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            field
                .metadata()
                .get(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
                .and_then(|value| value.parse::<bool>().ok())
                .map(|nullable| (field.name().clone(), nullable))
        })
        .collect()
}

fn extract_metadata_schema(logical_schema: Option<&DFSchema>) -> Option<SchemaRef> {
    let schema = logical_schema?;
    let mut changed = false;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let features = ColumnFeatures::from_field(field);
            let mut metadata = field.metadata().clone();
            if features.is_not_null_constraint() {
                changed = true;
                metadata.remove(ColumnFeatureKey::NotNullConstraint.as_str());
                let mut output = Field::new(field.name().clone(), field.data_type().clone(), false);
                if !metadata.is_empty() {
                    output = output.with_metadata(metadata);
                }
                output
            } else {
                field.as_ref().clone()
            }
        })
        .collect::<Vec<_>>();
    changed.then(|| Arc::new(Schema::new(fields)))
}

fn extract_identity_columns(
    logical_schema: Option<&DFSchema>,
) -> HashMap<String, sail_common_datafusion::catalog::CatalogTableColumnIdentity> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            ColumnFeatures::from_field(field)
                .identity()
                .map(|identity| (field.name().clone(), identity))
        })
        .collect()
}

fn delta_struct_types_match(
    existing: &StructType,
    new: &StructType,
    check_nullability: bool,
) -> bool {
    existing.fields().len() == new.fields().len()
        && existing.fields().zip(new.fields()).all(|(e, n)| {
            e.name().eq_ignore_ascii_case(n.name())
                && (!check_nullability || e.is_nullable() == n.is_nullable())
                && delta_data_types_match(e.data_type(), n.data_type(), check_nullability)
        })
}

fn delta_data_types_match(
    existing: &crate::spec::DataType,
    new: &crate::spec::DataType,
    check_nullability: bool,
) -> bool {
    use crate::spec::DataType;
    match (existing, new) {
        (DataType::Primitive(e), DataType::Primitive(n)) => e == n,
        (DataType::Array(e), DataType::Array(n)) => {
            (!check_nullability || e.contains_null() == n.contains_null())
                && delta_data_types_match(e.element_type(), n.element_type(), check_nullability)
        }
        (DataType::Map(e), DataType::Map(n)) => {
            (!check_nullability || e.value_contains_null() == n.value_contains_null())
                && delta_data_types_match(e.key_type(), n.key_type(), check_nullability)
                && delta_data_types_match(e.value_type(), n.value_type(), check_nullability)
        }
        (DataType::Struct(e), DataType::Struct(n)) => {
            delta_struct_types_match(e, n, check_nullability)
        }
        (DataType::Variant(_), DataType::Variant(_)) => true,
        _ => false,
    }
}

fn delta_struct_is_merge_subset(existing: &StructType, new: &StructType) -> bool {
    new.fields().all(|n| {
        existing
            .field(n.name())
            .is_some_and(|e| delta_data_type_is_merge_subset(e.data_type(), n.data_type()))
    })
}

fn delta_data_type_is_merge_subset(
    existing: &crate::spec::DataType,
    new: &crate::spec::DataType,
) -> bool {
    use crate::spec::DataType;
    match (existing, new) {
        (DataType::Primitive(e), DataType::Primitive(n)) => e == n,
        (DataType::Array(e), DataType::Array(n)) => {
            delta_data_type_is_merge_subset(e.element_type(), n.element_type())
        }
        (DataType::Map(e), DataType::Map(n)) => {
            delta_data_type_is_merge_subset(e.key_type(), n.key_type())
                && delta_data_type_is_merge_subset(e.value_type(), n.value_type())
        }
        (DataType::Struct(e), DataType::Struct(n)) => delta_struct_is_merge_subset(e, n),
        (DataType::Variant(_), DataType::Variant(_)) => true,
        _ => false,
    }
}

enum NonCatalogManagedBaseline<'a> {
    Snapshot(&'a DeltaSnapshot),
    CatalogFallback(&'a ExistingCatalogSchema),
}

fn struct_fields_partition_last<'a>(
    schema: &'a StructType,
    partition_columns: &[String],
) -> Vec<&'a StructField> {
    if partition_columns.is_empty() {
        return schema.fields().collect();
    }
    let mut non_partition = Vec::with_capacity(schema.fields().len());
    let mut partition = Vec::with_capacity(partition_columns.len());
    for field in schema.fields() {
        if !partition_columns
            .iter()
            .any(|col| col.eq_ignore_ascii_case(field.name()))
        {
            non_partition.push(field);
        }
    }
    for col in partition_columns {
        if let Some(field) = schema
            .fields()
            .find(|field| field.name().eq_ignore_ascii_case(col))
        {
            partition.push(field);
        }
    }
    non_partition.extend(partition);
    non_partition
}

fn delta_top_level_fields_match(
    existing: &StructType,
    existing_partitions: &[String],
    new: &StructType,
    new_partitions: &[String],
    check_nullability: bool,
) -> bool {
    if existing.fields().len() != new.fields().len() {
        return false;
    }
    let existing_fields = struct_fields_partition_last(existing, existing_partitions);
    let new_fields = struct_fields_partition_last(new, new_partitions);
    existing_fields.len() == existing.fields().len()
        && new_fields.len() == new.fields().len()
        && existing_fields.into_iter().zip(new_fields).all(|(e, n)| {
            e.name().eq_ignore_ascii_case(n.name())
                && (!check_nullability || e.is_nullable() == n.is_nullable())
                && delta_data_types_match(e.data_type(), n.data_type(), check_nullability)
        })
}

fn existing_catalog_schema_to_delta(
    catalog_schema: &ExistingCatalogSchema,
) -> Result<Option<StructType>> {
    if catalog_schema.columns.is_empty() {
        return Ok(None);
    }
    let fields = catalog_schema
        .columns
        .iter()
        .map(|(name, data_type, nullable, metadata)| {
            let mut field = Field::new(name.clone(), data_type.clone(), *nullable);
            if !metadata.is_empty() {
                field = field.with_metadata(
                    metadata
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<HashMap<_, _>>(),
                );
            }
            with_variant_extension_if_marked_storage(field)
        })
        .collect::<Vec<_>>();
    let arrow = Arc::new(Schema::new(fields));
    let normalized = normalize_delta_schema(&arrow);
    let delta_schema = StructType::try_from(normalized.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(Some(delta_schema))
}

/// Rejects replacing or schema-overwriting a Unity Catalog Delta table whose commits
/// bypass Unity Catalog (`!snapshot.protocol().is_catalog_managed()`) when the replacement
/// changes columns or partitioning.
fn ensure_non_catalog_managed_replace_keeps_schema(
    lakehouse: &LakehouseExecutionContext,
    baseline: NonCatalogManagedBaseline<'_>,
    new_schema: &SchemaRef,
    new_partition_columns: &[String],
    check_nullability: bool,
    merge_subset_only: bool,
) -> Result<()> {
    let (existing_schema, existing_partitions): (Option<StructType>, &[String]) = match baseline {
        NonCatalogManagedBaseline::Snapshot(snapshot) => (
            Some(
                snapshot
                    .metadata()
                    .parse_schema()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            ),
            snapshot.metadata().partition_columns().as_slice(),
        ),
        NonCatalogManagedBaseline::CatalogFallback(catalog) => (
            existing_catalog_schema_to_delta(catalog)?,
            catalog.partition_by.as_slice(),
        ),
    };
    let same_partitioning = existing_partitions.len() == new_partition_columns.len()
        && existing_partitions
            .iter()
            .zip(new_partition_columns)
            .all(|(existing, new)| existing.eq_ignore_ascii_case(new));
    let same_columns = match existing_schema.as_ref() {
        None => true,
        Some(existing) => {
            let normalized_new = normalize_delta_schema(new_schema);
            let new_delta_schema = StructType::try_from(normalized_new.as_ref())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if merge_subset_only {
                delta_struct_is_merge_subset(existing, &new_delta_schema)
            } else {
                delta_top_level_fields_match(
                    existing,
                    existing_partitions,
                    &new_delta_schema,
                    new_partition_columns,
                    check_nullability,
                )
            }
        }
    };
    if same_columns && same_partitioning {
        return Ok(());
    }
    not_impl_err!(
        "Unity Catalog cannot change the columns or the partitioning of table {} with \
         REPLACE, since it does not manage the commits of the table. Drop the table and \
         create it with the new columns instead.",
        sail_catalog::utils::quote_names_if_needed(lakehouse.catalog_table())
    )
}

/// Extracts and removes any case-insensitive `comment` table property from `configuration`.
/// An exact lowercase `"comment"` entry (used by SQL `COMMENT '...'` clauses) takes
/// precedence over other casing variants such as `"COMMENT"` or `"Comment"`.
fn extract_table_comment(configuration: &mut HashMap<String, String>) -> Option<String> {
    let mut description = configuration.remove("comment");
    let mut other_keys: Vec<String> = configuration
        .keys()
        .filter(|key| key.eq_ignore_ascii_case("comment"))
        .cloned()
        .collect();
    other_keys.sort();
    for key in other_keys {
        if let Some(value) = configuration.remove(&key)
            && description.is_none()
        {
            description = Some(value);
        }
    }
    description
}

/// The table definition that a write gives an existing table that it replaces, from the
/// properties of the statement, with the property rules of REPLACE.
fn delta_write_replacement(
    ctx: &dyn Session,
    snapshot: &crate::table::DeltaSnapshot,
    table_properties: &HashMap<String, String>,
) -> Result<DeltaTableReplacement> {
    let mut configuration = canonicalize_and_validate_table_properties(table_properties)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    validate_delta_retention_properties(ctx.config(), &configuration)?;
    let description = extract_table_comment(&mut configuration);
    let is_catalog_managed = snapshot.protocol().is_catalog_managed();
    let configuration = if is_catalog_managed {
        delta_catalog_managed_create_table_properties(configuration.into_iter().collect())
            .into_iter()
            .collect()
    } else {
        configuration
    };
    let mut configuration =
        delta_replace_configuration(snapshot, is_catalog_managed, configuration)?;
    crate::transaction::row_tracking::add_materialized_column_names(&mut configuration);
    Ok(DeltaTableReplacement {
        configuration,
        description,
    })
}

fn resolve_delta_metadata_configuration(
    table_properties: &HashMap<String, String>,
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    // Explicit option aliases are canonicalized by the splitter; metadata's custom keys are literal.
    let is_delta_property = |key: &str| key.to_ascii_lowercase().starts_with("delta.");
    let mut configuration = canonicalize_and_validate_table_properties(
        table_properties
            .iter()
            .filter(|(key, _)| is_delta_property(key))
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )?;
    configuration.extend(
        table_properties
            .iter()
            .filter(|(key, _)| !is_delta_property(key))
            .map(|(key, value)| (key.clone(), value.clone())),
    );
    Ok(configuration)
}

pub fn split_delta_write_options_and_table_properties(
    options: Vec<OptionLayer>,
) -> Result<(Vec<OptionLayer>, HashMap<String, String>)> {
    let mut option_table_properties = Vec::new();
    let mut explicit_table_properties = Vec::new();
    let clean_options = options
        .into_iter()
        .map(|layer| match layer {
            OptionLayer::OptionList { items } => {
                let mut clean_items = Vec::with_capacity(items.len());
                for (key, value) in items {
                    if key.eq_ignore_ascii_case(CATALOG_TABLE_OPTION) {
                        return plan_err!(
                            "Delta write option `{CATALOG_TABLE_OPTION}` is reserved for internal use"
                        );
                    } else if let Some(property_key) = route_table_property_key(&key) {
                        let property_key =
                            crate::spec::properties::canonicalize_alter_table_property_key(
                                &property_key,
                            );
                        option_table_properties.push((property_key, value));
                    } else {
                        clean_items.push((key, value));
                    }
                }
                Ok((!clean_items.is_empty()).then_some(OptionLayer::OptionList { items: clean_items }))
            }
            OptionLayer::TablePropertyList { items } => {
                let mut clean_items = Vec::with_capacity(items.len());
                for (key, value) in items {
                    if key.eq_ignore_ascii_case(CATALOG_TABLE_OPTION) {
                        return plan_err!(
                            "Delta table property `{CATALOG_TABLE_OPTION}` is reserved for internal use"
                        );
                    } else if key.to_ascii_lowercase().starts_with("delta.") {
                        let property_key =
                            crate::spec::properties::canonicalize_alter_table_property_key(&key);
                        explicit_table_properties.push((property_key, value));
                    } else if key.starts_with("option.") {
                        // Write option from the OPTIONS clause; keep in clean items
                        // so the caller can resolve it as a data-source write option.
                        clean_items.push((key, value));
                    } else {
                        // Custom user table property (e.g. from TBLPROPERTIES); include
                        // it in the Delta metadata configuration as-is.
                        explicit_table_properties.push((key, value));
                    }
                }
                Ok((!clean_items.is_empty())
                    .then_some(OptionLayer::TablePropertyList { items: clean_items }))
            }
            other => Ok(Some(other)),
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    let mut table_properties =
        HashMap::with_capacity(option_table_properties.len() + explicit_table_properties.len());
    table_properties.extend(option_table_properties);
    merge_explicit_table_properties(&mut table_properties, explicit_table_properties);
    Ok((clean_options, table_properties))
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};

    use super::*;

    #[test]
    fn write_replacement_follows_replace_property_rules() -> Result<()> {
        let schema = StructType::try_new(vec![StructField::new(
            "id",
            crate::spec::DataType::LONG,
            true,
        )])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = metadata_for_create_with_struct_type(
            schema,
            vec![],
            0,
            HashMap::from([
                (DELTA_UNITY_TABLE_ID_KEY.to_string(), "table-id".to_string()),
                (
                    "delta.enableInCommitTimestamps".to_string(),
                    "true".to_string(),
                ),
                ("delta.checkpointPolicy".to_string(), "v2".to_string()),
                ("team".to_string(), "a".to_string()),
            ]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let snapshot = crate::physical_plan::metadata_only_snapshot(
            protocol_with_catalog_managed(&crate::spec::Protocol::new(
                3,
                7,
                Some(vec![]),
                Some(vec![]),
            )),
            metadata,
        )?;
        let state = datafusion::prelude::SessionContext::new().state();
        let properties = |items: &[(&str, &str)]| {
            items
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<HashMap<_, _>>()
        };

        let replacement = delta_write_replacement(
            &state,
            &snapshot,
            &properties(&[("comment", "replaced"), ("owner-team", "b")]),
        )?;
        assert_eq!(replacement.description.as_deref(), Some("replaced"));
        assert_eq!(
            replacement.configuration,
            properties(&[
                (DELTA_UNITY_TABLE_ID_KEY, "table-id"),
                ("delta.enableInCommitTimestamps", "true"),
                ("delta.checkpointPolicy", "v2"),
                ("owner-team", "b"),
            ])
        );

        let error = delta_write_replacement(
            &state,
            &snapshot,
            &properties(&[("delta.checkpointPolicy", "classic")]),
        )
        .map(|_| ())
        .map_err(|e| e.to_string());
        assert!(
            error.as_ref().is_err_and(|e| e
                .contains("requires the table property delta.checkpointPolicy=v2")),
            "{error:?}"
        );
        Ok(())
    }

    #[test]
    fn unity_fixed_properties_are_kept() {
        let existing = HashMap::from([
            ("delta.checkpointPolicy".to_string(), "v2".to_string()),
            (
                "delta.enableDeletionVectors".to_string(),
                "true".to_string(),
            ),
        ]);
        let check = |changes: &[(&str, Option<&str>)]| {
            ensure_unity_fixed_properties_kept(&existing, changes.iter().copied())
                .map_err(|e| e.to_string())
        };
        assert!(check(&[]).is_ok());
        assert!(check(&[("delta.checkpointPolicy", Some("v2"))]).is_ok());
        assert!(check(&[("team", Some("a")), ("team", None)]).is_ok());
        // A fixed property that the table does not have can be set.
        assert!(check(&[("delta.checkpoint.writeStatsAsJson", Some("false"))]).is_ok());
        let error = check(&[("DELTA.CHECKPOINTPOLICY", Some("classic"))]);
        assert!(
            error.as_ref().is_err_and(|e| e.contains(
                "requires the table property delta.checkpointPolicy=v2 \
                 for managed Delta tables, but it is set to classic"
            )),
            "{error:?}"
        );
        let error = check(&[("delta.enableDeletionVectors", None)]);
        assert!(
            error.as_ref().is_err_and(
                |e| e.contains("requires the table property delta.enableDeletionVectors=true")
            ),
            "{error:?}"
        );
    }

    #[test]
    fn replace_where_selects_only_column_bearing_conjuncts() {
        let column = col("p").eq(lit(1));
        let null = lit(ScalarValue::Boolean(None));
        for (expr, expected) in [
            (lit(true), vec![]),
            (lit(false), vec![]),
            (null.clone(), vec![]),
            (column.clone().and(lit(false)), vec![column.clone()]),
            (lit(false).and(column.clone()), vec![column.clone()]),
            (column.clone().and(null.clone()), vec![column.clone()]),
            (
                column.clone().or(null.clone()),
                vec![column.clone().or(null)],
            ),
            (
                column.clone().and(col("v").gt(lit(0))),
                vec![column, col("v").gt(lit(0))],
            ),
        ] {
            let condition = ExprWithSource::new(expr, Some("original predicate".to_string()));
            let constraints = replace_where_constraints(&condition);
            assert_eq!(
                constraints
                    .iter()
                    .map(|c| c.expr.clone())
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(
                constraints
                    .iter()
                    .all(|c| c.expression == "original predicate"
                        && c.violation == DeltaConstraintViolation::ReplaceWhere)
            );
        }
    }

    #[test]
    fn test_split_delta_write_options_and_table_properties() -> Result<()> {
        let options = vec![
            OptionLayer::OptionList {
                items: vec![
                    ("mergeSchema".to_string(), "true".to_string()),
                    ("column_mapping_mode".to_string(), "name".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("delta.appendOnly".to_string(), "true".to_string()),
                    ("targetFileSize".to_string(), "10".to_string()),
                ],
            },
        ];

        let (clean_options, table_properties) =
            split_delta_write_options_and_table_properties(options)?;

        assert_eq!(clean_options.len(), 2);
        match &clean_options[0] {
            OptionLayer::OptionList { items } => {
                assert_eq!(items, &[("mergeSchema".to_string(), "true".to_string())]);
            }
            _ => unreachable!("expected OptionList"),
        }
        match &clean_options[1] {
            OptionLayer::OptionList { items } => {
                assert_eq!(items, &[("targetFileSize".to_string(), "10".to_string())]);
            }
            _ => unreachable!("expected OptionList"),
        }
        assert_eq!(
            table_properties.get("delta.columnMapping.mode"),
            Some(&"name".to_string())
        );
        assert_eq!(
            table_properties.get("delta.appendOnly"),
            Some(&"true".to_string())
        );
        Ok(())
    }

    #[test]
    fn test_split_delta_write_options_and_table_properties_from_table_property_list() -> Result<()>
    {
        // Simulate a TablePropertyList as produced for an existing catalog table.
        // It may contain:
        //   - known delta properties (e.g. delta.appendOnly) -> routed to table_properties
        //   - option.* write options stored from the OPTIONS clause -> kept in clean items
        //   - custom user TBLPROPERTIES (e.g. my.tag) -> forwarded to table_properties as-is
        let options = vec![
            OptionLayer::TablePropertyList {
                items: vec![
                    ("delta.appendOnly".to_string(), "true".to_string()),
                    ("option.target_file_size".to_string(), "50000".to_string()),
                    ("my.tag".to_string(), "custom-value".to_string()),
                    ("keep.me".to_string(), "yes".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![("path".to_string(), "/tmp/table".to_string())],
            },
        ];

        let (clean_options, table_properties) =
            split_delta_write_options_and_table_properties(options)?;

        // delta.appendOnly routes to table_properties; option.* stays in clean items;
        // custom properties (my.tag, keep.me) also go to table_properties.
        assert_eq!(
            table_properties.get("delta.appendOnly"),
            Some(&"true".to_string())
        );
        assert_eq!(
            table_properties.get("my.tag"),
            Some(&"custom-value".to_string())
        );
        assert_eq!(table_properties.get("keep.me"), Some(&"yes".to_string()));
        // option.target_file_size should NOT be in table_properties
        assert_eq!(table_properties.get("option.target_file_size"), None);

        // option.target_file_size and path remain as clean items
        assert_eq!(clean_options.len(), 2);
        match &clean_options[0] {
            OptionLayer::TablePropertyList { items } => {
                assert_eq!(
                    items,
                    &[("option.target_file_size".to_string(), "50000".to_string())]
                );
            }
            _ => unreachable!("expected TablePropertyList"),
        }
        match &clean_options[1] {
            OptionLayer::OptionList { items } => {
                assert_eq!(items, &[("path".to_string(), "/tmp/table".to_string())]);
            }
            _ => unreachable!("expected OptionList"),
        }
        Ok(())
    }

    #[test]
    fn test_catalog_table_option_is_reserved_for_delta_options() {
        let options = vec![OptionLayer::OptionList {
            items: vec![
                (
                    CATALOG_TABLE_OPTION.to_string(),
                    r#"["catalog","schema","table"]"#.to_string(),
                ),
                ("path".to_string(), "/tmp/table".to_string()),
            ],
        }];

        let result = split_delta_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn test_catalog_table_option_is_reserved_for_table_properties() {
        let options = vec![OptionLayer::TablePropertyList {
            items: vec![(
                CATALOG_TABLE_OPTION.to_string(),
                r#"["catalog","schema","table"]"#.to_string(),
            )],
        }];

        let result = split_delta_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn preview_type_widening_guard_removes_implicit_stable_upgrade() {
        let existing = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::TypeWideningPreview]),
            Some(vec![TableFeature::TypeWideningPreview]),
        );
        let desired = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::TypeWidening]),
            Some(vec![
                TableFeature::AllowColumnDefaults,
                TableFeature::TypeWidening,
            ]),
        );

        let adjusted = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            &existing,
            &desired,
            &HashMap::new(),
        );

        assert!(!adjusted.has_reader_feature(&TableFeature::TypeWidening));
        assert!(!adjusted.has_writer_feature(&TableFeature::TypeWidening));
        assert!(adjusted.has_writer_feature(&TableFeature::AllowColumnDefaults));
    }

    #[test]
    fn append_only_protocol_upgrade_respects_legacy_and_table_feature_versions()
    -> crate::spec::DeltaResult<()> {
        let metadata = crate::schema::metadata_for_create_with_struct_type(
            StructType::try_new([StructField::nullable("id", DeltaDataType::INTEGER)])?,
            vec![],
            0,
            HashMap::from([("delta.appendOnly".to_string(), "true".to_string())]),
        )?;
        let desired = Protocol::new(1, 2, None, None);

        let legacy_v2 = append_only_protocol_for_existing_table(
            &Protocol::new(1, 2, None, None),
            &desired,
            &metadata,
        );
        assert_eq!(legacy_v2, desired);

        let upgraded_v1 = append_only_protocol_for_existing_table(
            &Protocol::new(1, 1, None, None),
            &desired,
            &metadata,
        );
        assert_eq!(upgraded_v1.min_writer_version(), 7);
        assert!(upgraded_v1.has_writer_feature(&TableFeature::AppendOnly));

        let existing_v7 = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::V2Checkpoint]),
            Some(vec![TableFeature::V2Checkpoint]),
        );
        let explicit_v7 =
            append_only_protocol_for_existing_table(&existing_v7, &desired, &metadata);
        let (merged, upgraded) = merge_protocol_for_upgrade(&existing_v7, &explicit_v7);
        assert!(upgraded);
        assert!(merged.has_writer_feature(&TableFeature::V2Checkpoint));
        assert!(merged.has_writer_feature(&TableFeature::AppendOnly));
        Ok(())
    }

    #[test]
    fn preview_type_widening_guard_preserves_explicit_stable_request() {
        let existing = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::TypeWideningPreview]),
            Some(vec![TableFeature::TypeWideningPreview]),
        );
        let desired = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::TypeWidening]),
            Some(vec![TableFeature::TypeWidening]),
        );
        let configuration = HashMap::from([(
            "delta.feature.typeWidening".to_string(),
            "supported".to_string(),
        )]);

        let adjusted = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            &existing,
            &desired,
            &configuration,
        );

        assert!(adjusted.has_reader_feature(&TableFeature::TypeWidening));
        assert!(adjusted.has_writer_feature(&TableFeature::TypeWidening));
    }

    /// Creates the metadata of a Unity Catalog managed table in memory and returns the result
    /// with the actions of version 0.
    /// A nullable column of 64-bit integers.
    fn long_column(name: &str) -> LakeSourceCreateTableColumn {
        LakeSourceCreateTableColumn {
            metadata: Default::default(),
            name: name.to_string(),
            data_type: ArrowDataType::Int64,
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        }
    }

    async fn create_unity_managed_table_metadata(
        properties: Vec<(&str, &str)>,
        required_protocol: Option<serde_json::Value>,
    ) -> Result<(LakeSourceCreateTableResult, Vec<serde_json::Value>)> {
        let columns = vec![long_column("id")];
        create_unity_managed_table_metadata_with_columns(columns, properties, required_protocol)
            .await
    }

    async fn create_unity_managed_table_metadata_with_columns(
        columns: Vec<LakeSourceCreateTableColumn>,
        properties: Vec<(&str, &str)>,
        required_protocol: Option<serde_json::Value>,
    ) -> Result<(LakeSourceCreateTableResult, Vec<serde_json::Value>)> {
        use object_store::ObjectStoreExt;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };

        let store = Arc::new(object_store::memory::InMemory::new());
        let runtime_env = Arc::new(RuntimeEnv::default());
        runtime_env.register_object_store(
            &parse_location_to_url("memory:///staging/t")?,
            store.clone(),
        );
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["main".to_string(), "default".to_string(), "t".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("memory:///staging/t".to_string()),
            },
            LakehouseOperation::Create,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let result = DeltaLakeSource
            .create_table_metadata(
                runtime_env,
                &SessionConfig::new(),
                LakeSourceCreateTableInfo {
                    path: "memory:///staging/t".to_string(),
                    columns,
                    comment: None,
                    partition_by: vec![],
                    properties: properties
                        .into_iter()
                        .map(|(key, value)| (key.to_string(), value.to_string()))
                        .collect(),
                    replace: false,
                    lakehouse_table: Some(context),
                    staging_table_id: None,
                    required_protocol: required_protocol
                        .map(serde_json::from_value)
                        .transpose()
                        .map_err(|e| DataFusionError::External(Box::new(e)))?,
                },
            )
            .await?;
        let commit =
            object_store::path::Path::from("staging/t/_delta_log/00000000000000000000.json");
        let actions = match store.get(&commit).await {
            Ok(commit) => {
                let commit = commit.bytes().await?;
                serde_json::Deserializer::from_slice(&commit)
                    .into_iter::<serde_json::Value>()
                    .collect::<serde_json::Result<Vec<_>>>()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            }
            Err(object_store::Error::NotFound { .. }) => vec![],
            Err(e) => return Err(e.into()),
        };
        Ok((result, actions))
    }

    fn find_action<'a>(
        actions: &'a [serde_json::Value],
        name: &str,
    ) -> Result<&'a serde_json::Value> {
        actions
            .iter()
            .find_map(|action| action.get(name))
            .ok_or_else(|| DataFusionError::Internal(format!("missing {name} action")))
    }

    fn sorted_strings(value: &serde_json::Value) -> Vec<&str> {
        let mut values = value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .collect::<Vec<_>>();
        values.sort();
        values
    }

    #[tokio::test]
    async fn unity_staged_table_version_0_has_required_protocol_and_properties() -> Result<()> {
        let required_protocol = serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged", "deletionVectors", "v2Checkpoint"],
            "writerFeatures": [
                "catalogManaged", "deletionVectors", "inCommitTimestamp", "v2Checkpoint"
            ]
        });
        let (result, actions) = create_unity_managed_table_metadata(
            vec![
                ("owner", "sail"),
                ("io.unitycatalog.tableId", "table-id"),
                ("delta.checkpointPolicy", "v2"),
                ("delta.enableDeletionVectors", "true"),
                ("delta.checkpoint.writeStatsAsStruct", "true"),
                ("delta.checkpoint.writeStatsAsJson", "true"),
                ("delta.feature.appendOnly", "supported"),
            ],
            Some(required_protocol),
        )
        .await?;

        let protocol = find_action(&actions, "protocol")?;
        assert_eq!(protocol["minReaderVersion"], 3);
        assert_eq!(protocol["minWriterVersion"], 7);
        assert_eq!(
            sorted_strings(&protocol["readerFeatures"]),
            vec![
                "catalogManaged",
                "deletionVectors",
                "v2Checkpoint",
                "vacuumProtocolCheck"
            ]
        );
        assert_eq!(
            sorted_strings(&protocol["writerFeatures"]),
            vec![
                "appendOnly",
                "catalogManaged",
                "deletionVectors",
                "inCommitTimestamp",
                "invariants",
                "v2Checkpoint",
                "vacuumProtocolCheck"
            ]
        );
        let metadata = find_action(&actions, "metaData")?;
        assert_eq!(
            metadata["configuration"],
            serde_json::json!({
                "delta.checkpoint.writeStatsAsJson": "true",
                "delta.checkpoint.writeStatsAsStruct": "true",
                "delta.checkpointPolicy": "v2",
                "delta.enableDeletionVectors": "true",
                "delta.enableInCommitTimestamps": "true",
                "io.unitycatalog.tableId": "table-id"
            })
        );
        let in_commit_timestamp = &find_action(&actions, "commitInfo")?["inCommitTimestamp"];
        assert!(in_commit_timestamp.is_i64(), "{in_commit_timestamp}");

        // The result reports version 0 as it is written for registering the table.
        assert!(result.properties.is_empty());
        let Some(create_commit) = result.created_metadata else {
            return plan_err!("missing created metadata");
        };
        fn to_json<T: serde::Serialize>(value: &T) -> Result<serde_json::Value> {
            serde_json::to_value(value).map_err(|e| DataFusionError::External(Box::new(e)))
        }
        assert_eq!(&to_json(&create_commit.protocol)?, protocol);
        assert_eq!(
            Some(create_commit.metadata.schema_string.as_str()),
            metadata["schemaString"].as_str()
        );
        assert_eq!(
            to_json(&create_commit.metadata.partition_columns)?,
            metadata["partitionColumns"]
        );
        assert_eq!(
            to_json(&create_commit.metadata.configuration)?,
            metadata["configuration"]
        );
        assert_eq!(
            create_commit.metadata.description.as_deref(),
            metadata["description"].as_str()
        );
        assert_eq!(
            Some(create_commit.in_commit_timestamp),
            in_commit_timestamp.as_i64()
        );
        Ok(())
    }

    fn staged_table_info(
        properties: Vec<(&str, &str)>,
        required_protocol: serde_json::Value,
    ) -> Result<LakeSourceCreateTableInfo> {
        Ok(LakeSourceCreateTableInfo {
            path: "memory:///staging/t".to_string(),
            columns: vec![long_column("id")],
            comment: None,
            partition_by: vec![],
            properties: properties
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
            replace: false,
            lakehouse_table: None,
            staging_table_id: None,
            required_protocol: Some(
                serde_json::from_value(required_protocol)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            ),
        })
    }

    /// The first commit of a write to a staged table creates the table with the protocol
    /// and the metadata that CREATE TABLE creates it with.
    #[tokio::test]
    async fn unity_staged_table_write_has_the_protocol_and_metadata_of_create_table() -> Result<()>
    {
        let required_protocol = serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged", "deletionVectors", "v2Checkpoint"],
            "writerFeatures": [
                "catalogManaged", "deletionVectors", "inCommitTimestamp", "v2Checkpoint"
            ]
        });
        let properties = vec![
            ("owner", "sail"),
            ("io.unitycatalog.tableId", "table-id"),
            ("delta.checkpointPolicy", "v2"),
            ("delta.enableDeletionVectors", "true"),
            ("delta.feature.appendOnly", "supported"),
        ];
        let (_, actions) = create_unity_managed_table_metadata(
            properties.clone(),
            Some(required_protocol.clone()),
        )
        .await?;
        let (protocol, metadata) = staged_table_protocol_and_metadata(
            &SessionConfig::new(),
            &staged_table_info(properties, required_protocol)?,
        )?;

        let protocol =
            serde_json::to_value(&protocol).map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert_eq!(&protocol, find_action(&actions, "protocol")?);
        let created = find_action(&actions, "metaData")?;
        let metadata =
            serde_json::to_value(&metadata).map_err(|e| DataFusionError::External(Box::new(e)))?;
        for key in [
            "schemaString",
            "partitionColumns",
            "configuration",
            "description",
        ] {
            assert_eq!(metadata.get(key), created.get(key), "{key}");
        }
        Ok(())
    }

    /// Version 0 of a staged table that is written with the data of the write reports the
    /// row ID high-water mark of the data, which the catalog registers the table with.
    #[tokio::test]
    async fn unity_staged_table_version_0_with_data_reports_the_row_id_high_water_mark()
    -> Result<()> {
        let required_protocol = serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged"],
            "writerFeatures": ["catalogManaged", "domainMetadata", "inCommitTimestamp", "rowTracking"]
        });
        let (protocol, metadata) = staged_table_protocol_and_metadata(
            &SessionConfig::new(),
            &staged_table_info(
                vec![
                    ("io.unitycatalog.tableId", "table-id"),
                    ("delta.enableRowTracking", "true"),
                ],
                required_protocol,
            )?,
        )?;
        let table_url = parse_location_to_url("memory:///staging/t")?;
        let store = Arc::new(object_store::memory::InMemory::new());
        let log_store =
            create_delta_table_with_object_store(table_url.clone(), store, Default::default())
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .log_store();
        let add = |path: &str, rows: i64| {
            CommitAction::Add(crate::spec::Add {
                path: path.to_string(),
                size: 1,
                data_change: true,
                stats: Some(format!(r#"{{"numRecords":{rows}}}"#)),
                ..Default::default()
            })
        };
        let operation = DeltaOperation::Create {
            mode: SaveMode::ErrorIfExists,
            location: table_url.to_string(),
            protocol: Box::new(protocol.clone()),
            metadata: Box::new(metadata.clone()),
        };
        CommitBuilder::from(CommitProperties::default())
            .with_actions(vec![
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(metadata),
                add("a.parquet", 2),
                add("b.parquet", 3),
            ])
            .build(None, log_store.clone(), operation)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let created = unity_create_commit(log_store.as_ref()).await?;
        assert_eq!(created.row_id_high_water_mark, Some(4));
        assert!(
            created
                .protocol
                .writer_features
                .is_some_and(|features| features.iter().any(|feature| feature == "rowTracking"))
        );
        assert_eq!(
            created
                .metadata
                .configuration
                .get("io.unitycatalog.tableId"),
            Some(&"table-id".to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn unity_staged_table_with_required_row_tracking() -> Result<()> {
        let required_protocol = serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged"],
            "writerFeatures": ["catalogManaged", "domainMetadata", "inCommitTimestamp", "rowTracking"]
        });
        let (_, actions) = create_unity_managed_table_metadata(
            vec![
                ("io.unitycatalog.tableId", "table-id"),
                ("delta.enableRowTracking", "true"),
            ],
            Some(required_protocol),
        )
        .await?;
        let writer_features = &find_action(&actions, "protocol")?["writerFeatures"];
        let writer_features = sorted_strings(writer_features);
        assert!(
            writer_features.contains(&"rowTracking"),
            "{writer_features:?}"
        );
        assert!(
            writer_features.contains(&"domainMetadata"),
            "{writer_features:?}"
        );
        let configuration = &find_action(&actions, "metaData")?["configuration"];
        assert_eq!(configuration["delta.enableRowTracking"], "true");
        for (key, prefix) in [
            (
                "delta.rowTracking.materializedRowIdColumnName",
                "_row-id-col-",
            ),
            (
                "delta.rowTracking.materializedRowCommitVersionColumnName",
                "_row-commit-version-col-",
            ),
        ] {
            assert!(
                configuration[key]
                    .as_str()
                    .is_some_and(|name| name.starts_with(prefix)),
                "{configuration}"
            );
        }
        Ok(())
    }

    /// A staged table is created with the column mapping of the schema that the data of
    /// the write is written with.
    /// A write option that sets a Delta table property is a property of the table that
    /// the write creates, and a table property with the same name takes precedence.
    #[tokio::test]
    async fn unity_staged_table_has_the_table_properties_of_the_write_options() -> Result<()> {
        let (_, actions) = create_unity_managed_table_metadata(
            vec![
                ("io.unitycatalog.tableId", "table-id"),
                ("option.delta.appendOnly", "true"),
                ("option.delta.logRetentionDuration", "interval 10 days"),
                ("delta.logRetentionDuration", "interval 20 days"),
                ("option.mergeSchema", "true"),
                ("option.path", "memory:///staging/t"),
            ],
            None,
        )
        .await?;
        let metadata = find_action(&actions, "metaData")?;
        let configuration = &metadata["configuration"];
        assert_eq!(configuration["delta.appendOnly"], "true", "{configuration}");
        assert_eq!(
            configuration["delta.logRetentionDuration"], "interval 20 days",
            "{configuration}"
        );
        let Some(keys) = configuration.as_object() else {
            return plan_err!("expected a configuration: {configuration}");
        };
        assert!(
            !keys.keys().any(|key| key.starts_with("option.")
                || key.eq_ignore_ascii_case("mergeSchema")
                || key == "path"),
            "{configuration}"
        );
        let protocol = find_action(&actions, "protocol")?;
        assert!(
            protocol["writerFeatures"]
                .as_array()
                .is_some_and(|features| features.iter().any(|feature| feature == "appendOnly")),
            "{protocol}"
        );
        Ok(())
    }

    /// A required protocol whose table features do not match its versions is rejected,
    /// rather than merged without the table features.
    #[tokio::test]
    async fn unity_staged_table_rejects_invalid_required_protocol() -> Result<()> {
        for required_protocol in [
            serde_json::json!({
                "minReaderVersion": 2,
                "minWriterVersion": 5,
                "readerFeatures": ["futureFeature"]
            }),
            serde_json::json!({
                "minReaderVersion": 3,
                "minWriterVersion": 5,
                "readerFeatures": ["futureFeature"]
            }),
            serde_json::json!({
                "minReaderVersion": 2,
                "minWriterVersion": 7,
                "readerFeatures": ["futureFeature"],
                "writerFeatures": ["futureFeature"]
            }),
            serde_json::json!({
                "minReaderVersion": 1,
                "minWriterVersion": 7,
                "readerFeatures": [],
                "writerFeatures": []
            }),
            serde_json::json!({
                "minReaderVersion": 1,
                "minWriterVersion": 2,
                "readerFeatures": [],
                "writerFeatures": []
            }),
        ] {
            let result = create_unity_managed_table_metadata(
                vec![("io.unitycatalog.tableId", "table-id")],
                Some(required_protocol.clone()),
            )
            .await;
            let Err(error) = result else {
                return plan_err!("expected an error for {required_protocol}");
            };
            assert!(matches!(error, DataFusionError::Plan(_)), "{error:?}");
            assert!(
                error
                    .to_string()
                    .contains("invalid Delta protocol required by Unity Catalog"),
                "{error}"
            );
        }

        // A legacy protocol without table features is valid.
        let (result, actions) = create_unity_managed_table_metadata(
            vec![("io.unitycatalog.tableId", "table-id")],
            Some(serde_json::json!({"minReaderVersion": 1, "minWriterVersion": 2})),
        )
        .await?;
        assert!(result.created_metadata.is_some());
        let protocol = find_action(&actions, "protocol")?;
        assert_eq!(protocol["minReaderVersion"], 3);
        assert_eq!(protocol["minWriterVersion"], 7);
        Ok(())
    }

    /// A staged table that the catalog requires the clustering table feature for is a
    /// clustered table without clustering columns, which the catalog is told.
    #[tokio::test]
    async fn unity_staged_table_with_required_clustering() -> Result<()> {
        let required_protocol = serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged"],
            "writerFeatures": ["catalogManaged", "clustering", "domainMetadata", "inCommitTimestamp"]
        });
        let (result, actions) = create_unity_managed_table_metadata(
            vec![("io.unitycatalog.tableId", "table-id")],
            Some(required_protocol),
        )
        .await?;
        let protocol = find_action(&actions, "protocol")?;
        assert!(
            protocol["writerFeatures"]
                .as_array()
                .is_some_and(|features| features.iter().any(|feature| feature == "clustering")),
            "{protocol}"
        );
        let domain = find_action(&actions, "domainMetadata")?;
        assert_eq!(domain["domain"], "delta.clustering");
        assert_eq!(domain["configuration"], r#"{"clusteringColumns":[]}"#);
        let Some(created) = result.created_metadata else {
            return plan_err!("expected the created version");
        };
        assert_eq!(created.clustering_columns, Some(vec![]));
        assert_eq!(created.row_id_high_water_mark, None);
        Ok(())
    }

    #[tokio::test]
    async fn unity_staged_table_rejects_unsupported_required_features() -> Result<()> {
        for (features, unsupported) in [
            (vec!["catalogManaged", "icebergCompatV2"], "icebergCompatV2"),
            (vec!["catalogManaged", "futureFeature"], "futureFeature"),
        ] {
            let required_protocol = serde_json::json!({
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["catalogManaged"],
                "writerFeatures": features
            });
            let result = create_unity_managed_table_metadata(
                vec![("io.unitycatalog.tableId", "table-id")],
                Some(required_protocol),
            )
            .await;
            let Err(error) = result else {
                return plan_err!("expected an error for {unsupported}");
            };
            assert!(
                matches!(error, DataFusionError::NotImplemented(_)),
                "{error:?}"
            );
            assert!(
                error.to_string().contains(&format!(
                    "Delta table features required by Unity Catalog: {unsupported}"
                )),
                "{error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn unity_managed_table_version_0_without_required_protocol() -> Result<()> {
        let (result, actions) = create_unity_managed_table_metadata(
            vec![("io.unitycatalog.tableId", "table-id")],
            None,
        )
        .await?;
        assert!(result.properties.is_empty());
        assert!(result.created_metadata.is_none());
        let protocol = find_action(&actions, "protocol")?;
        assert_eq!(
            sorted_strings(&protocol["readerFeatures"]),
            vec!["catalogManaged", "vacuumProtocolCheck"]
        );
        assert_eq!(
            find_action(&actions, "metaData")?["configuration"],
            serde_json::json!({
                "delta.enableInCommitTimestamps": "true",
                "delta.feature.catalogManaged": "supported",
                "io.unitycatalog.tableId": "table-id"
            })
        );
        Ok(())
    }

    /// REPLACE can enable row tracking on a table without it, and a table with row tracking
    /// keeps the feature and the names of its materialized columns, as in Delta Spark.
    #[tokio::test]
    async fn replace_enables_and_retains_row_tracking() -> Result<()> {
        use object_store::ObjectStoreExt;

        let location = "memory:///path/t";
        let store = Arc::new(object_store::memory::InMemory::new());
        let runtime_env = Arc::new(RuntimeEnv::default());
        runtime_env.register_object_store(&parse_location_to_url(location)?, store.clone());
        let info = |properties: &[(&str, &str)], replace| LakeSourceCreateTableInfo {
            path: location.to_string(),
            columns: vec![long_column("id")],
            comment: None,
            partition_by: vec![],
            properties: properties
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
            replace,
            lakehouse_table: None,
            staging_table_id: None,
            required_protocol: None,
        };
        let commit = |version: i64| {
            let store = store.clone();
            async move {
                let commit = store
                    .get(&object_store::path::Path::from(format!(
                        "path/t/_delta_log/{version:020}.json"
                    )))
                    .await?
                    .bytes()
                    .await?;
                serde_json::Deserializer::from_slice(&commit)
                    .into_iter::<serde_json::Value>()
                    .collect::<serde_json::Result<Vec<_>>>()
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            }
        };
        let replace = |properties: &'static [(&'static str, &'static str)]| {
            let runtime_env = runtime_env.clone();
            async move {
                DeltaLakeSource
                    .create_table_metadata(
                        runtime_env,
                        &SessionConfig::new(),
                        info(properties, true),
                    )
                    .await
            }
        };
        let row_id_column = "delta.rowTracking.materializedRowIdColumnName";
        let row_commit_version_column = "delta.rowTracking.materializedRowCommitVersionColumnName";

        DeltaLakeSource
            .create_table_metadata(runtime_env.clone(), &SessionConfig::new(), info(&[], false))
            .await?;
        replace(&[("delta.enableRowTracking", "true")]).await?;
        let actions = commit(1).await?;
        let protocol = find_action(&actions, "protocol")?;
        assert_eq!(protocol["minWriterVersion"], 7);
        let writer_features = sorted_strings(&protocol["writerFeatures"]);
        assert!(
            writer_features.contains(&"rowTracking") && writer_features.contains(&"domainMetadata"),
            "{writer_features:?}"
        );
        let configuration = find_action(&actions, "metaData")?["configuration"].clone();
        assert_eq!(configuration["delta.enableRowTracking"], "true");
        assert!(
            configuration[row_id_column]
                .as_str()
                .is_some_and(|name| name.starts_with("_row-id-col-"))
        );
        assert!(
            configuration[row_commit_version_column]
                .as_str()
                .is_some_and(|name| name.starts_with("_row-commit-version-col-"))
        );
        // A REPLACE without data has no row IDs to record.
        assert!(
            actions
                .iter()
                .all(|action| action.get("domainMetadata").is_none())
        );

        for (version, properties, enabled) in [
            (2, &[][..], "true"),
            (3, &[("delta.enableRowTracking", "false")][..], "false"),
        ] {
            replace(properties).await?;
            let actions = commit(version).await?;
            // The protocol keeps row tracking, so the commit has no protocol action.
            assert!(
                actions
                    .iter()
                    .all(|action| action.get("protocol").is_none())
            );
            let replaced = &find_action(&actions, "metaData")?["configuration"];
            assert_eq!(replaced["delta.enableRowTracking"], enabled);
            assert_eq!(replaced[row_id_column], configuration[row_id_column]);
            assert_eq!(
                replaced[row_commit_version_column],
                configuration[row_commit_version_column]
            );
        }
        Ok(())
    }

    /// REPLACE of a table with column mapping gives the columns new IDs after the IDs
    /// that the table has used, and new physical names, as in Delta Spark.
    #[tokio::test]
    async fn replace_continues_the_column_ids_of_the_table() -> Result<()> {
        use object_store::ObjectStoreExt;

        let location = "memory:///path/t";
        let store = Arc::new(object_store::memory::InMemory::new());
        let runtime_env = Arc::new(RuntimeEnv::default());
        runtime_env.register_object_store(&parse_location_to_url(location)?, store.clone());
        let column = long_column;
        let info = |columns, replace| LakeSourceCreateTableInfo {
            path: location.to_string(),
            columns,
            comment: None,
            partition_by: vec![],
            properties: vec![("delta.columnMapping.mode".to_string(), "name".to_string())],
            replace,
            lakehouse_table: None,
            staging_table_id: None,
            required_protocol: None,
        };
        let schema = |version: i64| {
            let store = store.clone();
            async move {
                let commit = store
                    .get(&object_store::path::Path::from(format!(
                        "path/t/_delta_log/{version:020}.json"
                    )))
                    .await?
                    .bytes()
                    .await?;
                let actions = serde_json::Deserializer::from_slice(&commit)
                    .into_iter::<serde_json::Value>()
                    .collect::<serde_json::Result<Vec<_>>>()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let metadata = find_action(&actions, "metaData")?.clone();
                let schema = serde_json::from_str::<StructType>(
                    metadata["schemaString"].as_str().unwrap_or_default(),
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let columns = schema
                    .fields()
                    .map(|field| {
                        let id = match field.get_config_value(&ColumnMetadataKey::ColumnMappingId) {
                            Some(MetadataValue::Number(id)) => *id,
                            _ => -1,
                        };
                        let physical_name =
                            field.physical_name(ColumnMappingMode::Name).to_string();
                        (field.name().clone(), id, physical_name)
                    })
                    .collect::<Vec<_>>();
                Ok::<_, DataFusionError>((
                    columns,
                    metadata["configuration"]["delta.columnMapping.maxColumnId"].clone(),
                ))
            }
        };

        DeltaLakeSource
            .create_table_metadata(
                runtime_env.clone(),
                &SessionConfig::new(),
                info(vec![column("a"), column("b")], false),
            )
            .await?;
        let (created, max_column_id) = schema(0).await?;
        assert_eq!(max_column_id, "2");
        DeltaLakeSource
            .create_table_metadata(
                runtime_env,
                &SessionConfig::new(),
                info(vec![column("b"), column("a")], true),
            )
            .await?;
        let (replaced, max_column_id) = schema(1).await?;
        assert_eq!(max_column_id, "4");
        assert_eq!(
            replaced
                .iter()
                .map(|(name, id, _)| (name.as_str(), *id))
                .collect::<Vec<_>>(),
            vec![("b", 3), ("a", 4)]
        );
        for (_, _, physical_name) in &replaced {
            assert!(physical_name.starts_with("col-"), "{physical_name}");
            assert!(
                created
                    .iter()
                    .all(|(_, _, created)| created != physical_name),
                "{physical_name}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn replace_without_catalog_is_refused_for_catalog_managed_table() -> Result<()> {
        use object_store::ObjectStore;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };

        let location = "memory:///managed/t";
        let store = Arc::new(object_store::memory::InMemory::new());
        let runtime_env = Arc::new(RuntimeEnv::default());
        runtime_env.register_object_store(&parse_location_to_url(location)?, store.clone());
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["main".to_string(), "default".to_string(), "t".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(location.to_string()),
            },
            LakehouseOperation::Create,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let info = |replace, lakehouse_table| LakeSourceCreateTableInfo {
            path: location.to_string(),
            columns: vec![long_column("id")],
            comment: None,
            partition_by: vec![],
            properties: vec![(
                "io.unitycatalog.tableId".to_string(),
                "table-id".to_string(),
            )],
            replace,
            lakehouse_table,
            staging_table_id: None,
            required_protocol: None,
        };
        DeltaLakeSource
            .create_table_metadata(
                runtime_env.clone(),
                &SessionConfig::new(),
                info(false, Some(context)),
            )
            .await?;

        // A replacement that does not go through the catalog must not commit to the log.
        let result = DeltaLakeSource
            .create_table_metadata(runtime_env, &SessionConfig::new(), info(true, None))
            .await;
        let error = match result {
            Ok(_) => return plan_err!("the replacement is expected to fail"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("catalog-managed Delta tables"), "{error}");
        let commits = store
            .list_with_delimiter(Some(&object_store::path::Path::from(
                "managed/t/_delta_log",
            )))
            .await?
            .objects
            .into_iter()
            .map(|object| object.location.to_string())
            .filter(|location| location.ends_with(".json"))
            .collect::<Vec<_>>();
        assert_eq!(
            commits,
            vec!["managed/t/_delta_log/00000000000000000000.json"]
        );
        Ok(())
    }

    #[test]
    fn reject_catalog_managed_delta_alter_only_rejects_confirmed_catalog_managed() {
        use sail_common_datafusion::catalog::delta::DeltaCatalogState;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };

        let make_ctx = |managed: Option<DeltaCatalogManaged>| {
            let mut ctx = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("unity".to_string()),
                vec!["main".into(), "default".into(), "t".into()],
                CatalogTableIdentity {
                    table_id: Some("tid".into()),
                    table_uri: Some("memory:///t".into()),
                },
                LakehouseOperation::Alter,
                LakehouseFormat::Delta,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                    commit: CommitAuthority::DeltaRatifiedCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
            ctx.delta = managed.map(|catalog_managed| DeltaCatalogState {
                catalog_managed,
                commits: None,
                registered_before_log: false,
            });
            ctx
        };
        let add_check = LakeSourceAlterTableOperation::AddCheckConstraint {
            name: "c1".to_string(),
            expression: "id > 0".to_string(),
        };

        assert!(
            reject_catalog_managed_delta_alter(
                Some(&make_ctx(Some(DeltaCatalogManaged::Yes))),
                &add_check
            )
            .is_err()
        );
        assert!(
            reject_catalog_managed_delta_alter(
                Some(&make_ctx(Some(DeltaCatalogManaged::No))),
                &add_check
            )
            .is_ok()
        );
        assert!(
            reject_catalog_managed_delta_alter(
                Some(&make_ctx(Some(DeltaCatalogManaged::Undetermined))),
                &add_check
            )
            .is_ok()
        );
        assert!(reject_catalog_managed_delta_alter(Some(&make_ctx(None)), &add_check).is_ok());
    }

    #[test]
    fn delta_replace_configuration_retains_only_catalog_and_required_properties() -> Result<()> {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![
                TableFeature::CatalogManaged,
                TableFeature::InCommitTimestamp,
            ]),
        );
        let schema = StructType::try_new([StructField::nullable("id", DeltaDataType::LONG)])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let existing_config = HashMap::from([
            ("io.unitycatalog.tableId".to_string(), "tid-1".to_string()),
            (
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            ),
            (
                "delta.inCommitTimestampEnablementVersion".to_string(),
                "0".to_string(),
            ),
            (
                "delta.inCommitTimestampEnablementTimestamp".to_string(),
                "42".to_string(),
            ),
            ("delta.checkpointPolicy".to_string(), "v2".to_string()),
            (
                "delta.enableDeletionVectors".to_string(),
                "true".to_string(),
            ),
            (
                "delta.checkpoint.writeStatsAsStruct".to_string(),
                "true".to_string(),
            ),
            (
                "delta.checkpoint.writeStatsAsJson".to_string(),
                "true".to_string(),
            ),
            (
                "delta.autoOptimize.optimizeWrite".to_string(),
                "true".to_string(),
            ),
            ("delta.appendOnly".to_string(), "true".to_string()),
            ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
            ("clusteringColumns".to_string(), "[[\"id\"]]".to_string()),
            (
                "delta.clusteringColumns".to_string(),
                "[[\"id\"]]".to_string(),
            ),
            ("delta.constraints.c1".to_string(), "id > 0".to_string()),
            ("delta.columnMapping.mode".to_string(), "name".to_string()),
            (
                "delta.columnMapping.maxColumnId".to_string(),
                "5".to_string(),
            ),
            (
                "delta.dataSkippingStatsColumns".to_string(),
                "id".to_string(),
            ),
            ("delta.minReaderVersion".to_string(), "3".to_string()),
            ("delta.lastUpdateVersion".to_string(), "9".to_string()),
            ("user_old".to_string(), "drop_me".to_string()),
        ]);
        let metadata = Metadata::try_new(None, None, schema, vec![], 0, existing_config)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let snapshot = crate::physical_plan::metadata_only_snapshot(protocol, metadata)?;

        let caller = HashMap::from([("user_new".to_string(), "keep_me".to_string())]);
        let merged = delta_replace_configuration(&snapshot, true, caller)?;
        assert_eq!(
            merged.get("io.unitycatalog.tableId").map(String::as_str),
            Some("tid-1")
        );
        assert_eq!(
            merged
                .get("delta.enableInCommitTimestamps")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            merged
                .get("delta.inCommitTimestampEnablementVersion")
                .map(String::as_str),
            Some("0")
        );
        assert_eq!(
            merged
                .get("delta.inCommitTimestampEnablementTimestamp")
                .map(String::as_str),
            Some("42")
        );
        assert_eq!(
            merged.get("delta.checkpointPolicy").map(String::as_str),
            Some("v2")
        );
        assert_eq!(
            merged
                .get("delta.enableDeletionVectors")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            merged
                .get("delta.checkpoint.writeStatsAsStruct")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            merged
                .get("delta.checkpoint.writeStatsAsJson")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(merged.get("user_new").map(String::as_str), Some("keep_me"));
        // User-specified Delta and non-Delta properties not supplied on REPLACE are dropped.
        for dropped in [
            "user_old",
            "delta.appendOnly",
            "delta.enableChangeDataFeed",
            "delta.autoOptimize.optimizeWrite",
            "clusteringColumns",
            "delta.clusteringColumns",
            "delta.constraints.c1",
            "delta.columnMapping.mode",
            "delta.columnMapping.maxColumnId",
            "delta.dataSkippingStatsColumns",
            "delta.minReaderVersion",
            "delta.lastUpdateVersion",
        ] {
            assert!(
                !merged.contains_key(dropped),
                "unexpected retained key: {dropped}"
            );
        }
        Ok(())
    }

    #[test]
    fn delta_selects_table_version_matches_read_options() {
        let source = DeltaLakeSource;
        let opts = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert!(source.selects_table_version(&opts(&[("versionAsOf", "0")])));
        assert!(source.selects_table_version(&opts(&[("timestampAsOf", "2025-01-01 00:00:00")])));
        assert!(source.selects_table_version(&opts(&[
            ("readChangeFeed", "1"),
            ("startingVersion", "0"),
            ("endingVersion", "2"),
        ])));
        assert!(!source.selects_table_version(&opts(&[("versionAsOf", "")])));
        assert!(!source.selects_table_version(&opts(&[("timestampAsOf", "")])));
        assert!(
            !source.selects_table_version(&opts(&[("versionAsOf", "0"), ("version_as_of", ""),]))
        );
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "true"),
            ("startingVersion", "0"),
            ("endingVersion", ""),
        ])));
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "true"),
            ("startingVersion", "0"),
            ("endingVersion", "2"),
            ("ending_version", ""),
        ])));
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "true"),
            ("endingVersion", "2"),
            ("readChangeFeed", "false"),
        ])));
    }

    #[test]
    fn delta_pins_snapshot_matches_read_options() {
        let source = DeltaLakeSource;
        let opts = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert!(source.pins_snapshot(&opts(&[])));
        assert!(source.pins_snapshot(&opts(&[("metadataAsDataRead", "true")])));
        assert!(source.pins_snapshot(&opts(&[("versionAsOf", "")])));
        assert!(source.pins_snapshot(&opts(&[("timestampAsOf", "")])));
        assert!(source.pins_snapshot(&opts(&[("readChangeFeed", "false")])));
        assert!(source.pins_snapshot(&opts(&[
            ("readChangeFeed", "true"),
            ("read_change_feed", "false"),
        ])));
        assert!(!source.pins_snapshot(&opts(&[("versionAsOf", "0")])));
        assert!(!source.pins_snapshot(&opts(&[("timestampAsOf", "2025-01-01 00:00:00")])));
        assert!(!source.pins_snapshot(&opts(&[
            ("readChangeFeed", "true"),
            ("startingVersion", "0"),
        ])));
        assert!(
            !source.pins_snapshot(&opts(&[("readChangeFeed", "1"), ("startingVersion", "0"),]))
        );
        assert!(!source.pins_snapshot(&opts(&[("versionAsOf", "not-an-int")])));
    }

    #[tokio::test]
    async fn replace_table_ignores_dynamic_partition_overwrite_mode() -> Result<()> {
        use datafusion::common::ToDFSchema;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };

        use crate::physical_plan::{DeltaCommitExec, DeltaWriterExec};

        let store = Arc::new(object_store::memory::InMemory::new());
        let table_url = Url::parse("memory:///replace_dynamic/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&table_url, store.clone());

        let schema = StructType::try_new(vec![
            StructField::new("id", DeltaDataType::LONG, true),
            StructField::new("part", DeltaDataType::STRING, true),
        ])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = metadata_for_create_with_struct_type(
            schema,
            vec!["part".to_string()],
            0,
            HashMap::new(),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol = Protocol::new(1, 2, None, None);
        let log_store = create_logstore_with_object_store(store, table_url.clone(), StorageConfig)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: table_url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, true),
            Field::new("part", ArrowDataType::Utf8, true),
        ]));
        let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(arrow_schema.clone().to_dfschema()?),
        });
        let physical_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(arrow_schema));

        // Non-catalog-managed REPLACE TABLE (`replace_metadata: true`, `CommitAuthority::Filesystem`).
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["main".to_string(), "default".to_string(), "t".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(table_url.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::StorageDiscovery,
                commit: CommitAuthority::Filesystem,
            },
            ScanAuthority::ClientLakeSource,
        );
        let partition_by =
            sail_common_datafusion::catalog::identity_partition_fields(&["part".to_string()]);
        let replacement = TableReplacement {
            migration_backup: None,
            catalog_table: execution.catalog_table.clone(),
            authority: ReplacementAuthority::DeltaInPlaceReplace {
                replace_metadata: true,
                execution,
                existing_catalog_schema: None,
            },
            require_existing: true,
            existing: true,
            columns: vec![],
            location: table_url.to_string(),
            format: "delta".to_string(),
            partition_by: partition_by.clone(),
            sort_by: vec![],
            properties: vec![],
            property_updates: vec![],
            is_external: true,
            initial_credentials: None,
        };
        let node = DeltaWriteNode::new(
            Arc::new(logical_input.clone()),
            DeltaWriteNodeOptions {
                identity_columns_to_track: vec![],
                output: CommandOutput::Empty,
                path: table_url.to_string(),
                mode: SinkMode::ReplaceTable(Box::new(replacement)),
                replace_table: true,
                partition_by,
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::OptionList {
                    items: vec![("partitionOverwriteMode".to_string(), "dynamic".to_string())],
                }],
                lakehouse_table: None,
                snapshot_pins: None,
            },
        );

        let state = ctx.state();
        let plan = plan_delta_write(&state, &logical_input, physical_input, &node).await?;
        let commit_exec = plan
            .downcast_ref::<DeltaCommitExec>()
            .ok_or_else(|| DataFusionError::Internal("expected DeltaCommitExec".to_string()))?;
        assert_eq!(commit_exec.sink_mode(), &PhysicalSinkMode::Overwrite);

        fn find_writer(plan: &Arc<dyn ExecutionPlan>) -> Option<&DeltaWriterExec> {
            if let Some(writer) = plan.downcast_ref::<DeltaWriterExec>() {
                return Some(writer);
            }
            plan.children().into_iter().find_map(find_writer)
        }
        let writer_exec = find_writer(&plan)
            .ok_or_else(|| DataFusionError::Internal("expected DeltaWriterExec".to_string()))?;
        assert_eq!(writer_exec.sink_mode(), &PhysicalSinkMode::Overwrite);
        assert!(matches!(
            writer_exec.write_context().operation,
            Some(DeltaOperation::Create {
                mode: SaveMode::Overwrite,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn create_table_metadata_configuration_prefers_tblproperties_over_options_regardless_of_case()
    -> Result<()> {
        for _ in 0..32 {
            let configuration = delta_create_table_metadata_configuration(vec![
                ("option.delta.appendOnly".to_string(), "true".to_string()),
                ("DELTA.APPENDONLY".to_string(), "false".to_string()),
                ("option.delta.customKey".to_string(), "opt".to_string()),
                ("DELTA.CUSTOMKEY".to_string(), "prop".to_string()),
            ])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert_eq!(
                configuration.get("delta.appendOnly").map(String::as_str),
                Some("false")
            );
            assert_eq!(
                configuration.get("DELTA.CUSTOMKEY").map(String::as_str),
                Some("prop")
            );
            assert!(!configuration.contains_key("delta.customKey"));
        }
        Ok(())
    }

    #[test]
    fn split_delta_write_options_prefers_tblproperties_over_options() -> Result<()> {
        // `write.rs` places `TablePropertyList` at index 0, before `OptionList`.
        let options = vec![
            OptionLayer::TablePropertyList {
                items: vec![
                    ("DELTA.APPENDONLY".to_string(), "false".to_string()),
                    ("DELTA.CUSTOMKEY".to_string(), "prop".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("delta.appendOnly".to_string(), "true".to_string()),
                    ("delta.customKey".to_string(), "opt".to_string()),
                    ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                ],
            },
        ];
        let (_clean, table_properties) = split_delta_write_options_and_table_properties(options)?;
        assert_eq!(
            table_properties.get("delta.appendOnly").map(String::as_str),
            Some("false")
        );
        assert_eq!(
            table_properties.get("DELTA.CUSTOMKEY").map(String::as_str),
            Some("prop")
        );
        assert!(!table_properties.contains_key("delta.customKey"));
        assert_eq!(
            table_properties
                .get("delta.enableChangeDataFeed")
                .map(String::as_str),
            Some("true")
        );
        Ok(())
    }

    #[test]
    fn explicit_tblproperties_preserve_distinct_case_custom_keys() -> Result<()> {
        for include_option in [false, true] {
            for _ in 0..32 {
                let mut ddl_props = vec![
                    ("CustomKey".to_string(), "a".to_string()),
                    ("customkey".to_string(), "b".to_string()),
                ];
                if include_option {
                    ddl_props.push(("option.delta.appendOnly".to_string(), "true".to_string()));
                }
                let configuration = delta_create_table_metadata_configuration(ddl_props)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                assert_eq!(
                    configuration.get("CustomKey").map(String::as_str),
                    Some("a")
                );
                assert_eq!(
                    configuration.get("customkey").map(String::as_str),
                    Some("b")
                );
                if include_option {
                    assert_eq!(
                        configuration.get("delta.appendOnly").map(String::as_str),
                        Some("true")
                    );
                    assert_eq!(configuration.len(), 3);
                } else {
                    assert_eq!(configuration.len(), 2);
                }
            }

            let mut options = vec![OptionLayer::TablePropertyList {
                items: vec![
                    ("CustomKey".to_string(), "a".to_string()),
                    ("customkey".to_string(), "b".to_string()),
                ],
            }];
            if include_option {
                options.push(OptionLayer::OptionList {
                    items: vec![("delta.appendOnly".to_string(), "true".to_string())],
                });
            }
            let (_clean, table_properties) =
                split_delta_write_options_and_table_properties(options)?;
            assert_eq!(
                table_properties.get("CustomKey").map(String::as_str),
                Some("a")
            );
            assert_eq!(
                table_properties.get("customkey").map(String::as_str),
                Some("b")
            );
            if include_option {
                assert_eq!(
                    table_properties.get("delta.appendOnly").map(String::as_str),
                    Some("true")
                );
                assert_eq!(table_properties.len(), 3);
            } else {
                assert_eq!(table_properties.len(), 2);
            }
        }
        Ok(())
    }

    #[test]
    fn explicit_tblproperty_removes_all_case_variants_from_options() -> Result<()> {
        for _ in 0..32 {
            let configuration = delta_create_table_metadata_configuration(vec![
                ("option.delta.customKey".to_string(), "1".to_string()),
                ("option.DELTA.CUSTOMKEY".to_string(), "2".to_string()),
                ("Delta.CustomKey".to_string(), "3".to_string()),
            ])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert_eq!(configuration.len(), 1, "{configuration:?}");
            assert_eq!(
                configuration.get("Delta.CustomKey").map(String::as_str),
                Some("3")
            );
        }

        let options = vec![
            OptionLayer::TablePropertyList {
                items: vec![("Delta.CustomKey".to_string(), "3".to_string())],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("delta.customKey".to_string(), "1".to_string()),
                    ("DELTA.CUSTOMKEY".to_string(), "2".to_string()),
                ],
            },
        ];
        let (_clean, table_properties) = split_delta_write_options_and_table_properties(options)?;
        assert_eq!(table_properties.len(), 1, "{table_properties:?}");
        assert_eq!(
            table_properties.get("Delta.CustomKey").map(String::as_str),
            Some("3")
        );
        Ok(())
    }

    #[test]
    fn ensure_unity_fixed_properties_kept_compares_booleans_case_insensitively() -> Result<()> {
        let existing = HashMap::from([
            (
                "delta.enableDeletionVectors".to_string(),
                "true".to_string(),
            ),
            ("delta.checkpointPolicy".to_string(), "v2".to_string()),
        ]);
        ensure_unity_fixed_properties_kept(
            &existing,
            [
                ("delta.enableDeletionVectors", Some("TRUE")),
                ("delta.checkpointPolicy", Some("v2")),
            ],
        )?;
        let Err(err) = ensure_unity_fixed_properties_kept(
            &existing,
            [("delta.enableDeletionVectors", Some("FALSE"))],
        ) else {
            return plan_err!("expected changing delta.enableDeletionVectors to FALSE to fail");
        };
        assert!(err.to_string().contains("delta.enableDeletionVectors=true"));
        Ok(())
    }

    #[tokio::test]
    async fn external_replace_as_select_updates_comment_and_tblproperties() -> Result<()> {
        use datafusion::common::ToDFSchema;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };

        use crate::physical_plan::DeltaWriterExec;

        let ctx = SessionContext::new();
        let store = Arc::new(object_store::memory::InMemory::new());
        let table_url = Url::parse("memory:///external-replace-props/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        ctx.runtime_env()
            .register_object_store(&table_url, store.clone());

        let schema = StructType::try_new(vec![
            StructField::new("id", DeltaDataType::INTEGER, true),
            StructField::new("name", DeltaDataType::STRING, true),
        ])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            None,
            Some("old ext comment".to_string()),
            schema,
            vec![],
            0,
            HashMap::from([("custom.ext_old".to_string(), "oldval".to_string())]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store = create_logstore_with_object_store(store, table_url.clone(), StorageConfig)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: table_url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("name", ArrowDataType::Utf8, true),
        ]));
        let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(arrow_schema.clone().to_dfschema()?),
        });
        let physical_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(arrow_schema));

        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec![
                "main".to_string(),
                "default".to_string(),
                "t_ext".to_string(),
            ],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(table_url.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::StorageDiscovery,
                commit: CommitAuthority::Filesystem,
            },
            ScanAuthority::ClientLakeSource,
        );
        let replacement = TableReplacement {
            migration_backup: None,
            catalog_table: execution.catalog_table.clone(),
            authority: ReplacementAuthority::DeltaInPlaceReplace {
                replace_metadata: true,
                execution,
                existing_catalog_schema: None,
            },
            require_existing: true,
            existing: true,
            columns: vec![],
            location: table_url.to_string(),
            format: "delta".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            properties: vec![],
            property_updates: vec![],
            is_external: true,
            initial_credentials: None,
        };
        let node = DeltaWriteNode::new(
            Arc::new(logical_input.clone()),
            DeltaWriteNodeOptions {
                identity_columns_to_track: vec![],
                output: CommandOutput::Empty,
                path: table_url.to_string(),
                mode: SinkMode::ReplaceTable(Box::new(replacement)),
                replace_table: true,
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::TablePropertyList {
                    items: vec![
                        ("custom.ext_new".to_string(), "newval".to_string()),
                        ("comment".to_string(), "new ext comment".to_string()),
                    ],
                }],
                lakehouse_table: None,
                snapshot_pins: None,
            },
        );

        let state = ctx.state();
        let plan = plan_delta_write(&state, &logical_input, physical_input, &node).await?;
        fn find_writer(plan: &Arc<dyn ExecutionPlan>) -> Option<&DeltaWriterExec> {
            if let Some(writer) = plan.downcast_ref::<DeltaWriterExec>() {
                return Some(writer);
            }
            plan.children().into_iter().find_map(find_writer)
        }
        let writer_exec = find_writer(&plan)
            .ok_or_else(|| DataFusionError::Internal("expected DeltaWriterExec".to_string()))?;
        let Some(DeltaOperation::Create { metadata, .. }) = &writer_exec.write_context().operation
        else {
            return Err(DataFusionError::Internal(
                "expected DeltaOperation::Create".to_string(),
            ));
        };
        assert_eq!(metadata.description(), Some("new ext comment"));
        assert_eq!(
            metadata
                .configuration()
                .get("custom.ext_new")
                .map(String::as_str),
            Some("newval")
        );
        assert!(!metadata.configuration().contains_key("custom.ext_old"));
        Ok(())
    }

    async fn setup_row_tracking_clustered_table_with_omitted_crc_domain_metadata(
        table_url_str: &str,
    ) -> Result<(
        Arc<object_store::memory::InMemory>,
        Url,
        crate::delta_log::LogStoreRef,
    )> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::common::ToDFSchema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStoreExt;

        use crate::spec::{DomainMetadata, VersionChecksum, checksum_path};

        let store = Arc::new(object_store::memory::InMemory::new());
        let table_url =
            Url::parse(table_url_str).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store =
            create_logstore_with_object_store(store.clone(), table_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let schema = StructType::try_new(vec![
            StructField::new("id", DeltaDataType::LONG, true),
            StructField::new("c1", DeltaDataType::LONG, true),
            StructField::new("c2", DeltaDataType::LONG, true),
            StructField::new("c3", DeltaDataType::LONG, true),
        ])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = metadata_for_create_with_struct_type(
            schema,
            vec![],
            0,
            HashMap::from([
                ("delta.enableRowTracking".to_string(), "true".to_string()),
                (
                    "delta.feature.clustering".to_string(),
                    "supported".to_string(),
                ),
                (
                    "delta.dataSkippingNumIndexedCols".to_string(),
                    "0".to_string(),
                ),
            ]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol =
            protocol_for_metadata(&metadata).map_err(|e| DataFusionError::External(Box::new(e)))?;

        // v0: create table with clustering (`c3`) and custom domain metadata (`com.example.meta`).
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: "delta.clustering".to_string(),
                    configuration: r#"{"clusteringColumns":[["c3"]]}"#.to_string(),
                    removed: false,
                }),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: "com.example.meta".to_string(),
                    configuration: r#"{"owner":"test"}"#.to_string(),
                    removed: false,
                }),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: table_url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // v1: append 5 rows via full DeltaWriterExec + DeltaCommitExec pipeline.
        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, true),
            Field::new("c1", ArrowDataType::Int64, true),
            Field::new("c2", ArrowDataType::Int64, true),
            Field::new("c3", ArrowDataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500])),
                Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000, 5000])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
            ],
        )?;
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&table_url, store.clone());
        let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(arrow_schema.clone().to_dfschema()?),
        });
        let physical_input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch]], arrow_schema, None)?;
        let node = DeltaWriteNode::new(
            Arc::new(logical_input.clone()),
            DeltaWriteNodeOptions {
                identity_columns_to_track: vec![],
                output: CommandOutput::Empty,
                path: table_url.to_string(),
                mode: SinkMode::Append,
                replace_table: false,
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![],
                lakehouse_table: None,
                snapshot_pins: None,
            },
        );
        let plan = plan_delta_write(&ctx.state(), &logical_input, physical_input, &node).await?;
        collect(plan, ctx.task_ctx()).await?;

        // Verify v1 assigned baseRowId=0, rowIdHighWaterMark=4, collected c3 stats, and wrote
        // all 3 domains into v1.crc.
        let v1_bytes = log_store
            .read_commit_entry(1)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .ok_or_else(|| DataFusionError::Internal("missing v1 commit".to_string()))?;
        let v1_actions =
            get_actions(1, &v1_bytes).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v1_add = v1_actions
            .iter()
            .find_map(|action| match action {
                Action::Add(add) => Some(add),
                _ => None,
            })
            .ok_or_else(|| DataFusionError::Internal("missing v1 add action".to_string()))?;
        assert_eq!(v1_add.base_row_id, Some(0));
        let v1_stats: serde_json::Value = serde_json::from_str(
            v1_add
                .stats
                .as_deref()
                .ok_or_else(|| DataFusionError::Internal("missing v1 stats".to_string()))?,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert_eq!(v1_stats["minValues"], serde_json::json!({ "c3": 10 }));
        assert_eq!(v1_stats["maxValues"], serde_json::json!({ "c3": 50 }));

        // Rewrite both v0.crc and v1.crc omitting optional `domainMetadata` (spec-compliant per
        // PROTOCOL.md) so neither exact nor older `.crc` fast paths can supply domainMetadata.
        let prefixed_store = log_store.object_store(None);
        for (crc_version, expected_domains) in [
            (0, vec!["com.example.meta", "delta.clustering"]),
            (
                1,
                vec!["com.example.meta", "delta.clustering", "delta.rowTracking"],
            ),
        ] {
            let crc_path = checksum_path(crc_version);
            let crc_bytes = prefixed_store
                .get(&crc_path)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .bytes()
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let mut crc: VersionChecksum = serde_json::from_slice(&crc_bytes)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let domains: Vec<String> = crc
                .domain_metadata
                .as_ref()
                .map(|domains| domains.iter().map(|d| d.domain.clone()).collect())
                .unwrap_or_default();
            assert_eq!(domains, expected_domains);
            crc.domain_metadata = None;
            let stripped_bytes =
                serde_json::to_vec(&crc).map_err(|e| DataFusionError::External(Box::new(e)))?;
            let stripped_json: serde_json::Value = serde_json::from_slice(&stripped_bytes)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert!(stripped_json.get("domainMetadata").is_none());
            prefixed_store
                .put(&crc_path, stripped_bytes.into())
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }

        Ok((store, table_url, log_store))
    }

    async fn append_two_rows_fresh_session(
        store: Arc<object_store::memory::InMemory>,
        table_url: &Url,
    ) -> Result<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::common::ToDFSchema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;

        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, true),
            Field::new("c1", ArrowDataType::Int64, true),
            Field::new("c2", ArrowDataType::Int64, true),
            Field::new("c3", ArrowDataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![6, 7])),
                Arc::new(Int64Array::from(vec![600, 700])),
                Arc::new(Int64Array::from(vec![6000, 7000])),
                Arc::new(Int64Array::from(vec![60, 70])),
            ],
        )?;
        let fresh_ctx = SessionContext::new();
        fresh_ctx
            .runtime_env()
            .register_object_store(table_url, store);
        let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(arrow_schema.clone().to_dfschema()?),
        });
        let physical_input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch]], arrow_schema, None)?;
        let node = DeltaWriteNode::new(
            Arc::new(logical_input.clone()),
            DeltaWriteNodeOptions {
                identity_columns_to_track: vec![],
                output: CommandOutput::Empty,
                path: table_url.to_string(),
                mode: SinkMode::Append,
                replace_table: false,
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![],
                lakehouse_table: None,
                snapshot_pins: None,
            },
        );
        let plan =
            plan_delta_write(&fresh_ctx.state(), &logical_input, physical_input, &node).await?;
        collect(plan, fresh_ctx.task_ctx()).await?;
        Ok(())
    }

    /// When `.crc` omits optional `domainMetadata` on a `domainMetadata`-enabled table,
    /// a fresh-session append must fall back to log replay, assign contiguous `baseRowId`s,
    /// advance `rowIdHighWaterMark`, collect clustering stats, and write all live domains
    /// into the next `.crc`.
    #[tokio::test]
    async fn crc_omitting_domain_metadata_falls_back_to_log_replay_on_fresh_append() -> Result<()> {
        use object_store::ObjectStoreExt;

        use crate::spec::{VersionChecksum, checksum_path};

        let (store, table_url, log_store) =
            setup_row_tracking_clustered_table_with_omitted_crc_domain_metadata(
                "memory:///crc-omitted-append/",
            )
            .await?;

        append_two_rows_fresh_session(store, &table_url).await?;

        let v2_bytes = log_store
            .read_commit_entry(2)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .ok_or_else(|| DataFusionError::Internal("missing v2 commit".to_string()))?;
        let v2_actions =
            get_actions(2, &v2_bytes).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v2_add = v2_actions
            .iter()
            .find_map(|action| match action {
                Action::Add(add) => Some(add),
                _ => None,
            })
            .ok_or_else(|| DataFusionError::Internal("missing v2 add action".to_string()))?;
        assert_eq!(
            v2_add.base_row_id,
            Some(5),
            "fresh append must continue contiguous baseRowId from v1 HWM=4"
        );
        let v2_hwm = v2_actions.iter().find_map(|action| match action {
            Action::DomainMetadata(domain) if domain.domain == "delta.rowTracking" => {
                Some(domain.configuration.as_str())
            }
            _ => None,
        });
        assert_eq!(v2_hwm, Some(r#"{"rowIdHighWaterMark":6}"#));

        let v2_stats: serde_json::Value = serde_json::from_str(
            v2_add
                .stats
                .as_deref()
                .ok_or_else(|| DataFusionError::Internal("missing v2 stats".to_string()))?,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert_eq!(v2_stats["minValues"], serde_json::json!({ "c3": 60 }));
        assert_eq!(v2_stats["maxValues"], serde_json::json!({ "c3": 70 }));

        let v2_crc_bytes = log_store
            .object_store(None)
            .get(&checksum_path(2))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .bytes()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v2_crc: VersionChecksum = serde_json::from_slice(&v2_crc_bytes)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v2_domains: Vec<(&str, &str)> = v2_crc
            .domain_metadata
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|d| (d.domain.as_str(), d.configuration.as_str()))
            .collect();
        assert_eq!(
            v2_domains,
            vec![
                ("com.example.meta", r#"{"owner":"test"}"#),
                ("delta.clustering", r#"{"clusteringColumns":[["c3"]]}"#),
                ("delta.rowTracking", r#"{"rowIdHighWaterMark":6}"#),
            ]
        );
        Ok(())
    }

    /// When `.crc` omits optional `domainMetadata`, a full-replay `UPDATE` must preserve
    /// all pre-existing live domains in the newly written `.crc` rather than overwriting it
    /// with only `delta.rowTracking`, so a subsequent fresh-session append still collects
    /// clustering stats and preserves all domains.
    #[tokio::test]
    async fn crc_omitting_domain_metadata_preserves_all_domains_across_full_replay_update_and_append()
    -> Result<()> {
        use object_store::ObjectStoreExt;

        use crate::spec::{Add, VersionChecksum, checksum_path};

        let (store, table_url, log_store) =
            setup_row_tracking_clustered_table_with_omitted_crc_domain_metadata(
                "memory:///crc-omitted-update-append/",
            )
            .await?;

        // v2: full-replay UPDATE replacing the v1 file with a new 5-row file (emits only
        // `delta.rowTracking` in commit actions, while `delta.clustering` and `com.example.meta`
        // were set at v0).
        let full_v1 = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(1),
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        let old_add = full_v1
            .adds()
            .first()
            .cloned()
            .ok_or_else(|| DataFusionError::Internal("missing v1 active add".to_string()))?;
        let replacement_add = Add {
            path: "part-updated.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 128,
            modification_time: 100,
            data_change: true,
            stats: Some(
                serde_json::json!({
                    "numRecords": 5,
                    "minValues": { "c3": 15 },
                    "maxValues": { "c3": 55 },
                    "nullCount": { "c3": 0 }
                })
                .to_string(),
            ),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(old_add.into_remove(2)),
                CommitAction::Add(replacement_add),
            ])
            .build(
                Some(full_v1),
                log_store.clone(),
                DeltaOperation::Update { predicate: None },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // v2.crc must contain ALL 3 live domains, not just `delta.rowTracking`.
        let v2_crc_bytes = log_store
            .object_store(None)
            .get(&checksum_path(2))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .bytes()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v2_crc: VersionChecksum = serde_json::from_slice(&v2_crc_bytes)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v2_domains: Vec<(&str, &str)> = v2_crc
            .domain_metadata
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|d| (d.domain.as_str(), d.configuration.as_str()))
            .collect();
        assert_eq!(
            v2_domains,
            vec![
                ("com.example.meta", r#"{"owner":"test"}"#),
                ("delta.clustering", r#"{"clusteringColumns":[["c3"]]}"#),
                ("delta.rowTracking", r#"{"rowIdHighWaterMark":9}"#),
            ]
        );

        // v3: subsequent fresh-session append reads v2.crc fast path, collects `c3` clustering
        // stats, assigns baseRowId=10, advances HWM to 11, and keeps all 3 domains in v3.crc.
        append_two_rows_fresh_session(store, &table_url).await?;

        let v3_bytes = log_store
            .read_commit_entry(3)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .ok_or_else(|| DataFusionError::Internal("missing v3 commit".to_string()))?;
        let v3_actions =
            get_actions(3, &v3_bytes).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v3_add = v3_actions
            .iter()
            .find_map(|action| match action {
                Action::Add(add) => Some(add),
                _ => None,
            })
            .ok_or_else(|| DataFusionError::Internal("missing v3 add action".to_string()))?;
        assert_eq!(v3_add.base_row_id, Some(10));
        let v3_stats: serde_json::Value = serde_json::from_str(
            v3_add
                .stats
                .as_deref()
                .ok_or_else(|| DataFusionError::Internal("missing v3 stats".to_string()))?,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert_eq!(v3_stats["minValues"], serde_json::json!({ "c3": 60 }));
        assert_eq!(v3_stats["maxValues"], serde_json::json!({ "c3": 70 }));

        let v3_crc_bytes = log_store
            .object_store(None)
            .get(&checksum_path(3))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .bytes()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v3_crc: VersionChecksum = serde_json::from_slice(&v3_crc_bytes)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let v3_domains: Vec<(&str, &str)> = v3_crc
            .domain_metadata
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|d| (d.domain.as_str(), d.configuration.as_str()))
            .collect();
        assert_eq!(
            v3_domains,
            vec![
                ("com.example.meta", r#"{"owner":"test"}"#),
                ("delta.clustering", r#"{"clusteringColumns":[["c3"]]}"#),
                ("delta.rowTracking", r#"{"rowIdHighWaterMark":11}"#),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn non_unity_clustered_table_replace_resets_clustering_while_overwrite_preserves_it()
    -> Result<()> {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::common::ToDFSchema;
        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::prelude::SessionContext;
        use sail_physical_plan::repartition::ExplicitRepartitionExec;

        use crate::spec::DomainMetadata;
        use crate::transaction::clustering::{CLUSTERING_DOMAIN, parse_clustering_columns};

        let store = Arc::new(object_store::memory::InMemory::new());
        let table_url = Url::parse("memory:///non_unity_clustered/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store =
            create_logstore_with_object_store(store.clone(), table_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let schema = StructType::try_new(vec![
            StructField::new("c1", DeltaDataType::LONG, true),
            StructField::new("c2", DeltaDataType::STRING, true),
        ])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = metadata_for_create_with_struct_type(
            schema,
            vec![],
            0,
            HashMap::from([(
                "delta.feature.clustering".to_string(),
                "supported".to_string(),
            )]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol =
            protocol_for_metadata(&metadata).map_err(|e| DataFusionError::External(Box::new(e)))?;

        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: CLUSTERING_DOMAIN.to_string(),
                    configuration: r#"{"clusteringColumns":[["c1"]]}"#.to_string(),
                    removed: false,
                }),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: table_url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("c1", ArrowDataType::Int64, true),
            Field::new("c2", ArrowDataType::Utf8, true),
        ]));
        let run_overwrite = |replace_table: bool, val: i64| {
            let store = store.clone();
            let table_url = table_url.clone();
            let arrow_schema = arrow_schema.clone();
            async move {
                let batch = RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(vec![val])),
                        Arc::new(StringArray::from(vec!["v"])),
                    ],
                )?;
                let ctx = SessionContext::new();
                ctx.runtime_env()
                    .register_object_store(&table_url, store.clone());
                let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(arrow_schema.clone().to_dfschema()?),
                });
                let physical_input: Arc<dyn ExecutionPlan> =
                    MemorySourceConfig::try_new_exec(&[vec![batch]], arrow_schema, None)?;
                let node = DeltaWriteNode::new(
                    Arc::new(logical_input.clone()),
                    DeltaWriteNodeOptions {
                        identity_columns_to_track: vec![],
                        output: CommandOutput::Empty,
                        path: table_url.to_string(),
                        mode: SinkMode::Overwrite,
                        replace_table,
                        partition_by: vec![],
                        bucket_by: None,
                        sort_order: vec![],
                        options: vec![],
                        lakehouse_table: None,
                        snapshot_pins: None,
                    },
                );
                let plan =
                    plan_delta_write(&ctx.state(), &logical_input, physical_input, &node).await?;
                let plan = plan
                    .transform_up(|node| {
                        if let Some(repartition) = node.downcast_ref::<ExplicitRepartitionExec>() {
                            let partitioning =
                                repartition.properties().output_partitioning().clone();
                            let input = Arc::clone(repartition.input());
                            return Ok(Transformed::yes(Arc::new(RepartitionExec::try_new(
                                input,
                                partitioning,
                            )?)));
                        }
                        Ok(Transformed::no(node))
                    })?
                    .data;
                collect(plan, ctx.task_ctx()).await?;
                Ok::<(), DataFusionError>(())
            }
        };

        // Plain overwrite (`INSERT OVERWRITE` / V1 `saveAsTable(overwrite)`) preserves clustering.
        run_overwrite(false, 1).await?;
        let table = open_table_with_object_store_and_table_config(
            table_url.clone(),
            store.clone(),
            StorageConfig,
            DeltaSnapshotConfig::default(),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let snap1 = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let domain1 = snap1
            .domain_metadata()
            .get(CLUSTERING_DOMAIN)
            .ok_or_else(|| DataFusionError::Internal("missing clustering domain".to_string()))?;
        assert_eq!(
            parse_clustering_columns(&domain1.configuration)
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            vec![vec!["c1".to_string()]]
        );

        // Table replacement (`CREATE OR REPLACE` / `REPLACE TABLE` / V2 `replace` / `createOrReplace`)
        // resets `clusteringColumns` to `[]`.
        run_overwrite(true, 2).await?;
        let table2 = open_table_with_object_store_and_table_config(
            table_url.clone(),
            store.clone(),
            StorageConfig,
            DeltaSnapshotConfig::default(),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let snap2 = table2
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let domain2 = snap2
            .domain_metadata()
            .get(CLUSTERING_DOMAIN)
            .ok_or_else(|| DataFusionError::Internal("missing clustering domain".to_string()))?;
        assert_eq!(
            parse_clustering_columns(&domain2.configuration)
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            Vec::<Vec<String>>::new()
        );
        Ok(())
    }

    #[tokio::test]
    async fn legacy_unity_non_catalog_managed_replace_enforces_schema_and_partition_preservation()
    -> Result<()> {
        use std::collections::BTreeMap;

        use datafusion::common::ToDFSchema;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::catalog::delta::DeltaCatalogState;
        use sail_common_datafusion::catalog::{
            CatalogPartitionField, CatalogProviderId, CatalogTableIdentity, LakehouseAuthority,
            LakehouseFormat, MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };

        let store = Arc::new(object_store::memory::InMemory::new());
        let plain_url = Url::parse("memory:///legacy_uc_plain/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let cm_url = Url::parse("memory:///legacy_uc_cm/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        struct EmptyRatifiedCatalog;

        #[async_trait]
        impl sail_catalog::provider::CatalogProvider for EmptyRatifiedCatalog {
            fn get_name(&self) -> &str {
                "unity"
            }

            fn lakehouse_capabilities(&self) -> Vec<sail_catalog::lakehouse::LakehouseCapability> {
                vec![sail_catalog::lakehouse::LakehouseCapability::DeltaRatifiedCommits]
            }

            async fn get_delta_ratified_commits(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _table: &str,
                _request: sail_catalog::lakehouse::DeltaRatifiedCommitRequest,
            ) -> sail_catalog::error::CatalogResult<
                sail_catalog::lakehouse::DeltaRatifiedCommitResponse,
            > {
                Ok(sail_catalog::lakehouse::DeltaRatifiedCommitResponse {
                    commits: vec![],
                    latest_table_version: 0,
                })
            }

            async fn create_database(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _options: sail_catalog::provider::CreateDatabaseOptions,
            ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::DatabaseStatus>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn get_database(
                &self,
                _database: &sail_catalog::provider::Namespace,
            ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::DatabaseStatus>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn list_databases(
                &self,
                _prefix: Option<&sail_catalog::provider::Namespace>,
            ) -> sail_catalog::error::CatalogResult<
                Vec<sail_common_datafusion::catalog::DatabaseStatus>,
            > {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn drop_database(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _options: sail_catalog::provider::DropDatabaseOptions,
            ) -> sail_catalog::error::CatalogResult<()> {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn create_table(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _table: &str,
                _options: sail_catalog::provider::CreateTableOptions,
            ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn get_table(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _table: &str,
            ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn list_tables(
                &self,
                _database: &sail_catalog::provider::Namespace,
            ) -> sail_catalog::error::CatalogResult<Vec<sail_common_datafusion::catalog::TableStatus>>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn drop_table(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _table: &str,
                _options: sail_catalog::provider::DropTableOptions,
            ) -> sail_catalog::error::CatalogResult<()> {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn alter_table(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _table: &str,
                _options: sail_catalog::provider::AlterTableOptions,
            ) -> sail_catalog::error::CatalogResult<()> {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn create_view(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _view: &str,
                _options: sail_catalog::provider::CreateViewOptions,
            ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn get_view(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _view: &str,
            ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn list_views(
                &self,
                _database: &sail_catalog::provider::Namespace,
            ) -> sail_catalog::error::CatalogResult<Vec<sail_common_datafusion::catalog::TableStatus>>
            {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }

            async fn drop_view(
                &self,
                _database: &sail_catalog::provider::Namespace,
                _view: &str,
                _options: sail_catalog::provider::DropViewOptions,
            ) -> sail_catalog::error::CatalogResult<()> {
                Err(sail_catalog::error::CatalogError::NotSupported(
                    "unused".to_string(),
                ))
            }
        }

        let manager = sail_catalog::testing::single_catalog_manager(Arc::new(EmptyRatifiedCatalog))
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::new(manager)));
        ctx.runtime_env()
            .register_object_store(&plain_url, store.clone());

        let base_schema =
            StructType::try_new(vec![StructField::new("id", DeltaDataType::INTEGER, true)])
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // 1. Standard non-catalog-managed Delta table on a legacy UC server (`Undetermined`).
        let plain_metadata =
            metadata_for_create_with_struct_type(base_schema.clone(), vec![], 0, HashMap::new())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let plain_protocol = Protocol::new(1, 2, None, None);
        let plain_log =
            create_logstore_with_object_store(store.clone(), plain_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(plain_protocol.clone()),
                CommitAction::Metadata(plain_metadata.clone()),
            ])
            .build(
                None,
                plain_log,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: plain_url.to_string(),
                    protocol: Box::new(plain_protocol),
                    metadata: Box::new(plain_metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // 2. True catalog-managed Delta table on a legacy UC server (`Undetermined`).
        let cm_metadata = metadata_with_catalog_managed(
            metadata_for_create_with_struct_type(base_schema, vec![], 0, HashMap::new())
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            "cm-table-id",
        );
        let cm_protocol =
            protocol_with_catalog_managed(&Protocol::new(3, 7, Some(vec![]), Some(vec![])));
        let cm_log =
            create_logstore_with_object_store(store.clone(), cm_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(cm_protocol.clone()),
                CommitAction::Metadata(cm_metadata.clone()),
            ])
            .build(
                None,
                cm_log,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: cm_url.to_string(),
                    protocol: Box::new(cm_protocol),
                    metadata: Box::new(cm_metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let make_execution = |url: &Url, table_name: &str, table_id: &str| {
            let mut execution = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("unity".to_string()),
                vec![
                    "unity".to_string(),
                    "default".to_string(),
                    table_name.to_string(),
                ],
                CatalogTableIdentity {
                    table_id: Some(table_id.to_string()),
                    table_uri: Some(url.to_string()),
                },
                LakehouseOperation::Write,
                LakehouseFormat::Delta,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::StorageDiscovery,
                    commit: CommitAuthority::DeltaRatifiedCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
            execution.delta = Some(DeltaCatalogState {
                catalog_managed: DeltaCatalogManaged::Undetermined,
                ..Default::default()
            });
            execution
        };
        let identity_partition = |column: &str| CatalogPartitionField {
            column: column.to_string(),
            transform: None,
        };

        // 1a. Empty DDL REPLACE changing columns on legacy UC non-CM table must be rejected.
        let Err(err) = DeltaLakeSource
            .create_table_metadata(
                ctx.runtime_env(),
                ctx.state().config(),
                LakeSourceCreateTableInfo {
                    path: plain_url.to_string(),
                    columns: vec![
                        LakeSourceCreateTableColumn {
                            name: "id".to_string(),
                            data_type: ArrowDataType::Int32,
                            nullable: true,
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                            metadata: BTreeMap::new(),
                        },
                        LakeSourceCreateTableColumn {
                            name: "brand_new".to_string(),
                            data_type: ArrowDataType::Utf8,
                            nullable: true,
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                            metadata: BTreeMap::new(),
                        },
                    ],
                    comment: None,
                    partition_by: vec![],
                    properties: vec![],
                    replace: true,
                    lakehouse_table: Some(make_execution(&plain_url, "leg_ddl", "plain-id")),
                    staging_table_id: None,
                    required_protocol: None,
                },
            )
            .await
        else {
            return plan_err!("expected legacy non-CM DDL REPLACE column change to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1b. Empty DDL REPLACE changing partitioning on legacy UC non-CM table must be rejected.
        let Err(err) = DeltaLakeSource
            .create_table_metadata(
                ctx.runtime_env(),
                ctx.state().config(),
                LakeSourceCreateTableInfo {
                    path: plain_url.to_string(),
                    columns: vec![LakeSourceCreateTableColumn {
                        name: "id".to_string(),
                        data_type: ArrowDataType::Int32,
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        metadata: BTreeMap::new(),
                    }],
                    comment: None,
                    partition_by: vec![identity_partition("id")],
                    properties: vec![],
                    replace: true,
                    lakehouse_table: Some(make_execution(&plain_url, "leg_ddl", "plain-id")),
                    staging_table_id: None,
                    required_protocol: None,
                },
            )
            .await
        else {
            return plan_err!("expected legacy non-CM DDL REPLACE partition change to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1c. Empty DDL REPLACE with identical schema & partitioning succeeds.
        DeltaLakeSource
            .create_table_metadata(
                ctx.runtime_env(),
                ctx.state().config(),
                LakeSourceCreateTableInfo {
                    path: plain_url.to_string(),
                    columns: vec![LakeSourceCreateTableColumn {
                        name: "id".to_string(),
                        data_type: ArrowDataType::Int32,
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        metadata: BTreeMap::new(),
                    }],
                    comment: None,
                    partition_by: vec![],
                    properties: vec![],
                    replace: true,
                    lakehouse_table: Some(make_execution(&plain_url, "leg_ddl", "plain-id")),
                    staging_table_id: None,
                    required_protocol: None,
                },
            )
            .await?;

        let plan_replace_write =
            |url: &Url,
             table_name: &str,
             table_id: &str,
             replace_metadata: bool,
             overwrite_schema: bool,
             merge_schema: bool,
             fields: Vec<Field>,
             partition_by: Vec<CatalogPartitionField>| {
                let ctx = ctx.clone();
                let execution = make_execution(url, table_name, table_id);
                let url = url.clone();
                async move {
                    let arrow_schema: SchemaRef = Arc::new(Schema::new(fields));
                    let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::new(arrow_schema.clone().to_dfschema()?),
                    });
                    let physical_input: Arc<dyn ExecutionPlan> =
                        Arc::new(EmptyExec::new(arrow_schema));
                    let replacement = TableReplacement {
                        migration_backup: None,
                        catalog_table: execution.catalog_table.clone(),
                        authority: ReplacementAuthority::DeltaInPlaceReplace {
                            replace_metadata,
                            execution,
                            existing_catalog_schema: None,
                        },
                        require_existing: true,
                        existing: true,
                        columns: vec![],
                        location: url.to_string(),
                        format: "delta".to_string(),
                        partition_by: partition_by.clone(),
                        sort_by: vec![],
                        properties: vec![],
                        property_updates: vec![],
                        is_external: false,
                        initial_credentials: None,
                    };
                    let mut option_items = Vec::new();
                    if overwrite_schema {
                        option_items.push(("overwriteSchema".to_string(), "true".to_string()));
                    }
                    if merge_schema {
                        option_items.push(("mergeSchema".to_string(), "true".to_string()));
                    }
                    let options = if option_items.is_empty() {
                        vec![]
                    } else {
                        vec![OptionLayer::OptionList {
                            items: option_items,
                        }]
                    };
                    let node = DeltaWriteNode::new(
                        Arc::new(logical_input.clone()),
                        DeltaWriteNodeOptions {
                            identity_columns_to_track: vec![],
                            output: CommandOutput::Empty,
                            path: url.to_string(),
                            mode: SinkMode::ReplaceTable(Box::new(replacement)),
                            replace_table: replace_metadata,
                            partition_by,
                            bucket_by: None,
                            sort_order: vec![],
                            options,
                            lakehouse_table: None,
                            snapshot_pins: None,
                        },
                    );
                    plan_delta_write(&ctx.state(), &logical_input, physical_input, &node).await
                }
            };

        // 1c-null. Empty DDL REPLACE tightening nullability on legacy non-CM table must be rejected.
        let Err(err) = DeltaLakeSource
            .create_table_metadata(
                ctx.runtime_env(),
                ctx.state().config(),
                LakeSourceCreateTableInfo {
                    path: plain_url.to_string(),
                    columns: vec![LakeSourceCreateTableColumn {
                        name: "id".to_string(),
                        data_type: ArrowDataType::Int32,
                        nullable: false,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        metadata: BTreeMap::new(),
                    }],
                    comment: None,
                    partition_by: vec![],
                    properties: vec![],
                    replace: true,
                    lakehouse_table: Some(make_execution(&plain_url, "leg_ddl", "plain-id")),
                    staging_table_id: None,
                    required_protocol: None,
                },
            )
            .await
        else {
            return plan_err!("expected legacy non-CM DDL REPLACE nullability change to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1d. REPLACE ... AS SELECT adding a column on legacy non-CM table must fail at planning.
        let Err(err) = plan_replace_write(
            &plain_url,
            "leg_as",
            "plain-id",
            true,
            false,
            false,
            vec![
                Field::new("id", ArrowDataType::Int32, true),
                Field::new("added_col", ArrowDataType::Utf8, true),
            ],
            vec![],
        )
        .await
        else {
            return plan_err!("expected legacy non-CM REPLACE AS SELECT column change to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1e. saveAsTable(overwrite, overwriteSchema=true, partitionBy("part")) must fail at planning.
        let Err(err) = plan_replace_write(
            &plain_url,
            "leg_sat",
            "plain-id",
            false,
            true,
            false,
            vec![
                Field::new("id", ArrowDataType::Int32, true),
                Field::new("part", ArrowDataType::Utf8, true),
            ],
            vec![identity_partition("part")],
        )
        .await
        else {
            return plan_err!("expected legacy non-CM overwriteSchema partition change to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1e-null. saveAsTable(overwrite, overwriteSchema=true) tightening nullability must fail.
        let Err(err) = plan_replace_write(
            &plain_url,
            "leg_sat_null",
            "plain-id",
            false,
            true,
            false,
            vec![Field::new("id", ArrowDataType::Int32, false)],
            vec![],
        )
        .await
        else {
            return plan_err!("expected legacy non-CM overwriteSchema nullability change to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1e-merge. saveAsTable(overwrite, mergeSchema=true) adding a column must fail at planning.
        let Err(err) = plan_replace_write(
            &plain_url,
            "leg_sat_merge",
            "plain-id",
            false,
            false,
            true,
            vec![
                Field::new("id", ArrowDataType::Int32, true),
                Field::new("extra_col", ArrowDataType::Int32, false),
            ],
            vec![],
        )
        .await
        else {
            return plan_err!("expected legacy non-CM mergeSchema column addition to fail");
        };
        assert!(
            err.to_string()
                .contains("Unity Catalog cannot change the columns or the partitioning of table"),
            "{err}"
        );

        // 1f. REPLACE ... AS SELECT with same schema & partitioning (including non-null literals
        // onto a nullable column when overwriteSchema=false) on legacy non-CM table succeeds.
        plan_replace_write(
            &plain_url,
            "leg_same",
            "plain-id",
            true,
            false,
            false,
            vec![Field::new("id", ArrowDataType::Int32, false)],
            vec![],
        )
        .await?;

        // 2. True catalogManaged table on legacy server STILL allows schema & partition-changing REPLACE.
        plan_replace_write(
            &cm_url,
            "leg_cm",
            "cm-table-id",
            true,
            false,
            false,
            vec![
                Field::new("id", ArrowDataType::Int32, true),
                Field::new("part", ArrowDataType::Utf8, true),
            ],
            vec![identity_partition("part")],
        )
        .await?;

        Ok(())
    }

    #[test]
    fn delta_struct_types_match_checks_nested_nullability_when_enabled() -> Result<()> {
        use crate::spec::{ArrayType, DataType, MapType};

        let make = |arr_null: bool, map_val_null: bool, nested_null: bool| -> Result<StructType> {
            let nested =
                StructType::try_new(vec![StructField::new("x", DataType::INTEGER, nested_null)])
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            StructType::try_new(vec![
                StructField::new(
                    "arr",
                    DataType::Array(Box::new(ArrayType::new(DataType::INTEGER, arr_null))),
                    true,
                ),
                StructField::new(
                    "mp",
                    DataType::Map(Box::new(MapType::new(
                        DataType::STRING,
                        DataType::INTEGER,
                        map_val_null,
                    ))),
                    true,
                ),
                StructField::new("st", DataType::Struct(Box::new(nested)), true),
            ])
            .map_err(|e| DataFusionError::External(Box::new(e)))
        };

        let base = make(true, true, true)?;
        assert!(delta_struct_types_match(
            &base,
            &make(true, true, true)?,
            true
        ));
        for changed in [
            make(false, true, true)?,
            make(true, false, true)?,
            make(true, true, false)?,
        ] {
            assert!(!delta_struct_types_match(&base, &changed, true));
            assert!(delta_struct_types_match(&base, &changed, false));
        }
        Ok(())
    }

    #[test]
    fn delta_struct_is_merge_subset_allows_reordered_and_subset_and_rejects_drift() -> Result<()> {
        use crate::spec::DataType;

        let make_struct = |fields: Vec<StructField>| -> Result<StructType> {
            StructType::try_new(fields).map_err(|e| DataFusionError::External(Box::new(e)))
        };

        let nested_existing = make_struct(vec![
            StructField::new("a", DataType::INTEGER, true),
            StructField::new("b", DataType::STRING, true),
        ])?;
        let existing = make_struct(vec![
            StructField::new("p", DataType::STRING, true),
            StructField::new("id", DataType::INTEGER, true),
            StructField::new("s", DataType::Struct(Box::new(nested_existing)), true),
        ])?;

        // Reordered top-level columns (e.g. partitioned `(p, id)` read back as `(id, p)`)
        // and reordered/subset nested struct fields succeed.
        let nested_reordered = make_struct(vec![
            StructField::new("b", DataType::STRING, false),
            StructField::new("a", DataType::INTEGER, true),
        ])?;
        let reordered = make_struct(vec![
            StructField::new("id", DataType::INTEGER, false),
            StructField::new("s", DataType::Struct(Box::new(nested_reordered)), true),
            StructField::new("p", DataType::STRING, true),
        ])?;
        assert!(delta_struct_is_merge_subset(&existing, &reordered));

        // Top-level and nested struct subsets succeed.
        let nested_subset = make_struct(vec![StructField::new("a", DataType::INTEGER, true)])?;
        let subset = make_struct(vec![
            StructField::new("id", DataType::INTEGER, true),
            StructField::new("s", DataType::Struct(Box::new(nested_subset)), true),
        ])?;
        assert!(delta_struct_is_merge_subset(&existing, &subset));

        // Added top-level column is rejected.
        let added_col = make_struct(vec![
            StructField::new("id", DataType::INTEGER, true),
            StructField::new("extra", DataType::STRING, true),
        ])?;
        assert!(!delta_struct_is_merge_subset(&existing, &added_col));

        // Added nested struct field is rejected.
        let nested_added = make_struct(vec![
            StructField::new("a", DataType::INTEGER, true),
            StructField::new("b", DataType::STRING, true),
            StructField::new("c", DataType::DOUBLE, true),
        ])?;
        let added_nested = make_struct(vec![StructField::new(
            "s",
            DataType::Struct(Box::new(nested_added)),
            true,
        )])?;
        assert!(!delta_struct_is_merge_subset(&existing, &added_nested));

        // Type change is rejected.
        let changed_type = make_struct(vec![StructField::new("id", DataType::LONG, true)])?;
        assert!(!delta_struct_is_merge_subset(&existing, &changed_type));

        // Case-mismatched column name is rejected (since `merge_schemas` is case-sensitive).
        let wrong_case = make_struct(vec![StructField::new("ID", DataType::INTEGER, true)])?;
        assert!(!delta_struct_is_merge_subset(&existing, &wrong_case));

        Ok(())
    }

    #[test]
    fn case_insensitive_comment_and_external_owner_property_handling() -> Result<()> {
        use std::collections::BTreeMap;

        let schema = StructType::try_new(vec![StructField::new(
            "id",
            crate::spec::DataType::LONG,
            true,
        )])
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let state = datafusion::prelude::SessionContext::new().state();
        let properties = |items: &[(&str, &str)]| {
            items
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<HashMap<_, _>>()
        };

        // Catalog-managed snapshot: uppercase/mixed-case COMMENT -> description; explicit
        // lowercase `comment` takes precedence over `COMMENT`; system `owner` is stripped.
        let cm_metadata = metadata_for_create_with_struct_type(
            schema.clone(),
            vec![],
            0,
            HashMap::from([(DELTA_UNITY_TABLE_ID_KEY.to_string(), "cm-id".to_string())]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let cm_snapshot = crate::physical_plan::metadata_only_snapshot(
            protocol_with_catalog_managed(&Protocol::new(3, 7, Some(vec![]), Some(vec![]))),
            cm_metadata,
        )?;

        let upper = delta_write_replacement(
            &state,
            &cm_snapshot,
            &properties(&[
                ("COMMENT", "upper_ok"),
                ("MixedCase", "kept"),
                ("owner", "uc-system"),
            ]),
        )?;
        assert_eq!(upper.description.as_deref(), Some("upper_ok"));
        assert!(!upper.configuration.contains_key("COMMENT"));
        assert!(!upper.configuration.contains_key("owner"));
        assert_eq!(
            upper.configuration.get("MixedCase").map(String::as_str),
            Some("kept")
        );

        let mixed = delta_write_replacement(
            &state,
            &cm_snapshot,
            &properties(&[("Comment", "v2_mixed_ok")]),
        )?;
        assert_eq!(mixed.description.as_deref(), Some("v2_mixed_ok"));
        assert!(!mixed.configuration.contains_key("Comment"));

        let explicit_wins = delta_write_replacement(
            &state,
            &cm_snapshot,
            &properties(&[("COMMENT", "prop_comment"), ("comment", "clause_comment")]),
        )?;
        assert_eq!(explicit_wins.description.as_deref(), Some("clause_comment"));
        assert!(!explicit_wins.configuration.contains_key("COMMENT"));
        assert!(!explicit_wins.configuration.contains_key("comment"));

        // External (non-catalog-managed) snapshot: preserves user `owner` and extracts `COMMENT`.
        let ext_metadata = metadata_for_create_with_struct_type(schema, vec![], 0, HashMap::new())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let ext_snapshot = crate::physical_plan::metadata_only_snapshot(
            Protocol::new(1, 2, None, None),
            ext_metadata,
        )?;
        let ext_replacement = delta_write_replacement(
            &state,
            &ext_snapshot,
            &properties(&[
                ("owner", "team-a"),
                ("COMMENT", "ext_upper"),
                ("MyTag", "ok"),
            ]),
        )?;
        assert_eq!(ext_replacement.description.as_deref(), Some("ext_upper"));
        assert_eq!(
            ext_replacement
                .configuration
                .get("owner")
                .map(String::as_str),
            Some("team-a")
        );
        assert_eq!(
            ext_replacement
                .configuration
                .get("MyTag")
                .map(String::as_str),
            Some("ok")
        );
        assert!(!ext_replacement.configuration.contains_key("COMMENT"));

        // Staged UC CREATE TABLE preserves case-insensitive TBLPROPERTIES('COMMENT'=...) in
        // `description` when SQL `COMMENT` clause is omitted, and prefers explicit `comment`.
        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        let cols = vec![LakeSourceCreateTableColumn {
            name: "id".to_string(),
            data_type: ArrowDataType::Int32,
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
            metadata: BTreeMap::new(),
        }];
        let (_, created_upper) = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config: state.config(),
            declared_schema: &arrow_schema,
            columns: &cols,
            comment: None,
            partition_by: &[],
            properties: vec![
                ("COMMENT".to_string(), "create_upper".to_string()),
                ("CustomKey".to_string(), "v".to_string()),
            ],
            catalog_managed_table_id: Some("staged-id"),
            unity_required_protocol: None,
            replace_snapshot: None,
            catalog_replace: false,
        })?;
        assert_eq!(created_upper.description(), Some("create_upper"));
        assert!(!created_upper.configuration().contains_key("COMMENT"));
        assert_eq!(
            created_upper
                .configuration()
                .get("CustomKey")
                .map(String::as_str),
            Some("v")
        );

        let (_, created_explicit) = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config: state.config(),
            declared_schema: &arrow_schema,
            columns: &cols,
            comment: Some("explicit_clause".to_string()),
            partition_by: &[],
            properties: vec![("COMMENT".to_string(), "prop_ignored".to_string())],
            catalog_managed_table_id: Some("staged-id"),
            unity_required_protocol: None,
            replace_snapshot: None,
            catalog_replace: false,
        })?;
        assert_eq!(created_explicit.description(), Some("explicit_clause"));
        assert!(!created_explicit.configuration().contains_key("COMMENT"));

        // External empty-DDL replace (`replace_snapshot: Some(..)`, `catalog_replace: false`)
        // preserves user `owner` property.
        let (_, ext_ddl) = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config: state.config(),
            declared_schema: &arrow_schema,
            columns: &cols,
            comment: Some("ext_ddl_comment".to_string()),
            partition_by: &[],
            properties: vec![("owner".to_string(), "team-a".to_string())],
            catalog_managed_table_id: Some("ext-id"),
            unity_required_protocol: None,
            replace_snapshot: Some(&ext_snapshot),
            catalog_replace: false,
        })?;
        assert_eq!(ext_ddl.description(), Some("ext_ddl_comment"));
        assert_eq!(
            ext_ddl.configuration().get("owner").map(String::as_str),
            Some("team-a")
        );

        Ok(())
    }

    #[tokio::test]
    async fn non_cm_replace_guard_enforces_external_geography_partition_order_and_catalog_fallback()
    -> Result<()> {
        use std::collections::BTreeMap;

        use datafusion::common::ToDFSchema;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle, identity_partition_fields,
        };

        let make_exec = |commit: CommitAuthority, table_id: Option<&str>, url: &Url| {
            let (lifecycle, pointer) = match commit {
                CommitAuthority::Filesystem => (
                    TableLifecycle::External,
                    MetadataPointerAuthority::StorageDiscovery,
                ),
                _ => (
                    TableLifecycle::Managed,
                    MetadataPointerAuthority::DeltaRatifiedCommits,
                ),
            };
            LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("unity".to_string()),
                vec!["main".to_string(), "default".to_string(), "t".to_string()],
                CatalogTableIdentity {
                    table_id: table_id.map(str::to_string),
                    table_uri: Some(url.to_string()),
                },
                LakehouseOperation::Write,
                LakehouseFormat::Delta,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle,
                    pointer,
                    commit,
                },
                ScanAuthority::ClientLakeSource,
            )
        };

        async fn create_non_cm_delta_table(
            ctx: &SessionContext,
            url: Url,
            fields: Vec<StructField>,
            partitions: Vec<String>,
        ) -> Result<()> {
            let store = Arc::new(object_store::memory::InMemory::new());
            ctx.runtime_env().register_object_store(&url, store.clone());
            let schema =
                StructType::try_new(fields).map_err(|e| DataFusionError::External(Box::new(e)))?;
            let metadata =
                metadata_for_create_with_struct_type(schema, partitions, 0, HashMap::new())
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let protocol = Protocol::new(1, 2, None, None);
            let log_store = create_logstore_with_object_store(store, url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            CommitBuilder::default()
                .with_actions(vec![
                    CommitAction::Protocol(protocol.clone()),
                    CommitAction::Metadata(metadata.clone()),
                ])
                .build(
                    None,
                    log_store,
                    DeltaOperation::Create {
                        mode: SaveMode::ErrorIfExists,
                        location: url.to_string(),
                        protocol: Box::new(protocol),
                        metadata: Box::new(metadata),
                    },
                )
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Ok(())
        }

        struct WritePlanInput {
            url: Url,
            execution: LakehouseExecutionContext,
            fallback: Option<ExistingCatalogSchema>,
            replace_metadata: bool,
            fields: Vec<Field>,
            partition_cols: Vec<String>,
            options: Vec<(String, String)>,
        }

        async fn run_write_plan(
            ctx: &SessionContext,
            input: WritePlanInput,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let WritePlanInput {
                url,
                execution,
                fallback,
                replace_metadata,
                fields,
                partition_cols,
                options,
            } = input;
            let arrow_schema: SchemaRef = Arc::new(Schema::new(fields));
            let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(arrow_schema.clone().to_dfschema()?),
            });
            let physical_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(arrow_schema));
            let partition_by = identity_partition_fields(&partition_cols);
            let replacement = TableReplacement {
                migration_backup: None,
                catalog_table: execution.catalog_table.clone(),
                authority: ReplacementAuthority::DeltaInPlaceReplace {
                    replace_metadata,
                    execution,
                    existing_catalog_schema: fallback,
                },
                require_existing: replace_metadata,
                existing: true,
                columns: vec![],
                location: url.to_string(),
                format: "delta".to_string(),
                partition_by: partition_by.clone(),
                sort_by: vec![],
                properties: vec![],
                property_updates: vec![],
                is_external: true,
                initial_credentials: None,
            };
            let option_layers = if options.is_empty() {
                vec![]
            } else {
                vec![OptionLayer::OptionList { items: options }]
            };
            let node = DeltaWriteNode::new(
                Arc::new(logical_input.clone()),
                DeltaWriteNodeOptions {
                    identity_columns_to_track: vec![],
                    output: CommandOutput::Empty,
                    path: url.to_string(),
                    mode: SinkMode::ReplaceTable(Box::new(replacement)),
                    replace_table: replace_metadata,
                    partition_by,
                    bucket_by: None,
                    sort_order: vec![],
                    options: option_layers,
                    lakehouse_table: None,
                    snapshot_pins: None,
                },
            );
            let state = ctx.state();
            plan_delta_write(&state, &logical_input, physical_input, &node).await
        }

        async fn run_empty_replace(
            ctx: &SessionContext,
            url: Url,
            execution: LakehouseExecutionContext,
            fallback: Option<ExistingCatalogSchema>,
            cols: Vec<(&str, ArrowDataType, bool)>,
            partition_cols: Vec<String>,
        ) -> Result<()> {
            let replacement = TableReplacement {
                migration_backup: None,
                catalog_table: execution.catalog_table.clone(),
                authority: ReplacementAuthority::DeltaInPlaceReplace {
                    replace_metadata: true,
                    execution,
                    existing_catalog_schema: fallback,
                },
                require_existing: true,
                existing: true,
                columns: cols
                    .into_iter()
                    .map(|(n, dt, nullable)| (n.to_string(), dt, nullable, BTreeMap::new()))
                    .collect(),
                location: url.to_string(),
                format: "delta".to_string(),
                partition_by: identity_partition_fields(&partition_cols),
                sort_by: vec![],
                properties: vec![],
                property_updates: vec![],
                is_external: true,
                initial_credentials: None,
            };
            DeltaLakeSource
                .replace_empty_table(&ctx.task_ctx(), replacement)
                .await
        }

        fn assert_schema_rejected<T: std::fmt::Debug>(res: Result<T>, label: &str) {
            assert!(
                matches!(&res, Err(err) if err.to_string().contains("cannot change the columns")),
                "{label}: expected schema-guard error, got: {res:?}"
            );
        }

        let ctx = SessionContext::new();

        // 1. External UC table with empty UC columns (e.g. GEOGRAPHY) and real `_delta_log`:
        //    `_delta_log` is authoritative across DDL, CRTAS, overwriteSchema, mergeSchema,
        //    and last-wins numeric/bool option overrides.
        {
            let url = Url::parse("memory:///ext_geography/")
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            create_non_cm_delta_table(
                &ctx,
                url.clone(),
                vec![
                    StructField::new("id", DeltaDataType::LONG, true),
                    StructField::new("note", DeltaDataType::STRING, true),
                    StructField::new("day", DeltaDataType::STRING, true),
                ],
                vec!["day".to_string()],
            )
            .await?;
            let exec = make_exec(CommitAuthority::Filesystem, Some("ext-geo-id"), &url);
            let empty_uc_fallback = Some(ExistingCatalogSchema {
                columns: vec![],
                partition_by: vec!["day".to_string()],
            });

            // Empty DDL changing column, nullability, or partitioning -> REJECTED.
            assert_schema_rejected(
                run_empty_replace(
                    &ctx,
                    url.clone(),
                    exec.clone(),
                    empty_uc_fallback.clone(),
                    vec![
                        ("other", ArrowDataType::Int64, true),
                        ("note", ArrowDataType::Utf8, true),
                        ("day", ArrowDataType::Utf8, true),
                    ],
                    vec!["day".to_string()],
                )
                .await,
                "geo ddl changed col",
            );
            assert_schema_rejected(
                run_empty_replace(
                    &ctx,
                    url.clone(),
                    exec.clone(),
                    empty_uc_fallback.clone(),
                    vec![
                        ("id", ArrowDataType::Int64, false),
                        ("note", ArrowDataType::Utf8, true),
                        ("day", ArrowDataType::Utf8, true),
                    ],
                    vec!["day".to_string()],
                )
                .await,
                "geo ddl tightened nullability",
            );
            assert_schema_rejected(
                run_empty_replace(
                    &ctx,
                    url.clone(),
                    exec.clone(),
                    empty_uc_fallback.clone(),
                    vec![
                        ("id", ArrowDataType::Int64, true),
                        ("note", ArrowDataType::Utf8, true),
                        ("day", ArrowDataType::Utf8, true),
                    ],
                    vec![],
                )
                .await,
                "geo ddl dropped partition",
            );
            // Matching DDL -> SUCCEEDS.
            run_empty_replace(
                &ctx,
                url.clone(),
                exec.clone(),
                empty_uc_fallback.clone(),
                vec![
                    ("id", ArrowDataType::Int64, true),
                    ("note", ArrowDataType::Utf8, true),
                    ("day", ArrowDataType::Utf8, true),
                ],
                vec!["day".to_string()],
            )
            .await?;

            // Write paths: CRTAS, overwriteSchema=1, mergeSchema=1 -> REJECTED on drift.
            let drift_fields = vec![
                Field::new("other", ArrowDataType::Int64, true),
                Field::new("note", ArrowDataType::Utf8, true),
                Field::new("day", ArrowDataType::Utf8, true),
            ];
            for (label, replace_meta, opts) in [
                ("crtas drift", true, vec![]),
                (
                    "overwriteSchema=1 drift",
                    false,
                    vec![("overwriteSchema".to_string(), "1".to_string())],
                ),
                (
                    "mergeSchema=1 drift",
                    false,
                    vec![("mergeSchema".to_string(), "1".to_string())],
                ),
                (
                    "last-wins mergeSchema=true",
                    false,
                    vec![
                        ("mergeschema".to_string(), "0".to_string()),
                        ("mergeSchema".to_string(), "1".to_string()),
                    ],
                ),
            ] {
                assert_schema_rejected(
                    run_write_plan(
                        &ctx,
                        WritePlanInput {
                            url: url.clone(),
                            execution: exec.clone(),
                            fallback: empty_uc_fallback.clone(),
                            replace_metadata: replace_meta,
                            fields: drift_fields.clone(),
                            partition_cols: vec!["day".to_string()],
                            options: opts,
                        },
                    )
                    .await,
                    label,
                );
            }
            // Last-wins `mergeSchema=1` then `mergeschema=0` / `overwriteSchema=1` then `overwriteschema=0`
            // do NOT trigger the schema-evolution guard (normal Delta schema validation applies instead).
            for opts in [
                vec![
                    ("mergeSchema".to_string(), "1".to_string()),
                    ("mergeschema".to_string(), "0".to_string()),
                ],
                vec![
                    ("overwriteSchema".to_string(), "1".to_string()),
                    ("overwriteschema".to_string(), "0".to_string()),
                ],
            ] {
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: empty_uc_fallback.clone(),
                        replace_metadata: false,
                        fields: vec![
                            Field::new("id", ArrowDataType::Int64, true),
                            Field::new("note", ArrowDataType::Utf8, true),
                            Field::new("day", ArrowDataType::Utf8, true),
                        ],
                        partition_cols: vec!["day".to_string()],
                        options: opts,
                    },
                )
                .await?;
            }
            // Subset write (omitting non-partition column `note`) under `mergeSchema=true` succeeds.
            run_write_plan(
                &ctx,
                WritePlanInput {
                    url: url.clone(),
                    execution: exec,
                    fallback: empty_uc_fallback,
                    replace_metadata: false,
                    fields: vec![
                        Field::new("id", ArrowDataType::Int64, true),
                        Field::new("day", ArrowDataType::Utf8, true),
                    ],
                    partition_cols: vec![],
                    options: vec![("mergeSchema".to_string(), "true".to_string())],
                },
            )
            .await?;
        }

        // 2. Partitioned non-CM tables (external and non-CM managed) with BOTH `[id, p]` and
        //    `[p, id]` `_delta_log` layouts accept BOTH `[p, id]` and `[id, p]` on DDL & writes,
        //    while rejecting non-partition reorder, partition reorder, and partition changes.
        for (idx, (commit, log_fields)) in [
            (
                CommitAuthority::Filesystem,
                vec![
                    StructField::new("a", DeltaDataType::INTEGER, true),
                    StructField::new("b", DeltaDataType::STRING, true),
                    StructField::new("p1", DeltaDataType::STRING, true),
                    StructField::new("p2", DeltaDataType::INTEGER, true),
                ],
            ),
            (
                CommitAuthority::Filesystem,
                vec![
                    StructField::new("p1", DeltaDataType::STRING, true),
                    StructField::new("a", DeltaDataType::INTEGER, true),
                    StructField::new("p2", DeltaDataType::INTEGER, true),
                    StructField::new("b", DeltaDataType::STRING, true),
                ],
            ),
            (
                CommitAuthority::DeltaRatifiedCommit,
                vec![
                    StructField::new("a", DeltaDataType::INTEGER, true),
                    StructField::new("b", DeltaDataType::STRING, true),
                    StructField::new("p1", DeltaDataType::STRING, true),
                    StructField::new("p2", DeltaDataType::INTEGER, true),
                ],
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let url = Url::parse(&format!("memory:///part_order_{idx}/"))
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let partitions = vec!["p1".to_string(), "p2".to_string()];
            create_non_cm_delta_table(&ctx, url.clone(), log_fields, partitions.clone()).await?;
            let table_id = (commit == CommitAuthority::DeltaRatifiedCommit).then_some("non-cm-id");
            let exec = make_exec(commit, table_id, &url);

            // Both `(p1, a, p2, b)` and `(a, b, p1, p2)` succeed on DDL and write paths.
            for cols in [
                vec![
                    ("p1", ArrowDataType::Utf8, true),
                    ("a", ArrowDataType::Int32, true),
                    ("p2", ArrowDataType::Int32, true),
                    ("b", ArrowDataType::Utf8, true),
                ],
                vec![
                    ("a", ArrowDataType::Int32, true),
                    ("b", ArrowDataType::Utf8, true),
                    ("p1", ArrowDataType::Utf8, true),
                    ("p2", ArrowDataType::Int32, true),
                ],
            ] {
                let arrow_fields: Vec<Field> = cols
                    .iter()
                    .map(|(n, dt, nullable)| Field::new(*n, dt.clone(), *nullable))
                    .collect();
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: None,
                        replace_metadata: true,
                        fields: arrow_fields.clone(),
                        partition_cols: partitions.clone(),
                        options: vec![],
                    },
                )
                .await?;
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: None,
                        replace_metadata: false,
                        fields: arrow_fields,
                        partition_cols: partitions.clone(),
                        options: vec![("overwriteSchema".to_string(), "true".to_string())],
                    },
                )
                .await?;
                if commit == CommitAuthority::Filesystem {
                    run_empty_replace(
                        &ctx,
                        url.clone(),
                        exec.clone(),
                        None,
                        cols,
                        partitions.clone(),
                    )
                    .await?;
                }
            }

            // Non-partition column reorder `(b, a, p1, p2)` -> REJECTED.
            assert_schema_rejected(
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: None,
                        replace_metadata: true,
                        fields: vec![
                            Field::new("b", ArrowDataType::Utf8, true),
                            Field::new("a", ArrowDataType::Int32, true),
                            Field::new("p1", ArrowDataType::Utf8, true),
                            Field::new("p2", ArrowDataType::Int32, true),
                        ],
                        partition_cols: partitions.clone(),
                        options: vec![],
                    },
                )
                .await,
                "non-partition reorder",
            );

            // Partition column reorder `(p2, p1)` -> REJECTED.
            assert_schema_rejected(
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: None,
                        replace_metadata: true,
                        fields: vec![
                            Field::new("a", ArrowDataType::Int32, true),
                            Field::new("b", ArrowDataType::Utf8, true),
                            Field::new("p1", ArrowDataType::Utf8, true),
                            Field::new("p2", ArrowDataType::Int32, true),
                        ],
                        partition_cols: vec!["p2".to_string(), "p1".to_string()],
                        options: vec![],
                    },
                )
                .await,
                "partition reorder",
            );

            // Partition column change -> REJECTED.
            assert_schema_rejected(
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec,
                        fallback: None,
                        replace_metadata: true,
                        fields: vec![
                            Field::new("a", ArrowDataType::Int32, true),
                            Field::new("b", ArrowDataType::Utf8, true),
                            Field::new("p1", ArrowDataType::Utf8, true),
                            Field::new("p2", ArrowDataType::Int32, true),
                        ],
                        partition_cols: vec!["a".to_string()],
                        options: vec![],
                    },
                )
                .await,
                "partition change",
            );
        }

        // 3. Missing `_delta_log` fallback (`snapshot.is_none()`): external UC table with no
        //    `_delta_log` enforces `existing_catalog_schema` across DDL and all write modes
        //    (including plain V1 overwrite), and bootstraps a plain non-CM v0 `_delta_log`
        //    for both `table_id: None` and `table_id: Some("ext-id")`.
        for (idx, table_id) in [None, Some("ext-id")].into_iter().enumerate() {
            let url = Url::parse(&format!("memory:///missing_log_{idx}/"))
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let store = Arc::new(object_store::memory::InMemory::new());
            ctx.runtime_env().register_object_store(&url, store.clone());
            let exec = make_exec(CommitAuthority::Filesystem, table_id, &url);
            let fallback = Some(ExistingCatalogSchema {
                columns: vec![("a".to_string(), ArrowDataType::Utf8, true, BTreeMap::new())],
                partition_by: vec![],
            });

            // Wrong column rejected on DDL and all write modes (including plain V1 overwrite).
            assert_schema_rejected(
                run_empty_replace(
                    &ctx,
                    url.clone(),
                    exec.clone(),
                    fallback.clone(),
                    vec![("b", ArrowDataType::Int32, true)],
                    vec![],
                )
                .await,
                "missing-log ddl drift",
            );
            for (label, replace_meta, opts) in [
                ("missing-log crtas drift", true, vec![]),
                (
                    "missing-log overwriteSchema drift",
                    false,
                    vec![("overwriteSchema".to_string(), "true".to_string())],
                ),
                (
                    "missing-log mergeSchema drift",
                    false,
                    vec![("mergeSchema".to_string(), "true".to_string())],
                ),
                ("missing-log plain v1 overwrite drift", false, vec![]),
            ] {
                assert_schema_rejected(
                    run_write_plan(
                        &ctx,
                        WritePlanInput {
                            url: url.clone(),
                            execution: exec.clone(),
                            fallback: fallback.clone(),
                            replace_metadata: replace_meta,
                            fields: vec![Field::new("b", ArrowDataType::Int32, true)],
                            partition_cols: vec![],
                            options: opts,
                        },
                    )
                    .await,
                    label,
                );
            }

            // Matching schema succeeds on write plan and empty DDL replace, writing a plain
            // non-CM v0 `_delta_log` (no catalogManaged feature).
            run_write_plan(
                &ctx,
                WritePlanInput {
                    url: url.clone(),
                    execution: exec.clone(),
                    fallback: fallback.clone(),
                    replace_metadata: false,
                    fields: vec![Field::new("a", ArrowDataType::Utf8, true)],
                    partition_cols: vec![],
                    options: vec![],
                },
            )
            .await?;
            run_empty_replace(
                &ctx,
                url.clone(),
                exec,
                fallback,
                vec![("a", ArrowDataType::Utf8, true)],
                vec![],
            )
            .await?;
            let table = open_table_with_object_store_and_table_config(
                url,
                store,
                Default::default(),
                Default::default(),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let snapshot = table
                .snapshot()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert!(
                !snapshot.protocol().is_catalog_managed(),
                "external table must not be bootstrapped as catalogManaged"
            );
        }

        // 4. Missing `_delta_log` `CatalogFallback` with `mergeSchema=true`: because there is no
        //    existing `_delta_log` to merge into, strict column subsets, reordered columns, and
        //    nested struct subsets must be rejected while exact schemas remain accepted.
        {
            use datafusion::arrow::datatypes::Fields;

            let url = Url::parse("memory:///missing_log_merge_exact/")
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let store = Arc::new(object_store::memory::InMemory::new());
            ctx.runtime_env().register_object_store(&url, store);
            let exec = make_exec(CommitAuthority::Filesystem, Some("ext-merge-id"), &url);
            let fallback = Some(ExistingCatalogSchema {
                columns: vec![
                    ("a".to_string(), ArrowDataType::Utf8, true, BTreeMap::new()),
                    ("b".to_string(), ArrowDataType::Int32, true, BTreeMap::new()),
                ],
                partition_by: vec![],
            });
            let merge_opts = vec![("mergeSchema".to_string(), "true".to_string())];

            // Strict subset `(a)` vs `(a, b)` -> REJECTED.
            assert_schema_rejected(
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: fallback.clone(),
                        replace_metadata: false,
                        fields: vec![Field::new("a", ArrowDataType::Utf8, true)],
                        partition_cols: vec![],
                        options: merge_opts.clone(),
                    },
                )
                .await,
                "missing-log mergeSchema strict subset",
            );

            // Reordered `(b, a)` vs `(a, b)` -> REJECTED.
            assert_schema_rejected(
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: url.clone(),
                        execution: exec.clone(),
                        fallback: fallback.clone(),
                        replace_metadata: false,
                        fields: vec![
                            Field::new("b", ArrowDataType::Int32, true),
                            Field::new("a", ArrowDataType::Utf8, true),
                        ],
                        partition_cols: vec![],
                        options: merge_opts.clone(),
                    },
                )
                .await,
                "missing-log mergeSchema reordered columns",
            );

            // Exact schema `(a, b)` -> ACCEPTED.
            run_write_plan(
                &ctx,
                WritePlanInput {
                    url,
                    execution: exec,
                    fallback,
                    replace_metadata: false,
                    fields: vec![
                        Field::new("a", ArrowDataType::Utf8, true),
                        Field::new("b", ArrowDataType::Int32, true),
                    ],
                    partition_cols: vec![],
                    options: merge_opts.clone(),
                },
            )
            .await?;

            // Nested struct subset `(s: struct<x>)` vs `(s: struct<x, y>)` -> REJECTED,
            // exact nested struct -> ACCEPTED.
            let nested_url = Url::parse("memory:///missing_log_merge_nested/")
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let nested_store = Arc::new(object_store::memory::InMemory::new());
            ctx.runtime_env()
                .register_object_store(&nested_url, nested_store);
            let nested_exec = make_exec(
                CommitAuthority::Filesystem,
                Some("ext-merge-nested-id"),
                &nested_url,
            );
            let full_struct = ArrowDataType::Struct(Fields::from(vec![
                Field::new("x", ArrowDataType::Int32, true),
                Field::new("y", ArrowDataType::Utf8, true),
            ]));
            let subset_struct = ArrowDataType::Struct(Fields::from(vec![Field::new(
                "x",
                ArrowDataType::Int32,
                true,
            )]));
            let nested_fallback = Some(ExistingCatalogSchema {
                columns: vec![("s".to_string(), full_struct.clone(), true, BTreeMap::new())],
                partition_by: vec![],
            });
            assert_schema_rejected(
                run_write_plan(
                    &ctx,
                    WritePlanInput {
                        url: nested_url.clone(),
                        execution: nested_exec.clone(),
                        fallback: nested_fallback.clone(),
                        replace_metadata: false,
                        fields: vec![Field::new("s", subset_struct, true)],
                        partition_cols: vec![],
                        options: merge_opts.clone(),
                    },
                )
                .await,
                "missing-log mergeSchema nested struct subset",
            );
            run_write_plan(
                &ctx,
                WritePlanInput {
                    url: nested_url,
                    execution: nested_exec,
                    fallback: nested_fallback,
                    replace_metadata: false,
                    fields: vec![Field::new("s", full_struct, true)],
                    partition_cols: vec![],
                    options: merge_opts,
                },
            )
            .await?;
        }

        Ok(())
    }

    #[tokio::test]
    async fn plan_delta_write_sets_reads_target_table_from_snapshot_pins() -> Result<()> {
        use datafusion::common::ToDFSchema;
        use datafusion::logical_expr::EmptyRelation;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::catalog::delta::{DeltaCatalogState, DeltaRatifiedCommits};
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
            LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
            TableLifecycle,
        };

        use crate::physical_plan::DeltaCommitExec;

        let ctx = SessionContext::new();
        let target_url = Url::parse("memory:///self_read_pin_target/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let other_url = Url::parse("memory:///self_read_pin_other/")
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        ctx.runtime_env()
            .register_object_store(&target_url, Arc::clone(&store));
        ctx.runtime_env()
            .register_object_store(&other_url, Arc::clone(&store));

        let delta_schema = StructType::try_new([StructField::nullable("id", DeltaDataType::LONG)])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = Metadata::try_new(
            None,
            None,
            delta_schema,
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![
                TableFeature::CatalogManaged,
                TableFeature::InCommitTimestamp,
            ]),
        );
        let log_store = create_logstore_with_object_store(
            Arc::clone(&store),
            target_url.clone(),
            StorageConfig,
        )?;
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: target_url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let snapshot = created
            .snapshot
            .ok_or_else(|| DataFusionError::Internal("expected created snapshot".to_string()))?;

        let mut lakehouse = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["unity".to_string(), "db".to_string(), "t".to_string()],
            CatalogTableIdentity {
                table_id: Some("table-id".to_string()),
                table_uri: Some(target_url.to_string()),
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
        lakehouse.delta = Some(DeltaCatalogState {
            catalog_managed: DeltaCatalogManaged::Yes,
            commits: Some(DeltaRatifiedCommits {
                commits: vec![],
                latest_table_version: 0,
            }),
            registered_before_log: false,
        });

        let arrow_schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            true,
        )]));
        let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(arrow_schema.clone().to_dfschema()?),
        });

        let cases = [
            ("no_pin", None, false),
            ("same_mode_pin", Some((target_url.clone(), true)), true),
            (
                "path_read_pin_for_cm_write",
                Some((target_url.clone(), false)),
                true,
            ),
            ("other_table_pin", Some((other_url.clone(), true)), false),
        ];

        for (label, pin, expected) in cases {
            let pins = match pin {
                Some((url, catalog_managed)) => {
                    let pins = Arc::new(LakeSnapshotPins::default());
                    pins.insert(
                        DeltaPinKey {
                            table_url: url,
                            catalog_managed,
                        },
                        Arc::clone(&snapshot),
                    )?;
                    Some(pins)
                }
                None => None,
            };
            let node = DeltaWriteNode::new(
                Arc::new(logical_input.clone()),
                DeltaWriteNodeOptions {
                    identity_columns_to_track: vec![],
                    output: CommandOutput::Empty,
                    path: target_url.to_string(),
                    mode: SinkMode::Append,
                    replace_table: false,
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: vec![],
                    lakehouse_table: Some(lakehouse.clone()),
                    snapshot_pins: pins,
                },
            );
            let physical_input: Arc<dyn ExecutionPlan> =
                Arc::new(EmptyExec::new(Arc::clone(&arrow_schema)));
            let state = ctx.state();
            let plan = plan_delta_write(&state, &logical_input, physical_input, &node).await?;
            let commit_exec = plan
                .downcast_ref::<DeltaCommitExec>()
                .ok_or_else(|| DataFusionError::Internal("expected DeltaCommitExec".to_string()))?;
            assert_eq!(
                commit_exec.commit_context().reads_target_table,
                expected,
                "case `{label}`"
            );
        }

        Ok(())
    }
}
