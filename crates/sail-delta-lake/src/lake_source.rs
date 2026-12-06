// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DataFusionError, Result, not_impl_err, plan_err};
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use datafusion_expr::expr::Sort;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, Extension, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaCreatedVersion, DeltaMetadataInfo, DeltaProtocolInfo,
    is_delta_coordinated_property, is_unity_table_id_key, unity_table_id_value,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CatalogTableColumnIdentity, CommitAuthority, ExistingCatalogSchema,
    LakehouseExecutionContext, ReplacementAuthority, TableReplacement,
};
use sail_common_datafusion::column_features::{
    ColumnFeatureKey, ColumnFeatures, SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    BucketBy, CATALOG_TABLE_OPTION, DataSource, DeltaCheckConstraintExpr, DeltaConstraintViolation,
    LakeSnapshotPins, OptionLayer, PhysicalSinkMode, SinkInfo, SinkMode, SourceInfo,
    TableDefinitionReplace, create_sort_order, find_path_in_options, run_write_access_cleanups,
};
use sail_common_datafusion::error::NonRetryableError;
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

use crate::catalog_managed::{
    is_unity_catalog_response_property, metadata_with_catalog_managed,
    protocol_with_catalog_managed,
};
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
    protocol_for_metadata_with_base, strip_column_mapping_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    Action, ColumnMappingMode, ColumnMetadataKey, CommitAction, DataType as DeltaDataType,
    DeltaOperation, Metadata, MetadataValue, Protocol, SaveMode, StructField, StructType,
    TableFeature, TableProperties, canonicalize_and_validate_table_properties,
    canonicalize_table_property_key, route_table_property_key,
};
use crate::table::{
    DeltaPinKey, DeltaSnapshot, PinnedSnapshotReload, catalog_managed_commit_context,
    create_delta_table_with_object_store, create_logstore_with_object_store,
    existing_catalog_managed_commit_context, infer_delta_logical_metadata,
    infer_delta_logical_schema, open_catalog_table, open_catalog_table_authoritative,
    open_table_error, open_table_with_object_store_and_table_config,
    pinned_version_unavailable_error, reload_pinned_snapshot,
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
        if let SinkMode::ReplaceTableDefinition(ref replace) = mode {
            if replace
                .partition_by
                .iter()
                .any(|field| field.transform.is_some())
            {
                return not_impl_err!("partition transforms for Delta format");
            }
            let (clean_options, _) =
                split_delta_write_options_and_table_properties(options.clone())?;
            let delta_options = DeltaWriteOptions::resolve(ctx, clean_options)?;
            reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
            if delta_options.overwrite_schema.is_none() {
                validate_replace_overwrite_schema_properties(&replace.properties)?;
            }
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
        let (comment, properties) = extract_table_comment_from_pairs(replacement.property_updates);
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
            required_properties: BTreeMap::new(),
            required_protocol: None,
        };
        self.create_table_metadata_inner(ctx, info, existing_catalog_schema.as_ref())
            .await?;
        Ok(())
    }

    async fn create_table_metadata(
        &self,
        ctx: &datafusion::execution::TaskContext,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        self.create_table_metadata_inner(ctx, info, None).await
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
            "ALTER TABLE ADD CONSTRAINT is not yet supported for catalog-managed Delta tables"
        );
    }
    Ok(())
}

#[derive(Clone, Educe)]
#[educe(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct DeltaWriteNodeOptions {
    pub identity_columns_to_track: Vec<String>,
    pub output: CommandOutput,
    pub path: String,
    pub mode: SinkMode,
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

pub(crate) async fn plan_delta_write(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &DeltaWriteNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let result = plan_delta_write_inner(ctx, logical_input, physical_input, node).await;
    if result.is_err() {
        run_write_access_cleanups(
            node.options().lakehouse_table.as_ref(),
            &node.options().mode,
        );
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
    let mut table_definition_replace: Option<TableDefinitionReplace> = None;
    let mut mode = match mode {
        SinkMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
        SinkMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        SinkMode::Append => PhysicalSinkMode::Append,
        SinkMode::Overwrite => PhysicalSinkMode::Overwrite,
        SinkMode::ReplaceTableDefinition(replace) => {
            if replace
                .partition_by
                .iter()
                .any(|field| field.transform.is_some())
            {
                return not_impl_err!("partition transforms for Delta format");
            }
            table_definition_replace = Some(*replace);
            PhysicalSinkMode::Overwrite
        }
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
    let is_table_replace = table_definition_replace.is_some();
    let replaces_metadata = table_definition_replace
        .as_ref()
        .is_some_and(|replace| replace.replace_metadata);
    let physical_sort = create_sort_order(ctx, sort_order, logical_input.schema())?;
    let requested_partition_columns = match &table_definition_replace {
        Some(replace) if !replace.partition_by.is_empty() => replace
            .partition_by
            .iter()
            .map(|field| field.column.clone())
            .collect::<Vec<_>>(),
        _ => partition_by
            .into_iter()
            .map(|field| field.column)
            .collect::<Vec<_>>(),
    };

    let table_url = DeltaLakeSource::parse_table_url(ctx, vec![path]).await?;
    let (options, option_table_properties, mut explicit_table_properties) =
        split_delta_write_option_layers(options)?;
    let mut delta_options = DeltaWriteOptions::resolve(ctx, options)?;
    if let Some(replace) = &table_definition_replace {
        reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
        if delta_options.overwrite_schema.is_none() {
            validate_replace_overwrite_schema_properties(&replace.properties)?;
        }
        for (key, value) in &replace.properties {
            if key.eq_ignore_ascii_case(CATALOG_TABLE_OPTION) {
                return plan_err!(
                    "Delta table property `{CATALOG_TABLE_OPTION}` is reserved for internal use"
                );
            } else if key.starts_with("option.") {
                continue;
            } else if key.to_ascii_lowercase().starts_with("delta.") {
                let property_key =
                    crate::spec::properties::canonicalize_alter_table_property_key(key);
                explicit_table_properties.push((property_key, value.clone()));
            } else {
                explicit_table_properties.push((key.clone(), value.clone()));
            }
        }
    } else if replace_table_metadata {
        reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
    }
    let is_replace_table = replace_table_metadata || is_table_replace;
    let replaces_metadata = replace_table_metadata || replaces_metadata;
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

    let initial_catalog_managed =
        existing_catalog_managed_commit_context(lakehouse_table.as_ref()).is_some();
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
                && existing_catalog_managed_commit_context(Some(&context)).is_some() =>
        {
            Some(crate::table::refresh_catalog_managed_commits(&ctx, context).await?)
        }
        context => context,
    };
    let lakehouse_planning_context =
        existing_catalog_managed_commit_context(lakehouse_table.as_ref());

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
    // New table declarations and table replacements retain Sail's option aliases; an
    // existing table's custom properties must not be reinterpreted when planning ordinary writes.
    let metadata_configuration = if table_exists && !replaces_metadata {
        let table_properties =
            merge_write_table_property_layers(&option_table_properties, &explicit_table_properties);
        resolve_delta_metadata_configuration(&table_properties)
    } else {
        canonicalize_write_table_properties(&option_table_properties, &explicit_table_properties)
    }
    .map_err(|e| DataFusionError::External(Box::new(e)))?;

    if !table_exists || replaces_metadata {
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
            delta_options.overwrite_schema = Some(true);
        }
    }

    let canonicalize_against_input = |cols: Vec<String>| -> Result<Vec<String>> {
        let normalized_write_schema = normalize_delta_schema(&physical_input.schema());
        let delta_write_schema = StructType::try_from(normalized_write_schema.as_ref())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        canonicalize_partition_columns(&delta_write_schema, cols)
            .map_err(|error| DataFusionError::External(Box::new(error)))
    };
    let partition_by = if requested_partition_columns.is_empty() {
        requested_partition_columns
    } else {
        canonicalize_against_input(requested_partition_columns)?
    };

    let existing_partition_columns = table_snapshot
        .as_ref()
        .map(|snapshot| snapshot.metadata().partition_columns().clone())
        .or_else(|| {
            existing_catalog_schema
                .as_ref()
                .map(|catalog_schema| catalog_schema.partition_by.clone())
        });
    let inherits_existing_partitions =
        partition_by.is_empty() && !replaces_metadata && !delta_options.overwrite_schema_enabled();
    let effective_partitions = match (&existing_partition_columns, inherits_existing_partitions) {
        (Some(existing), true) => existing.as_slice(),
        _ => partition_by.as_slice(),
    };

    if in_place_replace && let Some(lakehouse) = lakehouse_table.as_ref() {
        if let Some(snapshot) = &table_snapshot {
            if !snapshot_is_catalog_managed
                && (replace_table_metadata
                    || delta_options.overwrite_schema_enabled()
                    || delta_options.merge_schema)
            {
                let merge_subset_only = delta_options.merge_schema
                    && !replace_table_metadata
                    && !delta_options.overwrite_schema_enabled();
                ensure_non_catalog_managed_replace_keeps_schema(
                    lakehouse,
                    NonCatalogManagedBaseline::Snapshot(snapshot),
                    &physical_input.schema(),
                    effective_partitions,
                    delta_options.overwrite_schema_enabled(),
                    merge_subset_only,
                )?;
            }
        } else if let Some(catalog_schema) = existing_catalog_schema.as_ref() {
            ensure_non_catalog_managed_replace_keeps_schema(
                lakehouse,
                NonCatalogManagedBaseline::CatalogFallback(catalog_schema),
                &physical_input.schema(),
                effective_partitions,
                delta_options.overwrite_schema_enabled(),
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
    let allows_schema_and_partition_overwrite =
        delta_options.overwrite_schema_enabled() || replaces_metadata;
    if matches!(mode, PhysicalSinkMode::OverwritePartitions)
        && delta_options.overwrite_schema_enabled()
    {
        return plan_err!("Cannot use overwriteSchema with dynamic partition overwrite");
    }

    if let Some(existing_partitions) = &existing_partition_columns
        && !partition_by.is_empty()
        && !partition_columns_match(&partition_by, existing_partitions)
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
            PhysicalSinkMode::Overwrite if !allows_schema_and_partition_overwrite => {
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
            if partition_by.is_empty() && !allows_schema_and_partition_overwrite =>
        {
            existing_partitions.clone()
        }
        _ => partition_by,
    };
    let partition_columns = if table_snapshot.is_none() && !partition_columns.is_empty() {
        canonicalize_against_input(partition_columns)?
    } else {
        partition_columns
    };

    if matches!(mode, PhysicalSinkMode::OverwritePartitions) && partition_columns.is_empty() {
        mode = PhysicalSinkMode::Overwrite;
    }
    let replacement = match &table_snapshot {
        Some(snapshot) if replaces_table => Some(delta_write_replacement_from_layers(
            ctx,
            snapshot,
            catalog_managed_commit_context(lakehouse_table.as_ref()).is_some(),
            &option_table_properties,
            &explicit_table_properties,
        )?),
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
    .with_reads_target_table(reads_target_table)
    .with_table_definition_replace(table_definition_replace);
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
/// that the catalog ratified for the read. For appends when transaction actions are not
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
        ctx: &datafusion::execution::TaskContext,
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
            required_properties,
            required_protocol,
        } = info;
        if replace {
            validate_replace_overwrite_schema_properties(&properties)?;
        }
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
        let object_store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // The replacement of a table that exists in the catalog reads the commits that
        // the catalog ratified.
        let replace_context =
            existing_catalog_managed_commit_context(lakehouse_table.as_ref()).filter(|_| replace);
        let existing_table = if replace_context.is_some() {
            Some(crate::ddl::open_table_with_files(ctx, &path, replace_context).await?)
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
        }
        if replace && let Some(lakehouse) = lakehouse_table.as_ref() {
            let baseline = if let Some(snapshot) = replace_snapshot.as_ref() {
                replace_context
                    .is_none()
                    .then_some(NonCatalogManagedBaseline::Snapshot(snapshot))
            } else {
                existing_catalog_schema.map(NonCatalogManagedBaseline::CatalogFallback)
            };
            if let Some(baseline) = baseline {
                let declared_partitions = partition_by
                    .iter()
                    .map(|field| field.column.clone())
                    .collect::<Vec<_>>();
                ensure_non_catalog_managed_replace_keeps_schema(
                    lakehouse,
                    baseline,
                    &declared_schema,
                    &declared_partitions,
                    true,
                    false,
                )?;
            }
        }

        let (protocol, metadata) = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config: ctx.session_config(),
            declared_schema: &declared_schema,
            columns: &columns,
            comment,
            partition_by: &partition_by,
            properties,
            catalog_managed_table_id: catalog_managed_table_id.as_deref(),
            unity_required_properties: &required_properties,
            unity_required_protocol: unity_required_protocol.as_ref(),
            replace_snapshot: replace_snapshot.as_deref(),
            catalog_replace: replace_context.is_some(),
            has_managed_catalog_context: catalog_managed_commit_context(lakehouse_table.as_ref())
                .is_some(),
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
        let (effective_protocol, protocol_upgraded) =
            if let Some(snapshot) = replace_snapshot.as_ref() {
                merge_protocol_for_upgrade(snapshot.protocol(), &protocol)
            } else {
                (protocol, true)
            };
        let operation = DeltaOperation::Create {
            mode: if replace {
                SaveMode::Overwrite
            } else {
                SaveMode::ErrorIfExists
            },
            location: table_url.to_string(),
            protocol: Box::new(effective_protocol.clone()),
            metadata: Box::new(metadata.clone()),
        };

        let mut actions = Vec::new();
        if protocol_upgraded {
            actions.push(CommitAction::Protocol(effective_protocol));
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
                ctx,
                Some(context),
                snapshot.clone(),
                log_store,
                actions,
                operation,
            )
            .await?;
            return Ok(LakeSourceCreateTableResult::default());
        }
        CommitBuilder::from(CommitProperties::from_session_config(ctx.session_config())?)
            .with_actions(actions)
            .build(replace_snapshot, log_store.clone(), operation)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut result = LakeSourceCreateTableResult::default();
        if report_create_commit {
            result.created_metadata = Some(
                unity_create_commit(log_store.as_ref())
                    .await
                    .map_err(NonRetryableError::wrap)?,
            );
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

        // Parse the location into a URL. Handles both absolute filesystem paths
        // (e.g. `/tmp/table`) and fully-qualified URLs (`file://`, `s3://`, ...).
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        let has_managed_catalog_context = catalog_managed_commit_context(lakehouse_table).is_some();
        if !has_managed_catalog_context {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE SET/UNSET TBLPROPERTIES")?;
        }
        let is_catalog_managed =
            has_managed_catalog_context && snapshot.protocol().is_catalog_managed();
        if has_managed_catalog_context
            && changes
                .iter()
                .any(|(key, _)| is_delta_coordinated_property(key))
        {
            return plan_err!("Cannot alter managed Delta coordination properties");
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
        if let Some(key) = canonical_unsets
            .iter()
            .find(|key| crate::spec::properties::is_materialized_row_tracking_property(key))
        {
            return plan_err!("Cannot unset table property '{key}'");
        }
        validate_delta_retention_properties(ctx.session_config(), &validated_sets)?;

        let existing_config = snapshot.metadata().configuration().clone();
        if is_catalog_managed {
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
        let existing_protocol = snapshot.protocol();
        let desired_protocol =
            protocol_for_metadata_with_base(&new_metadata, Some(existing_protocol))
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let desired_protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            existing_protocol,
            &desired_protocol,
            new_metadata.configuration(),
        );
        let desired_protocol = append_only_protocol_for_existing_table(
            existing_protocol,
            &desired_protocol,
            &new_metadata,
        );
        let merged_protocol = existing_protocol.merge_upgrade_requirements(&desired_protocol);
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
        if merged_protocol.is_catalog_managed() && !existing_protocol.is_catalog_managed() {
            return not_impl_err!(
                "Upgrading an existing Delta table to catalogManaged is not supported"
            );
        }
        crate::transaction::PROTOCOL
            .can_write_to_protocol(&merged_protocol)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let protocol_upgraded = merged_protocol != *existing_protocol;
        new_metadata = strip_protocol_properties(new_metadata);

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

fn is_internal_create_column_metadata_key(key: &str) -> bool {
    key.starts_with("sail.column.")
        || key == SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY
        || key == ColumnFeatureKey::GenerationExpression.as_str()
        || key == ColumnFeatureKey::CurrentDefault.as_str()
        || key.starts_with("delta.identity.")
}

fn delta_create_table_arrow_schema(columns: &[LakeSourceCreateTableColumn]) -> Result<SchemaRef> {
    let fields = columns
        .iter()
        .map(|column| {
            let mut metadata: HashMap<String, String> = column
                .metadata
                .iter()
                .filter(|(key, _)| !is_internal_create_column_metadata_key(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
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

fn reject_overwrite_schema_false_on_replace(overwrite_schema: Option<bool>) -> Result<()> {
    if overwrite_schema == Some(false) {
        return plan_err!(
            "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
        );
    }
    Ok(())
}

fn validate_replace_overwrite_schema_properties(properties: &[(String, String)]) -> Result<()> {
    let mut overwrite_schema = None;
    for (key, value) in properties {
        if let Some(option_key) = key.strip_prefix("option.")
            && (option_key.eq_ignore_ascii_case("overwriteSchema")
                || option_key.eq_ignore_ascii_case("overwrite_schema"))
        {
            overwrite_schema = crate::options::parse_explicit_bool(option_key, value)?;
        }
    }
    reject_overwrite_schema_false_on_replace(overwrite_schema)
}

pub(crate) struct DeltaTableDefinitionInput<'a> {
    pub kernel_schema: StructType,
    pub partition_columns: Vec<String>,
    pub configuration: HashMap<String, String>,
    pub comment: Option<String>,
    pub existing_snapshot: Option<&'a DeltaSnapshot>,
    pub catalog_managed_table_id: Option<&'a str>,
    pub created_time: i64,
}

pub(crate) struct BuiltDeltaTableDefinition {
    pub protocol: Protocol,
    pub emit_protocol: bool,
    pub metadata: crate::spec::Metadata,
    pub effective_column_mapping_mode: ColumnMappingMode,
    pub annotated_schema: Option<StructType>,
}

/// Shared Delta table definition / replacement metadata & protocol builder used by both
/// DDL `CREATE`/`REPLACE TABLE` (`create_table_metadata`) and write-path CTAS/RTAS/CORTAS
/// (`prepare_delta_write_context`).
///
/// Finalizes `Protocol` (including `merge_protocol_for_upgrade` on replace and catalog-managed
/// upgrades) BEFORE invoking `update_materialized_row_tracking_column_names`, ensuring
/// materialized row-tracking columns match the finalized protocol.
pub(crate) fn build_delta_table_definition(
    input: DeltaTableDefinitionInput<'_>,
) -> Result<BuiltDeltaTableDefinition> {
    let mut configuration = input.configuration;
    let effective_mode = configuration
        .get("delta.columnMapping.mode")
        .and_then(|v| ColumnMappingMode::try_from(v.as_str()).ok())
        .unwrap_or_default();

    if let Some(snapshot) = input.existing_snapshot {
        crate::transaction::row_tracking::retain_for_replace(
            snapshot.protocol(),
            snapshot.metadata().configuration(),
            &mut configuration,
        );
    }

    let (metadata_schema, annotated_schema) = if !matches!(effective_mode, ColumnMappingMode::None)
    {
        let base = input
            .existing_snapshot
            .and_then(ColumnMappingBase::replacing)
            .unwrap_or(ColumnMappingBase::After(0));
        let annotated =
            assign_column_mapping(&input.kernel_schema, effective_mode, base, &mut configuration)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        (annotated.clone(), Some(annotated))
    } else {
        (input.kernel_schema, None)
    };

    let mut metadata = metadata_for_create_with_struct_type(
        metadata_schema,
        input.partition_columns,
        input.created_time,
        configuration,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if let Some(comment) = input.comment {
        metadata = metadata.with_description(Some(comment));
    }

    let mut desired_protocol =
        protocol_for_metadata(&metadata).map_err(|e| DataFusionError::External(Box::new(e)))?;
    if input.catalog_managed_table_id.is_some() {
        desired_protocol = protocol_with_catalog_managed(&desired_protocol);
    }

    let (protocol, emit_protocol) = if let Some(snapshot) = input.existing_snapshot {
        let desired_protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            snapshot.protocol(),
            &desired_protocol,
            metadata.configuration(),
        );
        merge_protocol_for_upgrade(snapshot.protocol(), &desired_protocol)
    } else {
        (desired_protocol, true)
    };

    let mut final_configuration = metadata.configuration().clone();
    crate::spec::update_materialized_row_tracking_column_names(
        &protocol,
        input
            .existing_snapshot
            .map(|snapshot| snapshot.metadata().configuration()),
        &mut final_configuration,
    );
    metadata = metadata.with_configuration(final_configuration);
    if let Some(table_id) = input.catalog_managed_table_id {
        metadata = metadata_with_catalog_managed(metadata, table_id);
    }

    Ok(BuiltDeltaTableDefinition {
        protocol,
        emit_protocol,
        metadata,
        effective_column_mapping_mode: effective_mode,
        annotated_schema,
    })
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
    unity_required_properties: &BTreeMap<String, String>,
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    let (options, properties): (Vec<_>, Vec<_>) = properties
        .into_iter()
        .partition(|(key, _)| key.starts_with("option."));
    let mut configuration = canonicalize_and_validate_table_properties(
        options.into_iter().filter_map(|(key, value)| {
            let opt_key = key.strip_prefix("option.")?;
            let routed = route_table_property_key(opt_key).or_else(|| {
                unity_required_properties
                    .keys()
                    .find(|required| required.eq_ignore_ascii_case(opt_key))
                    .cloned()
            })?;
            Some((routed, value))
        }),
    )?;
    merge_explicit_table_properties(
        &mut configuration,
        canonicalize_and_validate_table_properties(properties)?,
    );
    Ok(configuration)
}

fn apply_unity_required_properties(
    metadata_configuration: &mut HashMap<String, String>,
    unity_required_properties: &BTreeMap<String, String>,
) -> Result<()> {
    for (key, required) in unity_required_properties {
        let canonical_key = canonicalize_table_property_key(key).unwrap_or(key.as_str());
        for (existing_key, existing_value) in metadata_configuration.iter() {
            if existing_key.eq_ignore_ascii_case(canonical_key)
                && !unity_fixed_property_matches(existing_value, required)
            {
                return plan_err!(
                    "Unity Catalog requires the table property {key}={required} \
                     for managed Delta tables, but it is set to {existing_value}"
                );
            }
        }
        metadata_configuration
            .retain(|existing_key, _| !existing_key.eq_ignore_ascii_case(canonical_key));
        metadata_configuration.insert(canonical_key.to_string(), required.clone());
    }
    Ok(())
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
    crate::transaction::PROTOCOL
        .validate_feature_lists(protocol)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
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
        unity_required_properties: &table.required_properties,
        unity_required_protocol: required_protocol.as_ref(),
        replace_snapshot: None,
        catalog_replace: false,
        has_managed_catalog_context: false,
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
    unity_required_properties: &'a BTreeMap<String, String>,
    unity_required_protocol: Option<&'a Protocol>,
    replace_snapshot: Option<&'a DeltaSnapshot>,
    catalog_replace: bool,
    has_managed_catalog_context: bool,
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
        unity_required_properties,
        unity_required_protocol,
        replace_snapshot,
        catalog_replace,
        has_managed_catalog_context,
    } = spec;
    let is_catalog_managed_table = if replace_snapshot.is_some() {
        catalog_replace
    } else {
        catalog_managed_table_id.is_some()
    };
    let mut metadata_configuration =
        delta_create_table_metadata_configuration(properties, unity_required_properties)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let comment = if is_catalog_managed_table || replace_snapshot.is_some() {
        let extracted_comment = extract_table_comment(&mut metadata_configuration);
        comment.or(extracted_comment)
    } else {
        comment
    };
    if replace_snapshot.is_none() {
        if is_catalog_managed_table {
            metadata_configuration.retain(|key, _| !is_unity_catalog_response_property(key));
        }
        apply_unity_required_properties(&mut metadata_configuration, unity_required_properties)?;
    }
    validate_delta_retention_properties(config, &metadata_configuration)?;
    if let Some(snapshot) = replace_snapshot {
        metadata_configuration = delta_replace_configuration(
            snapshot,
            catalog_replace,
            has_managed_catalog_context,
            metadata_configuration,
        )?;
    }
    let normalized_schema = strip_column_mapping_metadata(&normalize_delta_schema(declared_schema));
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
            .map_err(|e| DataFusionError::External(Box::new(e)))?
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
    if let Some(snapshot) = replace_snapshot {
        metadata = metadata.with_table_id(snapshot.metadata().id().to_string());
    }
    if let Some(comment) = comment {
        metadata = metadata.with_description(Some(comment));
    }
    let mut protocol =
        protocol_for_metadata_with_base(&metadata, replace_snapshot.map(DeltaSnapshot::protocol))
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if let Some(snapshot) = replace_snapshot {
        protocol = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
            snapshot.protocol(),
            &protocol,
            metadata.configuration(),
        );
    }
    // Protocol versions and table features are creation/replacement directives
    // that belong to the protocol action, not `metaData.configuration`.
    metadata = strip_protocol_properties(metadata);
    // A replaced table keeps the protocol and the catalog properties that it has.
    if let Some(table_id) = catalog_managed_table_id.filter(|_| replace_snapshot.is_none()) {
        protocol = protocol_with_catalog_managed(&protocol);
        metadata = metadata_with_catalog_managed(metadata, table_id);
    }
    if let Some(required_protocol) = unity_required_protocol {
        protocol = protocol.merge_upgrade_requirements(required_protocol);
        validate_unity_required_protocol(&protocol)?;
        // UC Delta REST API (`/delta/v1`) rejects `delta.feature.*` keys in `metaData.configuration`.
        metadata = strip_protocol_properties(metadata);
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
        clustering_columns: crate::transaction::clustering::clustering_columns_from_actions(
            &actions,
        )
        .map_err(external)?,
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

/// The row ID high-water mark that the actions of a commit set.
fn row_id_high_water_mark(actions: &[Action]) -> Result<Option<i64>> {
    let Some(domain) = actions.iter().rev().find_map(|action| match action {
        Action::DomainMetadata(domain)
            if domain.domain == crate::transaction::row_tracking::ROW_TRACKING_DOMAIN =>
        {
            Some(domain)
        }
        _ => None,
    }) else {
        return Ok(None);
    };
    if domain.removed {
        return Ok(None);
    }
    crate::transaction::row_tracking::parse_row_id_high_water_mark(&domain.configuration)
        .map(Some)
        .map_err(|e| DataFusionError::External(Box::new(e)))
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

const ICT_ENABLEMENT_PROPERTIES: [&str; 2] = [
    "delta.inCommitTimestampEnablementVersion",
    "delta.inCommitTimestampEnablementTimestamp",
];

fn is_delta_protocol_property(key: &str) -> bool {
    key.eq_ignore_ascii_case("delta.minReaderVersion")
        || key.eq_ignore_ascii_case("delta.minWriterVersion")
        || key.to_ascii_lowercase().starts_with("delta.feature.")
}

pub(crate) fn strip_protocol_properties(mut metadata: Metadata) -> Metadata {
    let protocol_keys: Vec<String> = metadata
        .configuration()
        .keys()
        .filter(|key| is_delta_protocol_property(key))
        .cloned()
        .collect();
    for key in protocol_keys {
        metadata = metadata.remove_config_key(&key);
    }
    metadata
}

fn validate_catalog_managed_replace_coordinated_properties(
    snapshot: &crate::table::DeltaSnapshot,
    configuration: &HashMap<String, String>,
) -> Result<()> {
    let existing_config = snapshot.metadata().configuration();
    let existing_table_id = unity_table_id_value(
        existing_config
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    );
    for (key, value) in configuration {
        if !is_delta_coordinated_property(key) {
            continue;
        }
        if is_unity_table_id_key(key) {
            if existing_table_id.is_none_or(|expected| !value.eq_ignore_ascii_case(expected)) {
                return plan_err!(
                    "Cannot alter managed Delta coordination property '{key}' during REPLACE"
                );
            }
        } else if key.eq_ignore_ascii_case("delta.feature.catalogManaged") {
            if !value.eq_ignore_ascii_case("supported") {
                return plan_err!(
                    "Cannot alter managed Delta coordination property '{key}': \
                     expected 'supported', got '{value}'"
                );
            }
        } else if key.eq_ignore_ascii_case("delta.feature.catalogOwned") {
            return plan_err!(
                "Cannot alter managed Delta coordination property '{key}' during REPLACE"
            );
        } else {
            let matches_existing = existing_config
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .is_some_and(|(_, existing)| existing == value);
            if !matches_existing {
                return plan_err!(
                    "Cannot alter managed Delta coordination property '{key}' during REPLACE"
                );
            }
        }
    }
    Ok(())
}

/// The configuration that a REPLACE gives an existing table, from the configuration of
/// the statement.
fn delta_replace_configuration(
    snapshot: &crate::table::DeltaSnapshot,
    catalog_managed: bool,
    has_managed_catalog_context: bool,
    mut configuration: HashMap<String, String>,
) -> Result<HashMap<String, String>> {
    if catalog_managed {
        validate_catalog_managed_replace_coordinated_properties(snapshot, &configuration)?;
        configuration.retain(|key, _| !is_unity_catalog_response_property(key));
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
            if is_delta_replace_retained_property(key) {
                configuration.retain(|existing_key, _| !existing_key.eq_ignore_ascii_case(key));
                configuration.insert(key.clone(), value.clone());
            }
        }
    } else {
        if has_managed_catalog_context
            && let Some(key) = configuration
                .keys()
                .find(|key| is_delta_coordinated_property(key))
        {
            return plan_err!(
                "Cannot alter managed Delta coordination property '{key}' during REPLACE"
            );
        }
        if configuration.keys().any(|key| {
            key.eq_ignore_ascii_case("delta.feature.catalogManaged")
                || key.eq_ignore_ascii_case("delta.feature.catalogOwned")
        }) {
            return not_impl_err!(
                "Upgrading an existing Delta table to catalogManaged is not supported"
            );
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
    (is_delta_coordinated_property(key) && !is_delta_protocol_property(key))
        || UNITY_FIXED_PROPERTIES
            .iter()
            .chain(ICT_ENABLEMENT_PROPERTIES.iter())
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
        let is_ict_enablement = ICT_ENABLEMENT_PROPERTIES
            .iter()
            .any(|prop| key.eq_ignore_ascii_case(prop));
        let is_unity_fixed = UNITY_FIXED_PROPERTIES
            .iter()
            .any(|fixed| key.eq_ignore_ascii_case(fixed));
        if !is_unity_fixed && !is_ict_enablement {
            continue;
        }
        let Some((existing_key, required)) =
            existing.iter().find(|(k, _)| k.eq_ignore_ascii_case(key))
        else {
            if is_ict_enablement && value.is_some() {
                return plan_err!(
                    "Cannot set or modify table property {key} on a catalog-managed Delta table"
                );
            }
            continue;
        };
        match value {
            Some(value) if unity_fixed_property_matches(value, required) => {}
            Some(value) => {
                return plan_err!(
                    "Unity Catalog requires the table property {existing_key}={required} \
                     for managed Delta tables, but it is set to {value}"
                );
            }
            None => {
                return plan_err!(
                    "Unity Catalog requires the table property {existing_key}={required} \
                     for managed Delta tables"
                );
            }
        }
    }
    Ok(())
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

// Exact-case matching is intentional: `merge_schemas` and `promote_field_types` are case-sensitive,
// so accepting case-mismatched names here would silently add duplicate columns to `_delta_log`.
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
    let same_partitioning = partition_columns_match(existing_partitions, new_partition_columns);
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

/// Extracts and removes any case-insensitive `comment` entries from ordered property pairs.
/// An exact lowercase `"comment"` entry (last wins, matching SQL `COMMENT '...'` clauses
/// appended after `TBLPROPERTIES`) takes precedence over other casing variants such as
/// `"COMMENT"` or `"Comment"` (resolved deterministically by sorted key).
fn extract_table_comment_from_pairs(
    properties: Vec<(String, String)>,
) -> (Option<String>, Vec<(String, String)>) {
    let mut exact = None;
    let mut other_comments: HashMap<String, String> = HashMap::new();
    let mut remaining = Vec::with_capacity(properties.len());
    for (key, value) in properties {
        if key == "comment" {
            exact = Some(value);
        } else if key.eq_ignore_ascii_case("comment") {
            other_comments.insert(key, value);
        } else {
            remaining.push((key, value));
        }
    }
    let description = exact.or_else(|| extract_table_comment(&mut other_comments));
    (description, remaining)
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

fn partition_columns_match(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(a, b)| spark_case_insensitive_name_eq(a, b))
}

/// The table definition that a write gives an existing table that it replaces, from the
/// properties of the statement, with the property rules of REPLACE.
fn delta_write_replacement_from_layers(
    ctx: &dyn Session,
    snapshot: &crate::table::DeltaSnapshot,
    has_managed_catalog_context: bool,
    option_properties: &[(String, String)],
    explicit_properties: &[(String, String)],
) -> Result<DeltaTableReplacement> {
    let mut configuration =
        canonicalize_write_table_properties(option_properties, explicit_properties)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    validate_delta_retention_properties(ctx.config(), &configuration)?;
    let description = extract_table_comment(&mut configuration);
    let is_catalog_managed = snapshot.protocol().is_catalog_managed();
    let mut configuration = delta_replace_configuration(
        snapshot,
        is_catalog_managed,
        has_managed_catalog_context,
        configuration,
    )?;
    crate::transaction::row_tracking::add_materialized_column_names(&mut configuration);
    Ok(DeltaTableReplacement {
        configuration,
        description,
    })
}

fn canonicalize_write_table_properties(
    option_properties: &[(String, String)],
    explicit_properties: &[(String, String)],
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    let mut configuration = canonicalize_and_validate_table_properties(
        option_properties
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    )?;
    merge_explicit_table_properties(
        &mut configuration,
        canonicalize_and_validate_table_properties(
            explicit_properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )?,
    );
    Ok(configuration)
}

fn merge_write_table_property_layers(
    option_properties: &[(String, String)],
    explicit_properties: &[(String, String)],
) -> HashMap<String, String> {
    let mut table_properties =
        HashMap::with_capacity(option_properties.len() + explicit_properties.len());
    table_properties.extend(option_properties.iter().cloned());
    merge_explicit_table_properties(&mut table_properties, explicit_properties.iter().cloned());
    table_properties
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

type SplitDeltaWriteOptionLayers = (
    Vec<OptionLayer>,
    Vec<(String, String)>,
    Vec<(String, String)>,
);

fn split_delta_write_option_layers(
    options: Vec<OptionLayer>,
) -> Result<SplitDeltaWriteOptionLayers> {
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
    Ok((
        clean_options,
        option_table_properties,
        explicit_table_properties,
    ))
}

pub fn split_delta_write_options_and_table_properties(
    options: Vec<OptionLayer>,
) -> Result<(Vec<OptionLayer>, HashMap<String, String>)> {
    let (clean_options, option_table_properties, explicit_table_properties) =
        split_delta_write_option_layers(options)?;
    let table_properties =
        merge_write_table_property_layers(&option_table_properties, &explicit_table_properties);
    Ok((clean_options, table_properties))
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};

    use super::*;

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
}
