// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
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
    DELTA_UNITY_TABLE_ID_KEY, DELTA_UNITY_TABLE_ID_LEGACY_KEY, unity_table_id_value,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CatalogTableColumnIdentity, CommitAuthority, LakehouseExecutionContext,
    LakehouseOperation,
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
use crate::delta_log::{HeaderLoadMode, StorageConfig, has_contiguous_commit_entries_after};
use crate::options::r#gen::{DeltaReadOptions, DeltaWriteOptions};
use crate::options::session_replace_where_constraint_check;
use crate::physical_plan::planner::{DeltaPhysicalPlanner, DeltaPlannerConfig, PlannerContext};
use crate::schema::manager::{canonicalize_partition_columns, is_check_constraint_property};
use crate::schema::type_widening::alter_column_type as alter_delta_column_type;
use crate::schema::{
    add_type_widening_metadata, annotate_for_column_mapping, collect_type_changes,
    compute_max_column_id, evolve_schema, format_type_change_path, inject_default_expressions,
    inject_generation_expressions, inject_identity_columns, is_supported_type_change_for_write,
    metadata_for_create_with_struct_type, normalize_delta_schema, protocol_can_write_type_widening,
    protocol_for_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    ColumnMappingMode, ColumnMetadataKey, CommitAction, DataType as DeltaDataType, DeltaOperation,
    MetadataValue, Protocol, SaveMode, StructField, StructType, TableFeature, TableProperties,
    canonicalize_and_validate_table_properties, route_table_property_key,
};
use crate::table::{
    DeltaPinKey, DeltaSnapshot, PinnedSnapshotReload, catalog_managed_commit_context,
    create_delta_table_with_object_store, create_logstore_with_object_store,
    infer_delta_logical_metadata, infer_delta_logical_schema,
    load_catalog_managed_commits_for_snapshot, open_table_with_object_store_and_table_config,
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
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("missing path in Delta table options");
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
            lakehouse_table,
            snapshot_pins,
        } = info;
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

    async fn create_table_metadata(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        config: &SessionConfig,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let LakeSourceCreateTableInfo {
            path,
            columns,
            comment,
            partition_by,
            properties,
            replace,
            lakehouse_table,
        } = info;
        let catalog_table = lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table().to_vec());

        let catalog_managed_table_id = if catalog_table.is_some() {
            Some(
                unity_table_id_value(
                    properties
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                )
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

        let existing_table = match open_table_with_object_store_and_table_config(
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

        let properties = if catalog_managed_table_id.is_some() {
            delta_catalog_managed_create_table_properties(properties)
        } else {
            properties
        };
        let metadata_configuration = delta_create_table_metadata_configuration(properties)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        validate_delta_retention_properties(config, &metadata_configuration)?;
        let normalized_schema = normalize_delta_schema(&declared_schema);
        let mut kernel_schema = StructType::try_from(normalized_schema.as_ref())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        kernel_schema = inject_generation_expressions(
            kernel_schema,
            &delta_create_table_generation_expressions(&columns),
        );
        kernel_schema = inject_default_expressions(
            kernel_schema,
            &delta_create_table_default_expressions(&columns),
        );
        kernel_schema = inject_identity_columns(
            kernel_schema,
            &delta_create_table_identity_columns(&columns),
        );

        let effective_mode = metadata_configuration
            .get("delta.columnMapping.mode")
            .and_then(|v| ColumnMappingMode::try_from(v.as_str()).ok())
            .unwrap_or_default();

        let mut configuration = metadata_configuration;
        if let Some(snapshot) = replace_snapshot.as_ref() {
            crate::transaction::row_tracking::retain_for_replace(
                snapshot.protocol(),
                snapshot.metadata().configuration(),
                &mut configuration,
            );
        }
        let metadata_schema = if !matches!(effective_mode, ColumnMappingMode::None) {
            let annotated = annotate_for_column_mapping(&kernel_schema);
            configuration.insert(
                "delta.columnMapping.mode".to_string(),
                effective_mode.as_ref().to_string(),
            );
            configuration.insert(
                "delta.columnMapping.maxColumnId".to_string(),
                compute_max_column_id(&annotated).to_string(),
            );
            annotated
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
        if catalog_managed_table_id.is_some() {
            protocol = protocol_with_catalog_managed(&protocol);
        }
        if let Some(table_id) = &catalog_managed_table_id {
            metadata = metadata_with_catalog_managed(metadata, table_id);
        }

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

        CommitBuilder::from(CommitProperties::from_session_config(config)?)
            .with_actions(actions)
            .build(replace_snapshot, log_store, operation)
            .await
            .map(|_| LakeSourceCreateTableResult::default())
            .map_err(|e| DataFusionError::External(Box::new(e)))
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
        let runtime_env = ctx.runtime_env();
        match operation {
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
                self.add_check_constraint(runtime_env, path, &name, &expression, commit_properties)
                    .await
            }
        }?;
        Ok(
            sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                catalog_updated: catalog_managed_commit_context(lakehouse_table.as_ref()).is_some(),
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
    if context.commit == CommitAuthority::DeltaRatifiedCommit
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

pub(crate) async fn plan_delta_write(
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
        lakehouse_table,
        snapshot_pins,
    } = node.options().clone();

    if is_flow_event_schema(logical_input.schema().as_arrow()) {
        return not_impl_err!("writing streaming data to Delta table");
    }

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
        SinkMode::ReplaceTable(_) => return plan_err!("staged table replacement requires Iceberg"),
    };
    let physical_sort = create_sort_order(ctx, sort_order, logical_input.schema())?;
    let requested_partition_columns = partition_by
        .into_iter()
        .map(|field| field.column)
        .collect::<Vec<_>>();

    let table_url = DeltaLakeSource::parse_table_url(ctx, vec![path]).await?;
    let (options, table_properties) = split_delta_write_options_and_table_properties(options)?;
    let delta_options = DeltaWriteOptions::resolve(ctx, options)?;
    match delta_options
        .partition_overwrite_mode
        .to_ascii_lowercase()
        .as_str()
    {
        "static" => {}
        "dynamic" if matches!(mode, PhysicalSinkMode::Overwrite) && !replace_table => {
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
    let lakehouse_planning_context = catalog_managed_commit_context(lakehouse_table.as_ref())
        .filter(|context| {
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
        match snapshot_pins {
            Some(pins) => {
                let pin_key = DeltaPinKey {
                    table_url: table_url.clone(),
                    catalog_managed: lakehouse_planning_context.is_some(),
                };
                pins.get::<DeltaPinKey, DeltaSnapshot>(&pin_key)?
            }
            None => None,
        }
    } else {
        None
    };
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
                Err(err) => return Err(DataFusionError::External(Box::new(err))),
            }
        }
    };
    let table_exists = table_snapshot.is_some();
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
    .with_replace_table(
        replace_table && table_exists && matches!(mode, PhysicalSinkMode::Overwrite),
    );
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
    // Checksums may omit setTransactions. Replay the log for idempotent writes.
    let mut table_config = DeltaSnapshotConfig {
        require_files: false,
        require_transactions,
        ..Default::default()
    };
    let log_store =
        create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)?;
    if let Some(lakehouse_table) = catalog_managed_commit_context(lakehouse_table) {
        table_config.catalog_managed_commits = load_catalog_managed_commits_for_snapshot(
            &ctx,
            lakehouse_table,
            &table_url,
            log_store.clone(),
            None,
        )
        .await
        .map_err(DeltaTableError::from)?;
    }
    let snapshot = match header_mode {
        HeaderLoadMode::AllowChecksumFastPath => {
            DeltaSnapshot::try_new(log_store.as_ref(), table_config, None, None).await?
        }
        HeaderLoadMode::AuthoritativeLogOnly => {
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), table_config, None).await?
        }
    };
    Ok(Arc::new(snapshot))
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
    async fn alter_table_properties(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    ) -> Result<()> {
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
        if let Some(key) = canonical_unsets
            .iter()
            .find(|key| crate::spec::properties::is_materialized_row_tracking_property(key))
        {
            return plan_err!("Cannot unset table property '{key}'");
        }
        validate_delta_retention_properties(ctx.session_config(), &validated_sets)?;

        let existing_config = snapshot.metadata().configuration().clone();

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
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        path: &str,
        name: &str,
        expression: &str,
        commit_properties: CommitProperties,
    ) -> Result<()> {
        let url = parse_location_to_url(path)?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let table = open_table_with_object_store_and_table_config(
            url,
            object_store,
            Default::default(),
            DeltaSnapshotConfig {
                require_files: false,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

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
    ) -> Result<()> {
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
            return Ok(());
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
    ) -> Result<()> {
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
            return Ok(());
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
    let protocol = snapshot.protocol();
    if protocol.has_reader_feature(&TableFeature::CatalogManaged)
        || protocol.has_writer_feature(&TableFeature::CatalogManaged)
    {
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

fn delta_create_table_metadata_configuration(
    properties: Vec<(String, String)>,
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    let table_properties = properties
        .into_iter()
        .filter(|(key, _)| !key.starts_with("option."))
        .collect::<HashMap<_, _>>();
    canonicalize_and_validate_table_properties(&table_properties)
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
    let mut table_properties = HashMap::new();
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
                        table_properties.insert(property_key, value);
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
                        table_properties.insert(property_key, value);
                    } else if key.starts_with("option.") {
                        // Write option from the OPTIONS clause; keep in clean items
                        // so the caller can resolve it as a data-source write option.
                        clean_items.push((key, value));
                    } else {
                        // Custom user table property (e.g. from TBLPROPERTIES); include
                        // it in the Delta metadata configuration as-is.
                        table_properties.insert(key, value);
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
    Ok((clean_options, table_properties))
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};

    use super::*;
    use crate::delta_log::get_actions;
    use crate::spec::Action;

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
}
