// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{
    DataType, Field as ArrowField, Fields, Schema as ArrowSchema, SchemaRef,
};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, not_impl_err, plan_err};
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::expr::Sort;
use datafusion_expr::{Expr, Extension, UserDefinedLogicalNodeCore};
use educe::Educe;
use log::warn;
use sail_common_datafusion::catalog::iceberg::is_iceberg_table_marker;
use sail_common_datafusion::catalog::managed::metadata_location_value;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CommitAuthority, LakehouseExecutionContext, MetadataPointerAuthority,
    ScanAuthority,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    BucketBy, DataSource, OptionLayer, PhysicalSinkMode, SinkInfo, SinkMode, SourceInfo,
    create_sort_order, find_path_in_options,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureProvider;
use sail_common_datafusion::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationResolution,
    LakeRelationTimeTravel, LakeRelationWrite,
};
use sail_common_datafusion::lakesource::{
    LakeSource, LakeSourceAlterTableOperation, LakeSourceCreateTableColumn,
    LakeSourceCreateTableInfo, LakeSourceCreateTableResult, LakeSourceMetadata, RowLevelOperation,
};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::with_variant_extension_if_marked_storage;
use sail_data_source::options::ResolveOptions;
use url::Url;

use crate::datasource::scan::IcebergScan;
use crate::datasource::type_converter::{
    ICEBERG_ARROW_FIELD_DOC_KEY, arrow_schema_to_iceberg, iceberg_schema_to_arrow,
};
use crate::io::StoreContext;
use crate::logical::IcebergTableSource;
use crate::metadata_relation::{IcebergMetadataRelationType, metadata_relation_provider};
use crate::operations::bootstrap::{
    NewTableMetadataStyle, bootstrap_empty_table_metadata, replace_empty_table_metadata,
};
use crate::operations::metadata_commit::{
    BaseMetadataCodec, MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome,
    PreviousMetadataFile, previous_metadata_log_entry,
};
use crate::options::r#gen::{IcebergReadOptions, IcebergWriteOptions};
use crate::physical_plan::IcebergWriterExecOptions;
use crate::physical_plan::action_schema::iceberg_action_schema;
use crate::physical_plan::plan_builder::{IcebergPlanBuilder, IcebergTableConfig};
use crate::physical_plan::write_context::{
    input_schema_with_logical_metadata, prepare_iceberg_write_context,
};
use crate::schema_evolution::SchemaEvolver;
use crate::spec::{
    NullOrder, PartitionSpec, Schema, Snapshot, SortDirection, SortOrder, TableMetadata, Transform,
};
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_file_version_from_path,
    metadata_location_to_object_path_string, table_metadata_location,
};
use crate::table::{Table, find_latest_metadata_file};
use crate::utils::metadata::metadata_files_for_version;
use crate::utils::partition_transform::{
    catalog_partition_field_from_iceberg, format_partition_expr, format_partition_exprs,
    iceberg_transform_from_partition_field, partition_field_name,
};

const MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES: usize = 5;

/// Iceberg implementation of [`LakeSource`].
#[derive(Debug, Default)]
pub struct IcebergLakeSource;

#[async_trait]
impl DataSource for IcebergLakeSource {
    fn name(&self) -> &str {
        "iceberg"
    }

    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        Some(self)
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let scan = build_iceberg_scan(ctx, info).await?;
        Ok(Arc::new(IcebergTableSource::new(scan)))
    }

    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<datafusion::arrow::datatypes::SchemaRef> {
        Ok(self.create_source(ctx, info).await?.schema())
    }

    fn validate_write_options(
        &self,
        ctx: &dyn Session,
        options: &[OptionLayer],
        is_replace: bool,
    ) -> Result<()> {
        let (clean_options, table_properties) =
            split_iceberg_write_options_and_table_properties(options.to_vec())?;
        let variant_shredding_option_presence =
            IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
        let iceberg_options = IcebergWriteOptions::resolve(ctx, clean_options)?;
        validate_overwrite_mode(iceberg_options.overwrite_mode.as_deref())?;
        let (_, properties) =
            crate::properties::metadata_properties_from_table_properties(&table_properties)?;
        let operation = if is_replace { "replacement" } else { "write" };
        crate::operations::replacement::validate_write_file_format_properties(
            &properties,
            operation,
        )?;
        crate::table::metadata_loader::MetadataFileCodec::from_properties(&properties)?;
        let mut writer_options = IcebergWriterExecOptions::from(iceberg_options);
        writer_options.apply_variant_shredding_option_presence(variant_shredding_option_presence);
        writer_options.target_file_size(&properties)?;
        writer_options.parquet_properties(&properties)?;
        writer_options.variant_shredding_config(&properties)?;
        Ok(())
    }

    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        self.validate_write_options(
            ctx,
            &info.options,
            matches!(info.mode, SinkMode::ReplaceTable(_)),
        )?;
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("missing path in Iceberg table options");
        };
        let SinkInfo {
            identity_columns_to_track: _,
            input,
            sql_insert,
            replace_table: _,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            options,
            lakehouse_table,
            snapshot_pins: _,
        } = info;
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Iceberg format");
        }

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(IcebergWriteNode::new(
                Arc::new(input),
                IcebergWriteNodeOptions {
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
                    planned_metadata_location: None,
                    defer_commit: false,
                    target_file_size: None,
                    preserve_input_partitions: false,
                    rewrite_lineage: false,
                },
            )?),
        });
        Ok(plan)
    }
}

enum IcebergTableSelector<'a> {
    Branch(&'a str),
    Tag(&'a str),
    SnapshotId(&'a str),
    AtTimestamp(&'a str),
}

fn parse_iceberg_table_selector(name: &str) -> Option<IcebergTableSelector<'_>> {
    if let Some(branch) = name.strip_prefix("branch_")
        && !branch.is_empty()
    {
        return Some(IcebergTableSelector::Branch(branch));
    }
    if let Some(tag) = name.strip_prefix("tag_")
        && !tag.is_empty()
    {
        return Some(IcebergTableSelector::Tag(tag));
    }
    if let Some(snapshot_id) = name.strip_prefix("snapshot_id_")
        && !snapshot_id.is_empty()
        && snapshot_id.bytes().all(|b| b.is_ascii_digit())
    {
        return Some(IcebergTableSelector::SnapshotId(snapshot_id));
    }
    if let Some(timestamp_ms) = name.strip_prefix("at_timestamp_")
        && !timestamp_ms.is_empty()
        && timestamp_ms.bytes().all(|b| b.is_ascii_digit())
    {
        return Some(IcebergTableSelector::AtTimestamp(timestamp_ms));
    }
    None
}

#[async_trait]
impl LakeRelationProvider for IcebergLakeSource {
    fn resolve_relation(&self, name: &str) -> LakeRelationResolution {
        if let Some(relation_type) = IcebergMetadataRelationType::parse(name) {
            return if relation_type.is_supported() {
                LakeRelationResolution::Supported(LakeRelation::new(
                    relation_type.name(),
                    LakeRelationAccess::MetadataRead,
                    LakeRelationTimeTravel::Unsupported,
                ))
            } else {
                LakeRelationResolution::Unsupported {
                    reason: relation_type.unsupported_reason(),
                }
            };
        }
        match parse_iceberg_table_selector(name) {
            Some(IcebergTableSelector::Branch(branch)) => LakeRelationResolution::Supported(
                LakeRelation::new(
                    name,
                    LakeRelationAccess::DataRead,
                    LakeRelationTimeTravel::Unsupported,
                )
                .with_time_travel_error("Can't time travel in branch")
                .with_write(LakeRelationWrite::Options(vec![(
                    "branch".to_string(),
                    branch.to_string(),
                )])),
            ),
            Some(
                IcebergTableSelector::Tag(_)
                | IcebergTableSelector::SnapshotId(_)
                | IcebergTableSelector::AtTimestamp(_),
            ) => LakeRelationResolution::Supported(
                LakeRelation::new(
                    name,
                    LakeRelationAccess::DataRead,
                    LakeRelationTimeTravel::Unsupported,
                )
                .with_time_travel_error(
                    "Can't time travel using selector and Spark time travel spec at the same time",
                )
                .with_selects_table_version(true)
                .with_write(LakeRelationWrite::Disallowed {
                    reason: "Cannot write to table with time travel".to_string(),
                }),
            ),
            None => LakeRelationResolution::Unrecognized,
        }
    }

    async fn create_relation(
        &self,
        ctx: &dyn Session,
        mut info: SourceInfo,
        relation: LakeRelation,
    ) -> Result<Arc<dyn TableSource>> {
        if let Some(selector) = parse_iceberg_table_selector(relation.name()) {
            let selector_option = match selector {
                IcebergTableSelector::Branch(branch) => ("branch".to_string(), branch.to_string()),
                IcebergTableSelector::Tag(tag) => ("tag".to_string(), tag.to_string()),
                IcebergTableSelector::SnapshotId(snapshot_id) => {
                    ("snapshotId".to_string(), snapshot_id.to_string())
                }
                IcebergTableSelector::AtTimestamp(timestamp_ms) => {
                    let millis = timestamp_ms.parse::<i64>().map_err(|_| {
                        DataFusionError::Plan(format!(
                            "Invalid Iceberg timestamp selector: {}",
                            relation.name()
                        ))
                    })?;
                    let dt = chrono::DateTime::from_timestamp_millis(millis).ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Invalid Iceberg timestamp selector: {}",
                            relation.name()
                        ))
                    })?;
                    (
                        "timestampAsOf".to_string(),
                        dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    )
                }
            };
            info.options.push(OptionLayer::OptionList {
                items: vec![selector_option],
            });
            return self.create_source(ctx, info).await;
        }
        let relation_type =
            IcebergMetadataRelationType::parse(relation.name()).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Unknown Iceberg metadata table: {}",
                    relation.name()
                ))
            })?;
        if !relation_type.is_supported() {
            return not_impl_err!("{}", relation_type.unsupported_reason());
        }
        let read = resolve_iceberg_read(ctx, info, IcebergReadPurpose::MetadataRelation).await?;
        Ok(datafusion::datasource::provider_as_source(
            metadata_relation_provider(ctx, read.table_url, read.metadata_location, relation_type)
                .await?,
        ))
    }
}

#[async_trait]
impl LakeSource for IcebergLakeSource {
    fn relation_provider(self: Arc<Self>) -> Option<Arc<dyn LakeRelationProvider>> {
        Some(self)
    }

    /// A branch read follows the branch. A ref can name a tag, which is a version.
    fn selects_table_version(&self, options: &[(String, String)]) -> bool {
        IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }])
        .is_ok_and(|resolved| iceberg_options_select_table_version(&resolved))
    }

    fn pins_snapshot(&self, options: &[(String, String)]) -> bool {
        IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }])
        .is_ok_and(|resolved| !iceberg_options_select_table_version(&resolved))
    }

    fn procedure_provider(self: Arc<Self>) -> Option<Arc<dyn LakeProcedureProvider>> {
        Some(self)
    }

    async fn replace_empty_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        replacement: sail_common_datafusion::catalog::TableReplacement,
    ) -> Result<()> {
        crate::operations::replacement::commit_empty_replacement(ctx, replacement).await
    }

    async fn table_properties(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Vec<(String, String)>> {
        validate_iceberg_lakehouse_storage_access(info.lakehouse_table.as_ref())?;
        let table_url = Self::parse_table_url(info.paths).await?;
        let metadata_location = resolve_iceberg_metadata_location(
            info.lakehouse_table.as_ref(),
            metadata_location_from_options(&info.options),
            catalog_managed_iceberg_from_options(&info.options),
        )?;
        let table = Table::load_with_metadata_location(
            ctx.runtime_env().as_ref(),
            table_url,
            metadata_location,
        )
        .await?;
        let metadata = table.metadata();
        let mut properties = metadata.properties.clone();
        let file_format = properties
            .get("write.format.default")
            .map(String::as_str)
            .unwrap_or("parquet");
        properties.insert("format".to_string(), format!("iceberg/{file_format}"));
        properties.insert(
            "format-version".to_string(),
            (metadata.format_version as u8).to_string(),
        );
        properties.insert(
            "current-snapshot-id".to_string(),
            metadata
                .current_snapshot()
                .map(|snapshot| snapshot.snapshot_id().to_string())
                .unwrap_or_else(|| "none".to_string()),
        );
        // These properties describe the schema and sort order, not user properties.
        properties.remove("sort-order");
        properties.remove("identifier-fields");
        let schema = metadata.current_schema().ok_or_else(|| {
            DataFusionError::Plan("Iceberg table has no current schema".to_string())
        })?;
        if let Some(order) = metadata
            .sort_orders
            .iter()
            .find(|order| order.order_id == i64::from(metadata.default_sort_order_id.unwrap_or(0)))
            && !order.is_unsorted()
        {
            properties.insert(
                "sort-order".to_string(),
                describe_sort_order(order, schema)?,
            );
        }
        let mut identifiers = schema
            .identifier_field_ids()
            .map(|id| {
                schema.name_by_field_id(id).ok_or_else(|| {
                    DataFusionError::Plan(format!("Iceberg identifier field {id} does not exist"))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if !identifiers.is_empty() {
            identifiers.sort_unstable();
            properties.insert(
                "identifier-fields".to_string(),
                format!("[{}]", identifiers.join(",")),
            );
        }
        Ok(properties.into_iter().collect())
    }

    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        mut info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        // Iceberg writes bypass read snapshot pins in `plan_iceberg_write` (using the cached
        // catalog metadata pointer for catalog-pointer tables or the latest storage metadata for
        // storage-discovered tables) and always write against the table's current schema
        // regardless of session `spark.wap.branch`.
        info.snapshot_pins = None;
        let (table, _) = load_iceberg_read_table(ctx, info, IcebergReadPurpose::DataScan).await?;
        let current_schema = table.metadata().current_schema().ok_or_else(|| {
            DataFusionError::Plan("No current schema found in table metadata".to_string())
        })?;
        Ok(LakeSourceMetadata {
            schema: Arc::new(iceberg_schema_to_arrow(current_schema)?),
            properties: vec![],
            partition_by: None,
        })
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
                let (mode, snapshot_id) = crate::logical::row_level::target_write_state(
                    &target_plan,
                    sail_common_datafusion::datasource::RowLevelCommand::Truncate,
                )?;
                let node = sail_logical_plan::row_level::RowLevelWriteNode::new_truncate(
                    target_plan,
                    mode,
                    *target,
                )?
                .with_expected_snapshot_id(Some(snapshot_id));
                Ok(LogicalPlan::Extension(datafusion_expr::Extension {
                    node: Arc::new(node),
                }))
            }
            RowLevelOperation::Delete(info) => crate::logical::delete::expand_delete_node(*info),
            RowLevelOperation::Update(info) => crate::logical::update::expand_update_node(*info),
            RowLevelOperation::Merge(info) => crate::logical::merge::expand_merge_node(*info),
        }
    }

    async fn create_table_metadata(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        _config: &datafusion::prelude::SessionConfig,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let LakeSourceCreateTableInfo {
            path,
            columns,
            comment: _,
            partition_by,
            properties,
            replace,
            lakehouse_table,
            staging_table_id: _,
            required_protocol: _,
        } = info;
        let catalog_table = lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table().to_vec());

        let table_url = Self::parse_table_url(vec![path]).await?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let existing_metadata = match find_latest_metadata_file(&object_store, &table_url).await {
            Ok(metadata_file) if columns.is_empty() && !replace => {
                let metadata_location = table_metadata_location(&table_url, &metadata_file)?;
                let bytes = load_metadata_file_bytes(&object_store, &metadata_file).await?;
                let metadata = TableMetadata::from_json(&bytes)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                let schema = metadata
                    .current_schema()
                    .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".to_string()))?;
                return Ok(LakeSourceCreateTableResult {
                    schema: Some(Arc::new(
                        crate::datasource::type_converter::iceberg_schema_to_arrow(schema)?,
                    )),
                    partition_by: Some(partition_columns_from_table_metadata(&metadata)?),
                    properties: vec![(
                        sail_common_datafusion::catalog::managed::METADATA_LOCATION_UNDERSCORE_KEY
                            .to_string(),
                        metadata_location,
                    )],
                    created_metadata: None,
                });
            }
            Ok(metadata_file) => {
                let metadata_data = load_metadata_file_bytes(&object_store, &metadata_file).await?;
                let metadata = TableMetadata::from_json(&metadata_data)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if !replace {
                    return plan_err!("Iceberg table metadata already exists at path: {table_url}");
                }
                Some((metadata_file, metadata))
            }
            Err(err)
                if err.to_string().contains("No metadata files found")
                    && columns.is_empty()
                    && !replace =>
            {
                return plan_err!("Iceberg CREATE TABLE requires at least one column");
            }
            Err(err) if err.to_string().contains("No metadata files found") => None,
            Err(err) => return Err(err),
        };

        let arrow_schema = create_table_arrow_schema(columns)?;
        let mut iceberg_schema = arrow_schema_to_iceberg(&arrow_schema)?;
        iceberg_schema = if let Some((_, metadata)) = existing_metadata.as_ref() {
            SchemaEvolver::assign_replacement_schema_ids(&iceberg_schema, metadata)?
        } else {
            SchemaEvolver::assign_schema_field_ids(&iceberg_schema)?
        };
        if iceberg_schema.fields().iter().any(|field| field.id == 0) {
            return plan_err!("Invalid Iceberg schema: field id 0 detected after assignment");
        }

        let mut partition_spec = create_table_partition_spec(&iceberg_schema, &partition_by)?;
        if let Some((_, metadata)) = existing_metadata.as_ref() {
            partition_spec = partition_spec
                .assign_ids(metadata)
                .map_err(DataFusionError::Plan)?;
        }
        let table_properties = iceberg_table_properties_from_catalog_create(properties)?;
        let store_ctx = StoreContext::new(object_store, &table_url)?;
        let metadata_style = if catalog_table.is_some() {
            NewTableMetadataStyle::Uuid
        } else {
            NewTableMetadataStyle::Hadoop
        };
        let bootstrap = if let Some((metadata_file, previous_metadata)) = existing_metadata.as_ref()
        {
            replace_empty_table_metadata(
                &table_url,
                &store_ctx,
                iceberg_schema,
                partition_spec,
                &table_properties,
                previous_metadata,
                metadata_file,
                metadata_style,
            )
            .await?
        } else {
            bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                iceberg_schema,
                partition_spec,
                &table_properties,
                metadata_style,
            )
            .await?
        };
        let metadata_location = table_url
            .join(&bootstrap.metadata_file)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .to_string();

        Ok(LakeSourceCreateTableResult {
            properties: vec![(
                sail_common_datafusion::catalog::managed::METADATA_LOCATION_UNDERSCORE_KEY
                    .to_string(),
                metadata_location,
            )],
            ..Default::default()
        })
    }

    async fn alter_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        operation: LakeSourceAlterTableOperation,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
        if let LakeSourceAlterTableOperation::AlterSnapshotReference { operation } = operation {
            let properties = if let Some(context) = lakehouse_table.as_ref() {
                let manager = ctx.extension::<sail_catalog::manager::CatalogManager>()?;
                let status = manager
                    .get_table(context.catalog_table())
                    .await
                    .map_err(|error| {
                        datafusion_common::DataFusionError::External(Box::new(error))
                    })?;
                match status.kind {
                    sail_common_datafusion::catalog::TableKind::Table { properties, .. } => {
                        properties
                    }
                    _ => return plan_err!("Snapshot references require an Iceberg table"),
                }
            } else {
                vec![]
            };
            let table_url = Self::parse_table_url(vec![path.to_string()]).await?;
            crate::procedure::snapshot::commit_snapshot_operation(
                ctx,
                &table_url,
                &properties,
                lakehouse_table.as_ref(),
                crate::procedure::snapshot::SnapshotOperation::AlterReference(operation),
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .await?;
            return Ok(
                sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                    catalog_updated: true,
                    ..Default::default()
                },
            );
        }
        if let Some(context) = lakehouse_table.as_ref()
            && context.commit != CommitAuthority::Filesystem
        {
            crate::ddl::alter_catalog_table(ctx, path, &operation, context).await?;
            return Ok(
                sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                    catalog_updated: true,
                    ..Default::default()
                },
            );
        }
        if matches!(operation, LakeSourceAlterTableOperation::SetLocation { .. }) {
            return not_impl_err!("SET LOCATION is not supported for path-based Iceberg tables");
        }
        let (schema, partition_by) = self
            .alter_path_table(ctx.runtime_env(), path, &operation)
            .await?;
        Ok(
            sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                schema: Some(schema),
                partition_by: Some(partition_by),
                ..Default::default()
            },
        )
    }
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash, PartialOrd)]
pub struct IcebergWriteNodeOptions {
    pub output: CommandOutput,
    pub path: String,
    pub mode: SinkMode,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    /// Base metadata already used to plan an operation's input files and schema.
    pub planned_metadata_location: Option<String>,
    /// Leaves the writer action stream uncommitted for a coordinator-owned operation.
    pub defer_commit: bool,
    /// Operation-specific Parquet target size. Ordinary writes use the writer default.
    pub target_file_size: Option<u64>,
    /// Keep independently planned file groups together through their writers.
    pub preserve_input_partitions: bool,
    /// Carry reserved lineage columns physically, excluding them from schema evolution.
    pub rewrite_lineage: bool,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash, PartialOrd)]
pub struct IcebergWriteNode {
    input: Arc<LogicalPlan>,
    options: IcebergWriteNodeOptions,
    #[educe(PartialOrd(ignore))]
    schema: datafusion_common::DFSchemaRef,
}

impl IcebergWriteNode {
    pub fn new(input: Arc<LogicalPlan>, options: IcebergWriteNodeOptions) -> Result<Self> {
        let schema = if options.defer_commit {
            // Deferred writers feed action batches to a coordinator, not command results.
            Arc::new(datafusion_common::DFSchema::try_from(
                iceberg_action_schema()?.as_ref().clone(),
            )?)
        } else {
            options.output.df_schema()
        };
        Ok(Self {
            input,
            schema,
            options,
        })
    }

    pub fn options(&self) -> &IcebergWriteNodeOptions {
        &self.options
    }
}

impl UserDefinedLogicalNodeCore for IcebergWriteNode {
    fn name(&self) -> &str {
        "IcebergWrite"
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
        write!(f, "IcebergWrite: options={:?}", self.options)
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

fn describe_sort_order(order: &SortOrder, schema: &Schema) -> Result<String> {
    order
        .fields
        .iter()
        .map(|field| {
            let name = schema.name_by_field_id(field.source_id).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Iceberg sort field {} does not exist",
                    field.source_id
                ))
            })?;
            let expression = match field.transform {
                Transform::Identity => name.to_string(),
                Transform::Bucket(n) => format!("bucket({n}, {name})"),
                Transform::Truncate(width) => format!("truncate({name}, {width})"),
                Transform::Year => format!("years({name})"),
                Transform::Month => format!("months({name})"),
                Transform::Day => format!("days({name})"),
                Transform::Hour => format!("hours({name})"),
                transform => format!("{transform}({name})"),
            };
            let direction = match field.direction {
                SortDirection::Ascending => "ASC",
                SortDirection::Descending => "DESC",
            };
            let null_order = match field.null_order {
                NullOrder::First => "NULLS FIRST",
                NullOrder::Last => "NULLS LAST",
            };
            Ok(format!("{expression} {direction} {null_order}"))
        })
        .collect::<Result<Vec<_>>>()
        .map(|fields| fields.join(", "))
}

/// Iceberg accepts only UTC timestamp labels, while Sail labels TIMESTAMP values with the session
/// time zone. Relabeling keeps the stored instants. The fields of an existing TIMESTAMP_NTZ column
/// of `table` keep a non-UTC zone, so that the write fails as before instead of storing the UTC
/// wall-clock time.
fn relabel_timestamps_as_utc(
    input: Arc<dyn ExecutionPlan>,
    table: Option<&ArrowSchema>,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{CastExpr, Column};
    use datafusion::physical_plan::projection::ProjectionExec;

    let schema = input.schema();
    let relabeled = schema
        .fields()
        .iter()
        .map(|field| {
            let target = table.and_then(|table| table.field_with_name(field.name()).ok());
            relabel_timestamp_field(field.as_ref(), target.map(|target| target.data_type()))
        })
        .collect::<Vec<_>>();
    if schema
        .fields()
        .iter()
        .zip(&relabeled)
        .all(|(field, relabeled)| field.data_type() == relabeled.data_type())
    {
        return Ok(input);
    }
    let expressions = schema
        .fields()
        .iter()
        .zip(relabeled)
        .enumerate()
        .map(|(index, (field, relabeled))| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            let expression: Arc<dyn PhysicalExpr> = if field.data_type() == relabeled.data_type() {
                column
            } else {
                Arc::new(CastExpr::new(column, relabeled.data_type().clone(), None))
            };
            (expression, field.name().clone())
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

/// Validate and convert UUID leaves before schema validation, distribution and partition transforms.
fn convert_uuid_write_input(
    input: Arc<dyn ExecutionPlan>,
    table: Option<&ArrowSchema>,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion_common::ToDFSchema;
    use sail_common_datafusion::uuid::{UuidCast, contains_uuid};

    let Some(table) = table else {
        return Ok(input);
    };
    let schema = input.schema();
    if !table.fields().iter().any(|field| contains_uuid(field)) {
        return Ok(input);
    }
    let df_schema = schema.as_ref().clone().to_dfschema()?;
    let expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let target = table
                .field_with_name(field.name())
                .ok()
                .filter(|field| contains_uuid(field));
            let expression: Arc<dyn PhysicalExpr> = if let Some(target) = target {
                let expr = datafusion_expr::ScalarUDF::from(UuidCast::new(
                    Arc::new(target.clone()),
                    false,
                ))
                .call(vec![datafusion_expr::Expr::Column(
                    datafusion_common::Column::from_name(field.name()),
                )]);
                create_physical_expr(&expr, &df_schema, &Default::default(), &Default::default())?
            } else {
                Arc::new(Column::new(field.name(), index))
            };
            Ok((expression, field.name().clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

/// Relabels TIMESTAMP values with UTC, including in nested fields, like Delta's schema
/// normalization, except where `target`, the type of the existing column, is TIMESTAMP_NTZ.
fn relabel_timestamp_field(field: &ArrowField, target: Option<&DataType>) -> ArrowField {
    let data_type = match (field.data_type(), target) {
        (DataType::Timestamp(_, Some(_)), Some(DataType::Timestamp(_, None))) => {
            field.data_type().clone()
        }
        (DataType::Timestamp(unit, Some(tz)), _) if !matches!(tz.as_ref(), "UTC" | "+00:00") => {
            DataType::Timestamp(*unit, Some("UTC".into()))
        }
        (data_type, target) => relabel_nested_timestamp_fields(data_type, target),
    };
    field.clone().with_data_type(data_type)
}

// Adapted from the Delta Lake schema normalization, where it is private.
fn relabel_nested_timestamp_fields(data_type: &DataType, target: Option<&DataType>) -> DataType {
    let element = match target {
        Some(
            DataType::List(field)
            | DataType::ListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::LargeList(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _),
        ) => Some(field.data_type()),
        _ => None,
    };
    let transform_element = |field: &ArrowField| Arc::new(relabel_timestamp_field(field, element));
    match data_type {
        DataType::Struct(fields) => {
            let targets = match target {
                Some(DataType::Struct(targets)) => Some(targets),
                _ => None,
            };
            let transformed_fields = fields
                .iter()
                .map(|field| {
                    let target = targets
                        .and_then(|targets| targets.find(field.name()))
                        .map(|(_, target)| target.data_type());
                    Arc::new(relabel_timestamp_field(field.as_ref(), target))
                })
                .collect::<Fields>();
            DataType::Struct(transformed_fields)
        }
        DataType::List(field) => DataType::List(transform_element(field)),
        DataType::ListView(field) => DataType::ListView(transform_element(field)),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(transform_element(field), *size)
        }
        DataType::LargeList(field) => DataType::LargeList(transform_element(field)),
        DataType::LargeListView(field) => DataType::LargeListView(transform_element(field)),
        DataType::Map(field, sorted) => DataType::Map(transform_element(field), *sorted),
        _ => data_type.clone(),
    }
}

fn validate_scoped_overwrite_table(mode: &PhysicalSinkMode, table_exists: bool) -> Result<()> {
    if matches!(mode, PhysicalSinkMode::OverwritePartitions) && !table_exists {
        return plan_err!("Iceberg dynamic partition overwrite requires an existing table");
    }
    Ok(())
}

fn run_write_node_access_cleanups(options: &IcebergWriteNodeOptions) {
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

pub(crate) async fn plan_iceberg_write(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &IcebergWriteNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let result = plan_iceberg_write_inner(ctx, logical_input, physical_input, node).await;
    if result.is_err() {
        run_write_node_access_cleanups(node.options());
    }
    result
}

async fn plan_iceberg_write_inner(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &IcebergWriteNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::empty::EmptyExec;

    let IcebergWriteNodeOptions {
        output,
        path,
        mode,
        partition_by,
        bucket_by: _,
        sort_order,
        options,
        lakehouse_table,
        planned_metadata_location,
        defer_commit,
        target_file_size,
        preserve_input_partitions,
        rewrite_lineage,
    } = node.options().clone();

    let replacement = match &mode {
        SinkMode::ReplaceTable(replacement) => Some((**replacement).clone()),
        _ => None,
    };
    let mut mode = match mode {
        SinkMode::ReplaceTable(_) => PhysicalSinkMode::Overwrite,
        SinkMode::CreateStagedTable { .. } => {
            return plan_err!("staged table creation is not supported for Iceberg");
        }
        SinkMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
        SinkMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        SinkMode::Append => PhysicalSinkMode::Append,
        SinkMode::Overwrite => PhysicalSinkMode::Overwrite,
        SinkMode::OverwriteIf { condition } => PhysicalSinkMode::OverwriteIf {
            source: condition.source.clone(),
            condition: Some(condition),
        },
        SinkMode::OverwritePartitions => PhysicalSinkMode::OverwritePartitions,
    };
    validate_iceberg_lakehouse_storage_access(lakehouse_table.as_ref())?;
    let metadata_location = metadata_location_from_options(&options);
    let catalog_managed_table = catalog_managed_iceberg_from_options(&options);
    let (clean_options, table_properties) =
        split_iceberg_write_options_and_table_properties(options)?;
    let variant_shredding_option_presence =
        IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
    let iceberg_options = IcebergWriteOptions::resolve(ctx, clean_options)?;
    validate_overwrite_mode(iceberg_options.overwrite_mode.as_deref())?;
    if let Some(overwrite_mode) = iceberg_options.overwrite_mode.as_deref()
        && replacement.is_none()
        && overwrite_mode.eq_ignore_ascii_case("dynamic")
        && (matches!(mode, PhysicalSinkMode::Overwrite)
            || matches!(&mode, PhysicalSinkMode::OverwriteIf { condition: Some(condition), .. }
                if matches!(condition.expr, Expr::Literal(datafusion_common::ScalarValue::Boolean(Some(true)), _))))
    {
        mode = PhysicalSinkMode::OverwritePartitions;
    }

    let sort_order = create_sort_order(ctx, sort_order, logical_input.schema())?;
    let physical_sort = sort_order.map(|req| {
        req.into_iter()
            .map(|r| datafusion::physical_expr::PhysicalSortExpr {
                expr: r.expr,
                options: r.options.unwrap_or_default(),
            })
            .collect::<Vec<_>>()
    });

    let table_url = IcebergLakeSource::parse_table_url(vec![path]).await?;

    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(&table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let captured_metadata = replacement
        .as_ref()
        .and_then(|replacement| replacement.authority.rest_metadata())
        .map(|json| {
            serde_json::from_str::<TableMetadata>(json)
                .map_err(|error| DataFusionError::External(Box::new(error)))
        })
        .transpose()?;
    let replacement_cas_metadata_location = replacement
        .as_ref()
        .filter(|replacement| replacement.authority.is_metadata_location_cas())
        .and_then(|replacement| replacement.authority.metadata_location())
        .map(ToOwned::to_owned);
    let is_replacement_cas = replacement
        .as_ref()
        .is_some_and(|replacement| replacement.authority.is_metadata_location_cas());
    // Authorize storage access through actual reads/writes, not a missing-object HEAD:
    // S3 can return 403 without ListBucket even with valid GetObject/PutObject access.
    // Failed writer/manifest writes stop publication; REST session credentials remain unused.
    let metadata_path = if captured_metadata.is_some() {
        // REST metadata is authoritative; no path discovery or metadata-file read is needed.
        None
    } else if is_replacement_cas {
        // Catalog metadata_location is authoritative; never discover storage files for a
        // staged create or override the captured catalog pointer on replacement.
        match replacement_cas_metadata_location.as_deref() {
            Some(location) => Some(metadata_location_to_object_path_string(location)?),
            None => None,
        }
    } else {
        let resolved = match planned_metadata_location
            .as_deref()
            .or(metadata_location.as_deref())
        {
            Some(location) if planned_metadata_location.is_some() || catalog_managed_table => {
                metadata_location_to_object_path_string(location)
            }
            _ => find_latest_metadata_file(&store, &table_url).await,
        };
        match resolved {
            Ok(path) => Some(path),
            Err(error) if error.to_string().contains("No metadata files found") => None,
            Err(error) => return plan_err!("cannot resolve Iceberg table metadata: {error}"),
        }
    };
    let table_exists = replacement
        .as_ref()
        .filter(|_| captured_metadata.is_some() || is_replacement_cas)
        .map_or(metadata_path.is_some(), |replacement| replacement.existing);

    match mode {
        PhysicalSinkMode::ErrorIfExists if table_exists => {
            return plan_err!("Iceberg table already exists at path: {table_url}");
        }
        PhysicalSinkMode::IgnoreIfExists if table_exists => {
            return Ok(Arc::new(EmptyExec::new(Arc::new(
                node.schema().as_arrow().clone(),
            ))));
        }
        _ => {}
    }

    let table = if let Some(metadata_path) = &metadata_path {
        Some(
            Table::load_with_metadata_location(
                ctx.runtime_env().as_ref(),
                table_url.clone(),
                Some(
                    replacement_cas_metadata_location
                        .as_ref()
                        .or(planned_metadata_location.as_ref())
                        .or(metadata_location.as_ref().filter(|_| catalog_managed_table))
                        .unwrap_or(metadata_path)
                        .clone(),
                ),
            )
            .await?,
        )
    } else {
        None
    };
    // The loaded table may be rooted at its metadata location rather than the given path.
    let table_url = table
        .as_ref()
        .map_or(table_url, |table| table.table_url().clone());
    let existing_partition_columns = table
        .as_ref()
        .map(IcebergLakeSource::partition_columns_from_metadata)
        .transpose()?;
    let resolved_write_target = if replacement.is_some() {
        if iceberg_options.branch.is_some() {
            return plan_err!("Cannot replace a table with an explicit branch target");
        }
        crate::wap::ResolvedWriteTarget {
            commit_target: crate::wap::SnapshotCommitTarget::default(),
            wap_id: None,
        }
    } else if defer_commit {
        // Deferred maintenance writers (e.g. rewrite_data_files) commit through their procedure.
        crate::wap::ResolvedWriteTarget {
            commit_target: crate::wap::SnapshotCommitTarget::default(),
            wap_id: None,
        }
    } else {
        crate::wap::resolve_write_target(
            ctx,
            table.as_ref().map(Table::metadata),
            &table_properties,
            iceberg_options.branch.as_deref(),
        )?
    };
    validate_scoped_overwrite_table(&mode, table.is_some())?;
    let (removed_data_file_paths, overwrite_filter) = if let PhysicalSinkMode::OverwriteIf {
        condition: Some(condition),
        ..
    } = &mode
    {
        let table = table.as_ref().ok_or_else(|| {
            DataFusionError::Plan(
                "Iceberg predicate overwrite requires an existing table".to_string(),
            )
        })?;
        let mut read_options = IcebergReadOptions::resolve(ctx, vec![])?;
        if let Some(branch) = resolved_write_target.commit_target.branch_name()
            && (branch == crate::spec::snapshots::MAIN_BRANCH
                || table.metadata().refs.contains_key(branch))
        {
            read_options.branch = Some(branch.to_string());
        }
        let (paths, filter) = table
            .new_scan(&read_options)?
            .predicate_overwrite_paths(ctx, &condition.expr)
            .await?;
        (paths, Some(filter))
    } else {
        (Vec::new(), None)
    };

    let expected_snapshot_id = if overwrite_filter.is_some()
        || matches!(mode, PhysicalSinkMode::OverwritePartitions)
    {
        // A new WAP branch inherits main's snapshot as its overwrite validation base.
        table
            .as_ref()
            .map(|table| {
                crate::wap::target_snapshot(table.metadata(), &resolved_write_target.commit_target)
                    .map(|snapshot| snapshot.map(Snapshot::snapshot_id))
            })
            .transpose()?
    } else {
        table.as_ref().map(|table| {
            crate::wap::planned_expected_snapshot_id(
                table.metadata(),
                &resolved_write_target.commit_target,
            )
        })
    };

    if let Some(existing_partitions) = &existing_partition_columns
        && replacement.is_none()
        && !partition_by.is_empty()
        && partition_by != *existing_partitions
    {
        match mode {
            PhysicalSinkMode::Append => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Cannot change partitioning on append.",
                    format_partition_exprs(existing_partitions),
                    format_partition_exprs(&partition_by)
                );
            }
            PhysicalSinkMode::Overwrite if !iceberg_options.overwrite_schema => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Set overwriteSchema=true to change partitioning.",
                    format_partition_exprs(existing_partitions),
                    format_partition_exprs(&partition_by)
                );
            }
            _ => {}
        }
    }

    let resolved_partition_columns = if replacement.is_some() || !partition_by.is_empty() {
        partition_by
    } else {
        existing_partition_columns.unwrap_or_default()
    };

    // An overwrite that replaces the schema has no existing columns to keep, like the schema mode
    // that `get_schema_mode` gives it.
    let replaces_schema = replacement.is_some()
        || (matches!(mode, PhysicalSinkMode::Overwrite) && iceberg_options.overwrite_schema);
    let mut options = IcebergWriterExecOptions::from(iceberg_options);
    options.apply_variant_shredding_option_presence(variant_shredding_option_presence);
    options.table_properties = table_properties;
    if let Some(wap_id) = resolved_write_target.wap_id {
        options
            .snapshot_properties
            .insert(crate::wap::STAGED_WAP_ID_PROP.to_string(), wap_id);
    }
    // A deferred coordinator commit must use the execution-time access session rather than the
    // planning session serialized into worker commit metadata.
    options.lakehouse_table = if defer_commit { None } else { lakehouse_table };
    if let Some(target_file_size) = target_file_size {
        options.target_file_size_bytes = Some(target_file_size);
    }
    let table_schema = table
        .as_ref()
        .filter(|_| !replaces_schema)
        .and_then(|table| table.metadata().current_schema())
        .map(iceberg_schema_to_arrow)
        .transpose()?;
    let physical_input = relabel_timestamps_as_utc(physical_input, table_schema.as_ref())?;
    let physical_input = convert_uuid_write_input(physical_input, table_schema.as_ref())?;
    let logical_input_schema = Arc::new(logical_input.schema().as_arrow().clone());
    let writer_input_schema =
        input_schema_with_logical_metadata(physical_input.schema(), Some(&logical_input_schema));
    let writer_input_schema = if rewrite_lineage {
        Arc::new(
            writer_input_schema.project(
                &writer_input_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, field)| {
                        !crate::row_lineage::LINEAGE_COLUMNS.contains(&field.name().as_str())
                    })
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>(),
            )?,
        )
    } else {
        writer_input_schema
    };
    let writer_input_schema = if replacement.is_some() {
        Arc::new(ArrowSchema::new_with_metadata(
            writer_input_schema
                .fields()
                .iter()
                .map(|field| sail_common_datafusion::schema::nullable_query_field(field))
                .collect::<Vec<_>>(),
            writer_input_schema.metadata().clone(),
        ))
    } else {
        writer_input_schema
    };
    let replacement = replacement
        .map(|catalog| {
            crate::operations::replacement::prepare_replacement(
                &table_url,
                catalog,
                metadata_path.clone(),
                captured_metadata
                    .as_ref()
                    .or_else(|| table.as_ref().map(Table::metadata)),
                writer_input_schema.as_ref(),
            )
        })
        .transpose()?;
    if let Some(replacement) = &replacement {
        // Replacement owns the definition irrespective of ordinary write schema options.
        options.merge_schema = false;
        options.overwrite_schema = false;
        options.table_properties = replacement.catalog.properties.clone();
    }
    let writer_input_schema = if replacement.is_some() {
        // Replacement validation already checked the logical schema. The writer casts
        // physical input to this Iceberg representation while preserving the server IDs.
        Arc::new(iceberg_schema_to_arrow(
            &crate::datasource::type_converter::arrow_schema_to_iceberg(&writer_input_schema)?,
        )?)
    } else {
        writer_input_schema
    };
    let mut write_context = prepare_iceberg_write_context(
        &table_url,
        replacement
            .as_ref()
            .map(|replacement| &replacement.metadata)
            .or_else(|| table.as_ref().map(Table::metadata)),
        &options,
        &resolved_partition_columns,
        &mode,
        writer_input_schema.as_ref(),
    )?;
    write_context.rewrite_lineage = rewrite_lineage;
    if replacement.is_none()
        && matches!(
            mode,
            PhysicalSinkMode::Overwrite
                | PhysicalSinkMode::OverwriteIf { .. }
                | PhysicalSinkMode::OverwritePartitions
        )
        && let Some(table) = table.as_ref()
        && let crate::wap::SnapshotCommitTarget::Branch {
            name: branch,
            create_if_missing: true,
        } = &resolved_write_target.commit_target
        && branch != crate::spec::snapshots::MAIN_BRANCH
        && !table.metadata().refs.contains_key(branch)
    {
        let main_req = crate::spec::TableRequirement::RefSnapshotIdMatch {
            r#ref: crate::spec::snapshots::MAIN_BRANCH.to_string(),
            snapshot_id: table
                .metadata()
                .current_snapshot()
                .map(Snapshot::snapshot_id),
        };
        if !write_context.requirements.contains(&main_req) {
            write_context.requirements.push(main_req);
        }
    }
    if replacement.is_some() {
        if !table_exists {
            write_context.base_table = None;
        }
        write_context.commit_writer_schema = true;
        write_context.commit_writer_partition_spec = true;
        write_context.requirements.clear();
    }
    if !defer_commit && matches!(mode, PhysicalSinkMode::Append) {
        write_context.operation = Some(crate::operation_metrics::IcebergOperation::Insert);
    }
    let table_config = IcebergTableConfig {
        table_url,
        partition_columns: resolved_partition_columns,
        table_exists,
        options,
        write_context,
    };

    let mut builder = IcebergPlanBuilder::new(
        physical_input,
        table_config,
        mode.clone(),
        physical_sort,
        ctx,
    )
    .with_output(output)
    .with_commit_target(resolved_write_target.commit_target)
    .with_table_replacement(replacement);
    if preserve_input_partitions {
        builder = builder.preserve_input_partitions();
    }
    if matches!(mode, PhysicalSinkMode::Overwrite) {
        // Keep the planned snapshot fixed so commit retries cannot overwrite concurrent writes.
        builder = builder.with_expected_snapshot_id(expected_snapshot_id);
    } else if matches!(mode, PhysicalSinkMode::OverwriteIf { .. }) {
        builder = builder
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_removed_data_file_paths(removed_data_file_paths)
            .with_overwrite_filter(overwrite_filter);
    } else if matches!(mode, PhysicalSinkMode::OverwritePartitions) {
        builder = builder
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_dynamic_partition_overwrite(true);
    }
    let plan = if defer_commit {
        builder.build_writer().await?
    } else {
        builder.build().await?
    };
    Ok(plan)
}

impl IcebergLakeSource {
    async fn alter_path_table(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        path: &str,
        operation: &LakeSourceAlterTableOperation,
    ) -> Result<(SchemaRef, Vec<CatalogPartitionField>)> {
        let table_url = Self::parse_table_url(vec![path.to_string()]).await?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let store_ctx = StoreContext::new(object_store.clone(), &table_url)?;

        let initial_latest_meta = find_latest_metadata_file(&object_store, &table_url).await?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let latest_metadata_file = if attempt == 1 {
                initial_latest_meta.clone()
            } else {
                find_latest_metadata_file(&object_store, &table_url).await?
            };

            let metadata_bytes =
                load_metadata_file_bytes(&object_store, &latest_metadata_file).await?;
            let mut table_meta = TableMetadata::from_json(&metadata_bytes)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;

            let base_codec = BaseMetadataCodec::capture(Some(&table_meta))?;
            let previous_entry = previous_metadata_log_entry(
                &table_url,
                PreviousMetadataFile::ObjectPath(&latest_metadata_file),
                table_meta.last_updated_ms,
            )?;

            match operation {
                LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
                    crate::properties::apply_table_property_changes(
                        &mut table_meta,
                        changes,
                        *if_exists,
                    )?;
                }
                _ => crate::ddl::apply_operation(&mut table_meta, operation)?,
            }

            let schema = table_meta.current_schema().ok_or_else(|| {
                DataFusionError::Plan(
                    "Iceberg table metadata is missing current schema".to_string(),
                )
            })?;
            let schema = Arc::new(crate::datasource::type_converter::iceberg_schema_to_arrow(
                schema,
            )?);

            let current_version =
                metadata_file_version_from_path(&latest_metadata_file).unwrap_or(0);
            let next_version = current_version + 1;
            let next_version_files = metadata_files_for_version(&store_ctx, next_version).await?;
            if !next_version_files.is_empty() {
                log::warn!(
                    "Detected existing Iceberg metadata files for version {}: {:?}. Retrying attempt {}",
                    next_version,
                    next_version_files,
                    attempt
                );
                if attempt >= MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES {
                    return Err(alter_table_properties_conflict_error());
                }
                continue;
            }

            let timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
            table_meta.last_updated_ms = timestamp_ms;
            table_meta.metadata_log.push(previous_entry);

            let publication = MetadataFileCommit::prepare(
                &table_url,
                &table_meta,
                next_version,
                MetadataFileStyle::Versioned(base_codec),
            )?;
            match publication.write(&store_ctx).await? {
                MetadataWriteOutcome::Written => {}
                MetadataWriteOutcome::Conflict => {
                    if attempt >= MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES {
                        return Err(alter_table_properties_conflict_error());
                    }
                    continue;
                }
            }
            publication.write_hint(&store_ctx).await;

            return Ok((schema, partition_columns_from_table_metadata(&table_meta)?));
        }
    }

    // TODO: Add row-level UPDATE and configurable COW/MOR strategy selection.
}

async fn build_iceberg_scan(ctx: &dyn Session, info: SourceInfo) -> Result<Arc<IcebergScan>> {
    let (table, mut iceberg_options) =
        load_iceberg_read_table(ctx, info, IcebergReadPurpose::DataScan).await?;
    crate::wap::apply_wap_read_branch(ctx, table.metadata(), &mut iceberg_options)?;
    Ok(Arc::new(table.new_scan(&iceberg_options)?))
}

#[derive(Clone, Copy)]
pub(crate) enum IcebergReadPurpose {
    DataScan,
    MetadataRelation,
}

fn iceberg_options_select_table_version(options: &IcebergReadOptions) -> bool {
    options.version_as_of.is_some()
        || options.timestamp_as_of.is_some()
        || options.snapshot_id.is_some()
        || options.tag.is_some()
        || options.use_ref.is_some()
}

pub(crate) async fn load_iceberg_read_table(
    ctx: &dyn Session,
    mut info: SourceInfo,
    read_purpose: IcebergReadPurpose,
) -> Result<(Arc<Table>, IcebergReadOptions)> {
    // Live reads (plain reads and mutable branch reads) of a table in one statement share one
    // metadata version, while explicit time-travel, tag, ref, and snapshot-id reads stay unpinned
    // so they neither hijack plain reads nor miss newly created tags/snapshots. A read with an
    // explicit metadata location pins by the exact store origin and object path that
    // `Table::load_with_metadata_location` reads.
    let pins = info.snapshot_pins.take();
    let read = resolve_iceberg_read(ctx, info, read_purpose).await?;
    let pins = pins.filter(|_| !iceberg_options_select_table_version(&read.options));
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    enum IcebergPinKey {
        TableRoot(Url),
        MetadataFile {
            table_url: Url,
            store_scheme: String,
            store_authority: String,
            object_path: String,
        },
    }

    let pin_key = match &pins {
        Some(_) => Some(match &read.metadata_location {
            Some(location) => {
                let parsed_url = crate::utils::parse_absolute_url(location);
                let store_url = parsed_url.as_ref().unwrap_or(&read.table_url);
                IcebergPinKey::MetadataFile {
                    table_url: read.table_url.clone(),
                    store_scheme: store_url.scheme().to_string(),
                    store_authority: store_url.authority().to_string(),
                    object_path: metadata_location_to_object_path_string(location)?,
                }
            }
            None => IcebergPinKey::TableRoot(read.table_url.clone()),
        }),
        None => None,
    };
    if let (Some(pins), Some(pin_key)) = (&pins, &pin_key)
        && let Some(table) = pins.get::<IcebergPinKey, Table>(pin_key)?
    {
        return Ok((table, read.options));
    }
    let table = Arc::new(
        Table::load_with_metadata_location(
            ctx.runtime_env().as_ref(),
            read.table_url,
            read.metadata_location,
        )
        .await?,
    );
    if let (Some(pins), Some(pin_key)) = (&pins, pin_key) {
        pins.insert(pin_key, Arc::clone(&table))?;
    }
    Ok((table, read.options))
}

struct IcebergResolvedRead {
    table_url: Url,
    metadata_location: Option<String>,
    options: IcebergReadOptions,
}

async fn resolve_iceberg_read(
    ctx: &dyn Session,
    info: SourceInfo,
    read_purpose: IcebergReadPurpose,
) -> Result<IcebergResolvedRead> {
    let SourceInfo {
        paths,
        lakehouse_table,
        schema: _,
        constraints: _,
        partition_by: _,
        bucket_by: _,
        sort_order: _,
        options,
        read_case_sensitive: _,
        snapshot_pins: _,
    } = info;

    match read_purpose {
        IcebergReadPurpose::DataScan => {
            validate_iceberg_read_lakehouse_context(lakehouse_table.as_ref())?
        }
        IcebergReadPurpose::MetadataRelation => {
            validate_iceberg_lakehouse_storage_access(lakehouse_table.as_ref())?
        }
    }
    let table_url = IcebergLakeSource::parse_table_url(paths).await?;
    let metadata_location = metadata_location_from_options(&options);
    let catalog_managed_table = catalog_managed_iceberg_from_options(&options);
    let iceberg_options = IcebergReadOptions::resolve(ctx, options)?;
    let metadata_location = resolve_iceberg_metadata_location(
        lakehouse_table.as_ref(),
        metadata_location,
        catalog_managed_table,
    )?;
    Ok(IcebergResolvedRead {
        table_url,
        metadata_location,
        options: iceberg_options,
    })
}

fn validate_iceberg_read_lakehouse_context(
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<()> {
    let Some(context) = lakehouse_table else {
        return Ok(());
    };
    validate_iceberg_lakehouse_storage_access(Some(context))?;
    if context.scan == ScanAuthority::IcebergRestServerSide {
        // TODO: Implement Iceberg REST server-side scan planning sessions before
        // allowing server-mode tables to fall through to client-side storage access.
        return not_impl_err!(
            "Iceberg REST catalog table {} requires server-side scan planning, which is not implemented yet",
            context.catalog_table().join(".")
        );
    }
    Ok(())
}

pub(crate) fn validate_iceberg_lakehouse_storage_access(
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<()> {
    let Some(context) = lakehouse_table else {
        return Ok(());
    };
    if context
        .rest_session
        .as_ref()
        .is_some_and(|session| session.remote_signing_enabled)
    {
        // TODO: Wire REST remote signing into Iceberg FileIO/object-store access.
        warn!(
            "Iceberg REST catalog table {} advertises remote signing, which is not implemented yet",
            context.catalog_table().join(".")
        );
    }
    Ok(())
}

/// Load metadata and pick snapshot per options (precedence: snapshot_id > ref > timestamp > current).
#[expect(dead_code)]
pub(crate) async fn load_table_metadata_with_options(
    ctx: &dyn Session,
    table_url: &Url,
    options: IcebergReadOptions,
) -> Result<(Schema, Snapshot, Vec<PartitionSpec>)> {
    log::trace!(
        "Loading table metadata (with options) from: {}, options: {:?}",
        table_url,
        options
    );
    let table = Table::load(ctx, table_url.clone()).await?;
    table.scan_state(&options)
}

impl IcebergLakeSource {
    pub async fn parse_table_url(paths: Vec<String>) -> Result<Url> {
        if paths.len() != 1 {
            return plan_err!(
                "Iceberg table requires exactly one path, got {}",
                paths.len()
            );
        }

        let path = &paths[0];
        sail_data_source::parse_absolute_directory_url(path).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Iceberg table location must be an absolute path or URL: {path}"
            ))
        })
    }

    pub(crate) fn partition_columns_from_metadata(
        table: &Table,
    ) -> Result<Vec<CatalogPartitionField>> {
        partition_columns_from_table_metadata(table.metadata())
    }
}

pub(crate) fn partition_columns_from_table_metadata(
    metadata: &TableMetadata,
) -> Result<Vec<CatalogPartitionField>> {
    let spec = match metadata.default_partition_spec() {
        Some(spec) => spec,
        None => return Ok(vec![]),
    };
    if spec.is_unpartitioned() {
        return Ok(vec![]);
    }

    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing current schema".to_string())
    })?;

    let mut columns = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        if field.transform == crate::spec::Transform::Void {
            continue;
        }
        let col_name = schema
            .name_by_field_id(field.source_id)
            .map(str::to_string)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Partition field references unknown source column id {}",
                    field.source_id
                ))
            })?;
        columns.push(
            catalog_partition_field_from_iceberg(col_name, field.transform)
                .map_err(DataFusionError::Plan)?,
        );
    }

    Ok(columns)
}

fn create_table_arrow_schema(columns: Vec<LakeSourceCreateTableColumn>) -> Result<ArrowSchema> {
    let fields = columns
        .into_iter()
        .map(
            |LakeSourceCreateTableColumn {
                 mut metadata,
                 name,
                 data_type,
                 nullable,
                 comment,
                 default,
                 generated_always_as,
                 identity,
             }| {
                if default.is_some() {
                    return not_impl_err!("column DEFAULT in Iceberg CREATE TABLE");
                }
                if generated_always_as.is_some() {
                    return not_impl_err!("generated columns in Iceberg CREATE TABLE");
                }
                if identity.is_some() {
                    return not_impl_err!("identity columns in Iceberg CREATE TABLE");
                }
                if let Some(comment) = comment {
                    metadata.insert(ICEBERG_ARROW_FIELD_DOC_KEY.to_string(), comment);
                }
                let mut field = ArrowField::new(name, data_type, nullable).with_metadata(metadata);
                field = with_variant_extension_if_marked_storage(field);
                Ok(field)
            },
        )
        .collect::<Result<Vec<_>>>()?;
    Ok(ArrowSchema::new(fields))
}

pub(crate) fn create_table_partition_spec(
    iceberg_schema: &Schema,
    partition_by: &[CatalogPartitionField],
) -> Result<PartitionSpec> {
    let mut partition_spec_builder = PartitionSpec::builder();
    for field in partition_by {
        let source_id = iceberg_schema
            .field_id_by_name(&field.column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Partition column mismatch: column '{}' not found in schema",
                    format_partition_expr(field)
                ))
            })?;
        partition_spec_builder = partition_spec_builder.add_field(
            source_id,
            partition_field_name(field),
            iceberg_transform_from_partition_field(field),
        );
    }
    Ok(partition_spec_builder.build())
}

pub(crate) fn iceberg_table_properties_from_catalog_create(
    properties: Vec<(String, String)>,
) -> Result<Vec<(String, String)>> {
    let catalog_table_option = sail_common_datafusion::datasource::CATALOG_TABLE_OPTION;
    if properties
        .iter()
        .any(|(key, _)| key.eq_ignore_ascii_case(catalog_table_option))
    {
        return plan_err!(
            "Iceberg table property `{catalog_table_option}` is reserved for internal use"
        );
    }
    Ok(properties
        .into_iter()
        .filter(|(key, _)| !key.starts_with("option."))
        .collect())
}

pub(crate) fn metadata_location_from_properties(properties: &[(String, String)]) -> Option<String> {
    metadata_location_value(
        properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map(ToString::to_string)
}

pub fn metadata_location_from_options(options: &[OptionLayer]) -> Option<String> {
    options.iter().rev().find_map(|layer| match layer {
        OptionLayer::TablePropertyList { items } | OptionLayer::OptionList { items } => {
            metadata_location_from_properties(items)
        }
        _ => None,
    })
}

/// Resolves the authoritative Iceberg metadata pointer without downgrading a
/// catalog-owned pointer to storage discovery.
pub(crate) fn resolve_iceberg_metadata_location(
    context: Option<&LakehouseExecutionContext>,
    catalog_metadata_location: Option<String>,
    catalog_managed_table: bool,
) -> Result<Option<String>> {
    let requires_catalog_pointer = match context.map(|context| context.pointer) {
        Some(MetadataPointerAuthority::StorageDiscovery) => catalog_managed_table,
        Some(
            MetadataPointerAuthority::CatalogPropertyCas
            | MetadataPointerAuthority::IcebergRest
            | MetadataPointerAuthority::VersionedCatalog
            | MetadataPointerAuthority::ReadOnlyVirtual,
        ) => true,
        Some(MetadataPointerAuthority::DeltaRatifiedCommits) => {
            return plan_err!(
                "Delta ratified metadata pointer authority cannot be used for an Iceberg table"
            );
        }
        None => catalog_managed_table,
    };
    if !requires_catalog_pointer {
        return Ok(None);
    }

    let metadata_location = context
        .filter(|context| context.pointer == MetadataPointerAuthority::ReadOnlyVirtual)
        .and_then(|context| context.cross_format.as_ref())
        .and_then(|metadata| metadata.generated_metadata_location.clone())
        .or(catalog_metadata_location);
    metadata_location.map(Some).ok_or_else(|| {
        DataFusionError::Plan(
            "catalog-authoritative Iceberg table has no metadata location".to_string(),
        )
    })
}

pub(crate) fn catalog_managed_iceberg_from_properties(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(key, value)| {
        let key = key.trim();
        is_iceberg_table_marker(key, value.trim()) || key.starts_with("metadata.")
    })
}

pub fn catalog_managed_iceberg_from_options(options: &[OptionLayer]) -> bool {
    options.iter().any(|layer| match layer {
        OptionLayer::TablePropertyList { items } | OptionLayer::OptionList { items } => {
            catalog_managed_iceberg_from_properties(items)
        }
        _ => false,
    })
}

#[expect(clippy::type_complexity)]
pub fn split_iceberg_write_options_and_table_properties(
    options: Vec<OptionLayer>,
) -> Result<(Vec<OptionLayer>, Vec<(String, String)>)> {
    let catalog_table_option = sail_common_datafusion::datasource::CATALOG_TABLE_OPTION;
    let mut table_properties = Vec::new();
    let clean_options = options
        .into_iter()
        .map(|layer| match layer {
            OptionLayer::OptionList { items } => {
                if items
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(catalog_table_option))
                {
                    return plan_err!(
                        "Iceberg write option `{catalog_table_option}` is reserved for internal use"
                    );
                }
                Ok(Some(OptionLayer::OptionList { items }))
            }
            OptionLayer::TablePropertyList { items } => {
                if items
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(catalog_table_option))
                {
                    return plan_err!(
                        "Iceberg table property `{catalog_table_option}` is reserved for internal use"
                    );
                }
                // Catalog-encoded OPTIONS are stored as `option.*` table properties.
                // Keep them for option resolution, but do not commit them to Iceberg metadata.
                table_properties.extend(
                    items
                        .iter()
                        .filter(|(key, _)| !key.starts_with("option."))
                        .cloned(),
                );
                Ok(Some(OptionLayer::TablePropertyList { items }))
            }
            other => Ok(Some(other)),
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    Ok((clean_options, table_properties))
}

fn alter_table_properties_conflict_error() -> DataFusionError {
    DataFusionError::Execution(format!(
        "Iceberg ALTER TABLE SET/UNSET TBLPROPERTIES failed after {MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES} retries due to concurrent metadata updates"
    ))
}

fn validate_overwrite_mode(overwrite_mode: Option<&str>) -> Result<()> {
    if let Some(overwrite_mode) = overwrite_mode
        && !overwrite_mode.eq_ignore_ascii_case("dynamic")
        && !overwrite_mode.eq_ignore_ascii_case("static")
    {
        return plan_err!("Invalid Iceberg overwrite-mode: {overwrite_mode}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, IcebergRestTableSessionRef,
        LakehouseAuthority, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
        TableLifecycle,
    };

    use super::*;

    #[test]
    fn deferred_writes_advertise_action_schema() -> Result<()> {
        let input = datafusion_expr::LogicalPlanBuilder::empty(false).build()?;
        for output in [CommandOutput::Empty, CommandOutput::Count] {
            for defer_commit in [false, true] {
                let node = IcebergWriteNode::new(
                    Arc::new(input.clone()),
                    IcebergWriteNodeOptions {
                        output,
                        path: "file:///unused".to_string(),
                        mode: SinkMode::Append,
                        partition_by: vec![],
                        bucket_by: None,
                        sort_order: vec![],
                        options: vec![],
                        lakehouse_table: None,
                        planned_metadata_location: None,
                        defer_commit,
                        target_file_size: None,
                        preserve_input_partitions: false,
                        rewrite_lineage: false,
                    },
                )?;
                let expected = if defer_commit {
                    iceberg_action_schema()?
                } else {
                    output.schema()
                };
                assert_eq!(node.schema().as_arrow(), expected.as_ref());
                let rebuilt = node.with_exprs_and_inputs(vec![], vec![input.clone()])?;
                assert_eq!(rebuilt.schema(), node.schema());
                assert_eq!(rebuilt.options().defer_commit, defer_commit);
                assert_eq!(rebuilt.options().output, output);
            }
        }
        Ok(())
    }

    #[test]
    fn metadata_relation_capability_distinguishes_resolution_outcomes() -> Result<()> {
        let relation_provider = IcebergLakeSource;

        assert_eq!(
            relation_provider.resolve_relation("SNAPSHOTS"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "snapshots",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Unsupported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("manifests"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "manifests",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Unsupported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("files"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "files",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Unsupported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("unknown_relation"),
            LakeRelationResolution::Unrecognized
        );
        Ok(())
    }

    #[test]
    fn table_selector_relations_resolve_branches_tags_and_time_travel() -> Result<()> {
        let relation_provider = IcebergLakeSource;

        assert_eq!(
            relation_provider.resolve_relation("branch_audit"),
            LakeRelationResolution::Supported(
                LakeRelation::new(
                    "branch_audit",
                    LakeRelationAccess::DataRead,
                    LakeRelationTimeTravel::Unsupported,
                )
                .with_time_travel_error("Can't time travel in branch")
                .with_write(LakeRelationWrite::Options(vec![(
                    "branch".to_string(),
                    "audit".to_string(),
                )])),
            )
        );
        assert_eq!(
            relation_provider.resolve_relation("tag_v1"),
            LakeRelationResolution::Supported(
                LakeRelation::new(
                    "tag_v1",
                    LakeRelationAccess::DataRead,
                    LakeRelationTimeTravel::Unsupported,
                )
                .with_time_travel_error(
                    "Can't time travel using selector and Spark time travel spec at the same time",
                )
                .with_selects_table_version(true)
                .with_write(LakeRelationWrite::Disallowed {
                    reason: "Cannot write to table with time travel".to_string(),
                }),
            )
        );
        assert!(matches!(
            relation_provider.resolve_relation("snapshot_id_12345"),
            LakeRelationResolution::Supported(_)
        ));
        assert!(matches!(
            relation_provider.resolve_relation("at_timestamp_1700000000000"),
            LakeRelationResolution::Supported(_)
        ));
        assert_eq!(
            relation_provider.resolve_relation("branch_"),
            LakeRelationResolution::Unrecognized
        );
        assert_eq!(
            relation_provider.resolve_relation("snapshot_id_not_numeric"),
            LakeRelationResolution::Unrecognized
        );
        Ok(())
    }

    #[test]
    fn dynamic_partition_overwrite_missing_table_is_a_plan_error() -> Result<()> {
        let Err(error) =
            validate_scoped_overwrite_table(&PhysicalSinkMode::OverwritePartitions, false)
        else {
            return plan_err!("missing target must fail");
        };
        assert!(matches!(error, DataFusionError::Plan(_)));
        Ok(())
    }

    #[test]
    fn split_iceberg_write_options_keeps_catalog_options_out_of_table_properties() -> Result<()> {
        let options = vec![
            OptionLayer::TablePropertyList {
                items: vec![
                    ("option.metadataAsDataRead".to_string(), "true".to_string()),
                    ("write.data.path".to_string(), "custom_data".to_string()),
                    (
                        "write.folder-storage.path".to_string(),
                        "legacy_data".to_string(),
                    ),
                    ("custom.key".to_string(), "custom-value".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("mergeSchema".to_string(), "true".to_string()),
                    ("path".to_string(), "/tmp/table".to_string()),
                ],
            },
        ];

        let (clean_options, table_properties) =
            split_iceberg_write_options_and_table_properties(options)?;

        assert_eq!(
            table_properties,
            vec![
                ("write.data.path".to_string(), "custom_data".to_string()),
                (
                    "write.folder-storage.path".to_string(),
                    "legacy_data".to_string(),
                ),
                ("custom.key".to_string(), "custom-value".to_string()),
            ]
        );
        let ctx = datafusion::execution::context::SessionContext::default();
        let state = ctx.state();
        #[expect(clippy::unwrap_used)]
        let iceberg_options = IcebergWriteOptions::resolve(&state, clean_options).unwrap();
        assert!(iceberg_options.merge_schema);
        assert_eq!(
            iceberg_options.write_data_path.as_deref(),
            Some("custom_data")
        );
        assert_eq!(
            iceberg_options.write_folder_storage_path.as_deref(),
            Some("legacy_data")
        );
        Ok(())
    }

    #[test]
    fn catalog_table_option_is_reserved_for_iceberg_options() {
        let options = vec![OptionLayer::OptionList {
            items: vec![(
                sail_common_datafusion::datasource::CATALOG_TABLE_OPTION.to_string(),
                r#"["catalog","schema","table"]"#.to_string(),
            )],
        }];

        let result = split_iceberg_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn catalog_table_option_is_reserved_for_iceberg_table_properties() {
        let options = vec![OptionLayer::TablePropertyList {
            items: vec![(
                sail_common_datafusion::datasource::CATALOG_TABLE_OPTION.to_string(),
                r#"["catalog","schema","table"]"#.to_string(),
            )],
        }];

        let result = split_iceberg_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn catalog_managed_iceberg_detection_requires_marker_or_metadata_summary() {
        assert!(!catalog_managed_iceberg_from_properties(&[(
            "metadata-location".to_string(),
            "file:///tmp/table/metadata/v1.metadata.json".to_string(),
        )]));
        assert!(catalog_managed_iceberg_from_properties(&[(
            "table_type".to_string(),
            "ICEBERG".to_string(),
        )]));
        assert!(catalog_managed_iceberg_from_properties(&[(
            "metadata.table-uuid".to_string(),
            "9f7c2fc5-2e7d-4a6a-b3f9-0f6a47a3522c".to_string(),
        )]));
    }

    #[test]
    fn catalog_metadata_pointer_never_downgrades_to_storage_discovery() -> Result<()> {
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );

        assert!(resolve_iceberg_metadata_location(Some(&context), None, false).is_err());
        assert_eq!(
            resolve_iceberg_metadata_location(
                Some(&context),
                Some("s3://bucket/table/metadata/v1.metadata.json".to_string()),
                false,
            )?,
            Some("s3://bucket/table/metadata/v1.metadata.json".to_string())
        );
        Ok(())
    }

    #[test]
    fn parse_table_url_accepts_windows_drive_paths() -> Result<()> {
        let url = futures::executor::block_on(IcebergLakeSource::parse_table_url(vec![
            r"C:\Users\runneradmin\AppData\Local\Temp\iceberg_table".to_string(),
        ]))?;
        assert_eq!(
            url.as_str(),
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/"
        );
        Ok(())
    }

    #[test]
    fn parse_table_url_preserves_windows_file_uri_drive() -> Result<()> {
        let url = futures::executor::block_on(IcebergLakeSource::parse_table_url(vec![
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table".to_string(),
        ]))?;
        assert_eq!(
            url.as_str(),
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/"
        );
        Ok(())
    }

    #[test]
    fn read_rejects_required_rest_server_side_scan_planning() {
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::IcebergRestServerSide,
        );

        let result = validate_iceberg_read_lakehouse_context(Some(&context));
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("requires server-side scan planning")
        ));
    }

    #[test]
    fn storage_access_allows_required_rest_remote_signing() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest-session".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 0,
            remote_signing_enabled: true,
        });

        let result = validate_iceberg_lakehouse_storage_access(Some(&context));
        assert!(result.is_ok());
    }

    #[test]
    fn storage_access_allows_required_rest_vended_credentials() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest-session".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 1,
            remote_signing_enabled: false,
        });

        let result = validate_iceberg_lakehouse_storage_access(Some(&context));
        assert!(result.is_ok());
    }

    #[test]
    fn iceberg_pins_snapshot_matches_read_options() {
        let source = IcebergLakeSource;
        let opts = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert!(source.pins_snapshot(&opts(&[])));
        assert!(source.pins_snapshot(&opts(&[("branch", "main")])));
        assert!(source.pins_snapshot(&opts(&[("metadataAsDataRead", "true")])));
        assert!(!source.pins_snapshot(&opts(&[("tag", "t1")])));
        assert!(!source.pins_snapshot(&opts(&[("ref", "t1")])));
        assert!(!source.pins_snapshot(&opts(&[("snapshot-id", "101")])));
        assert!(!source.pins_snapshot(&opts(&[("versionAsOf", "101")])));
        assert!(!source.pins_snapshot(&opts(&[("timestampAsOf", "2025-01-01 00:00:00")])));
        assert!(!source.pins_snapshot(&opts(&[("tag", "")])));
    }

    #[test]
    fn validate_write_options_rejects_invalid_overwrite_mode() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        let state = ctx.state();
        let source = IcebergLakeSource;

        let invalid = vec![OptionLayer::OptionList {
            items: vec![("overwrite-mode".to_string(), "bogus_mode".to_string())],
        }];
        match source.validate_write_options(&state, &invalid, false) {
            Err(err) => assert!(
                err.to_string()
                    .contains("Invalid Iceberg overwrite-mode: bogus_mode"),
                "unexpected error: {err}"
            ),
            Ok(()) => return plan_err!("expected invalid overwrite-mode to fail"),
        }

        for valid_mode in ["dynamic", "static", "DYNAMIC", "STATIC"] {
            let valid = vec![OptionLayer::OptionList {
                items: vec![("overwrite-mode".to_string(), valid_mode.to_string())],
            }];
            source.validate_write_options(&state, &valid, false)?;
        }
        Ok(())
    }

    #[test]
    fn validate_write_options_rejects_invalid_table_write_properties() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        let state = ctx.state();
        let source = IcebergLakeSource;

        let cases = [
            (
                "write.parquet.compression-codec",
                "bogus_codec",
                false,
                "Unsupported Iceberg Parquet compression codec: bogus_codec",
            ),
            (
                "write.format.default",
                "avro",
                false,
                "unsupported Iceberg write file format avro for write.format.default; only parquet is supported",
            ),
            (
                "write.delete.format.default",
                "orc",
                false,
                "unsupported Iceberg write file format orc for write.delete.format.default; only parquet is supported",
            ),
            (
                "write.format.default",
                "avro",
                true,
                "unsupported Iceberg replacement file format avro for write.format.default; only parquet is supported",
            ),
            (
                "write.delete.format.default",
                "orc",
                true,
                "unsupported Iceberg replacement file format orc for write.delete.format.default; only parquet is supported",
            ),
            (
                "write.metadata.compression-codec",
                "lz4",
                false,
                "Unsupported Iceberg metadata compression codec: lz4",
            ),
            (
                "format-version",
                "99",
                false,
                "cannot use unsupported Iceberg table format version v99",
            ),
        ];

        for (key, value, is_replace, expected) in cases {
            let layers = vec![OptionLayer::TablePropertyList {
                items: vec![(key.to_string(), value.to_string())],
            }];
            match source.validate_write_options(&state, &layers, is_replace) {
                Err(err) => assert!(
                    err.to_string().contains(expected),
                    "key={key} value={value} is_replace={is_replace}: expected `{expected}`, got `{err}`"
                ),
                Ok(()) => return plan_err!("expected invalid property {key}={value} to fail"),
            }
        }

        let valid = vec![OptionLayer::TablePropertyList {
            items: vec![
                ("format-version".to_string(), "2".to_string()),
                ("write.format.default".to_string(), "parquet".to_string()),
                (
                    "write.delete.format.default".to_string(),
                    "PARQUET".to_string(),
                ),
                (
                    "write.parquet.compression-codec".to_string(),
                    "zstd".to_string(),
                ),
                (
                    "write.metadata.compression-codec".to_string(),
                    "gzip".to_string(),
                ),
            ],
        }];
        source.validate_write_options(&state, &valid, false)?;
        source.validate_write_options(&state, &valid, true)?;
        Ok(())
    }

    #[tokio::test]
    async fn failed_staged_create_physical_planning_evicts_staging_credentials() -> Result<()> {
        use std::collections::HashMap;

        use datafusion::execution::context::SessionConfig;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
        use datafusion::prelude::SessionContext;
        use datafusion_common::ToDFSchema;
        use datafusion_expr::EmptyRelation;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
        use sail_catalog::provider::{CatalogProvider, Namespace};
        use sail_catalog::storage_credentials::{
            InitialStorageCredentials, install_execution_storage_credentials,
            table_storage_credentials_cleanup,
        };
        use sail_catalog_memory::MemoryCatalogProvider;
        use sail_common_datafusion::catalog::{
            ReplacementAuthority, ScopedTableStorageCredentials, StorageAccess, StorageCredential,
            TableReplacement, TableStorageCredentials,
        };
        use sail_object_store::{VendedObjectStores, VendedStoreFactory};

        use crate::spec::FormatVersion;

        let location = "memory:///warehouse/staged_plan_fail";
        let table_url = Url::parse(location).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let namespace = Namespace::try_from(vec!["ns".to_string()])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let provider = Arc::new(MemoryCatalogProvider::new("ice".into(), namespace, None));
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([("ice".into(), provider as Arc<dyn CatalogProvider>)]),
                default_catalog: "ice".into(),
                default_database: vec!["ns".into()],
                global_temporary_database: vec!["global_temp".into()],
            })
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );

        let vended_store = Arc::new(object_store::memory::InMemory::new());
        let factory: VendedStoreFactory = {
            let vended_store = Arc::clone(&vended_store);
            Arc::new(move |_| Ok(Arc::clone(&vended_store) as Arc<dyn ObjectStore>))
        };
        let vended_stores = Arc::new(VendedObjectStores::with_factory(factory));

        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_extension(manager)
                .with_extension(vended_stores),
        );
        ctx.runtime_env()
            .register_object_store(&table_url, Arc::new(object_store::memory::InMemory::new()));

        let probe_path = Path::from("warehouse/staged_plan_fail/probe.parquet");
        vended_store
            .put(&probe_path, "secret".into())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let catalog_table = vec!["ice".to_string(), "ns".to_string(), "plan_fail".to_string()];
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("ice".to_string()),
            catalog_table.clone(),
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(location.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let staging_creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "STAGING_KEY".to_string(),
                secret_access_key: "STAGING_SECRET".to_string(),
                session_token: Some("STAGING_TOKEN".to_string()),
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        };

        let input_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            true,
        )]));
        let mismatched_schema = arrow_schema_to_iceberg(&ArrowSchema::new(vec![ArrowField::new(
            "server_id",
            DataType::Int32,
            true,
        )]))?;
        let matching_schema = arrow_schema_to_iceberg(input_schema.as_ref())?;

        let cases = [
            (
                mismatched_schema,
                HashMap::new(),
                "REST staged schema differs from replacement input",
            ),
            (
                matching_schema,
                HashMap::from([("write.format.default".to_string(), "avro".to_string())]),
                "unsupported Iceberg replacement file format avro for write.format.default",
            ),
        ];

        for (staged_schema, properties, expected_error) in cases {
            install_execution_storage_credentials(
                &ctx,
                &catalog_table,
                Some(location),
                &execution,
                None,
                None,
                InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                    location: location.to_string(),
                    credentials: staging_creds.clone(),
                }]),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let exec_with_cleanup = execution
                .clone()
                .with_access_cleanup(table_storage_credentials_cleanup(&ctx, &catalog_table));

            let store_before = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&table_url)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert!(
                store_before.get(&probe_path).await.is_ok(),
                "staging credentials must be active before planning"
            );

            let metadata = TableMetadata {
                format_version: FormatVersion::V2,
                table_uuid: None,
                location: location.to_string(),
                last_sequence_number: 0,
                last_updated_ms: 0,
                last_column_id: 1,
                current_schema_id: staged_schema.schema_id(),
                schemas: vec![staged_schema],
                partition_specs: vec![],
                default_spec_id: 0,
                last_partition_id: 0,
                properties,
                current_snapshot_id: None,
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
            };
            let metadata_json = serde_json::to_string(&metadata)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(Arc::clone(&input_schema).to_dfschema()?),
            });
            let physical_input: Arc<dyn ExecutionPlan> =
                Arc::new(EmptyExec::new(Arc::clone(&input_schema)));

            let sink_info = SinkInfo {
                input: logical_input.clone(),
                identity_columns_to_track: vec![],
                sql_insert: false,
                replace_table: false,
                mode: SinkMode::ReplaceTable(Box::new(TableReplacement {
                    migration_backup: None,
                    catalog_table: catalog_table.clone(),
                    authority: ReplacementAuthority::IcebergRestStagedCreate {
                        metadata_json,
                        execution: exec_with_cleanup.clone(),
                    },
                    require_existing: false,
                    existing: false,
                    columns: vec![],
                    location: location.to_string(),
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    properties: vec![],
                    property_updates: vec![],
                    is_external: false,
                    initial_credentials: None,
                })),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::OptionList {
                    items: vec![("path".to_string(), location.to_string())],
                }],
                lakehouse_table: Some(exec_with_cleanup),
                snapshot_pins: None,
            };

            let state = ctx.state();
            let logical_write = IcebergLakeSource.create_writer(&state, sink_info).await?;

            // Cloning the logical plan (as optimizer rules do) and dropping the temporary
            // clone must NOT evict credentials while the live plan remains.
            let temporary_clone = logical_write.clone();
            drop(temporary_clone);

            // Logical `create_writer` succeeded, so staging credentials remain active for physical planning.
            let store_after_logical = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&table_url)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert!(
                store_after_logical.get(&probe_path).await.is_ok(),
                "staging credentials must remain active after logical create_writer succeeds"
            );

            {
                let LogicalPlan::Extension(ext) = &logical_write else {
                    return plan_err!("expected Extension logical plan from create_writer");
                };
                let Some(write_node) = ext.node.as_any().downcast_ref::<IcebergWriteNode>() else {
                    return plan_err!("expected IcebergWriteNode from create_writer");
                };

                match plan_iceberg_write(&state, &logical_input, physical_input, write_node).await {
                    Err(err) => assert!(
                        err.to_string().contains(expected_error),
                        "expected `{expected_error}`, got `{err}`"
                    ),
                    Ok(_) => return plan_err!("expected staged create physical planning to fail"),
                }
            }
            // Physical planning failure evicts staged credentials immediately, even before
            // the caller drops the logical plan.
            let store_after_plan_fail = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&table_url)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert!(
                store_after_plan_fail.get(&probe_path).await.is_err(),
                "staging credentials must be evicted when physical planning fails ({expected_error})"
            );
            // Dropping the logical plan afterward is an idempotent no-op.
            drop(logical_write);
            let store_after_drop = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&table_url)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            assert!(
                store_after_drop.get(&probe_path).await.is_err(),
                "staging credentials must remain evicted after dropping failed logical plan ({expected_error})"
            );
        }

        // Verify dropping an unexecuted logical plan (e.g. logical optimization failure)
        // and dropping an unexecuted physical plan (e.g. EXPLAIN or physical optimization
        // failure) both evict staged credentials immediately, while preserving them across
        // optimizer clones and `replace_children`.
        let valid_schema = arrow_schema_to_iceberg(input_schema.as_ref())?;
        let valid_metadata_json = serde_json::to_string(&TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: None,
            location: location.to_string(),
            last_sequence_number: 0,
            last_updated_ms: 0,
            last_column_id: 1,
            current_schema_id: valid_schema.schema_id(),
            schemas: vec![valid_schema],
            partition_specs: vec![PartitionSpec::unpartitioned_spec()],
            default_spec_id: 0,
            last_partition_id: 0,
            properties: HashMap::new(),
            current_snapshot_id: None,
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![SortOrder::unsorted_order()],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
        })
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // Case A: logical plan dropped before physical planning (logical opt failure / EXPLAIN).
        install_execution_storage_credentials(
            &ctx,
            &catalog_table,
            Some(location),
            &execution,
            None,
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: staging_creds.clone(),
            }]),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let exec_with_cleanup = execution
            .clone()
            .with_access_cleanup(table_storage_credentials_cleanup(&ctx, &catalog_table));
        let logical_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(Arc::clone(&input_schema).to_dfschema()?),
        });
        let make_sink_info = |exec: LakehouseExecutionContext| SinkInfo {
            input: logical_input.clone(),
            identity_columns_to_track: vec![],
            sql_insert: false,
            replace_table: false,
            mode: SinkMode::ReplaceTable(Box::new(TableReplacement {
                migration_backup: None,
                catalog_table: catalog_table.clone(),
                authority: ReplacementAuthority::IcebergRestStagedCreate {
                    metadata_json: valid_metadata_json.clone(),
                    execution: exec.clone(),
                },
                require_existing: false,
                existing: false,
                columns: vec![],
                location: location.to_string(),
                format: "iceberg".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                properties: vec![],
                property_updates: vec![],
                is_external: false,
                initial_credentials: None,
            })),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![OptionLayer::OptionList {
                items: vec![("path".to_string(), location.to_string())],
            }],
            lakehouse_table: Some(exec),
            snapshot_pins: None,
        };
        let state = ctx.state();
        let logical_write = IcebergLakeSource
            .create_writer(&state, make_sink_info(exec_with_cleanup))
            .await?;
        let store_live = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert!(store_live.get(&probe_path).await.is_ok());
        drop(logical_write);
        let store_after_logical_drop = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert!(
            store_after_logical_drop.get(&probe_path).await.is_err(),
            "dropping an unexecuted logical write plan must evict staged credentials"
        );

        // Case B: physical plan built (EXPLAIN / physical opt), rewritten via
        // `replace_children`, then dropped without calling `execute()`.
        install_execution_storage_credentials(
            &ctx,
            &catalog_table,
            Some(location),
            &execution,
            None,
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: staging_creds,
            }]),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let exec_with_cleanup = execution
            .clone()
            .with_access_cleanup(table_storage_credentials_cleanup(&ctx, &catalog_table));
        let logical_write = IcebergLakeSource
            .create_writer(&state, make_sink_info(exec_with_cleanup))
            .await?;
        let physical_input: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::clone(&input_schema)));
        let physical_plan = {
            let LogicalPlan::Extension(ext) = &logical_write else {
                return plan_err!("expected Extension logical plan from create_writer");
            };
            let Some(write_node) = ext.node.as_any().downcast_ref::<IcebergWriteNode>() else {
                return plan_err!("expected IcebergWriteNode from create_writer");
            };
            plan_iceberg_write(&state, &logical_input, physical_input, write_node).await?
        };
        // Dropping the logical plan after physical planning must NOT evict while physical plan lives.
        drop(logical_write);
        let store_after_logical_drop = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert!(
            store_after_logical_drop.get(&probe_path).await.is_ok(),
            "staging credentials must remain active while physical plan is alive"
        );
        // Rewriting the physical plan via `replace_children` with a fresh child (which
        // holds no cleanup clone of its own) and dropping the old plan must keep credentials
        // alive until the rewritten plan itself is dropped.
        let fresh_child: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(physical_plan.children()[0].schema()));
        let rewritten_plan = Arc::clone(&physical_plan).replace_children(
            vec![fresh_child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        drop(physical_plan);
        let store_after_rewrite = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert!(
            store_after_rewrite.get(&probe_path).await.is_ok(),
            "replace_children must preserve cleanup ownership"
        );
        drop(rewritten_plan);
        let store_after_physical_drop = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert!(
            store_after_physical_drop.get(&probe_path).await.is_err(),
            "dropping an unexecuted physical write plan (EXPLAIN) must evict staged credentials"
        );

        Ok(())
    }
}
