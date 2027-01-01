// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{
    DataType, Field as ArrowField, Fields, Schema as ArrowSchema, SchemaRef,
};
use datafusion::catalog::Session;
use datafusion::common::{
    DFSchema, DataFusionError, Result, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::expr::Sort;
use datafusion_expr::{Expr, Extension, UserDefinedLogicalNodeCore};
use educe::Educe;
use log::warn;
use object_store::path::Path as ObjectPath;
use sail_common_datafusion::catalog::iceberg::is_iceberg_table_marker;
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, metadata_location_value,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CommitAuthority, LakehouseExecutionContext, MetadataPointerAuthority,
    ScanAuthority, canonical_storage_key,
};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    BucketBy, DataSource, LakeSnapshotPins, OptionLayer, PhysicalSinkInfo, PhysicalSinkMode,
    SinkInfo, SinkMode, SourceInfo, create_sort_order, find_path_in_options,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureProvider;
use sail_common_datafusion::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationResolution,
    LakeRelationTimeTravel, LakeRelationWrite,
};
use sail_common_datafusion::lakesource::{
    LakeSource, LakeSourceAlterTableOperation, LakeSourceCreateTableColumn,
    LakeSourceCreateTableInfo, LakeSourceCreateTableResult, LakeSourceMetadata,
    LakeWriteCapabilities, LakeWriteDistribution, LakeWriteEffects, LakeWritePublication,
    LakeWriteRequirements, LakeWriteRequirementsRequest, RowLevelOperation, TableMetadataRequest,
    WriteOutputKind,
};
use sail_common_datafusion::session::iceberg::IcebergStatisticsSessionConfig;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::with_variant_extension_if_marked_storage;
use sail_data_source::options::ResolveOptions;
use url::Url;

use crate::datasource::scan::IcebergScan;
use crate::datasource::type_converter::{
    ICEBERG_ARROW_FIELD_DOC_KEY, ICEBERG_FIELD_INITIAL_DEFAULT, ICEBERG_FIELD_WRITE_DEFAULT,
    arrow_schema_to_iceberg, iceberg_schema_to_arrow,
};
use crate::io::StoreContext;
use crate::logical::IcebergTableSource;
use crate::metadata_relation::{IcebergMetadataRelationType, metadata_relation_provider_for_table};
use crate::operations::bootstrap::{
    NewTableMetadataStyle, bootstrap_empty_table_metadata, replace_empty_table_metadata,
};
use crate::operations::metadata_commit::{
    BaseMetadataCodec, MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome,
    PreviousMetadataFile, previous_metadata_log_entry, validate_rest_table_uuid,
};
use crate::options::r#gen::{IcebergReadOptions, IcebergWriteOptions};
use crate::options::snapshot_properties_from_options;
use crate::physical::table_scan_planner::plan_iceberg_table_scan;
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
    ensure_new_table_location, is_missing_table_metadata, load_metadata_file_bytes,
    metadata_file_version_from_path, metadata_location_to_object_path,
    metadata_location_to_object_path_string, table_metadata_location,
};
use crate::table::{Table, find_latest_metadata_file};
use crate::utils::metadata::metadata_files_from_version;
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

    fn with_input_file_metadata_required(
        &self,
        source: Arc<dyn TableSource>,
    ) -> Arc<dyn TableSource> {
        if let Some(iceberg_source) = source.downcast_ref::<IcebergTableSource>() {
            Arc::new(iceberg_source.with_input_file_metadata_required())
        } else {
            source
        }
    }

    fn metadata_rewriter(
        &self,
    ) -> Option<Box<dyn sail_common_datafusion::logical_rewriter::LogicalRewriter>> {
        Some(Box::new(crate::logical::IcebergMetadataAggregateRewriter))
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let scan = build_iceberg_scan(ctx, info, IcebergPinAccess::ReadWrite).await?;
        Ok(Arc::new(IcebergTableSource::new(scan)))
    }

    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<datafusion::arrow::datatypes::SchemaRef> {
        let scan = build_iceberg_scan(ctx, info, IcebergPinAccess::ReadOnly).await?;
        Ok(IcebergTableSource::new(scan).schema())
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
        writer_options.delete_granularity(&properties)?;
        writer_options.target_delete_file_size(&properties)?;
        writer_options.parquet_properties(&properties)?;
        writer_options.variant_shredding_config(&properties)?;
        Ok(())
    }

    async fn create_writer(&self, _ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        crate::options::snapshot_properties_from_options(&info.options)?;
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("missing path in Iceberg table options");
        };
        let SinkInfo {
            identity_columns_to_track: _,
            delta_append_predicate: _,
            delta_retry_validation_error: _,
            input,
            sql_insert,
            metadata_only: _,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by,
            options,
            lakehouse_table,
            snapshot_pins,
            overwrite_static_partition: _,
            catalog_commit: _,
        } = info;
        if cluster_by.is_some() {
            return not_impl_err!("CLUSTER BY for Iceberg format");
        }
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Iceberg format");
        }

        Ok(LogicalPlan::Extension(Extension {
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
                    snapshot_pins,
                    planned_metadata_location: None,
                    defer_commit: false,
                    rewrite_spec_id: None,
                    target_file_size: None,
                    preserve_input_partitions: false,
                    rewrite_lineage: false,
                    rewrite_sort: None,
                },
            )?),
        }))
    }

    async fn create_physical_scan(
        &self,
        ctx: &dyn Session,
        source: Arc<dyn TableSource>,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan_iceberg_table_scan(ctx, &source, projection, filters, limit)
            .await?
            .ok_or_else(|| plan_datafusion_err!("expected IcebergTableSource"))
    }

    async fn create_physical_writer(
        &self,
        ctx: &dyn Session,
        info: PhysicalSinkInfo,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        snapshot_properties_from_options(&info.options)?;
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("missing path in Iceberg table options");
        };
        let PhysicalSinkInfo {
            identity_columns_to_track: _,
            delta_append_predicate: _,
            delta_retry_validation_error: _,
            input,
            sql_insert,
            metadata_only: _,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by,
            options,
            lakehouse_table,
            snapshot_pins,
            overwrite_static_partition: _,
            catalog_commit: _,
        } = info;
        if cluster_by.is_some() {
            return not_impl_err!("CLUSTER BY for Iceberg format");
        }
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Iceberg format");
        }
        let node_options = IcebergWriteNodeOptions {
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
            planned_metadata_location: None,
            defer_commit: false,
            rewrite_spec_id: None,
            target_file_size: None,
            preserve_input_partitions: false,
            rewrite_lineage: false,
            rewrite_sort: None,
        };
        let input_df_schema = Arc::new(DFSchema::try_from(input.schema())?);
        plan_iceberg_write(ctx, &input_df_schema, input, &node_options).await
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
            let time_travel = if relation_type.supports_time_travel() {
                LakeRelationTimeTravel::Supported
            } else {
                LakeRelationTimeTravel::Unsupported
            };
            return if relation_type.is_supported() {
                LakeRelationResolution::Supported(LakeRelation::new(
                    relation_type.name(),
                    LakeRelationAccess::MetadataRead,
                    time_travel,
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
        let read_purpose = if relation_type == IcebergMetadataRelationType::PositionDeletes {
            IcebergReadPurpose::DataScan
        } else {
            IcebergReadPurpose::MetadataRelation
        };
        let read = resolve_iceberg_read(ctx, info, read_purpose).await?;
        let catalog_table_ref = read
            .catalog_table
            .as_ref()
            .map(|(provider_id, parts)| (provider_id.as_str(), parts.as_slice()));
        Ok(datafusion::datasource::provider_as_source(
            metadata_relation_provider_for_table(
                ctx,
                read.table_url,
                read.metadata_location,
                relation_type,
                &read.options,
                catalog_table_ref,
            )
            .await?,
        ))
    }
}

#[async_trait]
impl LakeSource for IcebergLakeSource {
    fn write_capabilities(&self) -> LakeWriteCapabilities {
        LakeWriteCapabilities {
            append: true,
            overwrite: true,
            conditional_overwrite: true,
            replace_on: false,
            replace_using: false,
            delete: true,
            update: true,
            merge: true,
            schema_evolution: true,
            atomic_publication: true,
            partition_writes: false,
            check_constraints: false,
            generated_columns: false,
            identity_columns: false,
            in_place_table_replace: false,
            staged_table_replace: true,
            liquid_clustering: false,
            convert_to_format: false,
            shallow_clone: false,
            empty_string_partition_to_null: false,
            allows_nullable_column_omission: true,
            allows_positional_omittable_columns: false,
            requires_absolute_location_url: true,
            rejects_small_int_schema_evolution: true,
        }
    }

    async fn write_requirements(
        &self,
        _ctx: &dyn Session,
        request: LakeWriteRequirementsRequest,
    ) -> Result<LakeWriteRequirements> {
        let mut default_columns = Vec::new();
        for field in request.schema.fields() {
            let features = ColumnFeatures::from_field(field);
            if features.current_default_value()?.is_none()
                && let Some(expr) = features.current_default()
            {
                default_columns.push((field.name().clone(), expr));
            }
        }
        Ok(LakeWriteRequirements {
            check_constraints: Vec::new(),
            generated_columns: Vec::new(),
            default_columns,
            required_ordering: Vec::new(),
            required_distribution: LakeWriteDistribution::Unspecified,
            publication: if request.is_replace {
                LakeWritePublication::Staged
            } else {
                LakeWritePublication::Atomic
            },
            extra_effects: LakeWriteEffects::default(),
        })
    }

    fn write_output_schema(&self, kind: WriteOutputKind) -> SchemaRef {
        match kind {
            WriteOutputKind::CreateTableAsSelect => CommandOutput::Count.schema(),
            WriteOutputKind::Delete
            | WriteOutputKind::Update
            | WriteOutputKind::Merge
            | WriteOutputKind::Insert => Arc::new(ArrowSchema::empty()),
        }
    }

    fn is_ephemeral_write_option(&self, key: &str) -> bool {
        key.to_ascii_lowercase().starts_with("snapshot-property.")
            || key.eq_ignore_ascii_case("delete-granularity")
            || key.eq_ignore_ascii_case("delete_granularity")
            || key.eq_ignore_ascii_case("deleteGranularity")
            || key.eq_ignore_ascii_case("target-delete-file-size-bytes")
            || key.eq_ignore_ascii_case("target_delete_file_size_bytes")
            || key.eq_ignore_ascii_case("targetDeleteFileSizeBytes")
    }

    fn version_option_key(&self) -> &'static str {
        "snapshotId"
    }

    fn supports_user_read_schema(&self) -> bool {
        false
    }

    fn resolves_single_path_as_table(&self) -> bool {
        true
    }

    fn pre_evolves_merge_target_schema(&self, options: &[OptionLayer]) -> bool {
        let mut value: Option<&str> = None;
        for layer in options {
            if let OptionLayer::TablePropertyList { items } | OptionLayer::OptionList { items } =
                layer
            {
                for (k, v) in items {
                    if k.eq_ignore_ascii_case("write.spark.auto-schema-evolution.enabled") {
                        value = Some(v.as_str());
                    }
                }
            }
        }
        value
            .and_then(|v| {
                if v.eq_ignore_ascii_case("true") {
                    Some(true)
                } else if v.eq_ignore_ascii_case("false") {
                    Some(false)
                } else {
                    None
                }
            })
            .unwrap_or(true)
    }

    fn prepare_table_cache_invalidation(
        &self,
        ctx: &datafusion::execution::TaskContext,
    ) -> Option<sail_common_datafusion::lakesource::TableCacheInvalidator> {
        let cache = ctx
            .session_config()
            .get_extension::<crate::IcebergMetadataCache>()?;
        Some(Box::new(move |provider_id, catalog_tables, locations| {
            cache.invalidate_tables(provider_id, catalog_tables);
            for location in locations {
                cache.invalidate_location(location);
            }
        }))
    }

    fn with_metadata_columns(
        &self,
        source: &dyn TableSource,
        requested: &dyn Fn(&str, Option<&str>) -> bool,
    ) -> Result<Option<sail_common_datafusion::lakesource::MetadataScan>> {
        let Some(table) = source.downcast_ref::<IcebergTableSource>() else {
            return Ok(None);
        };
        let Some(scan) = table.scan().with_read_metadata(requested)? else {
            return Ok(None);
        };
        Ok(Some(sail_common_datafusion::lakesource::MetadataScan {
            source: Arc::new(IcebergTableSource::new(Arc::new(scan))),
            through_projection: false,
        }))
    }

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

    fn supports_staged_ctas(&self, ctx: &dyn Session, options: &[OptionLayer]) -> Result<bool> {
        let has_explicit_branch = options.iter().any(|layer| match layer {
            OptionLayer::OptionList { items } => items
                .iter()
                .any(|(key, _)| key.eq_ignore_ascii_case("branch")),
            _ => false,
        });
        if has_explicit_branch {
            return Ok(false);
        }
        let wap = crate::wap::SessionWapConfig::from_session(ctx)?;
        Ok(wap.wap_branch.is_none() && wap.wap_id.is_none())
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
        let catalog_table = info
            .lakehouse_table
            .as_ref()
            .map(|t| (t.catalog_provider_id.0.as_str(), t.catalog_table()));
        let table =
            Table::load_with_session_for_table(ctx, table_url, metadata_location, catalog_table)
                .await?;
        spark_table_properties(table.metadata())
    }

    async fn infer_table_metadata(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<LakehouseExecutionContext>,
        metadata_location: Option<String>,
        request: TableMetadataRequest,
    ) -> Result<Option<LakeSourceMetadata>> {
        let path_properties =
            lakehouse_table.is_none() && request == TableMetadataRequest::Properties;
        if !path_properties
            && !lakehouse_table.as_ref().is_some_and(|c| {
                request.is_definition() || c.pointer == MetadataPointerAuthority::CatalogPropertyCas
            })
        {
            return Ok(None);
        }
        let pointer =
            resolve_iceberg_metadata_location(lakehouse_table.as_ref(), metadata_location, false)?;
        let url = Self::parse_table_url(vec![path.to_owned()]).await?;
        let catalog_table = lakehouse_table
            .as_ref()
            .map(|t| (t.catalog_provider_id.0.as_str(), t.catalog_table()));
        let table =
            Table::load_with_task_context_for_table(ctx, url, pointer, catalog_table).await?;
        let metadata = table.metadata();
        let (schema, partition_by) = if request != TableMetadataRequest::Properties {
            let schema = metadata
                .current_schema()
                .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
            (
                iceberg_schema_to_arrow(schema)?,
                Some(catalog_partition_columns(metadata, Some(request))?),
            )
        } else {
            (ArrowSchema::empty(), None)
        };
        Ok(Some(LakeSourceMetadata {
            cluster_by: None,
            schema: Arc::new(schema),
            properties: if path_properties {
                metadata.properties.clone().into_iter().collect()
            } else if request.is_definition() {
                metadata
                    .properties
                    .iter()
                    .filter(|(key, _)| !crate::properties::is_reserved_iceberg_table_property(key))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .chain(std::iter::once((
                        "format-version".to_string(),
                        (metadata.format_version as i32).to_string(),
                    )))
                    .collect()
            } else if matches!(request, TableMetadataRequest::Schema { extended: true }) {
                spark_table_properties(metadata)?
            } else {
                metadata
                    .properties
                    .get("comment")
                    .map(|comment| ("comment".to_owned(), comment.clone()))
                    .into_iter()
                    .collect()
            },
            partition_by,
        }))
    }

    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        // Reuse an existing statement read pin for self-reading writes without pinning an unread
        // write target on a cache miss, and always expose the table's current schema regardless of
        // session `spark.wap.branch`.
        let (table, _) = load_iceberg_read_table_with_pin_access(
            ctx,
            info,
            IcebergReadPurpose::DataScan,
            IcebergPinAccess::ReadOnly,
        )
        .await?;
        let current_schema = table.metadata().current_schema().ok_or_else(|| {
            DataFusionError::Plan("No current schema found in table metadata".to_string())
        })?;
        let partition_by = partition_columns_from_table_metadata(table.metadata())?;
        Ok(LakeSourceMetadata {
            cluster_by: None,
            schema: Arc::new(iceberg_schema_to_arrow(current_schema)?),
            properties: vec![],
            partition_by: Some(partition_by),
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
        ctx: &datafusion::execution::TaskContext,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let LakeSourceCreateTableInfo {
            path,
            columns,
            comment,
            partition_by,
            cluster_by,
            mut properties,
            replace,
            lakehouse_table,
            delta_create: _,
        } = info;
        if let Some(comment) = comment {
            properties.retain(|(key, _)| key != "comment");
            properties.push(("comment".to_string(), comment));
        }
        if cluster_by.is_some() {
            return not_impl_err!("CLUSTER BY for Iceberg format");
        }
        let catalog_table = lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table().to_vec());

        let table_url = Self::parse_table_url(vec![path]).await?;
        let object_store = ctx
            .runtime_env()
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
                    iceberg_display: Some(Box::new(crate::catalog_support::table_display(
                        &metadata,
                    )?)),
                    schema: Some(Arc::new(
                        crate::datasource::type_converter::iceberg_schema_to_arrow(schema)?,
                    )),
                    partition_by: Some(partition_columns_from_table_metadata(&metadata)?),
                    properties: vec![(
                        METADATA_LOCATION_UNDERSCORE_KEY.to_string(),
                        metadata_location,
                    )],
                    ..Default::default()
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
            Err(err) if is_missing_table_metadata(&err) && columns.is_empty() && !replace => {
                return plan_err!("Iceberg CREATE TABLE requires at least one column");
            }
            Err(err) if is_missing_table_metadata(&err) => None,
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
        let store_ctx =
            StoreContext::new(object_store, &table_url)?.with_runtime(ctx.try_runtime_handle());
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
        let metadata_location = bootstrap.metadata_location;

        Ok(LakeSourceCreateTableResult {
            post_commit: bootstrap.expired.after_publication(store_ctx),
            iceberg_display: Some(Box::new(crate::catalog_support::table_display(
                &bootstrap.table_metadata,
            )?)),
            properties: vec![(
                METADATA_LOCATION_UNDERSCORE_KEY.to_string(),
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

#[derive(Clone, Educe)]
#[educe(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct IcebergWriteNodeOptions {
    pub output: CommandOutput,
    pub path: String,
    pub mode: SinkMode,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    #[educe(Debug(ignore), PartialEq(ignore), Hash(ignore), PartialOrd(ignore))]
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
    /// Base metadata already used to plan an operation's input files and schema.
    pub planned_metadata_location: Option<String>,
    /// Leaves the writer action stream uncommitted for a coordinator-owned operation.
    pub defer_commit: bool,
    /// Partition spec for rewritten data files, independent of the table's default spec.
    pub rewrite_spec_id: Option<i32>,
    /// Operation-specific Parquet target size. Ordinary writes use the writer default.
    pub target_file_size: Option<u64>,
    /// Keep independently planned file groups together through their writers.
    pub preserve_input_partitions: bool,
    /// Carry reserved lineage columns physically, excluding them from schema evolution.
    pub rewrite_lineage: bool,
    pub(crate) rewrite_sort: Option<crate::procedure::RewriteSort>,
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

fn spark_table_properties(metadata: &TableMetadata) -> Result<Vec<(String, String)>> {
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
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Iceberg table has no current schema".to_string()))?;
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

pub(crate) async fn plan_iceberg_write(
    ctx: &dyn Session,
    input_df_schema: &Arc<DFSchema>,
    physical_input: Arc<dyn ExecutionPlan>,
    node_options: &IcebergWriteNodeOptions,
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
        snapshot_pins,
        planned_metadata_location,
        defer_commit,
        rewrite_spec_id,
        target_file_size,
        preserve_input_partitions,
        rewrite_lineage,
        rewrite_sort,
    } = node_options.clone();

    let replacement = match &mode {
        SinkMode::ReplaceTable { replacement, .. } => Some((**replacement).clone()),
        _ => None,
    };
    let mut mode = match mode {
        SinkMode::ReplaceTable { mode, .. } => match mode {
            sail_common::spec::SaveMode::Append => PhysicalSinkMode::Append,
            sail_common::spec::SaveMode::Overwrite => PhysicalSinkMode::Overwrite,
            sail_common::spec::SaveMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
            sail_common::spec::SaveMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        },
        SinkMode::CreateStagedTable { .. } => {
            return not_impl_err!("staged table creation is not supported for Iceberg");
        }
        SinkMode::ReplaceTableDefinition(_) => {
            return plan_err!("Iceberg table replacement requires staged table replacement");
        }
        SinkMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
        SinkMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        SinkMode::Append => PhysicalSinkMode::Append,
        SinkMode::Overwrite => PhysicalSinkMode::Overwrite,
        SinkMode::OverwriteIf { condition } => PhysicalSinkMode::OverwriteIf {
            source: condition.source.clone(),
            condition: Some(condition),
        },
        SinkMode::OverwriteOn { .. } => {
            return plan_err!("REPLACE ON requires a Delta table");
        }
        SinkMode::OverwriteUsing { .. } => {
            return plan_err!("REPLACE USING requires a Delta table");
        }
        SinkMode::OverwritePartitions => PhysicalSinkMode::OverwritePartitions,
    };
    validate_iceberg_lakehouse_storage_access(lakehouse_table.as_ref())?;
    let explicit_metadata_location = explicit_metadata_location_from_options(&options);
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

    let sort_order = create_sort_order(ctx, sort_order, input_df_schema)?;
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
    // A committing write that reads its own table writes on the snapshot that the statement read,
    // so overwrites validate against the read snapshot and schema/partition planning matches the
    // read. Non-committing existence-check modes (`ErrorIfExists`, `IgnoreIfExists`) and staged
    // table replacements (`CREATE OR REPLACE TABLE`, `saveAsTable(mode="overwrite")`) bypass read
    // snapshot pins consistently across Path, CAS, and REST authorities.
    let writes_current_table = replacement.is_none()
        && planned_metadata_location.is_none()
        && matches!(
            mode,
            PhysicalSinkMode::Append
                | PhysicalSinkMode::Overwrite
                | PhysicalSinkMode::OverwriteIf { .. }
                | PhysicalSinkMode::OverwritePartitions
        );
    // A CAS catalog entry may precede its first metadata commit. Only an unused location
    // can initialize that pointer, so there is no existing table to pin in that case.
    let initializes_catalog_pointer = writes_current_table
        && metadata_location.is_none()
        && lakehouse_table.as_ref().is_some_and(|context| {
            context.pointer == MetadataPointerAuthority::CatalogPropertyCas
                && context.commit == CommitAuthority::IcebergMetadataLocationCas
        });
    // Non-staged REST creates register the table in a deferred precondition before execution,
    // so no catalog metadata pointer or storage metadata exists during planning.
    let initializes_rest_table = replacement.is_none()
        && planned_metadata_location.is_none()
        && metadata_location.is_none()
        && lakehouse_table.as_ref().is_some_and(|context| {
            context.operation == sail_common_datafusion::catalog::LakehouseOperation::Create
                && context.pointer == MetadataPointerAuthority::IcebergRest
                && context.commit == CommitAuthority::IcebergRestCommit
        });
    let resolve_write_base =
        writes_current_table && !initializes_catalog_pointer && !initializes_rest_table;
    let write_metadata_location = if resolve_write_base {
        // Path writes can carry table_type or metadata.* options without a pointer.
        // Use the same storage discovery for pin lookup and for loading the write base.
        let has_catalog_pointer = catalog_managed_table && metadata_location.is_some();
        resolve_iceberg_metadata_location(
            lakehouse_table.as_ref(),
            metadata_location,
            has_catalog_pointer,
        )?
    } else {
        planned_metadata_location.or(metadata_location.filter(|_| catalog_managed_table))
    };
    let pins = snapshot_pins.as_deref().filter(|_| resolve_write_base);
    let target = IcebergPinTarget {
        table_url: &table_url,
        metadata_location: write_metadata_location.as_deref(),
        explicit_metadata_file: is_explicit_iceberg_metadata_file(
            lakehouse_table.as_ref(),
            explicit_metadata_location.as_deref(),
            write_metadata_location.as_deref(),
        ),
        context: lakehouse_table.as_ref(),
    };
    let resolved_pinned_table = if let Some(pins) = pins {
        target
            .lookup(ctx, pins, IcebergPinAccess::Write, None)
            .await?
    } else {
        None
    };

    // Authorize storage access through actual reads/writes, not a missing-object HEAD:
    // S3 can return 403 without ListBucket even with valid GetObject/PutObject access.
    // Failed writer/manifest writes stop publication; REST session credentials remain unused.
    let metadata_path = if let Some(pinned) = &resolved_pinned_table {
        Some(metadata_location_to_object_path_string(
            pinned.metadata_location(),
        )?)
    } else if captured_metadata.is_some() || initializes_rest_table {
        // REST metadata is authoritative (or not yet created for a deferred REST create);
        // no path discovery or metadata-file read is needed.
        None
    } else if is_replacement_cas || initializes_catalog_pointer {
        // A replacement reads the captured catalog pointer. A new table needs an unused location.
        match replacement_cas_metadata_location.as_deref() {
            Some(location) => Some(metadata_location_to_object_path_string(location)?),
            None => {
                ensure_new_table_location(&store, &table_url).await?;
                None
            }
        }
    } else {
        let resolved = match write_metadata_location.as_deref() {
            Some(location) => metadata_location_to_object_path_string(location),
            None => find_latest_metadata_file(&store, &table_url).await,
        };
        match resolved {
            Ok(path) => Some(path),
            Err(error) if is_missing_table_metadata(&error) => None,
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
            return Ok(Arc::new(EmptyExec::new(output.schema())));
        }
        _ => {}
    }

    let table = if let Some(pinned) = resolved_pinned_table {
        Some(pinned)
    } else if let Some(metadata_path) = &metadata_path {
        let catalog_table = lakehouse_table
            .as_ref()
            .map(|t| (t.catalog_provider_id.0.as_str(), t.catalog_table()));
        Some(Arc::new(
            Table::load_with_session_for_table(
                ctx,
                table_url.clone(),
                Some(
                    replacement_cas_metadata_location
                        .as_ref()
                        .or(write_metadata_location.as_ref())
                        .unwrap_or(metadata_path)
                        .clone(),
                ),
                catalog_table,
            )
            .await?,
        ))
    } else {
        None
    };
    // A pinned read may use an alias. Only the metadata can redirect the write root.
    let redirect = table.as_ref().and_then(|table| {
        crate::table::metadata_root_on_other_authority(&table_url, &table.metadata().location)
    });
    let table = match (pins, table) {
        (Some(pins), Some(table)) => Some(
            target
                .resolve_root(ctx, pins, IcebergPinAccess::Write, table)
                .await?,
        ),
        (_, table) => table,
    };
    let mut table_url = redirect.unwrap_or(table_url);
    // Queries and fragments are not part of the object path persisted in manifests.
    table_url.set_query(None);
    table_url.set_fragment(None);
    let existing_partition_columns = table
        .as_deref()
        .map(IcebergLakeSource::partition_columns_from_metadata)
        .transpose()?;
    let resolved_write_target = if let Some(staged) = replacement.as_ref()
        && staged.authority.execution().is_some_and(|execution| {
            execution.operation == sail_common_datafusion::catalog::LakehouseOperation::Create
        })
        && staged.authority.is_metadata_location_cas()
    {
        crate::wap::resolve_write_target(
            ctx,
            None,
            &staged.property_updates,
            iceberg_options.branch.as_deref(),
        )?
    } else if replacement.is_some() {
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
            table.as_deref().map(Table::metadata),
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
    let logical_input_schema = Arc::new(input_df_schema.as_arrow().clone());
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
    // Non-staged REST CTAS creates the table after planning the writer. Match the
    // nullable query columns in the catalog request when building the initial schema.
    let rest_create = replacement.is_none()
        && table.is_none()
        && options
            .lakehouse_table
            .as_ref()
            .is_some_and(|context| context.commit == CommitAuthority::IcebergRestCommit);
    let writer_input_schema = if replacement.is_some() || rest_create {
        Arc::new(ArrowSchema::new_with_metadata(
            writer_input_schema
                .fields()
                .iter()
                .map(|field| {
                    let mut field = sail_common_datafusion::schema::nullable_query_field(field);
                    if rest_create {
                        // The REST create request takes top-level comments and defaults
                        // from explicit column options, which CTAS leaves unset.
                        let metadata = field.metadata_mut();
                        metadata.remove("comment");
                        metadata.remove(ICEBERG_ARROW_FIELD_DOC_KEY);
                        metadata.remove(ICEBERG_FIELD_INITIAL_DEFAULT);
                        metadata.remove(ICEBERG_FIELD_WRITE_DEFAULT);
                    }
                    field
                })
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
                    .or_else(|| table.as_deref().map(Table::metadata)),
                writer_input_schema.as_ref(),
            )
        })
        .transpose()?;
    if let Some(replacement) = &replacement {
        // A staged create still validates options against the requested save mode.
        if !matches!(mode, PhysicalSinkMode::Overwrite) {
            crate::physical_plan::write_context::get_schema_mode(&options, &mode)?;
        }
        // The staged table definition supplies the schema used by the writer.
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
            .or_else(|| table.as_deref().map(Table::metadata)),
        &options,
        &resolved_partition_columns,
        &mode,
        writer_input_schema.as_ref(),
    )?;
    write_context.rewrite_lineage = rewrite_lineage;
    write_context.rewrite_sort = rewrite_sort;
    let resolved_partition_columns = match rewrite_spec_id {
        Some(spec_id) => write_context.select_rewrite_spec(spec_id)?,
        None => resolved_partition_columns,
    };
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
    if !defer_commit
        && (replacement.is_some()
            || matches!(
                mode,
                PhysicalSinkMode::Append
                    | PhysicalSinkMode::Overwrite
                    | PhysicalSinkMode::ErrorIfExists
                    | PhysicalSinkMode::IgnoreIfExists
            ))
    {
        let stats_config = ctx
            .config()
            .get_extension::<IcebergStatisticsSessionConfig>()
            .map(|ext| ext.config().clone())
            .unwrap_or_default();
        let is_full_replace =
            replacement.is_some() || !table_exists || matches!(mode, PhysicalSinkMode::Overwrite);
        write_context.collect_on_write = crate::procedure::stats::table::plan_write_statistics(
            &stats_config,
            &write_context.writer_schema,
            table.as_deref().map(Table::metadata),
            &resolved_write_target.commit_target,
            is_full_replace,
        );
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
    if defer_commit {
        builder.build_writer().await
    } else {
        builder.build().await
    }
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
            let next_version_files = metadata_files_from_version(&store_ctx, next_version).await?;
            if !next_version_files.is_empty() {
                log::warn!(
                    "Detected existing Iceberg metadata files at or above version {}: {:?}. Retrying attempt {}",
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

            let (publication, expired) = MetadataFileCommit::prepare_update(
                &table_url,
                &mut table_meta,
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
            if publication.write_hint(&store_ctx).await {
                expired.delete(&store_ctx).await;
            }

            return Ok((schema, partition_columns_from_table_metadata(&table_meta)?));
        }
    }

    // TODO: Add row-level UPDATE and configurable COW/MOR strategy selection.
}

async fn build_iceberg_scan(
    ctx: &dyn Session,
    info: SourceInfo,
    pin_access: IcebergPinAccess,
) -> Result<Arc<IcebergScan>> {
    let (table, mut iceberg_options) = load_iceberg_read_table_with_pin_access(
        ctx,
        info,
        IcebergReadPurpose::DataScan,
        pin_access,
    )
    .await?;
    crate::wap::apply_wap_read_branch(ctx, table.metadata(), &mut iceberg_options)?;
    // Temporary views retain versioned scans across statements. Do not freeze a
    // session-dependent primary key on a scan that will not be resolved again.
    iceberg_options.identifier_fields_rely =
        !iceberg_options_select_table_version(&iceberg_options)
            && crate::options::resolve_identifier_fields_rely(ctx, &table.metadata().properties)?;
    Ok(Arc::new(table.new_scan(&iceberg_options)?))
}

#[derive(Clone, Copy)]
pub(crate) enum IcebergReadPurpose {
    DataScan,
    MetadataRelation,
}

#[derive(Clone, Copy)]
enum IcebergPinAccess {
    /// Uses an existing pin for a table already read earlier in the statement,
    /// without inserting a write target into the pin map on a cache miss.
    ReadOnly,
    /// Reads an existing pin or records the loaded table on a cache miss.
    ReadWrite,
    /// Chooses the base for a committing write. An ambiguous change of identity must fail.
    Write,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IcebergObjectKey {
    store: (String, String),
    path: ObjectPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IcebergPinKey {
    table_root: IcebergObjectKey,
    metadata_file: Option<IcebergObjectKey>,
}

impl IcebergPinKey {
    fn new(table_url: &Url, metadata_location: Option<&str>) -> Result<Self> {
        // Match metadata discovery, which lists the object prefix without URL query or fragment.
        let table_root = IcebergObjectKey {
            store: canonical_storage_key(table_url),
            path: crate::utils::url_to_object_path(table_url)?,
        };
        let metadata_file = match metadata_location {
            Some(location) => {
                let url = crate::utils::parse_absolute_url(location);
                Some(IcebergObjectKey {
                    store: canonical_storage_key(url.as_ref().unwrap_or(table_url)),
                    path: metadata_location_to_object_path(location)?,
                })
            }
            None => None,
        };
        Ok(Self {
            table_root,
            metadata_file,
        })
    }
}

fn iceberg_options_select_table_version(options: &IcebergReadOptions) -> bool {
    if options.start_snapshot_id.is_some() {
        return options.end_snapshot_id.is_some();
    }
    options.version_as_of.is_some()
        || options.timestamp_as_of.is_some()
        || options.snapshot_id.is_some()
        || options.tag.is_some()
        || options.use_ref.is_some()
}

pub(crate) async fn load_iceberg_read_table(
    ctx: &dyn Session,
    info: SourceInfo,
    read_purpose: IcebergReadPurpose,
) -> Result<(Arc<Table>, IcebergReadOptions)> {
    load_iceberg_read_table_with_pin_access(ctx, info, read_purpose, IcebergPinAccess::ReadWrite)
        .await
}

fn is_explicit_iceberg_metadata_file(
    lakehouse_table: Option<&LakehouseExecutionContext>,
    explicit_option_location: Option<&str>,
    resolved_metadata_location: Option<&str>,
) -> bool {
    resolved_metadata_location.is_some()
        && (explicit_option_location.is_some()
            || lakehouse_table.is_some_and(|context| {
                context.pointer == MetadataPointerAuthority::ReadOnlyVirtual
            }))
}

/// A root may have multiple catalog pointers and a separate storage-discovered table.
/// Keep the first snapshot for each source, sharing snapshots across sources only by identity.
#[derive(Clone)]
struct IcebergPin {
    // A redirected path and direct discovery at the destination are distinct sources.
    source_root: IcebergObjectKey,
    // Storage discovery (including catalog registrations without a pointer) has no catalog key.
    catalog: Option<(String, Vec<String>)>,
    table: Arc<Table>,
}

struct IcebergPinTarget<'a> {
    table_url: &'a Url,
    metadata_location: Option<&'a str>,
    explicit_metadata_file: bool,
    context: Option<&'a LakehouseExecutionContext>,
}

impl IcebergPinTarget<'_> {
    fn key(&self) -> Result<IcebergPinKey> {
        let file = self
            .metadata_location
            .filter(|_| self.explicit_metadata_file);
        IcebergPinKey::new(self.table_url, file)
    }

    fn catalog(&self) -> Option<(&str, &[String])> {
        self.context
            .filter(|_| self.metadata_location.is_some() && !self.explicit_metadata_file)
            .map(|t| (t.catalog_provider_id.0.as_str(), t.catalog_table()))
    }

    fn same_source(&self, root: &IcebergObjectKey, pin: &IcebergPin) -> bool {
        root == &pin.source_root
            && self.catalog()
                == pin
                    .catalog
                    .as_ref()
                    .map(|(id, name)| (id.as_str(), name.as_slice()))
    }

    fn record(
        &self,
        pins: &LakeSnapshotPins,
        key: IcebergPinKey,
        source_root: &IcebergObjectKey,
        table: &Arc<Table>,
    ) -> Result<()> {
        let mut entries = pins.get::<_, Vec<IcebergPin>>(&key)?.unwrap_or_default();
        if !entries.iter().any(|pin| self.same_source(source_root, pin)) {
            Arc::make_mut(&mut entries).push(IcebergPin {
                source_root: source_root.clone(),
                catalog: self
                    .catalog()
                    .map(|(id, name)| (id.to_owned(), name.to_vec())),
                table: Arc::clone(table),
            });
            pins.insert(key, entries)?;
        }
        Ok(())
    }

    async fn resolve_root(
        &self,
        ctx: &dyn Session,
        pins: &LakeSnapshotPins,
        access: IcebergPinAccess,
        mut table: Arc<Table>,
    ) -> Result<Arc<Table>> {
        let key = self.key()?;
        let record = matches!(access, IcebergPinAccess::ReadWrite);
        if !self.explicit_metadata_file && table.table_url() != self.table_url {
            let root = IcebergPinKey::new(table.table_url(), None)?;
            if root != key {
                // The metadata may be the first indication that the requested root is an alias.
                if let Some(pin) = self
                    .lookup(ctx, pins, access, Some((&root, &table)))
                    .await?
                {
                    table = pin;
                }
                if record {
                    self.record(pins, root, &key.table_root, &table)?;
                }
            }
        }
        if record {
            self.record(pins, key.clone(), &key.table_root, &table)?;
        }
        Ok(table)
    }

    async fn lookup(
        &self,
        ctx: &dyn Session,
        pins: &LakeSnapshotPins,
        access: IcebergPinAccess,
        redirected: Option<(&IcebergPinKey, &Arc<Table>)>,
    ) -> Result<Option<Arc<Table>>> {
        let key = self.key()?;
        let root = redirected.map_or(&key, |(root, _)| root);
        let Some(entries) = pins.get::<_, Vec<IcebergPin>>(root)? else {
            return Ok(None);
        };
        let writing = matches!(access, IcebergPinAccess::Write);
        let same_source = entries
            .iter()
            .find(|pin| self.same_source(&key.table_root, pin));
        if let Some(pin) = same_source {
            if writing {
                validate_rest_table_uuid(self.context, pin.table.metadata())?;
            }
            if !writing || pin.table.metadata().table_uuid.is_some() {
                return Ok(Some(Arc::clone(&pin.table)));
            }
        }
        // A write must validate its own read even if another pin matches the new target.
        let candidates = same_source.map_or(entries.as_slice(), std::slice::from_ref);

        // A REST pointer supplies the UUID even if the metadata file name was reused.
        // Otherwise follow the requested authority, including storage discovery for a path
        // following a catalog read. Never infer path identity from the first catalog pointer.
        let rest_uuid = self
            .context
            .filter(|t| t.pointer == MetadataPointerAuthority::IcebergRest)
            .and_then(|t| t.table_identity.table_id.as_deref())
            .and_then(|id| uuid::Uuid::parse_str(id).ok());
        let (uuid, loaded) = if let Some(uuid) = rest_uuid {
            (Some(uuid), None)
        } else {
            let location = self.metadata_location.map(str::to_owned);
            let table = if writing
                && candidates
                    .iter()
                    .any(|pin| pin.table.metadata().table_uuid.is_none())
            {
                // A recreated v1 table can reuse the same metadata path and field IDs.
                // Without a UUID we must recheck the file contents outside the metadata cache.
                Arc::new(
                    Table::load_with_metadata_location(
                        ctx.runtime_env().as_ref(),
                        self.table_url.clone(),
                        location,
                    )
                    .await?,
                )
            } else if let Some((_, table)) = redirected {
                Arc::clone(table)
            } else {
                Arc::new(
                    Table::load_with_session_for_table(
                        ctx,
                        self.table_url.clone(),
                        location,
                        self.catalog(),
                    )
                    .await?,
                )
            };
            (table.metadata().table_uuid, Some(table))
        };
        for pin in candidates {
            let same_table = match (pin.table.metadata().table_uuid, uuid, loaded.as_ref()) {
                (Some(left), Some(right), _) => left == right,
                (None, None, Some(table)) => {
                    pin.table.metadata() == table.metadata()
                        && IcebergPinKey::new(self.table_url, Some(pin.table.metadata_location()))?
                            == IcebergPinKey::new(self.table_url, Some(table.metadata_location()))?
                }
                _ => false,
            };
            if same_table {
                return Ok(Some(Arc::clone(&pin.table)));
            }
        }

        // Distinct catalog names can independently address different tables at one root.
        // A path and a catalog pointer have no such disambiguator.
        if writing
            && (same_source.is_some()
                || self.catalog().is_none()
                || candidates.iter().any(|pin| pin.catalog.is_none()))
        {
            return plan_err!(
                "Cannot confirm Iceberg table identity at {}: table UUID changed or metadata changed without a UUID",
                self.table_url
            );
        }
        Ok(loaded)
    }
}

async fn load_iceberg_read_table_with_pin_access(
    ctx: &dyn Session,
    mut info: SourceInfo,
    read_purpose: IcebergReadPurpose,
    pin_access: IcebergPinAccess,
) -> Result<(Arc<Table>, IcebergReadOptions)> {
    // Live reads (plain path reads, catalog-managed reads, and mutable branch reads) of a table
    // in one statement share one metadata version under the canonical table root (verified by
    // `table_uuid` across distinct metadata files), while explicit time-travel, tag, ref, and
    // snapshot-id reads stay unpinned. Explicit `metadata_location` option reads remain isolated
    // per exact store origin and object path.
    let path_read = info.lakehouse_table.is_none();
    let pins = info.snapshot_pins.take();
    let lakehouse_table = info.lakehouse_table.clone();
    let read = resolve_iceberg_read(ctx, info, read_purpose).await?;
    let pins = pins.filter(|_| !iceberg_options_select_table_version(&read.options));
    let catalog_table_ref = read
        .catalog_table
        .as_ref()
        .map(|(provider_id, parts)| (provider_id.as_str(), parts.as_slice()));
    let target = IcebergPinTarget {
        table_url: &read.table_url,
        metadata_location: read.metadata_location.as_deref(),
        explicit_metadata_file: read.explicit_metadata_file,
        context: lakehouse_table.as_ref(),
    };
    let preloaded = if let Some(pins) = &pins {
        target.lookup(ctx, pins, pin_access, None).await?
    } else {
        None
    };
    let table = if let Some(preloaded) = preloaded {
        preloaded
    } else {
        let table = Table::load_with_session_for_table(
            ctx,
            read.table_url.clone(),
            read.metadata_location.clone(),
            catalog_table_ref,
        )
        .await;
        match table {
            Err(error) if path_read && is_missing_table_metadata(&error) => {
                let url = datafusion::datasource::listing::ListingTableUrl::try_new(
                    read.table_url,
                    None,
                )?;
                sail_data_source::ensure_read_path_exists(ctx, &url).await?;
                return Err(error);
            }
            result => Arc::new(result?),
        }
    };
    let table = if let Some(pins) = &pins {
        target.resolve_root(ctx, pins, pin_access, table).await?
    } else {
        table
    };
    Ok((table, read.options))
}

struct IcebergResolvedRead {
    table_url: Url,
    metadata_location: Option<String>,
    explicit_metadata_file: bool,
    options: IcebergReadOptions,
    catalog_table: Option<(String, Vec<String>)>,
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
    let explicit_metadata_location = explicit_metadata_location_from_options(&options);
    let metadata_location = metadata_location_from_options(&options);
    let catalog_managed_table = catalog_managed_iceberg_from_options(&options);
    let iceberg_options = IcebergReadOptions::resolve(ctx, options)?;
    let metadata_location = resolve_iceberg_metadata_location(
        lakehouse_table.as_ref(),
        metadata_location,
        catalog_managed_table,
    )?;
    let explicit_metadata_file = is_explicit_iceberg_metadata_file(
        lakehouse_table.as_ref(),
        explicit_metadata_location.as_deref(),
        metadata_location.as_deref(),
    );
    let catalog_table = lakehouse_table
        .as_ref()
        .map(|t| (t.catalog_provider_id.0.clone(), t.catalog_table().to_vec()));
    Ok(IcebergResolvedRead {
        table_url,
        metadata_location,
        explicit_metadata_file,
        options: iceberg_options,
        catalog_table,
    })
}

pub(crate) fn validate_iceberg_read_lakehouse_context(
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
        let mut url = sail_data_source::parse_absolute_directory_url(path).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Iceberg table location must be an absolute path or URL: {path}"
            ))
        })?;
        if url.path().ends_with("//") {
            url.set_path(&format!("{}/", url.path().trim_end_matches('/')));
        }
        Ok(url)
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
    catalog_partition_columns(metadata, None)
}

fn catalog_partition_columns(
    metadata: &TableMetadata,
    request: Option<TableMetadataRequest>,
) -> Result<Vec<CatalogPartitionField>> {
    use crate::spec::Transform;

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
    let mut has_bucket = false;
    for field in spec.fields() {
        match field.transform {
            Transform::Void => continue,
            Transform::Unknown if matches!(request, Some(TableMetadataRequest::Schema { .. })) => {
                continue;
            }
            _ => {}
        }
        if request == Some(TableMetadataRequest::ListColumns) {
            // Spark listColumns accepts top-level identities and one bucket transform.
            match field.transform {
                Transform::Identity
                    if schema.as_struct().field_by_id(field.source_id).is_some() => {}
                Transform::Bucket(_) if !has_bucket => has_bucket = true,
                Transform::Bucket(_) => {
                    return plan_err!("listColumns with multiple bucket transforms");
                }
                transform => {
                    return plan_err!(
                        "Unsupported partition transform {transform} on field '{}' in listColumns",
                        field.name
                    );
                }
            }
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

fn explicit_metadata_location_from_options(options: &[OptionLayer]) -> Option<String> {
    options.iter().rev().find_map(|layer| match layer {
        OptionLayer::OptionList { items } => metadata_location_from_properties(items),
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
                        snapshot_pins: None,
                        planned_metadata_location: None,
                        defer_commit,
                        rewrite_spec_id: None,
                        target_file_size: None,
                        preserve_input_partitions: false,
                        rewrite_lineage: false,
                        rewrite_sort: None,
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
                LakeRelationTimeTravel::Supported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("files"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "files",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Supported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("all_manifests"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "all_manifests",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Unsupported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("position_deletes"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "position_deletes",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Supported,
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
    fn parse_table_url_normalizes_repeated_trailing_separators() -> Result<()> {
        let url = futures::executor::block_on(IcebergLakeSource::parse_table_url(vec![
            "s3://bucket/table///".to_string(),
        ]))?;
        assert_eq!(url.as_str(), "s3://bucket/table/");
        assert_eq!(crate::utils::url_to_object_path(&url)?.as_ref(), "table");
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
        assert!(source.pins_snapshot(&opts(&[("start-snapshot-id", "101")])));
        assert!(source.pins_snapshot(&opts(&[
            ("start-snapshot-id", "101"),
            ("versionAsOf", "audit")
        ])));
        let bounded = opts(&[("start-snapshot-id", "101"), ("end-snapshot-id", "102")]);
        assert!(!source.pins_snapshot(&bounded));
        assert!(source.selects_table_version(&bounded));
        assert!(source.pins_snapshot(&opts(&[("metadataAsDataRead", "true")])));
        assert!(!source.pins_snapshot(&opts(&[("tag", "t1")])));
        assert!(!source.pins_snapshot(&opts(&[("ref", "t1")])));
        assert!(!source.pins_snapshot(&opts(&[("snapshot-id", "101")])));
        assert!(!source.pins_snapshot(&opts(&[("versionAsOf", "101")])));
        assert!(!source.pins_snapshot(&opts(&[("timestampAsOf", "2025-01-01 00:00:00")])));
        assert!(!source.pins_snapshot(&opts(&[("as-of-timestamp", "1000")])));
        assert!(!source.pins_snapshot(&opts(&[("tag", "")])));
    }

    #[tokio::test]
    async fn position_deletes_relation_rejects_rest_server_side_scan_authority() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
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
        let info = SourceInfo {
            paths: vec!["s3://bucket/table".to_string()],
            lakehouse_table: Some(context),
            schema: None,
            constraints: datafusion::common::Constraints::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![],
            read_case_sensitive: false,
            snapshot_pins: None,
        };
        let source = IcebergLakeSource;
        let LakeRelationResolution::Supported(relation) =
            source.resolve_relation("position_deletes")
        else {
            return plan_err!("expected supported position_deletes relation");
        };
        let result = source.create_relation(&ctx.state(), info, relation).await;
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("requires server-side scan planning")
        ));
        Ok(())
    }

    #[test]
    fn iceberg_pin_key_matches_the_table_object_prefix()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let root = Url::parse("s3://bucket/warehouse/tbl/")?;
        for metadata in [
            None,
            Some("s3://bucket/warehouse/tbl/metadata/v1.metadata.json"),
        ] {
            let key = IcebergPinKey::new(&root, metadata)?;
            for alias in [
                "s3://bucket/warehouse/tbl?alias=1",
                "s3://bucket/warehouse/tbl/#fragment",
                r"s3://bucket/warehouse\tbl/",
                "s3://bucket//warehouse/tbl/",
            ] {
                assert_eq!(key, IcebergPinKey::new(&Url::parse(alias)?, metadata)?);
            }
            for distinct in [
                "s3://other/warehouse/tbl/",
                "gs://bucket/warehouse/tbl/",
                "s3://bucket/warehouse%2Ftbl/",
                "s3://bucket/warehouse/tbl%23fragment/",
                "s3://bucket/warehouse/tbl%3Falias=1/",
            ] {
                assert_ne!(key, IcebergPinKey::new(&Url::parse(distinct)?, metadata)?);
            }
        }
        Ok(())
    }

    #[test]
    fn iceberg_pin_key_distinguishes_metadata_stores_and_versions()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let root = Url::parse("s3://bucket/warehouse/tbl/")?;
        let key = IcebergPinKey::new(&root, Some("s3://bucket/metadata/v1.metadata.json"))?;
        for distinct in [
            "s3://other/metadata/v1.metadata.json",
            "gs://bucket/metadata/v1.metadata.json",
            "s3://bucket/metadata/v2.metadata.json",
        ] {
            assert_ne!(key, IcebergPinKey::new(&root, Some(distinct))?);
        }
        Ok(())
    }

    #[test]
    fn iceberg_pin_key_canonicalizes_scheme_and_trailing_slash()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let s3_url = Url::parse("s3://bucket/warehouse/tbl/")?;
        let s3a_url = Url::parse("s3a://bucket/warehouse/tbl")?;
        assert_eq!(
            IcebergPinKey::new(&s3_url, None)?,
            IcebergPinKey::new(&s3a_url, None)?
        );

        let abfs_url = Url::parse("abfs://cont@acct.dfs.core.windows.net/tbl/")?;
        let abfss_url = Url::parse("abfss://cont@acct.dfs.core.windows.net/tbl")?;
        assert_eq!(
            IcebergPinKey::new(
                &abfs_url,
                Some("abfs://cont@acct.dfs.core.windows.net/tbl/metadata/v1.metadata.json"),
            )?,
            IcebergPinKey::new(
                &abfss_url,
                Some("abfss://cont@acct.dfs.core.windows.net/tbl/metadata/v1.metadata.json"),
            )?
        );

        assert_ne!(
            IcebergPinKey::new(&s3_url, None)?,
            IcebergPinKey::new(
                &s3_url,
                Some("s3://bucket/warehouse/tbl/metadata/v1.metadata.json"),
            )?
        );
        Ok(())
    }

    fn rest_lakehouse_context(operation: LakehouseOperation) -> LakehouseExecutionContext {
        LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("memory:///rest_tbl/".to_string()),
            },
            operation,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        )
    }

    fn rest_write_test_inputs(
        operation: LakehouseOperation,
        snapshot_pins: Option<Arc<LakeSnapshotPins>>,
    ) -> Result<(IcebergWriteNode, Arc<dyn ExecutionPlan>, LogicalPlan)> {
        let mut field = datafusion::arrow::datatypes::Field::new(
            "id",
            datafusion::arrow::datatypes::DataType::Int32,
            false,
        );
        field.set_metadata(std::collections::HashMap::from([(
            "comment".to_string(),
            "source id".to_string(),
        )]));
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let logical_input = LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(datafusion_common::DFSchema::try_from(Arc::clone(&schema))?),
        });
        let physical_input: Arc<dyn ExecutionPlan> =
            Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema));
        let node = IcebergWriteNode::new(
            Arc::new(logical_input.clone()),
            IcebergWriteNodeOptions {
                output: CommandOutput::Empty,
                path: "memory:///rest_tbl/".to_string(),
                mode: SinkMode::Append,
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::OptionList {
                    items: vec![("path".to_string(), "memory:///rest_tbl/".to_string())],
                }],
                lakehouse_table: Some(rest_lakehouse_context(operation)),
                snapshot_pins,
                planned_metadata_location: None,
                defer_commit: false,
                rewrite_spec_id: None,
                target_file_size: None,
                preserve_input_partitions: false,
                rewrite_lineage: false,
                rewrite_sort: None,
            },
        )?;
        Ok((node, physical_input, logical_input))
    }

    #[tokio::test]
    async fn plan_iceberg_write_requires_metadata_location_for_existing_rest_table() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.runtime_env().register_object_store(
            datafusion::execution::object_store::ObjectStoreUrl::parse("memory:///")?.as_ref(),
            Arc::new(object_store::memory::InMemory::new()),
        );
        let (node, physical_input, logical_input) =
            rest_write_test_inputs(LakehouseOperation::Write, None)?;

        let result = plan_iceberg_write(
            &ctx.state(),
            logical_input.schema(),
            physical_input,
            node.options(),
        )
        .await;
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("catalog-authoritative Iceberg table has no metadata location")
        ));
        Ok(())
    }

    #[tokio::test]
    async fn plan_iceberg_write_skips_pointer_lookup_for_deferred_rest_create() -> Result<()> {
        use std::sync::atomic::Ordering;

        use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};

        let ctx = datafusion::prelude::SessionContext::new();
        let store = Arc::new(crate::io::test_store::TestStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        store.reject_list.store(true, Ordering::SeqCst);
        ctx.runtime_env().register_object_store(
            datafusion::execution::object_store::ObjectStoreUrl::parse("memory:///")?.as_ref(),
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        );
        let (node, physical_input, logical_input) = rest_write_test_inputs(
            LakehouseOperation::Create,
            Some(Arc::new(LakeSnapshotPins::default())),
        )?;

        let plan = plan_iceberg_write(
            &ctx.state(),
            logical_input.schema(),
            physical_input,
            node.options(),
        )
        .await?;
        let mut found_writer = false;
        plan.apply(|node| {
            if let Some(writer) = (node.as_ref() as &dyn std::any::Any)
                .downcast_ref::<crate::physical_plan::IcebergWriterExec>()
            {
                found_writer = true;
                let write_context = writer.write_context();
                assert!(write_context.base_table.is_none());
                assert!(write_context.requirements.is_empty());
                assert_eq!(write_context.writer_schema.fields().len(), 1);
                assert!(!write_context.writer_schema.fields()[0].required);
                assert!(write_context.writer_schema.fields()[0].doc.is_none());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(found_writer);
        assert!(store.gets.lock().is_ok_and(|gets| gets.is_empty()));
        Ok(())
    }

    #[test]
    fn iceberg_write_output_schema_and_changelog_procedure_effects() -> Result<()> {
        use sail_common_datafusion::lakeprocedure::{
            LakeProcedureEffects, LakeProcedureProvider, LakeProcedureResolution,
        };
        use sail_common_datafusion::lakesource::{LakeSource, WriteOutputKind};

        let source = IcebergLakeSource;
        assert_eq!(
            source.write_output_schema(WriteOutputKind::CreateTableAsSelect),
            CommandOutput::Count.schema()
        );
        assert!(
            source
                .write_output_schema(WriteOutputKind::Insert)
                .fields()
                .is_empty()
        );
        match source.get_procedure("create_changelog_view") {
            LakeProcedureResolution::Supported(procedure) => {
                assert_eq!(procedure.effects, LakeProcedureEffects::session_only());
            }
            other => {
                return plan_err!(
                    "unexpected procedure resolution for create_changelog_view: {other:?}"
                );
            }
        }
        Ok(())
    }
}
