// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion_common::{Result, not_impl_err};

use crate::catalog::delta::{DeltaCreatedVersion, DeltaProtocolInfo};
use crate::catalog::{
    CatalogPartitionField, ExistingCatalogSchema, LakehouseExecutionContext, TableColumnStatus,
    TableKind, TableStatus,
};
use crate::column_features::ColumnFeatures;
use crate::datasource::{
    DataSource, DeleteInfo, MergeInfo, OptionLayer, RowLevelTarget, SourceInfo, UpdateInfo,
};
use crate::lakeprocedure::LakeProcedureProvider;
use crate::lakerelation::LakeRelationProvider;

/// A scan extended with the metadata fields requested by a query.
/// Ordinary data columns keep their original names and positions.
pub struct MetadataScan {
    pub source: Arc<dyn TableSource>,
    /// Spark file sources carry metadata through projections. Connector
    /// metadata is available only on the relation itself.
    pub through_projection: bool,
}

/// Catalog information requested from the table format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableMetadataRequest {
    Properties,
    Schema { extended: bool },
    ListColumns,
    Definition,
    ShowCreate,
}

impl TableMetadataRequest {
    pub fn is_definition(self) -> bool {
        matches!(self, Self::Definition | Self::ShowCreate)
    }
}

/// Metadata about an existing lake source needed during logical planning.
#[derive(Debug, Clone)]
pub struct LakeSourceMetadata {
    pub schema: SchemaRef,
    pub properties: Vec<(String, String)>,
    /// Authoritative partitioning when available, including `Some(vec![])` for unpartitioned tables.
    pub partition_by: Option<Vec<CatalogPartitionField>>,
    /// Ordered logical paths for SHOW CREATE. An empty list represents CLUSTER BY NONE.
    pub cluster_by: Option<Vec<Vec<String>>>,
}

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct CloneMetrics {
    pub source_table_size: i64,
    pub source_num_of_files: i64,
    pub num_removed_files: i64,
    pub num_copied_files: i64,
    pub removed_files_size: i64,
    pub copied_files_size: i64,
}

/// Options for selecting a source snapshot and overriding its table properties.
#[derive(Debug, Clone, Default)]
pub struct LakeSourceCloneOptions {
    pub version_as_of: Option<i64>,
    pub timestamp_as_of: Option<String>,
    pub properties: Vec<(String, String)>,
}

/// Best-effort storage maintenance to run only after successful publication.
pub type LakeSourcePostCommit = futures::future::BoxFuture<'static, ()>;

/// A validated clone snapshot and its deferred storage publication.
/// Preparation must not mutate storage. Publication must never delete shared data.
pub struct LakeSourceClone {
    pub metrics: Option<CloneMetrics>,
    pub metadata: LakeSourceMetadata,
    pub publish: futures::future::BoxFuture<'static, Result<()>>,
    /// Best-effort storage maintenance to run after successful publication.
    pub post_commit: LakeSourcePostCommit,
}

#[derive(
    Debug, Clone, Copy, Eq, PartialEq, PartialOrd, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum ConvertSource {
    Parquet,
    Iceberg,
}

/// A snapshot of immutable Parquet files with field IDs and typed partition values.
pub struct ConversionSnapshot {
    pub schema: SchemaRef,
    pub last_column_id: i32,
    pub partition_columns: Vec<String>,
    pub properties: HashMap<String, String>,
    pub files: Vec<ConversionFile>,
    /// Check the source version again under the catalog publication lock.
    pub verify: futures::future::BoxFuture<'static, Result<()>>,
}

pub struct ConversionFile {
    pub meta: object_store::ObjectMeta,
    pub partition_values: Vec<datafusion::common::ScalarValue>,
}

/// Information needed for in-place conversion into Delta.
#[derive(Debug, Clone)]
pub struct LakeSourceConvertToDeltaInfo {
    pub source: ConvertSource,
    pub path: String,
    pub collect_stats: bool,
    /// Declared partition columns (for path-based conversion with `PARTITIONED BY`,
    /// or inherited from catalog metadata for catalog table conversion).
    pub partition_columns: Vec<LakeSourceCreateTableColumn>,
    /// Authoritative table columns when converting a catalog table.
    pub table_columns: Option<Vec<LakeSourceCreateTableColumn>>,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
}

/// Prepared in-place Delta conversion and its deferred storage publication.
pub struct LakeSourceConvertToDelta {
    /// True if the target directory was already a valid Delta table (no-op).
    pub already_delta: bool,
    pub metadata: LakeSourceMetadata,
    pub publish: futures::future::BoxFuture<'static, Result<()>>,
    /// Best-effort storage maintenance to run after successful publication.
    pub post_commit: LakeSourcePostCommit,
}

/// A column definition used when catalog DDL asks a lake source to create
/// storage metadata before registering the catalog object.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct LakeSourceCreateTableColumn {
    pub metadata: std::collections::BTreeMap<String, String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
    pub default: Option<String>,
    pub generated_always_as: Option<String>,
    pub identity: Option<crate::catalog::CatalogTableColumnIdentity>,
}

impl From<&crate::catalog::TableColumnStatus> for LakeSourceCreateTableColumn {
    fn from(column: &crate::catalog::TableColumnStatus) -> Self {
        Self {
            metadata: column.metadata.clone(),
            name: column.name.clone(),
            data_type: column.data_type.clone(),
            nullable: column.nullable,
            comment: column.comment.clone(),
            default: column.default.clone(),
            generated_always_as: column.generated_always_as.clone(),
            identity: column.identity.clone(),
        }
    }
}

/// Delta-specific staging and in-place replacement metadata passed to
/// [`LakeSource::create_table_metadata`] or [`crate::datasource::SinkMode::CreateStagedTable`].
#[derive(
    Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, serde::Serialize, serde::Deserialize,
)]
pub struct DeltaCreateOptions {
    /// The ID of the staging table allocated by the catalog, when creating a staged table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_table_id: Option<String>,
    /// Opaque catalog-specific context identifying how the table was staged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_context: Option<String>,
    /// The Delta table properties that the catalog requires for the storage metadata of a
    /// table it staged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub required_properties: BTreeMap<String, String>,
    /// The Delta protocol that the catalog requires for the storage metadata of a table
    /// it staged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_protocol: Option<DeltaProtocolInfo>,
    /// Catalog-reported columns and partition columns of an existing table being replaced
    /// in place, used only as a fallback when no `_delta_log` snapshot exists yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_catalog_schema: Option<ExistingCatalogSchema>,
}

/// Information needed by a lake source to initialize storage metadata for a
/// plain catalog `CREATE TABLE` or staged table creation write.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct LakeSourceCreateTableInfo {
    pub path: String,
    pub columns: Vec<LakeSourceCreateTableColumn>,
    pub comment: Option<String>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub cluster_by: Option<Vec<Vec<String>>>,
    pub properties: Vec<(String, String)>,
    pub replace: bool,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub delta_create: Option<DeltaCreateOptions>,
}

impl LakeSourceCreateTableInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Storage metadata created by a lake source before catalog registration.
#[derive(Default)]
pub struct LakeSourceCreateTableResult {
    /// Best-effort storage maintenance to run only after catalog publication succeeds.
    pub post_commit: Option<LakeSourcePostCommit>,
    pub iceberg_display: Option<Box<crate::catalog::iceberg::IcebergTableDisplay>>,
    pub properties: Vec<(String, String)>,
    /// Authoritative schema and partitioning when registering an existing table.
    pub schema: Option<SchemaRef>,
    pub partition_by: Option<Vec<CatalogPartitionField>>,
    /// The first version of the Delta log created for a table that the catalog staged.
    pub created_metadata: Option<DeltaCreatedVersion>,
}

fn is_internal_storage_column_metadata_key(key: &str) -> bool {
    matches!(
        key,
        "delta.columnMapping.id"
            | "delta.columnMapping.physicalName"
            | "delta.columnMapping.nested.ids"
            | "parquet.field.id"
            | "parquet.field.nested.ids"
            | "PARQUET:field_id"
    )
}

pub fn apply_lake_source_metadata_to_table_status(
    status: &mut TableStatus,
    metadata: LakeSourceMetadata,
    refresh_properties: bool,
    case_sensitive: bool,
) {
    let TableKind::Table {
        columns,
        partition_by,
        properties,
        ..
    } = &mut status.kind
    else {
        return;
    };

    if let Some(inferred_partitions) = metadata.partition_by {
        *partition_by = inferred_partitions;
    }

    let partition_exact: HashSet<&str> = partition_by.iter().map(|p| p.column.as_str()).collect();
    let partition_ci: HashSet<String> = if case_sensitive {
        HashSet::new()
    } else {
        partition_by
            .iter()
            .map(|p| p.column.to_ascii_lowercase())
            .collect()
    };
    let old_columns = std::mem::take(columns);
    let mut exact_old: HashMap<&str, Vec<usize>> = HashMap::with_capacity(old_columns.len());
    let mut ci_old: HashMap<String, Vec<usize>> = if case_sensitive {
        HashMap::new()
    } else {
        HashMap::with_capacity(old_columns.len())
    };
    for (idx, col) in old_columns.iter().enumerate() {
        exact_old.entry(col.name.as_str()).or_default().push(idx);
        if !case_sensitive {
            ci_old
                .entry(col.name.to_ascii_lowercase())
                .or_default()
                .push(idx);
        }
    }
    let mut matched_old: HashSet<usize> = HashSet::with_capacity(old_columns.len());
    let refreshed: Vec<TableColumnStatus> = metadata
        .schema
        .fields()
        .iter()
        .map(|field| {
            let matched_idx = exact_old
                .get(field.name().as_str())
                .and_then(|indices| {
                    indices
                        .iter()
                        .copied()
                        .find(|idx| !matched_old.contains(idx))
                })
                .or_else(|| {
                    if case_sensitive {
                        None
                    } else {
                        ci_old
                            .get(&field.name().to_ascii_lowercase())
                            .and_then(|indices| {
                                indices
                                    .iter()
                                    .copied()
                                    .find(|idx| !matched_old.contains(idx))
                            })
                    }
                });
            let existing = matched_idx.and_then(|idx| {
                let col = old_columns.get(idx)?;
                matched_old.insert(idx);
                Some(col)
            });
            let features = ColumnFeatures::from_field(field.as_ref());
            let filtered_metadata: BTreeMap<String, String> = field
                .metadata()
                .iter()
                .filter(|(k, _)| !is_internal_storage_column_metadata_key(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let col_comment = features
                .comment()
                .or_else(|| field.metadata().get("doc").cloned())
                .or_else(|| existing.and_then(|c| c.comment.clone()));
            let is_partition = partition_exact.contains(field.name().as_str())
                || (!case_sensitive && partition_ci.contains(&field.name().to_ascii_lowercase()));
            TableColumnStatus {
                metadata: filtered_metadata,
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: col_comment,
                default: features.current_default(),
                generated_always_as: features.generation_expression(),
                identity: features.identity(),
                is_partition,
                is_bucket: existing.is_some_and(|c| c.is_bucket),
                is_cluster: existing.is_some_and(|c| c.is_cluster),
            }
        })
        .collect();

    *columns = refreshed;

    if refresh_properties {
        let authoritative_lower: HashSet<String> = metadata
            .properties
            .iter()
            .map(|(k, _)| k.to_ascii_lowercase())
            .collect();
        let retained_options: Vec<(String, String)> = properties
            .iter()
            .filter(|(k, _)| {
                k.starts_with("option.") && !authoritative_lower.contains(&k.to_ascii_lowercase())
            })
            .cloned()
            .collect();
        let mut updated_properties = metadata.properties;
        updated_properties.extend(retained_options);
        *properties = updated_properties;
    }
}

#[derive(Debug, Default)]
pub struct LakeSourceAlterTableResult {
    /// Current logical partition transforms after format metadata has committed.
    pub partition_by: Option<Vec<CatalogPartitionField>>,
    /// The lake source committed catalog metadata together with the format metadata.
    pub catalog_updated: bool,
    /// Committed schema for catalogs that keep a copy of the table's columns.
    pub schema: Option<SchemaRef>,
    /// Actual field names resolved by the format for ALTER COLUMN TYPE.
    pub resolved_column_path: Option<Vec<String>>,
    /// Property changes implied by the alteration, such as renamed statistics columns.
    pub properties: Vec<(String, String)>,
    /// Properties removed from the previous format metadata by the alteration.
    pub removed_properties: Vec<String>,
}

/// A row-level operation that requires lake-source-specific planning.
#[derive(Debug, Clone)]
pub enum RowLevelOperation {
    Truncate {
        target_plan: Arc<LogicalPlan>,
        target: Box<RowLevelTarget>,
    },
    Delete(Box<DeleteInfo>),
    Update(Box<UpdateInfo>),
    Merge(Box<MergeInfo>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum LakeSourceAlterTableOperation {
    AlterSnapshotReference {
        operation: sail_common::spec::SnapshotReferenceOperation,
    },
    AlterIdentifierFields {
        names: Vec<Vec<String>>,
        drop: bool,
    },
    AlterPartitionSpec {
        add: Option<(CatalogPartitionField, Option<String>)>,
        drop: Option<CatalogPartitionField>,
    },
    SetPartitioning {
        partition_by: Vec<CatalogPartitionField>,
    },
    SetWriteOrder {
        order: Vec<crate::catalog::CatalogSortField>,
        distribution: Option<String>,
        case_sensitive: bool,
    },
    SetLocation {
        location: String,
    },
    ReplaceColumns {
        schema: datafusion::arrow::datatypes::SchemaRef,
        case_sensitive: bool,
    },
    AlterColumns {
        changes: Vec<sail_common::spec::ColumnChange<DataType>>,
        case_sensitive: bool,
    },
    /// Alters table properties (SET/UNSET TBLPROPERTIES).
    ///
    /// `changes` is a list of `(key, value)` pairs where `value` is `Some(v)` to set a property,
    /// or `None` to unset/remove it. When `if_exists` is `false`, implementations MUST error if
    /// an UNSET key is not present on the table; when `if_exists` is `true`, UNSET for a missing
    /// key is a no-op. The implementation is responsible for committing these changes to the
    /// underlying table storage (e.g., writing a new Delta log entry).
    SetTableProperties {
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    },
    /// Alters the type of a table column.
    AlterColumnType {
        column_path: Vec<String>,
        data_type: DataType,
        metadata: Vec<(String, String)>,
        case_sensitive: bool,
    },
    /// Alters the default expression of a table column.
    AlterColumnDefault {
        column_path: Vec<String>,
        default: Option<String>,
    },
    /// Adds a CHECK constraint after the caller has validated existing rows.
    AddCheckConstraint {
        name: String,
        expression: String,
        validated_version: Option<i64>,
    },
    DropCheckConstraint {
        name: String,
        if_exists: bool,
    },
    /// Sets or clears Liquid Clustering columns (`ALTER TABLE ... CLUSTER BY (...)` / `NONE`).
    ClusterBy {
        columns: Vec<Vec<String>>,
        case_sensitive: bool,
    },
    /// Synchronizes a Delta IDENTITY column's high-water mark with existing table data.
    SyncIdentity {
        column_path: Vec<String>,
        case_sensitive: bool,
    },
}

/// Owned callback that invalidates format-specific table caches for `(provider_id, catalog_tables, locations)`.
pub type TableCacheInvalidator = Box<dyn Fn(&str, &[Vec<String>], &[&str]) + Send + Sync>;

/// A lakehouse data source with table metadata, DML, and DDL semantics.
#[async_trait]
pub trait LakeSource: DataSource {
    /// Returns an owned cache invalidation callback bound to `ctx` for catalog-level DDL
    /// (such as `RENAME TABLE`), or `None` when no relevant cache is active in this session.
    fn prepare_table_cache_invalidation(
        &self,
        _ctx: &TaskContext,
    ) -> Option<TableCacheInvalidator> {
        None
    }

    /// Append requested hidden fields to a regular read, leaving the cached source unchanged.
    fn with_metadata_columns(
        &self,
        _source: &dyn TableSource,
        _requested: &dyn Fn(&str, Option<&str>) -> bool,
    ) -> Result<Option<MetadataScan>> {
        Ok(None)
    }

    fn relation_provider(self: Arc<Self>) -> Option<Arc<dyn LakeRelationProvider>> {
        None
    }

    /// Whether the read options select a version of the table instead of its current version.
    fn selects_table_version(&self, _options: &[(String, String)]) -> bool {
        false
    }

    /// Whether a read with the given options pins a table snapshot for the statement.
    fn pins_snapshot(&self, options: &[(String, String)]) -> bool {
        !self.selects_table_version(options)
    }

    /// Whether the format supports widening a column to the incoming type.
    /// The writer still validates the table's protocol and properties.
    fn supports_type_widening(&self, _from: &DataType, _to: &DataType) -> bool {
        false
    }

    /// Returns whether CTAS writes can be pre-staged in the catalog before physical planning
    /// for the given session and write options.
    fn supports_staged_ctas(&self, _ctx: &dyn Session, _options: &[OptionLayer]) -> Result<bool> {
        Ok(false)
    }

    fn procedure_provider(self: Arc<Self>) -> Option<Arc<dyn LakeProcedureProvider>> {
        None
    }

    /// Infers table metadata for planning without requiring callers to construct a read source.
    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        Ok(LakeSourceMetadata {
            cluster_by: None,
            schema: self.infer_schema(ctx, info).await?,
            properties: vec![],
            partition_by: None,
        })
    }

    /// Infers table metadata from storage during catalog command execution
    /// (for example `DESCRIBE TABLE` and `LIST COLUMNS` when catalog column metadata is absent).
    async fn infer_table_metadata(
        &self,
        _ctx: &TaskContext,
        _path: &str,
        _lakehouse_table: Option<LakehouseExecutionContext>,
        _metadata_location: Option<String>,
        _request: TableMetadataRequest,
    ) -> Result<Option<LakeSourceMetadata>> {
        Ok(None)
    }

    /// Returns public table properties from the current storage metadata.
    /// Returns the current pinned or latest table version for optimistic concurrency checks.
    async fn current_table_version(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
    ) -> Result<Option<i64>> {
        Ok(None)
    }

    async fn table_properties(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Vec<(String, String)>> {
        Ok(self.infer_metadata(ctx, info).await?.properties)
    }

    /// Creates storage metadata for a plain catalog `CREATE TABLE` before the
    /// catalog object is registered. Lake sources that do not need storage metadata
    /// at DDL time can keep the default no-op.
    async fn create_table_metadata(
        &self,
        ctx: &TaskContext,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let _ = (ctx, info);
        Ok(LakeSourceCreateTableResult::default())
    }

    /// Prepares an independent log referencing the source snapshot's existing files.
    /// Resolve the source only when the destination requires a clone.
    async fn prepare_shallow_clone(
        &self,
        ctx: &TaskContext,
        source: futures::future::BoxFuture<'_, Result<String>>,
        destination: &str,
        mode: sail_common::spec::CreateTableMode,
        options: LakeSourceCloneOptions,
    ) -> Result<LakeSourceClone> {
        let _ = (ctx, source, destination, mode, options);
        not_impl_err!("SHALLOW CLONE is not supported for '{}'", self.name())
    }

    async fn conversion_snapshot(
        &self,
        ctx: &TaskContext,
        url: url::Url,
    ) -> Result<ConversionSnapshot> {
        let _ = (ctx, url);
        not_impl_err!(
            "Conversion snapshots are not supported for '{}'",
            self.name()
        )
    }

    /// Prepares an in-place conversion of Parquet files into a lakehouse table.
    async fn prepare_convert_to_delta(
        &self,
        ctx: &TaskContext,
        info: LakeSourceConvertToDeltaInfo,
    ) -> Result<LakeSourceConvertToDelta> {
        let _ = (ctx, info);
        not_impl_err!("CONVERT TO DELTA is not supported for '{}'", self.name())
    }

    /// Atomically creates or replaces an empty lakehouse table from a staged catalog replacement.
    async fn replace_empty_table(
        &self,
        ctx: &TaskContext,
        replacement: crate::catalog::TableReplacement,
    ) -> Result<()> {
        let _ = (ctx, replacement);
        not_impl_err!(
            "empty table replacement is not supported for '{}'",
            self.name()
        )
    }

    /// Creates a logical plan for a row-level operation.
    async fn plan_row_level_operation(
        &self,
        ctx: &dyn Session,
        operation: RowLevelOperation,
    ) -> Result<LogicalPlan> {
        let _ = ctx;
        match operation {
            RowLevelOperation::Truncate { .. } => not_impl_err!(
                "TRUNCATE TABLE is not yet implemented for lake source '{}'",
                self.name()
            ),
            RowLevelOperation::Delete(_) => not_impl_err!(
                "DELETE is not yet implemented for lake source '{}'",
                self.name()
            ),
            RowLevelOperation::Update(_) => not_impl_err!(
                "UPDATE is not yet implemented for lake source '{}'",
                self.name()
            ),
            RowLevelOperation::Merge(_) => not_impl_err!(
                "MERGE is not yet implemented for lake source '{}'",
                self.name()
            ),
        }
    }

    /// Alters storage metadata for an existing lake source.
    async fn alter_table(
        &self,
        ctx: &TaskContext,
        path: &str,
        operation: LakeSourceAlterTableOperation,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<LakeSourceAlterTableResult> {
        let _ = lakehouse_table;
        let runtime_env = ctx.runtime_env();
        match operation {
            LakeSourceAlterTableOperation::AlterSnapshotReference { .. }
            | LakeSourceAlterTableOperation::AlterIdentifierFields { .. }
            | LakeSourceAlterTableOperation::AlterPartitionSpec { .. }
            | LakeSourceAlterTableOperation::SetPartitioning { .. }
            | LakeSourceAlterTableOperation::SetWriteOrder { .. }
            | LakeSourceAlterTableOperation::SetLocation { .. }
            | LakeSourceAlterTableOperation::ReplaceColumns { .. }
            | LakeSourceAlterTableOperation::AlterColumns { .. } => not_impl_err!(
                "Column alteration not supported for lake source '{}'",
                self.name()
            ),
            LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
                self.alter_table_properties(runtime_env, path, changes, if_exists)
                    .await
            }
            LakeSourceAlterTableOperation::AlterColumnType {
                column_path,
                data_type,
                metadata,
                ..
            } => {
                self.alter_table_column_type(runtime_env, path, column_path, data_type, metadata)
                    .await
            }
            LakeSourceAlterTableOperation::AlterColumnDefault {
                column_path,
                default,
            } => {
                self.alter_table_column_default(runtime_env, path, column_path, default)
                    .await
            }
            LakeSourceAlterTableOperation::AddCheckConstraint { .. }
            | LakeSourceAlterTableOperation::DropCheckConstraint { .. } => {
                not_impl_err!(
                    "CHECK constraint alteration not supported for lake source '{}'",
                    self.name()
                )
            }
            LakeSourceAlterTableOperation::ClusterBy { .. } => {
                not_impl_err!(
                    "CLUSTER BY alteration not supported for lake source '{}'",
                    self.name()
                )
            }
            LakeSourceAlterTableOperation::SyncIdentity { .. } => {
                not_impl_err!(
                    "[DELTA_IDENTITY_COLUMNS_ALTER_NON_DELTA_FORMAT] ALTER TABLE ALTER COLUMN SYNC IDENTITY is only supported by Delta."
                )
            }
        }?;
        Ok(LakeSourceAlterTableResult::default())
    }

    /// Alters table properties (SET/UNSET TBLPROPERTIES).
    ///
    /// `changes` is a list of `(key, value)` pairs where `value` is `Some(v)` to set a property,
    /// or `None` to unset/remove it. When `if_exists` is `false`, implementations MUST error if
    /// an UNSET key is not present on the table; when `if_exists` is `true`, UNSET for a missing
    /// key is a no-op. The implementation is responsible for committing these changes to the
    /// underlying table storage (e.g., writing a new Delta log entry).
    async fn alter_table_properties(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        path: &str,
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    ) -> Result<()> {
        let _ = (runtime_env, path, changes, if_exists);
        not_impl_err!(
            "Table properties alteration not supported for lake source '{}'",
            self.name()
        )
    }

    /// Alters the type of a table column.
    async fn alter_table_column_type(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        path: &str,
        column_path: Vec<String>,
        data_type: DataType,
        metadata: Vec<(String, String)>,
    ) -> Result<()> {
        let _ = (runtime_env, path, column_path, data_type, metadata);
        not_impl_err!(
            "Column type alteration not supported for lake source '{}'",
            self.name()
        )
    }

    /// Alters the default expression of a table column.
    async fn alter_table_column_default(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        path: &str,
        column_path: Vec<String>,
        default: Option<String>,
    ) -> Result<()> {
        let _ = (runtime_env, path, column_path, default);
        not_impl_err!(
            "Column default alteration not supported for lake source '{}'",
            self.name()
        )
    }
}
