// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::{TableType, provider_as_source};
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, SubqueryAlias, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{DFSchema, Result, TableReference, not_impl_err, plan_err};

use crate::catalog::delta::{DeltaCreatedVersion, DeltaProtocolInfo};
use crate::catalog::{
    CatalogPartitionField, CatalogTableColumnIdentity, ExistingCatalogSchema,
    LakehouseExecutionContext, TableColumnStatus, TableKind, TableStatus,
};
use crate::column_features::{ColumnFeatureKey, ColumnFeatures};
use crate::datasource::{
    DataSource, DeleteInfo, DeltaCheckConstraintExpr, MergeAssignment, MergeInfo, MergeIntoOptions,
    MergeMatchedAction, MergeMatchedClause, MergeNotMatchedBySourceAction,
    MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction, MergeNotMatchedByTargetClause,
    OptionLayer, RowLevelTarget, SourceInfo, UpdateAssignment, UpdateInfo,
};
use crate::lakeprocedure::LakeProcedureProvider;
use crate::lakerelation::LakeRelationProvider;
use crate::logical_expr::ExprWithSource;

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

/// Physical request for a lakehouse `DELETE` operation without requiring callers to construct a
/// DataFusion `LogicalPlan`.
#[derive(Debug, Clone)]
pub struct PhysicalDeleteRequest {
    pub source_info: SourceInfo,
    pub target: RowLevelTarget,
    pub table_alias: Option<String>,
    pub condition: Option<ExprWithSource>,
    pub case_sensitive: bool,
}

/// Physical request for a lakehouse `UPDATE` operation without requiring callers to construct a
/// DataFusion `LogicalPlan`.
#[derive(Debug, Clone)]
pub struct PhysicalUpdateRequest {
    pub source_info: SourceInfo,
    pub target: RowLevelTarget,
    pub table_alias: Option<String>,
    pub assignments: Vec<UpdateAssignment>,
    pub condition: Option<ExprWithSource>,
    pub case_sensitive: bool,
    pub generated_column_exprs: Vec<(String, Expr)>,
    pub check_constraint_exprs: Vec<DeltaCheckConstraintExpr>,
}

/// Physical request for a lakehouse `TRUNCATE TABLE` operation.
#[derive(Debug, Clone)]
pub struct PhysicalTruncateRequest {
    pub source_info: SourceInfo,
    pub target: RowLevelTarget,
}

/// Physical request for a lakehouse `MERGE INTO` operation without requiring callers to construct a
/// DataFusion `LogicalPlan`.
#[derive(Debug, Clone)]
pub struct PhysicalMergeRequest {
    pub target_source_info: SourceInfo,
    pub target: RowLevelTarget,
    pub target_alias: Option<String>,
    pub source_alias: Option<String>,
    pub source_plan: Arc<dyn ExecutionPlan>,
    pub with_schema_evolution: bool,
    pub merge_nested_type_coercion: bool,
    pub case_sensitive: bool,
    pub session_timezone: Arc<str>,
    pub write_fields: Option<arrow::datatypes::Fields>,
    pub source_column_aliases: Vec<(String, String)>,
    pub on_condition: ExprWithSource,
    pub matched_clauses: Vec<MergeMatchedClause>,
    pub not_matched_by_source_clauses: Vec<MergeNotMatchedBySourceClause>,
    pub not_matched_by_target_clauses: Vec<MergeNotMatchedByTargetClause>,
    pub join_key_pairs: Vec<(Expr, Expr)>,
    pub residual_predicates: Vec<Expr>,
    pub target_only_predicates: Vec<Expr>,
    pub generated_column_exprs: Vec<(String, Expr)>,
    pub default_column_exprs: Vec<(String, Expr)>,
    pub check_constraint_exprs: Vec<DeltaCheckConstraintExpr>,
}

#[derive(Debug)]
struct StreamingExecTableProvider {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl TableProvider for StreamingExecTableProvider {
    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(indices) = projection {
            let schema = self.plan.schema();
            let exprs: Vec<_> = indices
                .iter()
                .map(|&idx| {
                    let name = schema.field(idx).name().clone();
                    datafusion::physical_plan::projection::ProjectionExpr::new(
                        Arc::new(datafusion::physical_expr::expressions::Column::new(
                            &name, idx,
                        )),
                        name,
                    )
                })
                .collect();
            Ok(Arc::new(
                datafusion::physical_plan::projection::ProjectionExec::try_new(
                    exprs,
                    Arc::clone(&self.plan),
                )?,
            ))
        } else {
            Ok(Arc::clone(&self.plan))
        }
    }
}

/// Information needed by a lake source to convert an existing Parquet table
/// directory in-place into a lakehouse table (e.g. `CONVERT TO DELTA`).
#[derive(Debug, Clone)]
pub struct LakeSourceConvertToDeltaInfo {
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

/// Prepared in-place Parquet-to-Delta conversion and its deferred storage publication.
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
        operation: sail_common::table::SnapshotReferenceOperation,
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
        changes: Vec<sail_common::table::ColumnChange<DataType>>,
        case_sensitive: bool,
    },
    /// Alters table properties (SET/UNSET TBLPROPERTIES).
    ///
    /// `changes` is a list of `(key, value)` pairs where `value` is `Some(v)` to set a property,
    /// or `None` to unset/remove it. When `if_exists` is `false`, implementations MUST error if
    /// an UNSET key is not present on the table. When `if_exists` is `true`, UNSET for a missing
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

/// Kind of write operation whose output schema is queried from a storage provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WriteOutputKind {
    Insert,
    Delete,
    Update,
    Merge,
    CreateTableAsSelect,
}

/// Static write and maintenance capabilities exposed by a storage provider.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LakeWriteCapabilities {
    pub append: bool,
    pub overwrite: bool,
    pub conditional_overwrite: bool,
    pub replace_on: bool,
    pub replace_using: bool,
    pub delete: bool,
    pub update: bool,
    pub merge: bool,
    pub schema_evolution: bool,
    pub atomic_publication: bool,
    pub partition_writes: bool,
    pub check_constraints: bool,
    pub generated_columns: bool,
    pub identity_columns: bool,
    pub in_place_table_replace: bool,
    pub staged_table_replace: bool,
    pub liquid_clustering: bool,
    pub convert_to_format: bool,
    pub shallow_clone: bool,
    pub empty_string_partition_to_null: bool,
    pub allows_nullable_column_omission: bool,
    pub allows_positional_omittable_columns: bool,
    pub requires_absolute_location_url: bool,
    pub rejects_small_int_schema_evolution: bool,
}

/// Request sent to a storage provider to retrieve portable write planning requirements
/// (check constraints, generated columns, default column expressions, and option policies).
#[derive(Debug, Clone)]
pub struct LakeWriteRequirementsRequest {
    pub table_properties: Vec<(String, String)>,
    pub write_options: Vec<(String, String)>,
    pub schema: datafusion::arrow::datatypes::SchemaRef,
    pub kind: WriteOutputKind,
    pub is_replace: bool,
}

/// One check, not-null, or column invariant constraint requirement returned by a storage provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeCheckConstraint {
    pub name: String,
    pub expression: String,
    pub violation: crate::datasource::DeltaConstraintViolation,
}

/// One required input sort key returned by a storage provider for a write operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeWriteSortKey {
    pub column: String,
    pub descending: bool,
    pub nulls_first: bool,
}

/// Required input partitioning/distribution returned by a storage provider for a write operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LakeWriteDistribution {
    #[default]
    Unspecified,
    SinglePartition,
    HashPartitioned(Vec<String>),
}

/// Publication contract required by a storage provider for a write or table-creation operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LakeWritePublication {
    #[default]
    Direct,
    Atomic,
    Staged,
    InPlaceReplace,
}

/// Additional execution mutation categories declared by a storage provider for a write operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LakeWriteEffects {
    pub session: bool,
    pub catalog: bool,
    pub data: bool,
    pub external: bool,
}

/// Portable planning requirements returned by a storage provider for a write or table creation
/// operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LakeWriteRequirements {
    /// Table-level CHECK constraints and column-level NOT NULL or invariant constraints enforced
    /// on written rows, sorted in deterministic evaluation order.
    pub check_constraints: Vec<LakeCheckConstraint>,
    /// Generated columns `(column_name, sql_expression)` computed or validated on write.
    pub generated_columns: Vec<(String, String)>,
    /// Default column expressions `(column_name, sql_expression)` from storage metadata.
    pub default_columns: Vec<(String, String)>,
    /// Required input ordering for the write stream.
    pub required_ordering: Vec<LakeWriteSortKey>,
    /// Required input distribution for the write stream.
    pub required_distribution: LakeWriteDistribution,
    /// Storage publication mechanism required for this write.
    pub publication: LakeWritePublication,
    /// Additional execution effects beyond the default write effect.
    pub extra_effects: LakeWriteEffects,
}

/// A lakehouse data source with table metadata, write, and DDL semantics.
#[async_trait]
pub trait LakeSource: DataSource {
    /// Returns the static write capabilities supported by this storage provider.
    fn write_capabilities(&self) -> LakeWriteCapabilities {
        LakeWriteCapabilities::default()
    }

    /// Returns portable storage-specific write requirements (constraints, generated expressions,
    /// column defaults) derived from table metadata and options.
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
                LakeWritePublication::Atomic
            } else {
                LakeWritePublication::Direct
            },
            extra_effects: LakeWriteEffects::default(),
        })
    }

    /// Returns whether table-level type widening is enabled for the given table properties.
    fn type_widening_enabled(&self, _properties: &[(String, String)]) -> bool {
        false
    }

    /// Returns whether this storage provider supports a user-supplied read schema on load.
    fn supports_user_read_schema(&self) -> bool {
        true
    }

    /// Returns whether a single bare load path without path separators resolves as a catalog table
    /// identifier for this storage provider.
    fn resolves_single_path_as_table(&self) -> bool {
        false
    }

    /// Returns whether this storage provider can convert an existing table in `source_format`
    /// into this provider format (`CONVERT TO <format>`).
    fn supports_convert_from(&self, _source_format: &str) -> bool {
        false
    }

    /// Returns whether a write option key is per-write/ephemeral and must not be persisted into
    /// table properties during table creation.
    fn is_ephemeral_write_option(&self, _key: &str) -> bool {
        false
    }

    /// Returns the time-travel version option key used by this storage provider (for example
    /// `"versionAsOf"` or `"snapshotId"`).
    fn version_option_key(&self) -> &'static str {
        "versionAsOf"
    }

    /// Returns whether `CREATE TABLE ... LIKE` inherits user table properties and comments from a
    /// source table into this provider format.
    fn inherits_table_like_properties(&self) -> bool {
        false
    }

    /// Returns whether `CREATE TABLE ... LIKE` inherits a specific user table property key into
    /// this provider format.
    fn inherits_table_like_property(&self, _key: &str) -> bool {
        self.inherits_table_like_properties()
    }

    /// Returns the user-facing Arrow output schema for the given write operation kind.
    fn write_output_schema(
        &self,
        _kind: WriteOutputKind,
    ) -> datafusion::arrow::datatypes::SchemaRef {
        Arc::new(datafusion::arrow::datatypes::Schema::empty())
    }

    /// Returns whether merge planning should pre-compute an evolved target schema from source
    /// proposals given the resolved target table options/properties.
    fn pre_evolves_merge_target_schema(&self, _options: &[OptionLayer]) -> bool {
        false
    }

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
        mode: sail_common::table::CreateTableMode,
        options: LakeSourceCloneOptions,
    ) -> Result<LakeSourceClone> {
        let _ = (ctx, source, destination, mode, options);
        not_impl_err!("SHALLOW CLONE is not supported for '{}'", self.name())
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

    /// Plans a physical execution plan for a row-level `DELETE` operation.
    async fn plan_physical_delete(
        &self,
        ctx: &dyn Session,
        request: PhysicalDeleteRequest,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table_source = self.create_source(ctx, request.source_info).await?;
        let table_name = request
            .target
            .table_name
            .last()
            .cloned()
            .unwrap_or_else(|| "target".to_string());
        let mut target_plan = LogicalPlanBuilder::scan(table_name, table_source, None)?.build()?;
        if let Some(alias) = request.table_alias {
            target_plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(target_plan),
                TableReference::Bare {
                    table: Arc::from(alias),
                },
            )?);
        }
        let input_schema = target_plan.schema().clone();
        let resolved_target_field_names: Vec<String> = input_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let delete_info = DeleteInfo {
            target_plan: Arc::new(target_plan),
            target: request.target,
            condition: request.condition,
            input_schema,
            resolved_target_field_names,
            case_sensitive: request.case_sensitive,
        };
        let plan = self
            .plan_row_level_operation(ctx, RowLevelOperation::Delete(Box::new(delete_info)))
            .await?;
        ctx.create_physical_plan(&plan).await
    }

    /// Plans a physical execution plan for a row-level `UPDATE` operation.
    async fn plan_physical_update(
        &self,
        ctx: &dyn Session,
        request: PhysicalUpdateRequest,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table_source = self.create_source(ctx, request.source_info).await?;
        let table_name = request
            .target
            .table_name
            .last()
            .cloned()
            .unwrap_or_else(|| "target".to_string());
        let mut target_plan = LogicalPlanBuilder::scan(table_name, table_source, None)?.build()?;
        if let Some(alias) = request.table_alias {
            target_plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(target_plan),
                TableReference::Bare {
                    table: Arc::from(alias),
                },
            )?);
        }
        let input_schema = target_plan.schema().clone();
        let resolved_target_field_names: Vec<String> = input_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let update_info = UpdateInfo {
            target_plan: Arc::new(target_plan),
            target: request.target,
            condition: request.condition,
            assignments: request.assignments,
            input_schema,
            resolved_target_field_names,
            case_sensitive: request.case_sensitive,
            generated_column_exprs: request.generated_column_exprs,
            check_constraint_exprs: request.check_constraint_exprs,
        };
        let plan = self
            .plan_row_level_operation(ctx, RowLevelOperation::Update(Box::new(update_info)))
            .await?;
        ctx.create_physical_plan(&plan).await
    }

    /// Plans a physical execution plan for a row-level `TRUNCATE TABLE` operation.
    async fn plan_physical_truncate(
        &self,
        ctx: &dyn Session,
        request: PhysicalTruncateRequest,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table_source = self.create_source(ctx, request.source_info).await?;
        let table_name = request
            .target
            .table_name
            .last()
            .cloned()
            .unwrap_or_else(|| "target".to_string());
        let target_plan = LogicalPlanBuilder::scan(table_name, table_source, None)?.build()?;
        let plan = self
            .plan_row_level_operation(
                ctx,
                RowLevelOperation::Truncate {
                    target_plan: Arc::new(target_plan),
                    target: Box::new(request.target),
                },
            )
            .await?;
        ctx.create_physical_plan(&plan).await
    }

    /// Plans a physical execution plan for a row-level `MERGE INTO` operation.
    async fn plan_physical_merge(
        &self,
        ctx: &dyn Session,
        request: PhysicalMergeRequest,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let target_source = self.create_source(ctx, request.target_source_info).await?;
        let target_name = request
            .target
            .table_name
            .last()
            .cloned()
            .unwrap_or_else(|| "target".to_string());
        let mut target_plan =
            LogicalPlanBuilder::scan(target_name, target_source, None)?.build()?;
        if let Some(alias) = &request.target_alias {
            target_plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(target_plan),
                TableReference::Bare {
                    table: Arc::from(alias.as_str()),
                },
            )?);
        }
        let source_provider = provider_as_source(Arc::new(StreamingExecTableProvider {
            plan: request.source_plan,
        }));
        let source_table_name = request
            .source_alias
            .clone()
            .unwrap_or_else(|| "__sail_merge_source".to_string());
        let source_plan =
            LogicalPlanBuilder::scan(source_table_name, source_provider, None)?.build()?;
        let resolved_target_schema = target_plan.schema().clone();
        let resolved_source_schema = source_plan.schema().clone();
        let resolved_target_field_names: Vec<String> = resolved_target_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let resolved_source_field_names: Vec<String> = if request.source_column_aliases.is_empty() {
            resolved_source_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        } else {
            request
                .source_column_aliases
                .iter()
                .map(|(original, _)| original.clone())
                .collect()
        };
        let write_fields: arrow::datatypes::Fields = if let Some(explicit) = request.write_fields {
            explicit
        } else if request.with_schema_evolution {
            use datafusion_expr::ExprSchemable;
            let mut fields = resolved_target_schema.inner().fields().to_vec();
            let names_match = |a: &str, b: &str| {
                if request.case_sensitive {
                    a == b
                } else {
                    a.eq_ignore_ascii_case(b)
                }
            };
            let has_star_action = request
                .matched_clauses
                .iter()
                .any(|c| matches!(c.action, MergeMatchedAction::UpdateAll))
                || request
                    .not_matched_by_target_clauses
                    .iter()
                    .any(|c| matches!(c.action, MergeNotMatchedByTargetAction::InsertAll));
            if has_star_action {
                for (src_field, src_name) in resolved_source_schema
                    .inner()
                    .fields()
                    .iter()
                    .zip(resolved_source_field_names.iter())
                {
                    if !fields.iter().any(|f| names_match(f.name(), src_name)) {
                        fields.push(Arc::new(
                            src_field
                                .as_ref()
                                .clone()
                                .with_name(src_name.clone())
                                .with_nullable(true),
                        ));
                    }
                }
            }
            for clause in &request.matched_clauses {
                if let MergeMatchedAction::UpdateSet(assignments) = &clause.action {
                    for asgn in assignments {
                        if !fields.iter().any(|f| names_match(f.name(), &asgn.column))
                            && let Ok(dt) = asgn.value.get_type(&resolved_source_schema)
                        {
                            fields.push(Arc::new(arrow::datatypes::Field::new(
                                asgn.column.clone(),
                                dt,
                                true,
                            )));
                        }
                    }
                }
            }
            for clause in &request.not_matched_by_target_clauses {
                if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } =
                    &clause.action
                {
                    for (col, val) in columns.iter().zip(values.iter()) {
                        if !fields.iter().any(|f| names_match(f.name(), col))
                            && let Ok(dt) = val.get_type(&resolved_source_schema)
                        {
                            fields.push(Arc::new(arrow::datatypes::Field::new(
                                col.clone(),
                                dt,
                                true,
                            )));
                        }
                    }
                }
            }
            fields.into()
        } else {
            resolved_target_schema.inner().fields().clone()
        };
        let mut combined_fields = resolved_target_schema.inner().fields().to_vec();
        combined_fields.extend(resolved_source_schema.inner().fields().iter().cloned());
        let input_schema = Arc::new(DFSchema::try_from(arrow_schema::Schema::new(
            combined_fields,
        ))?);
        let original_source_names: Vec<String> = request
            .source_column_aliases
            .iter()
            .map(|(original, _)| original.clone())
            .collect();
        let identity_columns = extract_and_validate_merge_identity_columns(
            &resolved_target_schema,
            &resolved_target_field_names,
            &original_source_names,
            &request.matched_clauses,
            &request.not_matched_by_source_clauses,
            &request.not_matched_by_target_clauses,
            request.with_schema_evolution,
            request.case_sensitive,
        )?;
        let options = MergeIntoOptions {
            target_alias: request.target_alias,
            source_alias: request.source_alias,
            target: request.target,
            with_schema_evolution: request.with_schema_evolution,
            merge_nested_type_coercion: request.merge_nested_type_coercion,
            case_sensitive: request.case_sensitive,
            session_timezone: request.session_timezone,
            resolved_target_schema,
            resolved_source_schema,
            resolved_target_field_names,
            resolved_source_field_names,
            write_fields,
            source_column_aliases: request.source_column_aliases,
            on_condition: request.on_condition,
            matched_clauses: request.matched_clauses,
            not_matched_by_source_clauses: request.not_matched_by_source_clauses,
            not_matched_by_target_clauses: request.not_matched_by_target_clauses,
            join_key_pairs: request.join_key_pairs,
            residual_predicates: request.residual_predicates,
            target_only_predicates: request.target_only_predicates,
            generated_column_exprs: request.generated_column_exprs,
            identity_columns,
            default_column_exprs: request.default_column_exprs,
            check_constraint_exprs: request.check_constraint_exprs,
        };
        let info = MergeInfo {
            target: Arc::new(target_plan),
            source: Arc::new(source_plan),
            options,
            input_schema,
        };
        let plan = self
            .plan_row_level_operation(ctx, RowLevelOperation::Merge(Box::new(info)))
            .await?;
        ctx.create_physical_plan(&plan).await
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
    /// an UNSET key is not present on the table. When `if_exists` is `true`, UNSET for a missing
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

fn extract_and_validate_merge_identity_columns(
    target_schema: &DFSchema,
    target_names: &[String],
    source_names: &[String],
    matched: &[MergeMatchedClause],
    target_only: &[MergeNotMatchedBySourceClause],
    inserts: &[MergeNotMatchedByTargetClause],
    with_schema_evolution: bool,
    case_sensitive: bool,
) -> Result<Vec<(String, CatalogTableColumnIdentity)>> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            sail_common::utils::string::spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut identities = Vec::new();
    for (field, name) in target_schema.fields().iter().zip(target_names) {
        let features = ColumnFeatures::from_field(field);
        let has_identity = [
            ColumnFeatureKey::IdentityStart,
            ColumnFeatureKey::IdentityStep,
            ColumnFeatureKey::IdentityAllowExplicitInsert,
            ColumnFeatureKey::IdentityHighWaterMark,
        ]
        .into_iter()
        .any(|key| features.raw(key).is_some());
        if !has_identity {
            continue;
        }
        let identity = features.identity().ok_or_else(|| {
            datafusion_common::plan_datafusion_err!("Invalid identity metadata for `{name}`")
        })?;
        if field.data_type() != &DataType::Int64 || identity.step == 0 {
            return plan_err!("Identity column `{name}` requires BIGINT and a nonzero step");
        }
        if features
            .raw(ColumnFeatureKey::IdentityHighWaterMark)
            .is_some()
            && identity.high_water_mark.is_none()
        {
            return plan_err!("Invalid identity watermark for `{name}`");
        }
        if let Some(hwm) = identity.high_water_mark {
            let offset = i128::from(hwm) - i128::from(identity.start);
            if offset % i128::from(identity.step) != 0 || offset / i128::from(identity.step) < 0 {
                return plan_err!("Invalid identity watermark for `{name}`");
            }
        }
        let source_supplies_identity = source_names.iter().any(|source| names_equal(source, name));
        let assigns_identity = |assignments: &[MergeAssignment]| {
            assignments
                .iter()
                .any(|assignment| names_equal(&assignment.column, name))
        };
        if matched.iter().any(|clause| match &clause.action {
            MergeMatchedAction::UpdateAll => !with_schema_evolution || source_supplies_identity,
            MergeMatchedAction::UpdateSet(assignments) => assigns_identity(assignments),
            MergeMatchedAction::Delete => false,
        }) || target_only.iter().any(|clause| match &clause.action {
            MergeNotMatchedBySourceAction::UpdateSet(assignments) => assigns_identity(assignments),
            MergeNotMatchedBySourceAction::Delete => false,
        }) {
            return plan_err!("MERGE UPDATE cannot assign Delta identity column `{name}`");
        }
        for clause in inserts {
            let supplied = match &clause.action {
                MergeNotMatchedByTargetAction::InsertAll => {
                    if !source_supplies_identity && !with_schema_evolution {
                        return not_impl_err!(
                            "MERGE INSERT * omitting identity columns is not supported; use named columns or schema evolution"
                        );
                    }
                    source_supplies_identity
                }
                MergeNotMatchedByTargetAction::InsertColumns { columns, .. } => {
                    columns.iter().any(|column| names_equal(column, name))
                }
            };
            if supplied && !identity.allow_explicit_insert {
                return plan_err!(
                    "Providing values for GENERATED ALWAYS AS IDENTITY column `{name}` is not supported"
                );
            }
        }
        identities.push((field.name().clone(), identity));
    }
    Ok(identities)
}
