// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::LogicalPlan;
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

/// Metadata about an existing lake source needed during logical planning.
#[derive(Debug, Clone)]
pub struct LakeSourceMetadata {
    pub schema: SchemaRef,
    pub properties: Vec<(String, String)>,
    /// Authoritative partitioning when available, including `Some(vec![])` for unpartitioned tables.
    pub partition_by: Option<Vec<CatalogPartitionField>>,
    /// `None` = keep existing catalog comment; `Some(None)` = table has no comment;
    /// `Some(Some(s))` = authoritative table comment from storage log (including `Some(Some(""))`).
    pub comment: Option<Option<String>>,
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

/// A validated zero-copy snapshot and its deferred storage publication.
/// Preparation must not mutate storage. Publication must never delete shared data.
pub struct LakeSourceClone {
    pub metrics: Option<CloneMetrics>,
    pub metadata: LakeSourceMetadata,
    pub publish: futures::future::BoxFuture<'static, Result<()>>,
    /// Best-effort storage maintenance to run after successful publication.
    pub post_commit: futures::future::BoxFuture<'static, ()>,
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
    pub post_commit: futures::future::BoxFuture<'static, ()>,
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
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LakeSourceCreateTableResult {
    pub properties: Vec<(String, String)>,
    /// Authoritative schema and partitioning when registering an existing table.
    pub schema: Option<SchemaRef>,
    pub partition_by: Option<Vec<CatalogPartitionField>>,
    pub comment: Option<Option<String>>,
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

pub fn preserve_declared_timestamp_timezone(
    existing: &DataType,
    inferred: &DataType,
    case_sensitive: bool,
) -> DataType {
    use sail_common::utils::string::spark_case_insensitive_name_key;

    if crate::variant::is_marked_variant_storage_type(existing)
        || crate::variant::is_marked_variant_storage_type(inferred)
    {
        return inferred.clone();
    }
    match (existing, inferred) {
        (DataType::Timestamp(u1, Some(declared_tz)), DataType::Timestamp(u2, Some(_)))
            if u1 == u2 =>
        {
            DataType::Timestamp(*u2, Some(Arc::clone(declared_tz)))
        }
        (DataType::Struct(old_fields), DataType::Struct(new_fields)) => {
            let mut exact_old: HashMap<&str, Vec<usize>> = HashMap::with_capacity(old_fields.len());
            let mut ci_old: HashMap<String, Vec<usize>> = if case_sensitive {
                HashMap::new()
            } else {
                HashMap::with_capacity(old_fields.len())
            };
            for (idx, of) in old_fields.iter().enumerate() {
                exact_old.entry(of.name().as_str()).or_default().push(idx);
                if !case_sensitive {
                    ci_old
                        .entry(spark_case_insensitive_name_key(of.name()))
                        .or_default()
                        .push(idx);
                }
            }
            let mut matched_old: HashSet<usize> = HashSet::with_capacity(old_fields.len());
            let fields = new_fields
                .iter()
                .map(|nf| {
                    if crate::variant::is_variant_storage_field(nf) {
                        return Arc::clone(nf);
                    }
                    let matched_idx = exact_old
                        .get(nf.name().as_str())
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
                                    .get(&spark_case_insensitive_name_key(nf.name()))
                                    .and_then(|indices| {
                                        indices
                                            .iter()
                                            .copied()
                                            .find(|idx| !matched_old.contains(idx))
                                    })
                            }
                        });
                    if let Some(idx) = matched_idx
                        && let Some(of) = old_fields.get(idx)
                    {
                        matched_old.insert(idx);
                        let dt = preserve_declared_timestamp_timezone(
                            of.data_type(),
                            nf.data_type(),
                            case_sensitive,
                        );
                        Arc::new(nf.as_ref().clone().with_data_type(dt))
                    } else {
                        Arc::clone(nf)
                    }
                })
                .collect::<Vec<_>>();
            DataType::Struct(fields.into())
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::List(new_e),
        ) if !crate::variant::is_variant_storage_field(new_e) => {
            let dt = preserve_declared_timestamp_timezone(
                old_e.data_type(),
                new_e.data_type(),
                case_sensitive,
            );
            DataType::List(Arc::new(new_e.as_ref().clone().with_data_type(dt)))
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::LargeList(new_e),
        ) if !crate::variant::is_variant_storage_field(new_e) => {
            let dt = preserve_declared_timestamp_timezone(
                old_e.data_type(),
                new_e.data_type(),
                case_sensitive,
            );
            DataType::LargeList(Arc::new(new_e.as_ref().clone().with_data_type(dt)))
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::FixedSizeList(new_e, size),
        ) if !crate::variant::is_variant_storage_field(new_e) => {
            let dt = preserve_declared_timestamp_timezone(
                old_e.data_type(),
                new_e.data_type(),
                case_sensitive,
            );
            DataType::FixedSizeList(Arc::new(new_e.as_ref().clone().with_data_type(dt)), *size)
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::ListView(new_e),
        ) if !crate::variant::is_variant_storage_field(new_e) => {
            let dt = preserve_declared_timestamp_timezone(
                old_e.data_type(),
                new_e.data_type(),
                case_sensitive,
            );
            DataType::ListView(Arc::new(new_e.as_ref().clone().with_data_type(dt)))
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::LargeListView(new_e),
        ) if !crate::variant::is_variant_storage_field(new_e) => {
            let dt = preserve_declared_timestamp_timezone(
                old_e.data_type(),
                new_e.data_type(),
                case_sensitive,
            );
            DataType::LargeListView(Arc::new(new_e.as_ref().clone().with_data_type(dt)))
        }
        (DataType::Map(old_entries, _), DataType::Map(new_entries, sorted)) => {
            if let (DataType::Struct(old_kv), DataType::Struct(new_kv)) =
                (old_entries.data_type(), new_entries.data_type())
                && let ([ok, ov], [nk, nv]) = (old_kv.as_ref(), new_kv.as_ref())
            {
                let k_dt = if crate::variant::is_variant_storage_field(nk) {
                    nk.data_type().clone()
                } else {
                    preserve_declared_timestamp_timezone(
                        ok.data_type(),
                        nk.data_type(),
                        case_sensitive,
                    )
                };
                let v_dt = if crate::variant::is_variant_storage_field(nv) {
                    nv.data_type().clone()
                } else {
                    preserve_declared_timestamp_timezone(
                        ov.data_type(),
                        nv.data_type(),
                        case_sensitive,
                    )
                };
                let updated_kv = vec![
                    Arc::new(nk.as_ref().clone().with_data_type(k_dt)),
                    Arc::new(nv.as_ref().clone().with_data_type(v_dt)),
                ];
                DataType::Map(
                    Arc::new(
                        new_entries
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(updated_kv.into())),
                    ),
                    *sorted,
                )
            } else {
                inferred.clone()
            }
        }
        _ => inferred.clone(),
    }
}

pub fn apply_lake_source_metadata_to_table_status(
    status: &mut TableStatus,
    metadata: LakeSourceMetadata,
    refresh_properties: bool,
    case_sensitive: bool,
) {
    use sail_common::utils::string::spark_case_insensitive_name_key;

    let TableKind::Table {
        columns,
        comment,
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
            .map(|p| spark_case_insensitive_name_key(&p.column))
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
                .entry(spark_case_insensitive_name_key(&col.name))
                .or_default()
                .push(idx);
        }
    }
    let mut matched_old: HashSet<usize> = HashSet::with_capacity(old_columns.len());

    let has_authoritative_table_comment = metadata.comment.is_some();
    *columns = metadata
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
                            .get(&spark_case_insensitive_name_key(field.name()))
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
            let data_type = match existing {
                Some(prev) if !crate::variant::is_variant_storage_field(field.as_ref()) => {
                    preserve_declared_timestamp_timezone(
                        &prev.data_type,
                        field.data_type(),
                        case_sensitive,
                    )
                }
                _ => field.data_type().clone(),
            };
            let col_comment = features
                .comment()
                .or_else(|| field.metadata().get("doc").cloned())
                .or_else(|| {
                    if !has_authoritative_table_comment {
                        existing.and_then(|c| c.comment.clone())
                    } else {
                        None
                    }
                });
            let is_partition = partition_exact.contains(field.name().as_str())
                || (!case_sensitive
                    && partition_ci.contains(&spark_case_insensitive_name_key(field.name())));
            TableColumnStatus {
                metadata: filtered_metadata,
                name: field.name().clone(),
                data_type,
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

    if let Some(authoritative_comment) = metadata.comment {
        *comment = authoritative_comment;
    }

    if refresh_properties {
        let authoritative_lower: HashSet<String> = metadata
            .properties
            .iter()
            .map(|(k, _)| k.to_lowercase())
            .collect();
        let retained_options: Vec<(String, String)> = properties
            .iter()
            .filter(|(k, _)| {
                k.starts_with("option.") && !authoritative_lower.contains(&k.to_lowercase())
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
}

/// A lakehouse data source with table metadata, DML, and DDL semantics.
#[async_trait]
pub trait LakeSource: DataSource {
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
            schema: self.infer_schema(ctx, info).await?,
            properties: vec![],
            partition_by: None,
            comment: None,
        })
    }

    /// Infers table metadata from storage during catalog command execution
    /// (for example `DESCRIBE TABLE` and `LIST COLUMNS` when catalog column metadata is absent).
    async fn infer_table_metadata(
        &self,
        _ctx: &TaskContext,
        _path: &str,
        _lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<Option<LakeSourceMetadata>> {
        Ok(None)
    }

    /// Returns public table properties from the current storage metadata.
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
    ) -> Result<LakeSourceClone> {
        let _ = (ctx, source, destination, mode);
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
