// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_expr::LogicalPlan;
pub use sail_common::spec::{ColumnChange, CreateTableMode};
use sail_common_datafusion::catalog::delta::DeltaProtocolInfo;
pub use sail_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform};
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
    TemporaryViewSource, ViewResolutionContext,
};
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, CatalogResult};

/// Options for creating a database in a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateDatabaseOptions {
    pub comment: Option<String>,
    pub location: Option<String>,
    pub if_not_exists: bool,
    pub properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropDatabaseOptions {
    pub if_exists: bool,
    pub cascade: bool,
}

/// Options for altering a database (namespace) in a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum AlterDatabaseOptions {
    SetProperties { properties: Vec<(String, String)> },
    UnsetProperties { keys: Vec<String>, if_exists: bool },
    SetLocation { location: String },
}

/// Only these namespace properties back case-insensitive SQL fields. All other
/// keys must retain the catalog's exact spelling.
pub fn namespace_property_key(key: &str) -> &str {
    match key.trim() {
        key if key.eq_ignore_ascii_case("comment") => "comment",
        key if key.eq_ignore_ascii_case("location") => "location",
        _ => key,
    }
}

impl AlterDatabaseOptions {
    pub fn validate(&self) -> CatalogResult<()> {
        let check_location = |location: &str| {
            if location.is_empty() {
                return Err(CatalogError::InvalidArgument(
                    "Database location cannot be empty".into(),
                ));
            }
            Ok(())
        };
        match self {
            Self::SetProperties { properties } => {
                let mut seen = HashSet::new();
                for (key, value) in properties {
                    let key = namespace_property_key(key);
                    if !seen.insert(key) {
                        return Err(CatalogError::InvalidArgument(format!(
                            "Duplicate database property key: {key}"
                        )));
                    }
                    if key == "location" {
                        check_location(value)?;
                    }
                }
            }
            Self::SetLocation { location } => check_location(location)?,
            Self::UnsetProperties { .. } => {}
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTableOptions {
    pub columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub constraints: Vec<CatalogTableConstraint>,
    pub location: Option<String>,
    pub format: String,
    pub partition_by: Vec<CatalogPartitionField>,
    pub sort_by: Vec<CatalogTableSort>,
    pub bucket_by: Option<CatalogTableBucketBy>,
    #[serde(default)]
    pub cluster_by: Option<Vec<Vec<String>>>,
    #[serde(default)]
    pub mode: CreateTableMode,
    pub properties: Vec<(String, String)>,
    pub is_external: bool,
    #[serde(default)]
    pub is_write_precondition: bool,
}

/// The state of a table that the catalog stages before the table is created.
#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct StagedTableCreate {
    /// The ID of the staging table allocated by the catalog, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_table_id: Option<String>,
    /// Opaque catalog-specific context identifying how the table was staged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_context: Option<String>,
    /// The table properties for the storage metadata and the table in the catalog.
    #[serde(default)]
    pub properties: Vec<(String, String)>,
    /// The Delta table properties that the catalog requires for the staged table,
    /// enforced after Delta property canonicalization and option/table-property merging.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub required_properties: BTreeMap<String, String>,
    /// The Delta protocol that the catalog requires for the storage metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_protocol: Option<DeltaProtocolInfo>,
}

pub enum StageTableOptions {
    Definition(CreateTableOptions),
    IcebergMigration {
        definition: CreateTableOptions,
        source: Box<sail_common_datafusion::catalog::TableKind>,
        backup: sail_common_datafusion::catalog::MigrationBackup,
    },
    DeltaConvert {
        definition: CreateTableOptions,
        source: Box<sail_common_datafusion::catalog::TableKind>,
    },
    ShallowClone {
        default_location: String,
        location: Option<String>,
        mode: CreateTableMode,
        is_external: bool,
    },
}

impl From<CreateTableOptions> for StageTableOptions {
    fn from(options: CreateTableOptions) -> Self {
        Self::Definition(options)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CreateTableMetadataRequirement {
    None,
    LakeSource { mode: LakeSourceCreateMetadataMode },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LakeSourceCreateMetadataMode {
    PathManaged,
    CatalogCoordinated,
}

pub fn plain_lakehouse_create_table_metadata_requirement(
    options: &CreateTableOptions,
) -> CreateTableMetadataRequirement {
    if options.is_write_precondition {
        return CreateTableMetadataRequirement::None;
    }
    if options.format.eq_ignore_ascii_case("delta")
        || options.format.eq_ignore_ascii_case("iceberg")
    {
        CreateTableMetadataRequirement::LakeSource {
            mode: LakeSourceCreateMetadataMode::PathManaged,
        }
    } else {
        CreateTableMetadataRequirement::None
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTableColumnOptions {
    /// Arrow field metadata, including logical type identity.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub metadata: std::collections::BTreeMap<String, String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
    pub default: Option<String>,
    pub generated_always_as: Option<String>,
    pub identity: Option<CatalogTableColumnIdentity>,
}

/// Preserve column features in the serializable metadata of a staged replacement.
pub fn pack_replacement_columns(
    columns: Vec<CreateTableColumnOptions>,
) -> Vec<(String, DataType, bool, BTreeMap<String, String>)> {
    use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeaturesBuilder};
    columns
        .into_iter()
        .map(|mut column| {
            if let Some(comment) = column.comment {
                column.metadata.entry("comment".into()).or_insert(comment);
            }
            if let Some(default) = column.default {
                column
                    .metadata
                    .entry(ColumnFeatureKey::CurrentDefault.as_str().into())
                    .or_insert(default);
            }
            if let Some(expr) = column.generated_always_as {
                column
                    .metadata
                    .entry(ColumnFeatureKey::GenerationExpression.as_str().into())
                    .or_insert(expr);
            }
            if let Some(identity) = &column.identity {
                for (k, v) in ColumnFeaturesBuilder::new().with_identity(identity).build() {
                    column.metadata.entry(k).or_insert(v);
                }
            }
            (
                column.name,
                column.data_type,
                column.nullable,
                column.metadata,
            )
        })
        .collect()
}

impl From<&Field> for CreateTableColumnOptions {
    fn from(field: &Field) -> Self {
        let features = sail_common_datafusion::column_features::ColumnFeatures::from_field(field);
        Self {
            metadata: field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            name: field.name().clone(),
            data_type: field.data_type().clone(),
            nullable: field.is_nullable(),
            comment: field
                .metadata()
                .get("comment")
                .or_else(|| field.metadata().get("doc"))
                .cloned(),
            default: features.current_default(),
            generated_always_as: features.generation_expression(),
            identity: features.identity(),
        }
    }
}

impl From<&CreateTableColumnOptions>
    for sail_common_datafusion::lakesource::LakeSourceCreateTableColumn
{
    fn from(column: &CreateTableColumnOptions) -> Self {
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

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropTableOptions {
    pub if_exists: bool,
    pub purge: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateViewOptions {
    pub resolution_context: Option<ViewResolutionContext>,
    pub columns: Vec<CreateViewColumnOptions>,
    pub definition: String,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateViewColumnOptions {
    pub name: String,
    /// Name produced by the query before applying the view's declared column list.
    #[serde(default)]
    pub query_name: Option<String>,
    /// Metadata needed to distinguish logical types sharing the same Arrow representation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub type_metadata: Vec<(String, String)>,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTemporaryViewOptions<I = Arc<LogicalPlan>> {
    pub input: I,
    pub columns: Vec<CreateTemporaryViewColumnOptions>,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
    /// The data source backing the view, if it was created with `USING`.
    pub source: Option<TemporaryViewSource>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTemporaryViewColumnOptions {
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropViewOptions {
    pub if_exists: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropTemporaryViewOptions {
    pub if_exists: bool,
}

/// Options for altering a table in a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum AlterTableOptions {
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
        order: Vec<sail_common_datafusion::catalog::CatalogSortField>,
        distribution: Option<String>,
        #[serde(default)]
        case_sensitive: bool,
    },
    SetLocation {
        location: String,
    },
    ReplaceColumns {
        fields: datafusion::arrow::datatypes::Fields,
        #[serde(default)]
        case_sensitive: bool,
    },
    AlterColumns {
        changes: Vec<sail_common::spec::ColumnChange<DataType>>,
        #[serde(default)]
        case_sensitive: bool,
    },
    SetTableProperties {
        properties: Vec<(String, String)>,
    },
    UnsetTableProperties {
        keys: Vec<String>,
        if_exists: bool,
    },
    AlterColumnType {
        name: Vec<String>,
        data_type: DataType,
        #[serde(default)]
        metadata: Vec<(String, String)>,
        #[serde(default)]
        case_sensitive: bool,
    },
    AlterColumnDefault {
        name: Vec<String>,
        default: Option<String>,
    },
    DropCheckConstraint {
        name: String,
        if_exists: bool,
    },
    AddCheckConstraint {
        name: String,
        expression: String,
        #[serde(default)]
        validated_version: Option<i64>,
    },
    ClusterBy {
        columns: Vec<Vec<String>>,
        #[serde(default)]
        case_sensitive: bool,
    },
    SyncIdentity {
        name: Vec<String>,
        #[serde(default)]
        case_sensitive: bool,
    },
}

impl From<&AlterTableOptions>
    for sail_common_datafusion::lakesource::LakeSourceAlterTableOperation
{
    fn from(options: &AlterTableOptions) -> Self {
        use sail_common_datafusion::lakesource::LakeSourceAlterTableOperation;
        match options {
            AlterTableOptions::AlterSnapshotReference { operation } => {
                LakeSourceAlterTableOperation::AlterSnapshotReference {
                    operation: operation.clone(),
                }
            }
            AlterTableOptions::AlterIdentifierFields { names, drop } => {
                LakeSourceAlterTableOperation::AlterIdentifierFields {
                    names: names.clone(),
                    drop: *drop,
                }
            }
            AlterTableOptions::AlterPartitionSpec { add, drop } => {
                LakeSourceAlterTableOperation::AlterPartitionSpec {
                    add: add.clone(),
                    drop: drop.clone(),
                }
            }
            AlterTableOptions::SetPartitioning { partition_by } => {
                LakeSourceAlterTableOperation::SetPartitioning {
                    partition_by: partition_by.clone(),
                }
            }
            AlterTableOptions::SetWriteOrder {
                order,
                distribution,
                case_sensitive,
            } => LakeSourceAlterTableOperation::SetWriteOrder {
                order: order.clone(),
                distribution: distribution.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::SetLocation { location } => {
                LakeSourceAlterTableOperation::SetLocation {
                    location: location.clone(),
                }
            }
            AlterTableOptions::ReplaceColumns {
                fields,
                case_sensitive,
            } => LakeSourceAlterTableOperation::ReplaceColumns {
                schema: std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(
                    fields.clone(),
                )),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::AlterColumns {
                changes,
                case_sensitive,
            } => LakeSourceAlterTableOperation::AlterColumns {
                changes: changes.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::SetTableProperties { properties } => {
                LakeSourceAlterTableOperation::SetTableProperties {
                    changes: properties
                        .iter()
                        .map(|(key, value)| (key.clone(), Some(value.clone())))
                        .collect(),
                    if_exists: false,
                }
            }
            AlterTableOptions::UnsetTableProperties { keys, if_exists } => {
                LakeSourceAlterTableOperation::SetTableProperties {
                    changes: keys.iter().map(|key| (key.clone(), None)).collect(),
                    if_exists: *if_exists,
                }
            }
            AlterTableOptions::AlterColumnType {
                name,
                data_type,
                metadata,
                case_sensitive,
            } => LakeSourceAlterTableOperation::AlterColumnType {
                column_path: name.clone(),
                data_type: data_type.clone(),
                metadata: metadata.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::AlterColumnDefault { name, default } => {
                LakeSourceAlterTableOperation::AlterColumnDefault {
                    column_path: name.clone(),
                    default: default.clone(),
                }
            }
            AlterTableOptions::DropCheckConstraint { name, if_exists } => {
                LakeSourceAlterTableOperation::DropCheckConstraint {
                    name: name.clone(),
                    if_exists: *if_exists,
                }
            }
            AlterTableOptions::AddCheckConstraint {
                name,
                expression,
                validated_version,
            } => LakeSourceAlterTableOperation::AddCheckConstraint {
                name: name.clone(),
                expression: expression.clone(),
                validated_version: *validated_version,
            },
            AlterTableOptions::ClusterBy {
                columns,
                case_sensitive,
            } => LakeSourceAlterTableOperation::ClusterBy {
                columns: columns.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::SyncIdentity {
                name,
                case_sensitive,
            } => LakeSourceAlterTableOperation::SyncIdentity {
                column_path: name.clone(),
                case_sensitive: *case_sensitive,
            },
        }
    }
}

#[derive(Debug, Clone)]
pub enum PartitionFileFormat {
    Inherit,
    Explicit(String),
    /// Hive text input/output classes without a SerDe to distinguish CSV, JSON, or text.
    HiveText,
    /// Hive text input/output classes with `LazySimpleSerDe`, readable as text but not as CSV.
    HiveLazySimple,
}

impl PartitionFileFormat {
    pub fn resolve(&self, table_format: &str) -> String {
        let format = match self {
            Self::Explicit(format) => format.as_str(),
            Self::HiveText if !matches!(table_format, "csv" | "json") => "text",
            Self::HiveLazySimple if table_format == "csv" => "LazySimpleSerDe",
            Self::HiveLazySimple => "text",
            Self::HiveText | Self::Inherit => table_format,
        };
        match format {
            "textfile" => "text".to_string(),
            format => format.to_string(),
        }
    }
}

/// A registered file-table partition. Values follow the table partition column order.
#[derive(Debug, Clone)]
pub struct CatalogFilePartition {
    /// Time zone in the partition storage descriptor for interpreting timestamp values.
    pub time_zone: Option<String>,
    pub values: Vec<String>,
    pub location: Option<String>,
    pub format: PartitionFileFormat,
    /// Reader options declared in the partition storage descriptor.
    pub read_options: Vec<(String, String)>,
}

/// Input for registering a file-table partition in a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateFilePartitionOptions {
    /// Raw partition values in the table partition column order.
    pub values: Vec<String>,
    /// Partition storage location.
    pub location: Option<String>,
    /// Effective writer options used to validate concurrently registered partitions.
    #[serde(default)]
    pub expected_options: Vec<(String, String)>,
}
