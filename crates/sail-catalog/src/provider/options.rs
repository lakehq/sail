// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_expr::LogicalPlan;
pub use sail_common::spec::{ColumnChange, CreateTableMode};
use sail_common_datafusion::catalog::delta::{DeltaCreatedVersion, DeltaProtocolInfo};
pub use sail_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform};
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
    TableStorageCredentials, TemporaryViewSource,
};
use serde::{Deserialize, Serialize};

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
    pub mode: CreateTableMode,
    pub properties: Vec<(String, String)>,
    pub is_external: bool,
    #[serde(default)]
    pub is_write_precondition: bool,
    /// The state of the table when the catalog stages it before it is created.
    #[serde(default)]
    pub staged: Option<Box<StagedTableCreate>>,
}

/// The state of a table that the catalog stages before the table is created.
/// The catalog plans it, and the storage metadata created for the table is added to it
/// before the table is created in the catalog.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct StagedTableCreate {
    /// The ID of the staging table allocated by the catalog, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_table_id: Option<String>,
    /// The table properties for the storage metadata and the table in the catalog.
    #[serde(default)]
    pub properties: Vec<(String, String)>,
    /// The Delta table properties that the catalog requires for the staged table,
    /// enforced after Delta property canonicalization and option/table-property merging.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub required_properties: BTreeMap<String, String>,
    /// The Delta protocol that the catalog requires for the storage metadata.
    pub required_protocol: Option<DeltaProtocolInfo>,
    /// The first version of the Delta log created for the table.
    pub created_metadata: Option<DeltaCreatedVersion>,
    /// Initial temporary storage credentials returned by the catalog when staging the
    /// table. Never serialized into plans and always redacted in `Debug`.
    #[serde(skip)]
    pub initial_credentials: Option<TableStorageCredentials>,
}

impl fmt::Debug for StagedTableCreate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedTableCreate")
            .field("staging_table_id", &self.staging_table_id)
            .field("properties", &self.properties)
            .field("required_properties", &self.required_properties)
            .field("required_protocol", &self.required_protocol)
            .field("created_metadata", &self.created_metadata)
            .field(
                "initial_credentials",
                &self.initial_credentials.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

#[derive(PartialEq, Eq, Hash, PartialOrd)]
struct StagedTableCreateStructuralFields<'a> {
    staging_table_id: &'a Option<String>,
    properties: &'a Vec<(String, String)>,
    required_properties: &'a BTreeMap<String, String>,
    required_protocol: &'a Option<DeltaProtocolInfo>,
    created_metadata: &'a Option<DeltaCreatedVersion>,
}

impl StagedTableCreate {
    #[inline]
    fn structural_fields(&self) -> StagedTableCreateStructuralFields<'_> {
        let Self {
            staging_table_id,
            properties,
            required_properties,
            required_protocol,
            created_metadata,
            initial_credentials: _,
        } = self;
        StagedTableCreateStructuralFields {
            staging_table_id,
            properties,
            required_properties,
            required_protocol,
            created_metadata,
        }
    }
}

impl PartialEq for StagedTableCreate {
    fn eq(&self, other: &Self) -> bool {
        self.structural_fields() == other.structural_fields()
    }
}

impl Eq for StagedTableCreate {}

impl Hash for StagedTableCreate {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.structural_fields().hash(state);
    }
}

impl PartialOrd for StagedTableCreate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.structural_fields()
            .partial_cmp(&other.structural_fields())
    }
}

pub enum StageTableOptions {
    Definition(CreateTableOptions),
    /// Replacing an existing table that the statement already resolved, avoiding a duplicate
    /// catalog lookup and preserving the statement's resolved lakehouse context.
    ResolvedReplace {
        definition: CreateTableOptions,
        existing: Box<sail_common_datafusion::catalog::TableStatus>,
        resolved: Box<crate::lakehouse::LakehouseResolvedTable>,
        replace_metadata: bool,
    },
    IcebergMigration {
        definition: CreateTableOptions,
        source: Box<sail_common_datafusion::catalog::TableKind>,
        backup: sail_common_datafusion::catalog::MigrationBackup,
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

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropTableOptions {
    pub if_exists: bool,
    pub purge: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateViewOptions {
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
            AlterTableOptions::AddCheckConstraint { name, expression } => {
                LakeSourceAlterTableOperation::AddCheckConstraint {
                    name: name.clone(),
                    expression: expression.clone(),
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum PartitionFileFormat {
    Inherit,
    Explicit(String),
    /// Hive text input/output classes without a SerDe to distinguish CSV, JSON, or text.
    HiveText,
}

impl PartitionFileFormat {
    pub fn resolve(&self, table_format: &str) -> String {
        let format = match self {
            Self::Explicit(format) => format.as_str(),
            Self::HiveText if !matches!(table_format, "csv" | "json") => "text",
            Self::HiveText | Self::Inherit => table_format,
        };
        match format {
            "textfile" => "text".to_string(),
            format => format.to_string(),
        }
    }
}

/// A registered file-table partition. Values follow the table's partition-column order.
#[derive(Debug, Clone)]
pub struct CatalogFilePartition {
    pub values: Vec<String>,
    pub location: Option<String>,
    pub format: PartitionFileFormat,
    /// Reader options declared in the partition storage descriptor.
    pub read_options: Vec<(String, String)>,
}
