// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};

use datafusion::arrow::datatypes::DataType;
use serde::{Deserialize, Serialize};

use super::{
    CatalogPartitionField, CatalogTableSort, LakehouseExecutionContext,
    ScopedTableStorageCredentials,
};

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct MigrationBackup {
    pub name: String,
    pub retain: bool,
}

/// A staged catalog definition, not a data-overwrite option. It may cross the
/// physical-plan codec boundary; any `initial_credentials` are skipped during
/// serialization and redacted in `Debug`.
#[derive(Clone, Serialize, Deserialize)]
pub struct TableReplacement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_backup: Option<MigrationBackup>,
    pub catalog_table: Vec<String>,
    pub authority: ReplacementAuthority,
    pub require_existing: bool,
    pub existing: bool,
    pub columns: Vec<(String, DataType, bool, BTreeMap<String, String>)>,
    pub location: String,
    pub format: String,
    pub partition_by: Vec<CatalogPartitionField>,
    pub sort_by: Vec<CatalogTableSort>,
    /// Original catalog bookkeeping at staging; replaced with authoritative effective
    /// properties by format preparation before the definition is published.
    pub properties: Vec<(String, String)>,
    /// Only properties explicitly supplied by this replacement request.
    pub property_updates: Vec<(String, String)>,
    pub is_external: bool,
    /// Initial temporary storage credentials returned by the catalog when staging
    /// the replacement. Never serialized into plans and always redacted in `Debug`.
    #[serde(skip)]
    pub initial_credentials: Option<Vec<ScopedTableStorageCredentials>>,
}

impl fmt::Debug for TableReplacement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableReplacement")
            .field("migration_backup", &self.migration_backup)
            .field("catalog_table", &self.catalog_table)
            .field("authority", &self.authority)
            .field("require_existing", &self.require_existing)
            .field("existing", &self.existing)
            .field("columns", &self.columns)
            .field("location", &self.location)
            .field("format", &self.format)
            .field("partition_by", &self.partition_by)
            .field("sort_by", &self.sort_by)
            .field("properties", &self.properties)
            .field("property_updates", &self.property_updates)
            .field("is_external", &self.is_external)
            .field(
                "initial_credentials",
                &self.initial_credentials.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl PartialEq for TableReplacement {
    fn eq(&self, other: &Self) -> bool {
        self.migration_backup == other.migration_backup
            && self.catalog_table == other.catalog_table
            && self.authority == other.authority
            && self.require_existing == other.require_existing
            && self.existing == other.existing
            && self.columns == other.columns
            && self.location == other.location
            && self.format == other.format
            && self.partition_by == other.partition_by
            && self.sort_by == other.sort_by
            && self.properties == other.properties
            && self.property_updates == other.property_updates
            && self.is_external == other.is_external
    }
}

impl Eq for TableReplacement {}

impl Hash for TableReplacement {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.migration_backup.hash(state);
        self.catalog_table.hash(state);
        self.authority.hash(state);
        self.require_existing.hash(state);
        self.existing.hash(state);
        self.columns.hash(state);
        self.location.hash(state);
        self.format.hash(state);
        self.partition_by.hash(state);
        self.sort_by.hash(state);
        self.properties.hash(state);
        self.property_updates.hash(state);
        self.is_external.hash(state);
    }
}

impl PartialOrd for TableReplacement {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            (
                &self.migration_backup,
                &self.catalog_table,
                &self.authority,
                &self.require_existing,
                &self.existing,
                &self.columns,
                &self.location,
            ),
            (
                &self.format,
                &self.partition_by,
                &self.sort_by,
                &self.properties,
                &self.property_updates,
                &self.is_external,
            ),
        )
            .partial_cmp(&(
                (
                    &other.migration_backup,
                    &other.catalog_table,
                    &other.authority,
                    &other.require_existing,
                    &other.existing,
                    &other.columns,
                    &other.location,
                ),
                (
                    &other.format,
                    &other.partition_by,
                    &other.sort_by,
                    &other.properties,
                    &other.property_updates,
                    &other.is_external,
                ),
            ))
    }
}

/// Catalog-reported columns and partition columns of an existing table, used only as
/// a fallback when no `_delta_log` snapshot exists at the table's storage location yet.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct ExistingCatalogSchema {
    pub columns: Vec<(String, DataType, bool, BTreeMap<String, String>)>,
    pub partition_by: Vec<String>,
}

/// Publication authority captured on the driver before any replacement data is written.
/// REST metadata is format JSON only, never the load response's access configuration.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "authority", rename_all = "kebab-case")]
pub enum ReplacementAuthority {
    Path {
        catalog_generation: u64,
        database_generation: u64,
        table_generation: u64,
    },
    IcebergRestExisting {
        metadata_json: String,
        metadata_location: String,
        execution: LakehouseExecutionContext,
    },
    IcebergRestStagedCreate {
        metadata_json: String,
        execution: LakehouseExecutionContext,
    },
    IcebergMetadataLocationCas {
        metadata_location: Option<String>,
        execution: LakehouseExecutionContext,
    },
    /// An in-place Delta table replacement committed directly to the table's Delta log
    /// (via the catalog's ratified commit API when catalog-managed, or to `_delta_log`
    /// otherwise), keeping the existing catalog entry and location.
    DeltaInPlaceReplace {
        /// Whether the replacement overwrites the table's definition (schema, partitioning,
        /// properties, comment, clustering) in addition to its data. `true` for `REPLACE TABLE`,
        /// `CREATE OR REPLACE TABLE ... AS SELECT`, and DataFrameWriterV2 `replace` /
        /// `createOrReplace`; `false` for V1 `saveAsTable(overwrite)`.
        replace_metadata: bool,
        execution: LakehouseExecutionContext,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        existing_catalog_schema: Option<ExistingCatalogSchema>,
    },
}

impl ReplacementAuthority {
    pub fn rest_metadata(&self) -> Option<&str> {
        match self {
            Self::Path { .. }
            | Self::IcebergMetadataLocationCas { .. }
            | Self::DeltaInPlaceReplace { .. } => None,
            Self::IcebergRestExisting { metadata_json, .. }
            | Self::IcebergRestStagedCreate { metadata_json, .. } => Some(metadata_json),
        }
    }

    pub fn is_metadata_location_cas(&self) -> bool {
        matches!(self, Self::IcebergMetadataLocationCas { .. })
    }

    pub fn metadata_location(&self) -> Option<&str> {
        match self {
            Self::Path { .. }
            | Self::IcebergRestStagedCreate { .. }
            | Self::DeltaInPlaceReplace { .. } => None,
            Self::IcebergRestExisting {
                metadata_location, ..
            } => Some(metadata_location.as_str()),
            Self::IcebergMetadataLocationCas {
                metadata_location, ..
            } => metadata_location.as_deref(),
        }
    }

    pub fn execution(&self) -> Option<&LakehouseExecutionContext> {
        match self {
            Self::Path { .. } => None,
            Self::IcebergRestExisting { execution, .. }
            | Self::IcebergRestStagedCreate { execution, .. }
            | Self::IcebergMetadataLocationCas { execution, .. }
            | Self::DeltaInPlaceReplace { execution, .. } => Some(execution),
        }
    }

    pub fn execution_mut(&mut self) -> Option<&mut LakehouseExecutionContext> {
        match self {
            Self::Path { .. } => None,
            Self::IcebergRestExisting { execution, .. }
            | Self::IcebergRestStagedCreate { execution, .. }
            | Self::IcebergMetadataLocationCas { execution, .. }
            | Self::DeltaInPlaceReplace { execution, .. } => Some(execution),
        }
    }
}
