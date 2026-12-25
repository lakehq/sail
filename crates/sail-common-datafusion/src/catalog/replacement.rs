// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use datafusion::arrow::datatypes::DataType;
use serde::{Deserialize, Serialize};

use super::{CatalogPartitionField, CatalogTableSort, LakehouseExecutionContext};

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct MigrationBackup {
    pub name: String,
    pub retain: bool,
}

/// A staged catalog definition, not a data-overwrite option. It is pure
/// serializable IR and may cross the physical-plan codec boundary.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TableReplacement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_backup: Option<MigrationBackup>,
    pub catalog_table: Vec<String>,
    pub authority: ReplacementAuthority,
    pub require_existing: bool,
    pub existing: bool,
    pub columns: Vec<(String, DataType, bool, BTreeMap<String, String>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub location: String,
    pub format: String,
    pub partition_by: Vec<CatalogPartitionField>,
    pub sort_by: Vec<CatalogTableSort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_by: Option<Vec<Vec<String>>>,
    /// Original catalog bookkeeping at staging; replaced with authoritative effective
    /// properties by format preparation before the definition is published.
    pub properties: Vec<(String, String)>,
    /// Only properties explicitly supplied by this replacement request.
    pub property_updates: Vec<(String, String)>,
    pub is_external: bool,
}

/// Finalized table definition metadata produced by storage publication while the
/// catalog holds its replacement lock or reservation.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TableReplacementMetadata {
    pub columns: Vec<(String, DataType, bool, BTreeMap<String, String>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub properties: Vec<(String, String)>,
}

impl TableReplacement {
    pub fn apply_published_metadata(&mut self, metadata: TableReplacementMetadata) {
        self.columns = metadata.columns;
        self.comment = metadata.comment;
        self.partition_by = metadata.partition_by;
        self.properties = metadata.properties;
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
        /// A concurrent create satisfies CREATE TABLE IF NOT EXISTS.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ignore_if_exists: bool,
        metadata_location: Option<String>,
        execution: LakehouseExecutionContext,
    },
    /// The catalog discovers tables from storage. A committed log may precede
    /// the catalog entry and is itself the publication of the table.
    DeltaLogDiscovery {
        execution: LakehouseExecutionContext,
    },
    DeltaCatalogMetadataSync {
        /// Provider-specific table identity/version observed at staging time:
        /// - HMS: stringified `Table.id` (when present)
        /// - Glue: `Table.version_id` (when present)
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_version: Option<String>,
        execution: LakehouseExecutionContext,
    },
}

impl ReplacementAuthority {
    pub fn rest_metadata(&self) -> Option<&str> {
        match self {
            Self::Path { .. }
            | Self::IcebergMetadataLocationCas { .. }
            | Self::DeltaLogDiscovery { .. }
            | Self::DeltaCatalogMetadataSync { .. } => None,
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
            | Self::DeltaLogDiscovery { .. }
            | Self::DeltaCatalogMetadataSync { .. } => None,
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
            | Self::DeltaLogDiscovery { execution }
            | Self::DeltaCatalogMetadataSync { execution, .. } => Some(execution),
        }
    }
}
