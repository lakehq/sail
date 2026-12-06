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
