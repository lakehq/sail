// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::common::Result;

use super::{
    entries, files, history, manifests, metadata_log_entries, partitions, position_deletes, refs,
    snapshots,
};
use crate::spec::{ManifestContentType, TableMetadata};
use crate::table::Table;
use crate::table::files::{EntrySelection, ManifestScope, SnapshotScope};

/// Metadata relations owned by an Iceberg table rather than by its catalog.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum IcebergMetadataRelationType {
    /// Manifest entries in the current snapshot, including their add/delete status and sequence
    /// lineage.
    Entries,
    /// Live data and delete content files referenced by the current snapshot.
    Files,
    /// The data-file subset of [`Self::Files`].
    DataFiles,
    /// The position- and equality-delete-file subset of [`Self::Files`].
    DeleteFiles,
    /// The snapshot log of states that were current, annotated with current ancestry.
    History,
    /// The retained metadata JSON log, followed by the current metadata JSON file.
    MetadataLogEntries,
    /// All valid snapshots retained in the current table metadata.
    Snapshots,
    /// Named snapshot branches and tags together with their retention policies.
    Refs,
    /// Manifest-list entries referenced by the current snapshot.
    Manifests,
    /// Current-snapshot content-file metrics aggregated by projected field count and partition tuple.
    Partitions,
    /// Data files reachable across all retained snapshots; a file may appear more than once.
    AllDataFiles,
    /// Delete files reachable across all retained snapshots; a file may appear more than once.
    AllDeleteFiles,
    /// Data and delete files reachable across all retained snapshots.
    AllFiles,
    /// Manifest-list entries across all retained snapshots, including the referencing snapshot.
    AllManifests,
    /// Manifest entries across all retained snapshots.
    AllEntries,
    /// Individual positional-delete records applicable to the current snapshot, not merely
    /// delete-file descriptors.
    PositionDeletes,
}

impl IcebergMetadataRelationType {
    /// All metadata relation types.
    pub(crate) const ALL: &'static [Self] = &[
        Self::Entries,
        Self::Files,
        Self::DataFiles,
        Self::DeleteFiles,
        Self::History,
        Self::MetadataLogEntries,
        Self::Snapshots,
        Self::Refs,
        Self::Manifests,
        Self::Partitions,
        Self::AllDataFiles,
        Self::AllDeleteFiles,
        Self::AllFiles,
        Self::AllManifests,
        Self::AllEntries,
        Self::PositionDeletes,
    ];

    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|relation_type| relation_type.name().eq_ignore_ascii_case(name))
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Entries => "entries",
            Self::Files => "files",
            Self::DataFiles => "data_files",
            Self::DeleteFiles => "delete_files",
            Self::History => "history",
            Self::MetadataLogEntries => "metadata_log_entries",
            Self::Snapshots => "snapshots",
            Self::Refs => "refs",
            Self::Manifests => "manifests",
            Self::Partitions => "partitions",
            Self::AllDataFiles => "all_data_files",
            Self::AllDeleteFiles => "all_delete_files",
            Self::AllFiles => "all_files",
            Self::AllManifests => "all_manifests",
            Self::AllEntries => "all_entries",
            Self::PositionDeletes => "position_deletes",
        }
    }

    pub(crate) fn is_supported(self) -> bool {
        let _ = self;
        true
    }

    pub(crate) fn unsupported_reason(self) -> String {
        format!(
            "Iceberg metadata table '{}' is recognized but not implemented",
            self.name()
        )
    }

    /// Whether this metadata table is scoped to a single snapshot and supports time travel
    /// (`VERSION AS OF` / `TIMESTAMP AS OF`).
    pub(crate) fn supports_time_travel(self) -> bool {
        matches!(
            self,
            Self::Entries
                | Self::Files
                | Self::DataFiles
                | Self::DeleteFiles
                | Self::Manifests
                | Self::Partitions
                | Self::PositionDeletes
        )
    }

    /// Whether this metadata table scans manifest entries across worker partitions.
    pub(crate) fn uses_manifest_entry_scan(self) -> bool {
        matches!(
            self,
            Self::Entries
                | Self::Files
                | Self::DataFiles
                | Self::DeleteFiles
                | Self::AllDataFiles
                | Self::AllDeleteFiles
                | Self::AllFiles
                | Self::AllEntries
                | Self::PositionDeletes
        )
    }

    pub(super) fn manifest_scan_config(
        self,
        snapshot_id: Option<i64>,
    ) -> Result<(ManifestScope, EntrySelection)> {
        let single_snapshot = snapshot_id.map_or(SnapshotScope::Current, SnapshotScope::Snapshot);
        match self {
            Self::Files => Ok((
                ManifestScope {
                    snapshots: single_snapshot,
                    content: None,
                },
                EntrySelection::live(),
            )),
            Self::DataFiles => Ok((
                ManifestScope {
                    snapshots: single_snapshot,
                    content: Some(ManifestContentType::Data),
                },
                EntrySelection::live_data(),
            )),
            Self::DeleteFiles => Ok((
                ManifestScope {
                    snapshots: single_snapshot,
                    content: Some(ManifestContentType::Deletes),
                },
                EntrySelection::live_deletes(),
            )),
            Self::AllFiles => Ok((
                ManifestScope {
                    snapshots: SnapshotScope::All,
                    content: None,
                },
                EntrySelection::live(),
            )),
            Self::AllDataFiles => Ok((
                ManifestScope {
                    snapshots: SnapshotScope::All,
                    content: Some(ManifestContentType::Data),
                },
                EntrySelection::live_data(),
            )),
            Self::AllDeleteFiles => Ok((
                ManifestScope {
                    snapshots: SnapshotScope::All,
                    content: Some(ManifestContentType::Deletes),
                },
                EntrySelection::live_deletes(),
            )),
            Self::Entries => Ok((
                ManifestScope {
                    snapshots: single_snapshot,
                    content: None,
                },
                EntrySelection::all(),
            )),
            Self::AllEntries => Ok((
                ManifestScope {
                    snapshots: SnapshotScope::All,
                    content: None,
                },
                EntrySelection::all(),
            )),
            Self::PositionDeletes => Ok((
                ManifestScope {
                    snapshots: single_snapshot,
                    content: Some(ManifestContentType::Deletes),
                },
                EntrySelection::live_position_deletes(),
            )),
            other => Err(datafusion::common::DataFusionError::Internal(format!(
                "Iceberg metadata table '{}' does not use a manifest entry scan",
                other.name()
            ))),
        }
    }

    pub(super) fn schema(self, metadata: &TableMetadata) -> Result<Arc<ArrowSchema>> {
        match self {
            Self::History => Ok(history::schema()),
            Self::MetadataLogEntries => Ok(metadata_log_entries::schema()),
            Self::Snapshots => Ok(snapshots::schema()),
            Self::Refs => Ok(refs::schema()),
            Self::Manifests => Ok(manifests::schema()),
            Self::AllManifests => Ok(manifests::all_manifests_schema()),
            Self::Files
            | Self::DataFiles
            | Self::DeleteFiles
            | Self::AllFiles
            | Self::AllDataFiles
            | Self::AllDeleteFiles => files::schema(metadata),
            Self::Entries | Self::AllEntries => entries::schema(metadata),
            Self::Partitions => partitions::schema(metadata),
            Self::PositionDeletes => position_deletes::schema(metadata),
        }
    }

    pub(crate) async fn record_batch(
        self,
        table: &Table,
        snapshot_id: Option<i64>,
    ) -> Result<RecordBatch> {
        let single_snapshot = snapshot_id.map_or(SnapshotScope::Current, SnapshotScope::Snapshot);
        match self {
            Self::History => history::batch(table.metadata()),
            Self::MetadataLogEntries => {
                metadata_log_entries::batch(table.metadata(), table.metadata_location())
            }
            Self::Refs => refs::batch(table.metadata()),
            Self::Snapshots => snapshots::batch(table.metadata()),
            Self::Manifests => manifests::batch(table, single_snapshot).await,
            Self::AllManifests => manifests::all_manifests_batch(table).await,
            Self::Partitions => partitions::batch(table, single_snapshot).await,
            other => Err(datafusion::common::DataFusionError::Internal(format!(
                "{} requires a manifest entry scan",
                other.name()
            ))),
        }
    }
}
