// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use sail_common_datafusion::catalog::iceberg::IcebergTableDisplay;
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use serde::{Deserialize, Serialize};

use crate::error::CatalogError;
use crate::lakehouse::{LakehouseCapability, TableStorageCredentialsUpdate};
use crate::provider::{AlterTableOptions, CreateTableColumnOptions, CreateTableOptions};

/// Opaque optimistic concurrency revision token for a mirrored catalog table entry.
///
/// Examples:
/// - AWS Glue: `Table.version_id`
/// - Memory: monotonic `{catalog_gen}:{database_gen}:{table_gen}`
/// - HMS: deterministic snapshot fingerprint of table id / metadata pointer / parameters
/// - Unity External: `{table_id}:{updated_at}`
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MirrorRevision(pub String);

impl MirrorRevision {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Capabilities describing how a metadata-mirror catalog represents and
/// synchronizes lakehouse table metadata.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Hash)]
pub struct MetadataMirrorCapabilities {
    /// Publishes rich Iceberg display metadata (field IDs, additional locations)
    /// alongside the metadata pointer (e.g. AWS Glue).
    pub iceberg_table_display: bool,
    /// Mirrors Iceberg snapshot summary properties alongside the metadata pointer (e.g. HMS).
    pub iceberg_snapshot_properties: bool,
    /// Supports registration-based Iceberg import/migration (e.g. HMS).
    pub iceberg_import_registration: bool,
    /// Owns an authoritative Iceberg metadata pointer for pointer-based GC (e.g. HMS, Glue).
    pub iceberg_pointer_gc: bool,
    /// Supports catalog-managed staged creation for Iceberg CTAS (e.g. AWS Glue).
    pub catalog_managed_create: bool,
}

impl MetadataMirrorCapabilities {
    pub fn push_lakehouse_capabilities(&self, out: &mut Vec<LakehouseCapability>) {
        if self.catalog_managed_create {
            out.push(LakehouseCapability::CatalogManagedCreate);
        }
        if self.iceberg_import_registration {
            out.push(LakehouseCapability::IcebergImportRegistration);
        }
        if self.iceberg_table_display {
            out.push(LakehouseCapability::IcebergTableDisplay);
        }
        if self.iceberg_snapshot_properties {
            out.push(LakehouseCapability::IcebergSnapshotProperties);
        }
        if self.iceberg_pointer_gc {
            out.push(LakehouseCapability::IcebergPointerGarbageCollection);
        }
    }
}

/// Readback policy applied by [`super::MetadataMirrorCoordinator`] when a single-attempt
/// mirror mutation fails with an uncertain transport/timeout/5xx error.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub enum MirrorReadbackPolicy {
    /// Confirm success only if readback shows the target pointer (or a successor whose
    /// `previous_metadata_location` equals the target). Otherwise always return
    /// `CatalogError::CommitStateUnknown` because an in-flight timed-out RPC may still
    /// commit after readback observes the previous pointer (AWS Glue semantics).
    #[default]
    ConfirmTargetOrUnknown,
    /// Confirm success if readback shows the target pointer; if readback shows the
    /// exact previous pointer (for update) or missing entry (for create), surface the
    /// original write error; otherwise return `CatalogError::CommitStateUnknown`
    /// (HMS semantics).
    ConfirmTargetOrUnchanged,
}

/// Normalized snapshot of an existing table or view entry in a metadata-mirror catalog.
///
/// [`super::MetadataMirrorPort::load_mirror_entry`] populates lightweight metadata
/// (`revision`, `is_view`, `is_iceberg`, `location`, metadata pointers, and any
/// `provider_snapshot`) without performing extra RPCs or full schema/status decoding.
/// Callers that need full [`TableStatus`] or vended credentials call
/// [`super::MetadataMirrorPort::hydrate_mirror_entry`] after pre-checks pass.
#[derive(Clone)]
pub struct MirrorTableEntry {
    pub status: Option<TableStatus>,
    pub revision: MirrorRevision,
    pub is_view: bool,
    pub is_iceberg: bool,
    pub location: Option<String>,
    pub observed_metadata_location: Option<String>,
    pub previous_metadata_location: Option<String>,
    pub initial_credentials: TableStorageCredentialsUpdate,
    /// Optional provider-native snapshot captured during `load_mirror_entry` so a
    /// subsequent `hydrate_mirror_entry` or `cas_update_mirror_entry` can reuse
    /// provider-private fields without a redundant remote read.
    pub provider_snapshot: Option<Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for MirrorTableEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MirrorTableEntry")
            .field("name", &self.status.as_ref().map(|s| s.name.as_str()))
            .field("revision", &self.revision)
            .field("is_view", &self.is_view)
            .field("is_iceberg", &self.is_iceberg)
            .field("location", &self.location)
            .field(
                "observed_metadata_location",
                &self.observed_metadata_location,
            )
            .field(
                "previous_metadata_location",
                &self.previous_metadata_location,
            )
            .field("initial_credentials", &self.initial_credentials)
            .field("has_provider_snapshot", &self.provider_snapshot.is_some())
            .finish()
    }
}

impl MirrorTableEntry {
    pub fn location(&self) -> Option<&str> {
        self.location
            .as_deref()
            .or_else(|| self.status.as_ref().and_then(|s| s.kind.location()))
    }

    pub fn properties(&self) -> &[(String, String)] {
        match self.status.as_ref().map(|s| &s.kind) {
            Some(TableKind::Table { properties, .. }) => properties.as_slice(),
            _ => &[],
        }
    }

    /// Returns `true` when this entry proves that `target_metadata_location` was
    /// published (either currently active, or recorded as `previous_metadata_location`
    /// after a subsequent writer advanced the pointer).
    pub fn confirms_metadata_location(&self, target_metadata_location: &str) -> bool {
        self.observed_metadata_location.as_deref() == Some(target_metadata_location)
            || self.previous_metadata_location.as_deref() == Some(target_metadata_location)
    }
}

/// Payload for creating a new mirror table entry via
/// [`super::MetadataMirrorPort::create_mirror_entry`].
#[derive(Debug, Clone)]
pub enum MirrorTableCreate {
    /// Standard table creation options.
    Definition(CreateTableOptions),
    /// Iceberg table registered with display metadata and pointer (AWS Glue).
    IcebergDisplay {
        metadata_location: String,
        display: IcebergTableDisplay,
    },
    /// Iceberg table registered from a staged replacement (HMS).
    IcebergReplacement {
        columns: Vec<CreateTableColumnOptions>,
        location: String,
        comment: Option<String>,
        properties: Vec<(String, String)>,
        metadata_location: String,
    },
}

/// Payload for an optimistic CAS update via
/// [`super::MetadataMirrorPort::cas_update_mirror_entry`].
#[derive(Clone)]
pub enum MirrorTableUpdate {
    /// Applies one or more catalog alterations, optionally reconciled against a storage schema.
    Alter {
        options: Vec<AlterTableOptions>,
        schema: Option<SchemaRef>,
    },
    /// Advances an Iceberg metadata pointer together with rich display metadata (AWS Glue).
    IcebergDisplay {
        expected_metadata_location: Option<String>,
        metadata_location: String,
        display: IcebergTableDisplay,
        provider_snapshot: Option<Arc<dyn Any + Send + Sync>>,
    },
    /// Replaces an existing Iceberg table mirror entry in place (HMS locked replacement).
    IcebergReplacement {
        expected_metadata_location: String,
        new_metadata_location: String,
        columns: Vec<CreateTableColumnOptions>,
        location: String,
        properties: Vec<(String, String)>,
    },
    /// Synchronizes projected storage state (schema, location, comment, properties, removals)
    /// onto the catalog mirror while preserving catalog-private properties.
    ProjectedState {
        schema: Option<SchemaRef>,
        location: Option<String>,
        comment: Option<Option<String>>,
        set_properties: Vec<(String, String)>,
        unset_properties: Vec<String>,
    },
}

impl std::fmt::Debug for MirrorTableUpdate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Alter { options, schema } => f
                .debug_struct("Alter")
                .field("options", options)
                .field("has_schema", &schema.is_some())
                .finish(),
            Self::IcebergDisplay {
                expected_metadata_location,
                metadata_location,
                display,
                provider_snapshot,
            } => f
                .debug_struct("IcebergDisplay")
                .field("expected_metadata_location", expected_metadata_location)
                .field("metadata_location", metadata_location)
                .field("display", display)
                .field("has_provider_snapshot", &provider_snapshot.is_some())
                .finish(),
            Self::IcebergReplacement {
                expected_metadata_location,
                new_metadata_location,
                location,
                ..
            } => f
                .debug_struct("IcebergReplacement")
                .field("expected_metadata_location", expected_metadata_location)
                .field("new_metadata_location", new_metadata_location)
                .field("location", location)
                .finish(),
            Self::ProjectedState {
                schema,
                location,
                comment,
                set_properties,
                unset_properties,
            } => f
                .debug_struct("ProjectedState")
                .field("has_schema", &schema.is_some())
                .field("location", location)
                .field("comment", comment)
                .field("set_properties", set_properties)
                .field("unset_properties", unset_properties)
                .finish(),
        }
    }
}

/// Result of a single-attempt mirror write primitive before coordinator readback reconciliation.
#[derive(Debug)]
pub enum MirrorWriteResult {
    /// The catalog definitively applied the mutation.
    Applied,
    /// The catalog definitively rejected the mutation (no state change occurred).
    Rejected(CatalogError),
    /// The outcome is indeterminate (timeout, transport error, 5xx); the coordinator
    /// must reconcile against a fresh `load_mirror_entry` readback.
    Uncertain(CatalogError),
}

impl MirrorWriteResult {
    /// Classifies a [`CatalogError`] returned by a remote catalog write into a definite
    /// rejection versus an indeterminate outcome requiring readback reconciliation.
    pub fn from_error(error: CatalogError) -> Self {
        match &error {
            CatalogError::InvalidArgument(_)
            | CatalogError::InvalidNamespace(_)
            | CatalogError::NotFound(_, _)
            | CatalogError::AlreadyExists(_, _)
            | CatalogError::Conflict(_)
            | CatalogError::NotSupported(_)
            | CatalogError::Unauthorized(_)
            | CatalogError::Forbidden(_)
            | CatalogError::AuthExpired(_)
            | CatalogError::RateLimited(_)
            | CatalogError::ResourceExhausted(_)
            | CatalogError::ReadOnly(_)
            | CatalogError::UnsupportedCapability(_)
            | CatalogError::StaleMetadata(_)
            | CatalogError::CommitRejected(_)
            | CatalogError::CredentialUnavailable(_)
            | CatalogError::ConversionLag(_)
            | CatalogError::ConversionFailed(_) => Self::Rejected(error),
            CatalogError::CommitStateUnknown(_)
            | CatalogError::RemoteProtocol(_)
            | CatalogError::External(_)
            | CatalogError::Internal(_)
            | CatalogError::DataFusionError(_) => Self::Uncertain(error),
        }
    }
}

/// Column-level metadata features that a catalog mirror persists and reads back for an entry.
///
/// Used by [`super::MetadataMirrorCoordinator::reconcile_mirror_drift`] so drift detection and
/// uncertain-write readback convergence compare the exact column features each backend preserves.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct MirrorColumnFeatures {
    /// Whether the catalog persists and reads back per-column nullability.
    pub nullability: bool,
    /// Whether the catalog persists and reads back per-column comments (`"comment"` metadata).
    pub comment: bool,
    /// Whether `"doc"` field metadata also maps to column comment (e.g., Memory catalog).
    pub doc_comment_fallback: bool,
    /// Whether the catalog persists and reads back `CURRENT_DEFAULT` column defaults.
    pub default: bool,
    /// Whether `CURRENT_DEFAULT` is JSON-decoded on readback (Memory/HMS Spark schema)
    /// rather than returned as a raw parameter string (AWS Glue).
    pub decode_json_default: bool,
}

impl Default for MirrorColumnFeatures {
    fn default() -> Self {
        Self {
            nullability: true,
            comment: true,
            doc_comment_fallback: false,
            default: true,
            decode_json_default: true,
        }
    }
}

/// Authoritative storage-derived table state to project onto a catalog mirror during
/// drift reconciliation or idempotent sync.
#[derive(Debug, Clone, Default)]
pub struct AuthoritativeTableState {
    pub schema: Option<SchemaRef>,
    pub location: Option<String>,
    pub comment: Option<Option<String>>,
    /// Authoritative storage-level properties that should be present in the mirror.
    pub properties: Vec<(String, String)>,
    /// Property keys explicitly removed from authoritative storage state.
    pub removed_properties: Vec<String>,
}

/// Outcome of a coordinator drift-reconciliation or idempotent-sync call.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MirrorSyncOutcome {
    /// The remote catalog mirror already matched authoritative state; no RPC write needed.
    AlreadyUpToDate,
    /// The coordinator updated the remote catalog mirror to match authoritative state.
    Updated,
}

/// Result of projecting storage-truth properties onto an existing catalog mirror
/// while preserving catalog-private properties.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ProjectedProperties {
    /// Complete merged property list (preserving catalog-private entries).
    pub merged: Vec<(String, String)>,
    /// Minimal set of `(key, value)` pairs to upsert into the mirror.
    pub to_set: Vec<(String, String)>,
    /// Minimal set of property keys to remove from the mirror.
    pub to_unset: Vec<String>,
}

impl ProjectedProperties {
    pub fn has_changes(&self) -> bool {
        !self.to_set.is_empty() || !self.to_unset.is_empty()
    }
}
