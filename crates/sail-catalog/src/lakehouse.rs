// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::time::Duration;

pub use sail_common_datafusion::catalog::delta::DeltaRatifiedCommit;
use sail_common_datafusion::catalog::delta::{
    DeltaCreatedVersion, DeltaRatifiedCommits, unity_table_id_value,
};
use sail_common_datafusion::catalog::{
    CapabilityFingerprint, CatalogProviderId, CatalogTableIdentity, CommitAuthority,
    ExistingCatalogSchema, LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat,
    LakehouseOperation, LakehouseRuntimeAccess, LakehouseStatusHints, MetadataPointerAuthority,
    ScanAuthority, ScopedTableStorageCredentials, StorageAccess, TableAccessSessionRef, TableKind,
    TableLifecycle, TableReplacement, TableStatus,
};
use serde::{Deserialize, Serialize};

use crate::provider::{
    CreateTableMetadataRequirement, CreateTableOptions, LakeSourceCreateMetadataMode,
    StagedTableCreate,
};

/// Internal ordering for ID-bound storage credentials, carried with cached table
/// metadata and excluded from public catalog metadata and display properties.
pub const CREDENTIAL_RESOLUTION_KEY: &str = "sail.internal.credential_resolution";

// TODO: Complete the remaining lakehouse catalog capability work:
// staged create/register/abort state machines; typed Delta, Iceberg REST,
// metadata-location CAS, and provider-native commit recovery; operation-scoped
// credentials and remote signing; REST server-side scan planning; Delta
// ratified-version bounds and protocol profiles; versioned catalog authority;
// cross-format virtual metadata and governance; and migration shim removal
// after conformance coverage.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LakehouseCapability {
    TableAccessSessions,
    CredentialVending,
    CatalogManagedCreate,
    /// Renaming preserves storage at the old default path. A new managed table
    /// must never adopt files left at that path.
    RequireEmptyManagedLocation,
    CatalogCommit,
    DeltaRatifiedCommits,
    IcebergRestCommit,
    IcebergRestScanPlanning,
    IcebergImportRegistration,
    IcebergTableDisplay,
    /// The catalog mirrors snapshot statistics alongside the Iceberg metadata pointer.
    IcebergSnapshotProperties,
    /// The catalog owns the durable metadata pointer used to determine file reachability.
    IcebergPointerGarbageCollection,
    VersionedCatalogReferences,
    CrossFormatMetadata,
    GovernancePolicies,
}

/// HMS and Glue use the exact metadata_location key. Legacy aliases can only
/// identify the committed metadata when they agree.
pub fn iceberg_catalog_metadata_location<'a, I>(properties: I) -> Option<&'a str>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
    I::IntoIter: Clone,
{
    use sail_common_datafusion::catalog::managed::{
        METADATA_LOCATION_UNDERSCORE_KEY, is_metadata_location_key,
    };
    let properties = properties.into_iter();
    if let Some((_, value)) = properties
        .clone()
        .find(|(key, _)| *key == METADATA_LOCATION_UNDERSCORE_KEY)
    {
        return Some(value);
    }
    let mut aliases = properties
        .filter(|(key, _)| is_metadata_location_key(key.trim()))
        .map(|(_, value)| value);
    let first = aliases.next()?;
    aliases.all(|value| value == first).then_some(first)
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct ResolveLakehouseTableRequest {
    pub catalog_table: Vec<String>,
    pub operation: LakehouseOperation,
    pub requested_format: Option<LakehouseFormat>,
    pub options: Vec<(String, String)>,
}

/// Storage defaults for a table whose file partitions are registered in the catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct RegisteredFileTable {
    pub read_options: Vec<(String, String)>,
    /// The catalog identifies a file table even when its table-level reader is unavailable.
    pub infer_reader_from_partitions: bool,
}

/// Storage-credential update returned alongside a catalog table resolution,
/// create, access session, or staged replacement.
///
/// Never serializable and always redacts secret values in [`fmt::Debug`].
#[derive(Clone, Default)]
pub enum TableStorageCredentialsUpdate {
    /// The catalog call did not load storage credentials.
    #[default]
    NotLoaded,
    /// Existing session routes for the table should be preserved as-is.
    Unchanged,
    /// The authoritative catalog response included no usable vended credentials;
    /// any previously installed session routes for the table should be evicted.
    NoneIssued,
    /// The catalog returned scoped temporary credentials to install directly.
    Provided(Vec<ScopedTableStorageCredentials>),
    /// Credentials were not returned inline; fetch them on demand via
    /// `get_table_storage_credentials` if not already installed or cached.
    FetchOnDemand,
    /// Fetch by the resolved catalog identifier, or clear the binding if absent.
    /// Order updates by lookup start so a slow response cannot restore an old target.
    ResolvedById {
        table_id: Option<String>,
        resolution: u64,
    },
}

impl fmt::Debug for TableStorageCredentialsUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLoaded => f.write_str("NotLoaded"),
            Self::Unchanged => f.write_str("Unchanged"),
            Self::NoneIssued => f.write_str("NoneIssued"),
            Self::Provided(_) => f.write_str("Provided(<redacted>)"),
            Self::FetchOnDemand => f.write_str("FetchOnDemand"),
            Self::ResolvedById { .. } => f.write_str("ResolvedById"),
        }
    }
}

impl TableStorageCredentialsUpdate {
    /// Converts an authoritative catalog response's optional scoped credentials
    /// into [`Self::Provided`] when non-empty, or [`Self::NoneIssued`] when absent
    /// or empty so stale session routes are evicted.
    pub fn from_authoritative(credentials: Option<Vec<ScopedTableStorageCredentials>>) -> Self {
        match credentials {
            Some(entries) if !entries.is_empty() => Self::Provided(entries),
            _ => Self::NoneIssued,
        }
    }

    /// Returns `true` when this update carries at least one scoped credential entry.
    pub fn has_credentials(&self) -> bool {
        matches!(self, Self::Provided(entries) if !entries.is_empty())
    }

    /// Takes this update out, leaving [`Self::NotLoaded`] in its place.
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    /// Combines an earlier table-resolution update (`self`) with a subsequent
    /// access-session update (`newer`).
    pub fn overlay(self, newer: Self) -> Self {
        match newer {
            Self::NotLoaded | Self::Unchanged => self,
            Self::Provided(entries) if entries.is_empty() => self,
            Self::NoneIssued
            | Self::Provided(_)
            | Self::FetchOnDemand
            | Self::ResolvedById { .. } => newer,
        }
    }
}

/// A staged table replacement paired with any initial storage credentials
/// returned by the catalog staging response.
#[derive(Debug, Clone)]
pub struct StagedTableReplacement {
    pub replacement: TableReplacement,
    pub initial_credentials: TableStorageCredentialsUpdate,
}

impl StagedTableReplacement {
    pub fn new(
        replacement: TableReplacement,
        initial_credentials: TableStorageCredentialsUpdate,
    ) -> Self {
        Self {
            replacement,
            initial_credentials,
        }
    }

    pub fn without_credentials(replacement: TableReplacement) -> Self {
        Self {
            replacement,
            initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LakehouseResolvedTable {
    pub registered_file_table: Option<RegisteredFileTable>,
    pub status: LakehouseStatusHints,
    pub execution: LakehouseExecutionContext,
    pub runtime: Option<LakehouseRuntimeAccess>,
    /// Initial temporary storage credentials returned by the catalog when resolving
    /// the table. Never serialized and always redacted in `Debug`.
    pub initial_credentials: TableStorageCredentialsUpdate,
}

#[derive(Debug, Clone)]
pub struct LakehouseCreateRequest {
    pub catalog_table: Vec<String>,
    pub options: CreateTableOptions,
}

#[derive(Debug, Clone)]
pub struct LakehouseCreatePlan {
    pub table: LakehouseResolvedTable,
    pub materialization: LakehouseCreateMaterialization,
    /// The state of the table when the catalog stages it before it is created.
    pub staged: Option<Box<StagedTableCreate>>,
}

// TODO: Replace this compatibility materialization shape with protocol-specific
// staged create/register/commit/abort state machines for UC Delta, Iceberg REST,
// and Spark CTAS/RTAS staging flows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LakehouseCreateMaterialization {
    None,
    BeforeCatalogLakeSource {
        mode: LakeSourceCreateMetadataMode,
        context: Option<Box<LakehouseExecutionContext>>,
    },
    CatalogNative {
        payload: serde_json::Value,
    },
    ProviderMediated {
        payload: serde_json::Value,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct BeginTableAccessRequest {
    pub context: LakehouseExecutionContext,
    pub purpose: TableAccessPurpose,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum TableAccessPurpose {
    MetadataRead,
    DataRead,
    DataWrite,
    Commit,
    ScanPlanning,
}

#[derive(Debug, Clone)]
pub struct TableAccessSession {
    pub reference: TableAccessSessionRef,
    pub context: LakehouseExecutionContext,
    pub expires_at_ms: Option<i64>,
    pub credential_scope: Option<String>,
    pub capability_fingerprint: CapabilityFingerprint,
    /// Initial temporary storage credentials returned when beginning table access.
    /// Never serialized and always redacted in `Debug`.
    pub initial_credentials: TableStorageCredentialsUpdate,
}

/// A request for the storage credentials that the catalog issues for a table.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct TableStorageCredentialsRequest {
    /// The storage location of the table.
    pub location: String,
    pub access: StorageAccess,
    /// The table format determines how storage URLs map to object keys.
    pub format: LakehouseFormat,
    /// The catalog identifier of an existing table, if provided during resolution.
    pub table_id: Option<String>,
    /// The staging table ID allocated by the catalog, when the table has not been
    /// registered yet.
    pub staging_table_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakehouseScanPlanningRequest {
    pub context: LakehouseExecutionContext,
    pub filters: Vec<serde_json::Value>,
    pub projection: Option<Vec<String>>,
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakehouseScanPlanningResponse {
    pub authority: ScanAuthority,
    pub files: Option<Vec<serde_json::Value>>,
    pub residual_filter: Option<serde_json::Value>,
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakehouseCommitRequest {
    pub context: LakehouseExecutionContext,
    pub format: String,
    pub requirements: Vec<serde_json::Value>,
    pub updates: Vec<serde_json::Value>,
    pub payload: Option<serde_json::Value>,
}

// TODO: Expand this with typed success payloads, retry/reconcile hints, and
// cleanup policy. Keep REST requirements/updates, metadata-location CAS,
// Delta ratification, and provider-native update outcomes distinct.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LakehouseCommitOutcome {
    Committed {
        context: LakehouseExecutionContext,
        payload: Option<serde_json::Value>,
    },
    Noop {
        context: LakehouseExecutionContext,
    },
    RetryableConflict {
        message: String,
    },
    StateUnknown {
        message: String,
    },
    Rejected {
        message: String,
    },
}

/// What a catalog answers to a staged commit of a catalog-managed Delta table. An error
/// instead of an outcome means that the catalog did not ratify the commit: the catalog
/// refused the request, or the request was not sent.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DeltaCommitOutcome {
    /// The catalog ratified the commit.
    Committed,
    /// The version of the commit is taken by another commit.
    Conflict(String),
    /// The catalog accepts no commit until the ratified commits of the table are published
    /// and reported to it.
    BackfillRequired(String),
    /// The catalog throttled the request, which can be sent again.
    Throttled {
        message: String,
        retry_after: Option<Duration>,
    },
    /// The catalog did not tell whether it ratified the commit (a server error, a timeout, or
    /// a network error).
    Unknown(String),
}

/// A request for the ratified commits of the table of the context, with the versions from
/// the start version to the end version, or to the latest version of the table.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DeltaRatifiedCommitRequest {
    pub context: LakehouseExecutionContext,
    pub start_version: i64,
    pub end_version: Option<i64>,
}

pub type DeltaRatifiedCommitResponse = DeltaRatifiedCommits;

/// Request to register a catalog-staged Delta table after version 0 has been committed
/// at its staging location.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct RegisterStagedDeltaTableRequest {
    pub catalog_table: Vec<String>,
    pub location: String,
    pub staging_table_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_context: Option<String>,
    pub create_commit: DeltaCreatedVersion,
    pub comment: Option<String>,
    pub if_not_exists: bool,
}

/// Mode for publishing an Iceberg metadata pointer and display metadata to a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum PublishIcebergTableMode {
    /// Register a new table entry. Ignore an existing table when `if_not_exists` is true.
    Create { if_not_exists: bool },
    /// Advance an existing table entry with an optional compare-and-swap precondition.
    Update {
        expected_metadata_location: Option<String>,
    },
}

/// Request to publish an Iceberg metadata pointer together with display metadata derived
/// from committed Iceberg table metadata.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct PublishIcebergTableRequest {
    pub mode: PublishIcebergTableMode,
    pub metadata_location: String,
    pub display: sail_common_datafusion::catalog::iceberg::IcebergTableDisplay,
}

/// Pre-resolved existing table state passed to [`crate::provider::CatalogProvider::prepare_delta_in_place_replace`]
/// when the caller has already looked up the table in the catalog.
#[derive(Debug, Clone)]
pub struct ExistingDeltaReplaceTarget {
    pub status: Box<TableStatus>,
    pub execution: Box<LakehouseExecutionContext>,
}

/// Request to validate and prepare an in-place Delta table replacement that keeps the
/// existing catalog entry and storage location.
#[derive(Debug, Clone)]
pub struct DeltaInPlaceReplaceRequest {
    pub catalog_table: Vec<String>,
    pub options: CreateTableOptions,
    pub existing: Option<ExistingDeltaReplaceTarget>,
}

/// Plan for replacing an existing Delta table in place without dropping or recreating
/// its catalog entry.
#[derive(Debug, Clone)]
pub struct DeltaInPlaceReplacePlan {
    pub location: String,
    pub execution: LakehouseExecutionContext,
    pub existing_catalog_schema: Option<ExistingCatalogSchema>,
    pub initial_credentials: TableStorageCredentialsUpdate,
}

pub fn resolve_lakehouse_table_status(
    provider_id: impl Into<String>,
    catalog_table: Vec<String>,
    status: &TableStatus,
    operation: LakehouseOperation,
    capabilities: &[LakehouseCapability],
) -> LakehouseResolvedTable {
    let provider_id = CatalogProviderId(provider_id.into());
    let (format, lifecycle, location, properties) = match &status.kind {
        TableKind::Table {
            format,
            location,
            properties,
            is_external,
            ..
        } => (
            LakehouseFormat::from_format_name(format),
            table_lifecycle(*is_external),
            location.clone(),
            properties.clone(),
        ),
        _ => (
            LakehouseFormat::Other("view".to_string()),
            TableLifecycle::Unknown,
            None,
            Vec::new(),
        ),
    };
    let table_id = resolved_table_id(&format, status, &properties);
    let authority = resolved_lakehouse_authority(
        &format,
        lifecycle,
        table_id.as_deref(),
        &properties,
        capabilities,
    );
    let scan = resolved_scan_authority(&authority, capabilities);
    let table_identity = CatalogTableIdentity {
        table_id,
        table_uri: location.clone(),
    };
    let execution = LakehouseExecutionContext::catalog_table_context(
        provider_id,
        catalog_table,
        table_identity,
        operation,
        format.clone(),
        authority,
        scan,
    );
    let mut display_properties = properties;
    for (key, value) in &status.catalog_metadata {
        if key == CREDENTIAL_RESOLUTION_KEY {
            continue;
        }
        if !display_properties
            .iter()
            .any(|(existing, _)| existing.eq_ignore_ascii_case(key))
        {
            display_properties.push((key.clone(), value.clone()));
        }
    }
    LakehouseResolvedTable {
        registered_file_table: None,
        status: LakehouseStatusHints {
            lifecycle,
            format,
            location,
            display_properties,
            cross_format_summary: None,
        },
        execution,
        runtime: None,
        initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
    }
}

pub fn plan_lakehouse_create_from_requirement(
    provider_id: impl Into<String>,
    catalog_table: Vec<String>,
    options: &CreateTableOptions,
    requirement: CreateTableMetadataRequirement,
    capabilities: &[LakehouseCapability],
) -> LakehouseCreatePlan {
    let provider_id = CatalogProviderId(provider_id.into());
    let format = LakehouseFormat::from_format_name(&options.format);
    let lifecycle = table_lifecycle(options.is_external);
    let mode = match requirement {
        CreateTableMetadataRequirement::None => None,
        CreateTableMetadataRequirement::LakeSource { mode } => Some(mode),
    };
    let authority = match mode {
        Some(LakeSourceCreateMetadataMode::CatalogCoordinated) => {
            catalog_coordinated_create_authority(&format, lifecycle, capabilities)
        }
        None if matches!(format, LakehouseFormat::Iceberg)
            && capabilities.contains(&LakehouseCapability::IcebergRestCommit) =>
        {
            catalog_coordinated_create_authority(&format, lifecycle, capabilities)
        }
        None if matches!(format, LakehouseFormat::Delta)
            && !options.is_external
            && (capabilities.contains(&LakehouseCapability::CatalogCommit)
                || capabilities.contains(&LakehouseCapability::DeltaRatifiedCommits)) =>
        {
            catalog_coordinated_create_authority(&format, lifecycle, capabilities)
        }
        _ => LakehouseAuthority::PathManaged,
    };
    let scan = resolved_scan_authority(&authority, capabilities);
    let execution = LakehouseExecutionContext::catalog_table_context(
        provider_id,
        catalog_table,
        CatalogTableIdentity {
            table_id: None,
            table_uri: options.location.clone(),
        },
        LakehouseOperation::Create,
        format.clone(),
        authority,
        scan,
    );
    let materialization = match mode {
        None => LakehouseCreateMaterialization::None,
        Some(LakeSourceCreateMetadataMode::PathManaged) => {
            LakehouseCreateMaterialization::BeforeCatalogLakeSource {
                mode: LakeSourceCreateMetadataMode::PathManaged,
                context: None,
            }
        }
        Some(LakeSourceCreateMetadataMode::CatalogCoordinated) => {
            LakehouseCreateMaterialization::BeforeCatalogLakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                context: Some(Box::new(execution.clone())),
            }
        }
    };

    LakehouseCreatePlan {
        table: LakehouseResolvedTable {
            registered_file_table: None,
            status: LakehouseStatusHints {
                lifecycle,
                format,
                location: options.location.clone(),
                display_properties: options.properties.clone(),
                cross_format_summary: None,
            },
            execution,
            runtime: None,
            initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
        },
        materialization,
        staged: None,
    }
}

pub fn catalog_coordinated_create_authority(
    format: &LakehouseFormat,
    lifecycle: TableLifecycle,
    capabilities: &[LakehouseCapability],
) -> LakehouseAuthority {
    match format {
        LakehouseFormat::Delta
            if capabilities.contains(&LakehouseCapability::CatalogCommit)
                || capabilities.contains(&LakehouseCapability::DeltaRatifiedCommits) =>
        {
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            }
        }
        LakehouseFormat::Iceberg
            if capabilities.contains(&LakehouseCapability::IcebergRestCommit) =>
        {
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            }
        }
        LakehouseFormat::Iceberg => LakehouseAuthority::CatalogAuthoritative {
            lifecycle,
            pointer: MetadataPointerAuthority::CatalogPropertyCas,
            commit: CommitAuthority::IcebergMetadataLocationCas,
        },
        _ => LakehouseAuthority::CatalogRegistered {
            lifecycle,
            pointer: MetadataPointerAuthority::StorageDiscovery,
            commit: CommitAuthority::Filesystem,
        },
    }
}

fn resolved_lakehouse_authority(
    format: &LakehouseFormat,
    lifecycle: TableLifecycle,
    table_id: Option<&str>,
    properties: &[(String, String)],
    capabilities: &[LakehouseCapability],
) -> LakehouseAuthority {
    match format {
        LakehouseFormat::Delta
            if lifecycle == TableLifecycle::Managed
                && table_id.is_some()
                && (capabilities.contains(&LakehouseCapability::CatalogCommit)
                    || capabilities.contains(&LakehouseCapability::DeltaRatifiedCommits)) =>
        {
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            }
        }
        LakehouseFormat::Iceberg
            if capabilities.contains(&LakehouseCapability::IcebergRestCommit) =>
        {
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            }
        }
        LakehouseFormat::Iceberg if has_iceberg_catalog_marker(properties) => {
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle,
                pointer: MetadataPointerAuthority::CatalogPropertyCas,
                commit: CommitAuthority::IcebergMetadataLocationCas,
            }
        }
        _ => LakehouseAuthority::CatalogRegistered {
            lifecycle,
            pointer: MetadataPointerAuthority::StorageDiscovery,
            commit: CommitAuthority::Filesystem,
        },
    }
}

fn resolved_scan_authority(
    authority: &LakehouseAuthority,
    capabilities: &[LakehouseCapability],
) -> ScanAuthority {
    if capabilities.contains(&LakehouseCapability::IcebergRestScanPlanning) {
        ScanAuthority::IcebergRestServerSide
    } else if matches!(authority, LakehouseAuthority::ReadOnlyVirtualized { .. }) {
        ScanAuthority::ReadOnlyVirtual
    } else {
        ScanAuthority::ClientLakeSource
    }
}

fn table_lifecycle(is_external: bool) -> TableLifecycle {
    if is_external {
        TableLifecycle::External
    } else {
        TableLifecycle::Managed
    }
}

fn property_value<'a>(properties: &'a [(String, String)], key: &str) -> Option<&'a str> {
    properties
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, value)| value.as_str())
}

pub fn catalog_table_id(status: &TableStatus) -> Option<String> {
    let properties = match &status.kind {
        TableKind::Table { properties, .. } => properties.as_slice(),
        _ => &[],
    };
    status
        .catalog_metadata_value("table_id")
        .filter(|value| !value.is_empty())
        .or_else(|| {
            unity_table_id_value(
                status
                    .catalog_metadata
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
        })
        .or_else(|| {
            unity_table_id_value(
                properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
        })
        .map(ToString::to_string)
}

fn resolved_table_id(
    format: &LakehouseFormat,
    status: &TableStatus,
    properties: &[(String, String)],
) -> Option<String> {
    match format {
        LakehouseFormat::Delta => catalog_table_id(status),
        LakehouseFormat::Iceberg => property_value(properties, "metadata.table-uuid")
            .or_else(|| property_value(properties, "table-uuid"))
            .map(ToString::to_string),
        _ => None,
    }
}

fn has_iceberg_catalog_marker(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(key, value)| {
        let key = key.trim();
        (key.eq_ignore_ascii_case("table_type") && value.eq_ignore_ascii_case("ICEBERG"))
            || key.starts_with("metadata.")
    })
}
