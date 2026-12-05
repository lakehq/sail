// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::time::Duration;

pub use sail_common_datafusion::catalog::delta::DeltaRatifiedCommit;
use sail_common_datafusion::catalog::delta::{DeltaRatifiedCommits, unity_table_id_value};
use sail_common_datafusion::catalog::{
    CapabilityFingerprint, CatalogProviderId, CatalogTableIdentity, CommitAuthority,
    LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
    LakehouseRuntimeAccess, LakehouseStatusHints, MetadataPointerAuthority, S3Endpoint,
    ScanAuthority, ScopedTableStorageCredentials, StorageAccess, TableAccessSessionRef, TableKind,
    TableLifecycle, TableStatus,
};
use serde::{Deserialize, Serialize};

use crate::provider::{
    CreateTableMetadataRequirement, CreateTableOptions, LakeSourceCreateMetadataMode,
    StagedTableCreate,
};

// TODO: Complete the remaining lakehouse catalog capability work:
// staged create/register/abort state machines; typed Delta, Iceberg REST,
// metadata-location CAS, and provider-native commit recovery; operation-scoped
// credentials and remote signing; REST server-side scan planning; Delta
// ratified-version bounds and protocol profiles; separate classic Glue CAS from
// Glue OpenTableFormat; versioned catalog authority; cross-format virtual
// metadata and governance; and migration shim removal after conformance coverage.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LakehouseCapability {
    TableAccessSessions,
    CredentialVending,
    CatalogManagedCreate,
    CatalogCommit,
    DeltaRatifiedCommits,
    IcebergRestCommit,
    IcebergRestScanPlanning,
    IcebergImportRegistration,
    VersionedCatalogReferences,
    CrossFormatMetadata,
    GovernancePolicies,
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

#[derive(Clone, Serialize, Deserialize)]
pub struct LakehouseResolvedTable {
    #[serde(default)]
    pub registered_file_table: Option<RegisteredFileTable>,
    pub status: LakehouseStatusHints,
    pub execution: LakehouseExecutionContext,
    pub runtime: Option<LakehouseRuntimeAccess>,
    /// Initial temporary storage credentials returned by the catalog when resolving
    /// the table. Never serialized and always redacted in `Debug`.
    #[serde(skip)]
    pub initial_credentials: Option<Vec<ScopedTableStorageCredentials>>,
}

impl fmt::Debug for LakehouseResolvedTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LakehouseResolvedTable")
            .field("registered_file_table", &self.registered_file_table)
            .field("status", &self.status)
            .field("execution", &self.execution)
            .field("runtime", &self.runtime)
            .field(
                "initial_credentials",
                &self.initial_credentials.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl PartialEq for LakehouseResolvedTable {
    fn eq(&self, other: &Self) -> bool {
        self.registered_file_table == other.registered_file_table
            && self.status == other.status
            && self.execution == other.execution
            && self.runtime == other.runtime
    }
}

impl Eq for LakehouseResolvedTable {}

impl Hash for LakehouseResolvedTable {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.registered_file_table.hash(state);
        self.status.hash(state);
        self.execution.hash(state);
        self.runtime.hash(state);
    }
}

impl PartialOrd for LakehouseResolvedTable {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            &self.registered_file_table,
            &self.status,
            &self.execution,
            &self.runtime,
        )
            .partial_cmp(&(
                &other.registered_file_table,
                &other.status,
                &other.execution,
                &other.runtime,
            ))
    }
}

#[derive(Debug, Clone)]
pub struct LakehouseCreateRequest {
    pub catalog_table: Vec<String>,
    pub options: CreateTableOptions,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakehouseCreatePlan {
    pub table: LakehouseResolvedTable,
    pub materialization: LakehouseCreateMaterialization,
    /// The state of the table when the catalog stages it before it is created.
    pub staged: Option<Box<StagedTableCreate>>,
}

// TODO: Replace this compatibility materialization shape with protocol-specific
// staged create/register/commit/abort state machines for UC Delta, Iceberg REST,
// Spark CTAS/RTAS staging, and provider-native Glue OpenTableFormat flows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LakehouseCreateMaterialization {
    None,
    BeforeCatalogLakeSource {
        mode: LakeSourceCreateMetadataMode,
        context: Option<Box<LakehouseExecutionContext>>,
    },
    AfterCatalogLakeSource {
        mode: LakeSourceCreateMetadataMode,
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

#[derive(Clone, Serialize, Deserialize)]
pub struct TableAccessSession {
    pub reference: TableAccessSessionRef,
    pub context: LakehouseExecutionContext,
    pub expires_at_ms: Option<i64>,
    pub credential_scope: Option<String>,
    pub capability_fingerprint: CapabilityFingerprint,
    /// Initial temporary storage credentials returned when beginning table access.
    /// Never serialized and always redacted in `Debug`.
    #[serde(skip)]
    pub initial_credentials: Option<Vec<ScopedTableStorageCredentials>>,
}

impl fmt::Debug for TableAccessSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableAccessSession")
            .field("reference", &self.reference)
            .field("context", &self.context)
            .field("expires_at_ms", &self.expires_at_ms)
            .field("credential_scope", &self.credential_scope)
            .field("capability_fingerprint", &self.capability_fingerprint)
            .field(
                "initial_credentials",
                &self.initial_credentials.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl PartialEq for TableAccessSession {
    fn eq(&self, other: &Self) -> bool {
        self.reference == other.reference
            && self.context == other.context
            && self.expires_at_ms == other.expires_at_ms
            && self.credential_scope == other.credential_scope
            && self.capability_fingerprint == other.capability_fingerprint
    }
}

impl Eq for TableAccessSession {}

impl Hash for TableAccessSession {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.reference.hash(state);
        self.context.hash(state);
        self.expires_at_ms.hash(state);
        self.credential_scope.hash(state);
        self.capability_fingerprint.hash(state);
    }
}

impl PartialOrd for TableAccessSession {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            &self.reference,
            &self.context,
            &self.expires_at_ms,
            &self.credential_scope,
            &self.capability_fingerprint,
        )
            .partial_cmp(&(
                &other.reference,
                &other.context,
                &other.expires_at_ms,
                &other.credential_scope,
                &other.capability_fingerprint,
            ))
    }
}

/// A request for the storage credentials that the catalog issues for a table.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct TableStorageCredentialsRequest {
    /// The storage location of the table.
    pub location: String,
    pub access: StorageAccess,
    /// The staging table ID allocated by the catalog, when the table has not been
    /// registered yet.
    pub staging_table_id: Option<String>,
    /// Non-secret S3 endpoint defaults (endpoint URL, region, path-style) carried
    /// from the initial table load so credential refresh responses that omit top-level
    /// table config preserve the same storage endpoint identity.
    pub s3_defaults: Option<S3Endpoint>,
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
    let authority = resolved_lakehouse_authority(&format, lifecycle, &properties, capabilities);
    let scan = resolved_scan_authority(&authority, capabilities);
    let table_identity = CatalogTableIdentity {
        table_id: resolved_table_id(&format, &properties),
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
    LakehouseResolvedTable {
        registered_file_table: None,
        status: LakehouseStatusHints {
            lifecycle,
            format,
            location,
            display_properties: properties,
            cross_format_summary: None,
        },
        execution,
        runtime: None,
        initial_credentials: None,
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
            initial_credentials: None,
        },
        materialization,
        staged: options.staged.clone(),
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
    properties: &[(String, String)],
    capabilities: &[LakehouseCapability],
) -> LakehouseAuthority {
    match format {
        LakehouseFormat::Delta
            if lifecycle == TableLifecycle::Managed
                && is_unity_delta_table(properties)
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

fn resolved_table_id(format: &LakehouseFormat, properties: &[(String, String)]) -> Option<String> {
    match format {
        LakehouseFormat::Delta => unity_table_id_value(
            properties
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .map(ToString::to_string),
        LakehouseFormat::Iceberg => property_value(properties, "metadata.table-uuid")
            .or_else(|| property_value(properties, "table-uuid"))
            .map(ToString::to_string),
        _ => None,
    }
}

fn is_unity_delta_table(properties: &[(String, String)]) -> bool {
    unity_table_id_value(
        properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .is_some()
}

fn has_iceberg_catalog_marker(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(key, value)| {
        let key = key.trim();
        (key.eq_ignore_ascii_case("table_type") && value.eq_ignore_ascii_case("ICEBERG"))
            || key.starts_with("metadata.")
    })
}
