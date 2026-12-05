// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use serde::{Deserialize, Serialize};

use super::delta::DeltaCatalogState;
use super::storage_credential::TableAccessCleanup;

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogProviderId(pub String);

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogTableIdentity {
    pub table_id: Option<String>,
    pub table_uri: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LakehouseFormat {
    Delta,
    Iceberg,
    Other(String),
}

impl LakehouseFormat {
    pub fn from_format_name(format: &str) -> Self {
        if format.eq_ignore_ascii_case("delta") {
            Self::Delta
        } else if format.eq_ignore_ascii_case("iceberg") {
            Self::Iceberg
        } else {
            Self::Other(format.to_string())
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Delta => "delta",
            Self::Iceberg => "iceberg",
            Self::Other(format) => format,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum TableLifecycle {
    Managed,
    External,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum LakehouseOperation {
    #[default]
    Read,
    Write,
    Create,
    Register,
    Alter,
    Maintenance,
    WritePrecondition,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum MetadataPointerAuthority {
    #[default]
    StorageDiscovery,
    CatalogPropertyCas,
    IcebergRest,
    DeltaRatifiedCommits,
    VersionedCatalog,
    ReadOnlyVirtual,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum CommitAuthority {
    #[default]
    Filesystem,
    IcebergMetadataLocationCas,
    IcebergRestCommit,
    VersionedCatalogCommit,
    DeltaRatifiedCommit,
    ReadOnly,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum ScanAuthority {
    #[default]
    ClientLakeSource,
    IcebergRestServerSide,
    ProviderNative,
    ReadOnlyVirtual,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CrossFormatWritePolicy {
    ReadOnly,
    NativeWriteThrough,
    ProviderMediatedWrite,
    Unsupported,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum LakehouseAuthority {
    #[default]
    PathManaged,
    CatalogRegistered {
        lifecycle: TableLifecycle,
        pointer: MetadataPointerAuthority,
        commit: CommitAuthority,
    },
    CatalogAuthoritative {
        lifecycle: TableLifecycle,
        pointer: MetadataPointerAuthority,
        commit: CommitAuthority,
    },
    ReadOnlyVirtualized {
        source_format: LakehouseFormat,
        exposed_format: LakehouseFormat,
        write_policy: CrossFormatWritePolicy,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct LakehouseStatusHints {
    pub lifecycle: TableLifecycle,
    pub format: LakehouseFormat,
    pub location: Option<String>,
    pub display_properties: Vec<(String, String)>,
    pub cross_format_summary: Option<CrossFormatStatus>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CrossFormatStatus {
    pub source_format: LakehouseFormat,
    pub exposed_format: LakehouseFormat,
    pub freshness: MappingFreshness,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum MappingFreshness {
    Current,
    Stale,
    Unknown,
    Failed,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TableAccessSessionRef {
    pub fingerprint: String,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct IcebergRestTableSessionRef {
    pub fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_planning_mode: Option<String>,
    #[serde(default)]
    pub storage_credential_count: usize,
    #[serde(default)]
    pub remote_signing_enabled: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CapabilityFingerprint(pub String);

// TODO: Wire versioned catalog providers into this context, including ref/hash
// mutability and expected-head commit preconditions.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct VersionedCatalogContext {
    pub ref_name: String,
    pub resolved_hash: Option<String>,
    pub mutable: bool,
    pub content_key: Vec<String>,
    pub content_id: Option<String>,
    pub expected_hash: Option<String>,
}

// TODO: Populate this for OneLake/Fabric and UniForm-style virtual projections,
// then enforce freshness, conversion failure, limitations, and explicit
// read-only or write-through policy in planning.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CrossFormatMetadata {
    pub source_format: LakehouseFormat,
    pub exposed_format: LakehouseFormat,
    pub generated_metadata_location: Option<String>,
    pub source_version: Option<i64>,
    pub converted_source_version: Option<i64>,
    pub converted_at_ms: Option<i64>,
    pub conversion_log_location: Option<String>,
    pub freshness: MappingFreshness,
    pub limitations: Vec<CrossFormatLimitation>,
    pub write_policy: CrossFormatWritePolicy,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CrossFormatLimitation {
    pub code: String,
    pub message: String,
}

// TODO: Map provider authorization and governance decisions into operation-scoped
// planning checks before create, alter, maintenance, commit, or
// catalog-authoritative storage mutation is allowed.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct GovernanceContext {
    pub metadata_access: AccessDecision,
    pub data_read: AccessDecision,
    pub data_write: AccessDecision,
    pub table_create: AccessDecision,
    pub table_drop: AccessDecision,
    pub location_policy: LocationPolicyDecision,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum AccessDecision {
    Allowed,
    Denied { reason: String },
    Unknown,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LocationPolicyDecision {
    Allowed,
    Denied { reason: String },
    Unknown,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct LakehouseExecutionContext {
    pub catalog_provider_id: CatalogProviderId,
    pub catalog_table: Vec<String>,
    pub table_identity: CatalogTableIdentity,
    pub operation: LakehouseOperation,
    pub format: LakehouseFormat,
    pub authority: LakehouseAuthority,
    pub pointer: MetadataPointerAuthority,
    pub commit: CommitAuthority,
    pub scan: ScanAuthority,
    pub access_session: Option<TableAccessSessionRef>,
    pub rest_session: Option<IcebergRestTableSessionRef>,
    pub versioned_catalog: Option<VersionedCatalogContext>,
    pub cross_format: Option<CrossFormatMetadata>,
    pub governance: Option<GovernanceContext>,
    pub capability_fingerprint: CapabilityFingerprint,
    /// What the catalog told about a Delta table whose commits it may ratify. It is not
    /// part of the stable table binding, since it is the state of the table when the
    /// table was resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<DeltaCatalogState>,
    /// Runtime RAII cleanup handle (for example, evicting staged storage credentials
    /// when a staged write finishes or its plan is dropped without executing).
    /// Never serialized into plans and excluded from structural equality, hashing,
    /// ordering, and explain output.
    #[serde(skip)]
    pub access_cleanup: Option<TableAccessCleanup>,
}

impl PartialEq for LakehouseExecutionContext {
    fn eq(&self, other: &Self) -> bool {
        self.catalog_provider_id == other.catalog_provider_id
            && self.catalog_table == other.catalog_table
            && self.table_identity == other.table_identity
            && self.operation == other.operation
            && self.format == other.format
            && self.authority == other.authority
            && self.pointer == other.pointer
            && self.commit == other.commit
            && self.scan == other.scan
            && self.access_session == other.access_session
            && self.rest_session == other.rest_session
            && self.versioned_catalog == other.versioned_catalog
            && self.cross_format == other.cross_format
            && self.governance == other.governance
            && self.capability_fingerprint == other.capability_fingerprint
            && self.delta == other.delta
    }
}

impl Eq for LakehouseExecutionContext {}

impl Hash for LakehouseExecutionContext {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.catalog_provider_id.hash(state);
        self.catalog_table.hash(state);
        self.table_identity.hash(state);
        self.operation.hash(state);
        self.format.hash(state);
        self.authority.hash(state);
        self.pointer.hash(state);
        self.commit.hash(state);
        self.scan.hash(state);
        self.access_session.hash(state);
        self.rest_session.hash(state);
        self.versioned_catalog.hash(state);
        self.cross_format.hash(state);
        self.governance.hash(state);
        self.capability_fingerprint.hash(state);
        self.delta.hash(state);
    }
}

impl PartialOrd for LakehouseExecutionContext {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            (
                &self.catalog_provider_id,
                &self.catalog_table,
                &self.table_identity,
                &self.operation,
                &self.format,
                &self.authority,
                &self.pointer,
                &self.commit,
            ),
            (
                &self.scan,
                &self.access_session,
                &self.rest_session,
                &self.versioned_catalog,
                &self.cross_format,
                &self.governance,
                &self.capability_fingerprint,
                &self.delta,
            ),
        )
            .partial_cmp(&(
                (
                    &other.catalog_provider_id,
                    &other.catalog_table,
                    &other.table_identity,
                    &other.operation,
                    &other.format,
                    &other.authority,
                    &other.pointer,
                    &other.commit,
                ),
                (
                    &other.scan,
                    &other.access_session,
                    &other.rest_session,
                    &other.versioned_catalog,
                    &other.cross_format,
                    &other.governance,
                    &other.capability_fingerprint,
                    &other.delta,
                ),
            ))
    }
}

// The context is shown in query plans, where the state of a Delta table in its catalog is
// shown only for a table that has one.
impl std::fmt::Debug for LakehouseExecutionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            catalog_provider_id,
            catalog_table,
            table_identity,
            operation,
            format,
            authority,
            pointer,
            commit,
            scan,
            access_session,
            rest_session,
            versioned_catalog,
            cross_format,
            governance,
            capability_fingerprint,
            delta,
            access_cleanup: _,
        } = self;
        let mut out = f.debug_struct("LakehouseExecutionContext");
        out.field("catalog_provider_id", catalog_provider_id)
            .field("catalog_table", catalog_table)
            .field("table_identity", table_identity)
            .field("operation", operation)
            .field("format", format)
            .field("authority", authority)
            .field("pointer", pointer)
            .field("commit", commit)
            .field("scan", scan)
            .field("access_session", access_session)
            .field("rest_session", rest_session)
            .field("versioned_catalog", versioned_catalog)
            .field("cross_format", cross_format)
            .field("governance", governance)
            .field("capability_fingerprint", capability_fingerprint);
        if let Some(delta) = delta {
            out.field("delta", delta);
        }
        out.finish()
    }
}

/// Stable catalog/table binding captured in a logical plan.
///
/// Operation-scoped access and REST sessions are intentionally excluded and
/// must be reacquired immediately before execution.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct LakehouseTableBinding {
    pub catalog_provider_id: CatalogProviderId,
    pub catalog_table: Vec<String>,
    pub table_identity: CatalogTableIdentity,
    pub operation: LakehouseOperation,
    pub format: LakehouseFormat,
    pub authority: LakehouseAuthority,
    pub pointer: MetadataPointerAuthority,
    pub commit: CommitAuthority,
    pub scan: ScanAuthority,
    pub versioned_catalog: Option<VersionedCatalogContext>,
    pub cross_format: Option<CrossFormatMetadata>,
    pub governance: Option<GovernanceContext>,
    pub capability_fingerprint: CapabilityFingerprint,
}

impl LakehouseTableBinding {
    pub fn from_execution(context: &LakehouseExecutionContext) -> Self {
        Self {
            catalog_provider_id: context.catalog_provider_id.clone(),
            catalog_table: context.catalog_table.clone(),
            table_identity: context.table_identity.clone(),
            operation: context.operation,
            format: context.format.clone(),
            authority: context.authority.clone(),
            pointer: context.pointer,
            commit: context.commit,
            scan: context.scan,
            versioned_catalog: context.versioned_catalog.clone(),
            cross_format: context.cross_format.clone(),
            governance: context.governance.clone(),
            capability_fingerprint: context.capability_fingerprint.clone(),
        }
    }

    pub fn matches_execution(&self, context: &LakehouseExecutionContext) -> bool {
        self == &Self::from_execution(context)
    }

    /// Matches a context returned by an operation-scoped access session.
    ///
    /// Access acquisition may specialize scan routing and extend the capability
    /// fingerprint with session state. The remaining fields must still match the
    /// stable table binding captured before access was acquired.
    pub fn matches_access_context(&self, context: &LakehouseExecutionContext) -> bool {
        let mut access_binding = Self::from_execution(context);
        access_binding.scan = self.scan;
        access_binding.capability_fingerprint = self.capability_fingerprint.clone();
        self == &access_binding
    }
}

impl LakehouseExecutionContext {
    pub fn catalog_table_context(
        catalog_provider_id: CatalogProviderId,
        catalog_table: Vec<String>,
        table_identity: CatalogTableIdentity,
        operation: LakehouseOperation,
        format: LakehouseFormat,
        authority: LakehouseAuthority,
        scan: ScanAuthority,
    ) -> Self {
        let (pointer, commit) = match &authority {
            LakehouseAuthority::PathManaged => (
                MetadataPointerAuthority::StorageDiscovery,
                CommitAuthority::Filesystem,
            ),
            LakehouseAuthority::CatalogRegistered {
                pointer, commit, ..
            }
            | LakehouseAuthority::CatalogAuthoritative {
                pointer, commit, ..
            } => (*pointer, *commit),
            LakehouseAuthority::ReadOnlyVirtualized { .. } => (
                MetadataPointerAuthority::ReadOnlyVirtual,
                CommitAuthority::ReadOnly,
            ),
        };
        let fingerprint = format!(
            "{}:{}:{format:?}:{authority:?}",
            catalog_provider_id.0,
            catalog_table.join(".")
        );
        Self {
            catalog_provider_id,
            catalog_table,
            table_identity,
            operation,
            format,
            authority,
            pointer,
            commit,
            scan,
            access_session: None,
            rest_session: None,
            versioned_catalog: None,
            cross_format: None,
            governance: None,
            capability_fingerprint: CapabilityFingerprint(fingerprint),
            delta: None,
            access_cleanup: None,
        }
    }

    pub fn with_access_cleanup(mut self, cleanup: Option<TableAccessCleanup>) -> Self {
        self.access_cleanup = cleanup;
        self
    }

    pub fn catalog_table(&self) -> &[String] {
        &self.catalog_table
    }

    pub fn for_operation(&self, operation: LakehouseOperation) -> Self {
        let mut context = self.clone();
        context.operation = operation;
        context
    }

    /// Returns the context with what the catalog told about the Delta table when it
    /// resolved the table as the `resolved` context, when the context is of the same
    /// table of the catalog and does not have it.
    pub fn with_catalog_state_of(mut self, resolved: Option<&Self>) -> Self {
        if let Some(resolved) = resolved
            && self.delta.is_none()
            && self.table_identity.table_id.is_some()
            && self.table_identity == resolved.table_identity
            && self.catalog_provider_id == resolved.catalog_provider_id
            && self.catalog_table == resolved.catalog_table
        {
            self.delta = resolved.delta.clone();
        }
        self
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct LakehouseRuntimeAccess {
    pub provider_id: CatalogProviderId,
    pub capability_key: CapabilityKey,
    pub access_session_key: Option<AccessSessionKey>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CapabilityKey(pub String);

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct AccessSessionKey(pub String);

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn stable_binding_excludes_operation_scoped_sessions() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("catalog".to_string()),
            vec![
                "catalog".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
            CatalogTableIdentity {
                table_id: Some("items-id".to_string()),
                table_uri: Some("s3://bucket/items".to_string()),
            },
            LakehouseOperation::Maintenance,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let binding = LakehouseTableBinding::from_execution(&context);

        context.access_session = Some(TableAccessSessionRef {
            fingerprint: "access".to_string(),
        });
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 1,
            remote_signing_enabled: false,
        });
        assert!(binding.matches_execution(&context));

        context.scan = ScanAuthority::IcebergRestServerSide;
        context.capability_fingerprint = CapabilityFingerprint("changed".to_string());
        assert!(!binding.matches_execution(&context));
        assert!(binding.matches_access_context(&context));

        context.table_identity.table_id = Some("other-id".to_string());
        assert!(!binding.matches_access_context(&context));
    }

    #[test]
    fn iceberg_rest_session_ref_decodes_legacy_fingerprint_only_json() {
        let session: IcebergRestTableSessionRef =
            serde_json::from_str(r#"{"fingerprint":"rest-session"}"#).unwrap();

        assert_eq!(session.fingerprint, "rest-session");
        assert_eq!(session.scan_planning_mode, None);
        assert_eq!(session.storage_credential_count, 0);
        assert!(!session.remote_signing_enabled);
    }

    #[test]
    fn access_cleanup_is_transparent_to_equality_hash_debug_and_serde() {
        use std::collections::hash_map::DefaultHasher;

        let plain = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("catalog".to_string()),
            vec!["catalog".to_string(), "ns".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("s3://bucket/ns/tbl".to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let with_cleanup = plain
            .clone()
            .with_access_cleanup(Some(TableAccessCleanup::new(|| {})));

        assert_eq!(plain, with_cleanup);
        assert_eq!(plain.partial_cmp(&with_cleanup), Some(Ordering::Equal));
        assert_eq!(format!("{plain:?}"), format!("{with_cleanup:?}"));

        let hash_of = |value: &LakehouseExecutionContext| {
            let mut hasher = DefaultHasher::new();
            value.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(hash_of(&plain), hash_of(&with_cleanup));

        let json = serde_json::to_string(&with_cleanup).unwrap();
        let decoded: LakehouseExecutionContext = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, plain);
        assert!(decoded.access_cleanup.is_none());
    }
}
