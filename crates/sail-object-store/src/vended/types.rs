// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use futures::future::BoxFuture;
use object_store::path::Path;
use object_store::{ObjectStore, Result};
use sail_common_datafusion::catalog::{
    S3Endpoint, S3EnvironmentEndpoint, StorageAccess, StorageCredential, TableStorageCredentials,
    canonical_storage_key,
};
use url::Url;

use crate::DynamicObjectStoreRegistry;

/// Structured identifier for the table that owns a set of vended storage routes.
///
/// The catalog name is preserved verbatim because Sail catalog registrations are
/// case-sensitive. When constructed with `case_insensitive == true`, `namespace`
/// segments and `table` are folded to ASCII lowercase so `Eq`, `Hash`, and `Ord`
/// stay consistent across queries, DDL evictions, and worker RPC round-trips.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct TableOwnerKey {
    catalog: String,
    namespace: Vec<String>,
    table: String,
}

impl TableOwnerKey {
    pub fn new(
        catalog: impl AsRef<str>,
        namespace: impl IntoIterator<Item = impl AsRef<str>>,
        table: impl AsRef<str>,
        case_insensitive: bool,
    ) -> Self {
        let catalog = catalog.as_ref().to_string();
        let (namespace, table) = if case_insensitive {
            (
                namespace
                    .into_iter()
                    .map(|segment| segment.as_ref().to_ascii_lowercase())
                    .collect(),
                table.as_ref().to_ascii_lowercase(),
            )
        } else {
            (
                namespace
                    .into_iter()
                    .map(|segment| segment.as_ref().to_string())
                    .collect(),
                table.as_ref().to_string(),
            )
        };
        Self {
            catalog,
            namespace,
            table,
        }
    }

    pub fn from_canonical(catalog: String, namespace: Vec<String>, table: String) -> Self {
        Self {
            catalog,
            namespace,
            table,
        }
    }

    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    pub fn namespace(&self) -> &[String] {
        &self.namespace
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn into_parts(self) -> (String, Vec<String>, String) {
        (self.catalog, self.namespace, self.table)
    }

    /// Returns whether this owner belongs to `catalog` and `namespace` (including
    /// nested child namespaces under `namespace`).
    pub fn matches_namespace(
        &self,
        catalog: &str,
        namespace: &[String],
        case_insensitive: bool,
    ) -> bool {
        if self.catalog != catalog {
            return false;
        }
        if namespace.is_empty() {
            return self.namespace.is_empty();
        }
        if self.namespace.len() < namespace.len() {
            return false;
        }
        self.namespace
            .iter()
            .zip(namespace.iter())
            .all(|(lhs, rhs)| {
                if case_insensitive {
                    lhs.eq_ignore_ascii_case(rhs)
                } else {
                    lhs == rhs
                }
            })
    }
}

impl fmt::Display for TableOwnerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.catalog)?;
        for segment in &self.namespace {
            f.write_str(".")?;
            f.write_str(segment)?;
        }
        f.write_str(".")?;
        f.write_str(&self.table)
    }
}

/// Decoupled object-store root URL (`scheme://authority`) and explicit object-store
/// prefix path for a vended storage route.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct StorageRouteTarget {
    pub store_url: Url,
    pub prefix: Path,
}

impl StorageRouteTarget {
    pub fn new(store_url: Url, prefix: Path) -> Self {
        Self { store_url, prefix }
    }

    /// Extracts the store root URL (`scheme://authority` or `file:///`) from `url`,
    /// stripping any path, query, or fragment.
    pub fn store_root_url(url: &Url) -> DataFusionResult<Url> {
        if url.cannot_be_a_base() {
            return Err(plan_datafusion_err!("invalid storage location {url}"));
        }
        let mut root = url.clone();
        root.set_query(None);
        root.set_fragment(None);
        root.set_path("");
        Ok(root)
    }

    /// Constructs a [`StorageRouteTarget`] by stripping `url` to its store root URL
    /// and pairing it with an already-parsed object store `prefix`.
    pub fn from_url_and_prefix(url: &Url, prefix: Path) -> DataFusionResult<Self> {
        let store_url = Self::store_root_url(url)?;
        Ok(Self { store_url, prefix })
    }

    /// Constructs a [`StorageRouteTarget`] from a full URL by stripping the path/query/fragment
    /// to form the store root URL and converting the URL path via [`Path::from_url_path`].
    pub fn from_url(url: &Url) -> DataFusionResult<Self> {
        let prefix = Path::from_url_path(url.path())
            .map_err(|e| plan_datafusion_err!("invalid storage location {url}: {e}"))?;
        let store_url = Self::store_root_url(url)?;
        Ok(Self { store_url, prefix })
    }

    /// Returns the canonical `(scheme, authority, prefix)` place for this route target.
    pub fn canonical_place(&self) -> CanonicalPlace {
        CanonicalPlace::from_target(self)
    }
}

/// Canonical `(scheme, authority, prefix)` identifying a storage route within a session.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct CanonicalPlace {
    pub scheme: String,
    pub authority: String,
    pub prefix: Path,
}

impl CanonicalPlace {
    pub fn from_target(target: &StorageRouteTarget) -> Self {
        let (scheme, authority) = canonical_storage_key(&target.store_url);
        Self {
            scheme,
            authority,
            prefix: target.prefix.clone(),
        }
    }
}

/// Typed wire and session representation of how reads and writes are handled for a
/// storage route.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub enum StorageRouteMode {
    /// Reads and writes use vended credentials requested from the driver.
    Vended,
    /// Reads use vended credentials requested from the driver, while writes fall back
    /// to the environment's object store because write credentials were not issued.
    VendedReadWriteNotIssued { write_reason: String },
    /// A single access direction was declined by the catalog and falls back to the
    /// environment's object store.
    NotIssued {
        access: StorageAccess,
        reason: String,
    },
    /// Both reads and writes were declined by the catalog with independent reasons
    /// and fall back to the environment's object store.
    SplitNotIssued {
        read_reason: String,
        write_reason: String,
    },
    /// Reads and writes authoritatively route to the environment's default object store,
    /// overriding any broader vended ancestor prefix without falling back to it.
    DefaultStore,
}

/// Secret-free description of the storage backend and endpoint configuration that a
/// vended object store was constructed for.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub enum StorageKind {
    S3(Option<S3Endpoint>),
    S3Environment(S3EnvironmentEndpoint),
    AzureSas,
    OneLakeBearer,
    GcsOauth,
}

impl StorageKind {
    pub fn from_credential(credential: &StorageCredential) -> Self {
        match credential {
            StorageCredential::S3 { endpoint, .. } => Self::S3(endpoint.clone()),
            StorageCredential::S3Environment { endpoint } => Self::S3Environment(endpoint.clone()),
            StorageCredential::AzureSas { .. } => Self::AzureSas,
            StorageCredential::OneLakeBearer { .. } => Self::OneLakeBearer,
            StorageCredential::GcsOauth { .. } => Self::GcsOauth,
        }
    }

    pub fn matches(&self, credential: &StorageCredential) -> bool {
        match (self, credential) {
            (Self::S3(lhs), StorageCredential::S3 { endpoint: rhs, .. }) => lhs == rhs,
            (Self::S3Environment(lhs), StorageCredential::S3Environment { endpoint: rhs }) => {
                lhs == rhs
            }
            (Self::AzureSas, StorageCredential::AzureSas { .. })
            | (Self::OneLakeBearer, StorageCredential::OneLakeBearer { .. })
            | (Self::GcsOauth, StorageCredential::GcsOauth { .. }) => true,
            _ => false,
        }
    }
}

impl From<&StorageCredential> for StorageKind {
    fn from(credential: &StorageCredential) -> Self {
        Self::from_credential(credential)
    }
}

/// The session object store registry bound to a [`super::VendedObjectStores`] instance.
#[derive(Clone)]
pub enum VendedRegistryTarget {
    /// Concrete [`DynamicObjectStoreRegistry`] preserving per-prefix multipart upload support.
    Dynamic(Arc<DynamicObjectStoreRegistry>),
    /// Type-erased [`ObjectStoreRegistry`] fallback (for example custom test registries).
    Generic(Arc<dyn ObjectStoreRegistry>),
}

impl VendedRegistryTarget {
    pub fn as_registry(&self) -> &dyn ObjectStoreRegistry {
        match self {
            Self::Dynamic(registry) => registry.as_ref(),
            Self::Generic(registry) => registry.as_ref(),
        }
    }

    pub fn as_dynamic(&self) -> Option<&Arc<DynamicObjectStoreRegistry>> {
        match self {
            Self::Dynamic(registry) => Some(registry),
            Self::Generic(_) => None,
        }
    }
}

impl fmt::Debug for VendedRegistryTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dynamic(_) => f
                .debug_tuple("Dynamic")
                .field(&"<DynamicObjectStoreRegistry>")
                .finish(),
            Self::Generic(_) => f
                .debug_tuple("Generic")
                .field(&"<ObjectStoreRegistry>")
                .finish(),
        }
    }
}

/// Gets the storage credentials for an access level from where they are issued.
/// The error message must not contain secret values.
pub type StorageCredentialFetch = Arc<
    dyn Fn(
            StorageAccess,
        ) -> BoxFuture<'static, std::result::Result<TableStorageCredentials, String>>
        + Send
        + Sync,
>;

/// How a [`ScopedRouteInstall`] route should be served.
#[derive(Clone)]
pub enum ScopedRouteInstallKind {
    Vended {
        initial: TableStorageCredentials,
        fetch: StorageCredentialFetch,
    },
    /// Authoritatively route the prefix to the environment's default object store,
    /// overriding any broader vended ancestor prefix.
    DefaultStore,
}

impl fmt::Debug for ScopedRouteInstallKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Vended { initial, .. } => f
                .debug_struct("Vended")
                .field("initial", initial)
                .field("fetch", &"<fn>")
                .finish(),
            Self::DefaultStore => f.write_str("DefaultStore"),
        }
    }
}

/// A single storage route to install into [`super::VendedObjectStores`].
#[derive(Clone)]
pub struct ScopedRouteInstall {
    pub target: StorageRouteTarget,
    pub kind: ScopedRouteInstallKind,
}

impl ScopedRouteInstall {
    pub fn new(
        target: StorageRouteTarget,
        initial: TableStorageCredentials,
        fetch: StorageCredentialFetch,
    ) -> Self {
        Self {
            target,
            kind: ScopedRouteInstallKind::Vended { initial, fetch },
        }
    }

    pub fn default_store(target: StorageRouteTarget) -> Self {
        Self {
            target,
            kind: ScopedRouteInstallKind::DefaultStore,
        }
    }
}

impl fmt::Debug for ScopedRouteInstall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedRouteInstall")
            .field("target", &self.target)
            .field("kind", &self.kind)
            .finish()
    }
}

/// A storage location that the workers of a session access in the same way as
/// the session. It has no storage credentials.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct StorageRoute {
    pub owner: TableOwnerKey,
    pub target: StorageRouteTarget,
    /// The version of the storage locations of the session in which the session started
    /// to access the location in this way. The workers replace the object stores of a
    /// location that the session accesses anew, e.g. for another storage.
    pub version: u64,
    pub mode: StorageRouteMode,
}

/// A `NotIssued` storage route on a worker that observed an access-related failure
/// when falling back to environment credentials.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct FailedNotIssuedRoute {
    pub owner: TableOwnerKey,
    pub target: StorageRouteTarget,
    pub access: StorageAccess,
    pub version: u64,
}

/// The storage locations that the workers of a session access in the same way as
/// the session, with the storage credentials that they request from the session.
#[derive(Clone, Eq, PartialEq)]
pub struct StorageRoutes {
    /// The number of changes to the storage locations in the session.
    pub version: u64,
    /// The value that a request for storage credentials of the session must have.
    pub token: Vec<u8>,
    pub routes: Vec<StorageRoute>,
}

impl fmt::Debug for StorageRoutes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageRoutes")
            .field("version", &self.version)
            .field("token", &"<redacted>")
            .field("routes", &self.routes)
            .finish()
    }
}

/// A request of a worker for the storage credentials of its session.
#[derive(Clone, Eq, PartialEq)]
pub struct StorageCredentialsRequest {
    pub token: Arc<[u8]>,
    pub owner: TableOwnerKey,
    pub target: StorageRouteTarget,
    pub access: StorageAccess,
}

impl fmt::Debug for StorageCredentialsRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageCredentialsRequest")
            .field("token", &"<redacted>")
            .field("owner", &self.owner)
            .field("target", &self.target)
            .field("access", &self.access)
            .finish()
    }
}

/// Gets the storage credentials for a worker from its session.
/// The error message must not contain secret values.
pub type SessionStorageCredentialFetch = Arc<
    dyn Fn(
            StorageCredentialsRequest,
        ) -> BoxFuture<'static, std::result::Result<TableStorageCredentials, String>>
        + Send
        + Sync,
>;

/// The reason why a session does not give storage credentials to a worker.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum StorageCredentialsError {
    /// The request is not from a worker of the session.
    Denied,
    /// The session has no credentials for the request, with a message without
    /// secret values.
    Unavailable(String),
}

/// The description of an object store that accesses a storage location
/// with the credentials issued for an access level.
pub struct VendedStoreRequest<'a> {
    pub location: &'a Url,
    pub access: StorageAccess,
    /// The secret-free storage kind that is issued for the storage location.
    pub kind: &'a StorageKind,
    /// The credentials to start with, if they are fetched already.
    pub initial: Option<TableStorageCredentials>,
    pub fetch: StorageCredentialFetch,
}

pub type VendedStoreFactory =
    Arc<dyn Fn(VendedStoreRequest<'_>) -> Result<Arc<dyn ObjectStore>> + Send + Sync>;
