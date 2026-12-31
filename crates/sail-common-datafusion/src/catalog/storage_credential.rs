// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use url::Url;

/// RFC 3986 unreserved-preserving encode set for canonical path segments.
const PATH_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Normalizes equivalent object-store URL schemes ASCII case-insensitively so that
/// aliases such as `s3a`/`s3n` and `s3`, `abfss` and `abfs`, `wasbs` and `wasb`,
/// or `gcs` and `gs` share the same canonical scheme.
pub fn canonical_storage_scheme(scheme: &str) -> Cow<'_, str> {
    if scheme.eq_ignore_ascii_case("s3")
        || scheme.eq_ignore_ascii_case("s3a")
        || scheme.eq_ignore_ascii_case("s3n")
    {
        Cow::Borrowed("s3")
    } else if scheme.eq_ignore_ascii_case("abfs") || scheme.eq_ignore_ascii_case("abfss") {
        Cow::Borrowed("abfs")
    } else if scheme.eq_ignore_ascii_case("wasb") || scheme.eq_ignore_ascii_case("wasbs") {
        Cow::Borrowed("wasb")
    } else if scheme.eq_ignore_ascii_case("gs") || scheme.eq_ignore_ascii_case("gcs") {
        Cow::Borrowed("gs")
    } else if scheme.bytes().all(|b| !b.is_ascii_uppercase()) {
        Cow::Borrowed(scheme)
    } else {
        Cow::Owned(scheme.to_ascii_lowercase())
    }
}

/// Preserve the exact authority except for OneLake host case and workspace escaping.
/// Its Azure client decodes the workspace once, so e.g. R&D and R%26D refer to
/// the same store, while R%2526D and a differently cased name remain distinct.
pub fn canonical_storage_authority(url: &Url) -> Cow<'_, str> {
    route_authority(
        url.scheme(),
        url.authority(),
        url.username(),
        url.host_str(),
    )
}

fn route_authority<'a>(
    scheme: &str,
    authority: &'a str,
    username: &str,
    host: Option<&str>,
) -> Cow<'a, str> {
    if matches!(scheme, "abfs" | "abfss" | "wasb" | "wasbs")
        && !username.is_empty()
        && let Some(host) = host
        // Preserve authorities with a password or port verbatim.
        && authority.split_once('@') == Some((username, host))
        && is_onelake_storage_host(host)
        && let Ok(workspace) = percent_decode_str(username).decode_utf8()
        && !workspace.contains(['/', '\\'])
    {
        let encoded = utf8_percent_encode(&workspace, PATH_SEGMENT_ENCODE_SET);
        return Cow::Owned(format!("{encoded}@{}", host.to_ascii_lowercase()));
    }
    Cow::Borrowed(authority)
}

/// Returns the canonical scheme and authority used by object store and route lookups.
pub fn canonical_storage_key(url: &Url) -> (String, String) {
    let scheme = canonical_storage_scheme(url.scheme()).into_owned();
    (scheme, canonical_storage_authority(url).into_owned())
}

/// Returns whether `host` is a Microsoft Fabric OneLake storage host:
/// - `<account>.dfs.fabric.microsoft.com` (default & regional DFS)
/// - `<account>.blob.fabric.microsoft.com` (default & regional Blob)
/// - `{workspace}.z??.(onelake|dfs|blob).fabric.microsoft.com` (Workspace-level Private Link)
///
/// Non-storage Fabric hosts such as `fabric.microsoft.com`, `api.fabric.microsoft.com`,
/// and `onelake.table.fabric.microsoft.com` return `false`.
pub fn is_onelake_storage_host(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    let labels: Vec<&str> = lower.split('.').collect();
    match labels.as_slice() {
        [account, "dfs" | "blob", "fabric", "microsoft", "com"] => !account.is_empty(),
        [
            ws,
            zone,
            "onelake" | "dfs" | "blob",
            "fabric",
            "microsoft",
            "com",
        ] => {
            !ws.is_empty()
                && zone.len() >= 2
                && zone.starts_with('z')
                && zone[1..].bytes().all(|b| b.is_ascii_alphanumeric())
        }
        _ => false,
    }
}

/// Returns the other DFS or Blob hostname for the same OneLake account and zone.
/// Private Link hosts using the dedicated `.onelake.` service have no pair.
pub fn onelake_paired_host(host: &str) -> Option<String> {
    if !is_onelake_storage_host(host) {
        return None;
    }
    let host = host.to_ascii_lowercase();
    let (account, service) = host
        .strip_suffix(".fabric.microsoft.com")?
        .rsplit_once('.')?;
    let paired = match service {
        "dfs" => "blob",
        "blob" => "dfs",
        _ => return None,
    };
    Some(format!("{account}.{paired}.fabric.microsoft.com"))
}

/// Returns whether `scheme` is a syntactically valid RFC 3986 URI scheme.
pub fn is_valid_storage_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn is_azure_scheme(canonical_scheme: &str) -> bool {
    matches!(canonical_scheme, "abfs" | "wasb" | "az" | "adl")
}

/// Validates and splits a raw URL path (without its leading `/`) into raw and
/// single-layer percent-decoded UTF-8 segments, rejecting repeated slashes,
/// raw or decoded dot segments (`.` / `..`), decoded `/` or `\`, ASCII control
/// characters, and invalid UTF-8 sequences.
fn validate_and_split_raw_url_path(raw_path: &str) -> Result<(Vec<String>, Vec<String>), String> {
    if raw_path.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    // Strip at most one trailing `/`; repeated slashes (`//`) leave an empty segment
    // and are rejected.
    let stripped = raw_path.trim_suffix('/');
    let mut raw_segments = Vec::new();
    let mut decoded_segments = Vec::new();
    for segment in stripped.split('/') {
        if segment.is_empty() {
            return Err(
                "storage location path must not contain empty segments or '//'".to_string(),
            );
        }
        if segment == "." || segment == ".." {
            return Err("storage location path must not contain '.' or '..' segments".to_string());
        }
        let decoded = percent_decode_str(segment)
            .decode_utf8()
            .map_err(|_| {
                "storage location path contains invalid UTF-8 percent-encoding".to_string()
            })?
            .into_owned();
        if decoded == "." || decoded == ".." {
            return Err(
                "storage location path must not contain encoded '.' or '..' segments".to_string(),
            );
        }
        if decoded.contains('/') || decoded.contains('\\') {
            return Err("storage location path segment must not decode to '/' or '\\'".to_string());
        }
        if decoded.bytes().any(|b| b.is_ascii_control()) {
            return Err(
                "storage location path segment must not decode to ASCII control characters"
                    .to_string(),
            );
        }
        raw_segments.push(segment.to_string());
        decoded_segments.push(decoded);
    }
    Ok((raw_segments, decoded_segments))
}

fn validate_raw_authority(raw_authority: &str, canonical_scheme: &str) -> Result<(), String> {
    if canonical_scheme != "file" && raw_authority.is_empty() {
        return Err("storage location authority must not be empty".to_string());
    }
    if let Some((userinfo, host_port)) = raw_authority.rsplit_once('@') {
        if !is_azure_scheme(canonical_scheme) {
            return Err(format!(
                "storage location scheme '{canonical_scheme}' must not contain userinfo"
            ));
        }
        if userinfo.is_empty() || userinfo.contains('@') {
            return Err("storage location must not contain malformed userinfo".to_string());
        }
        if userinfo.contains(':') {
            return Err("storage location must not contain a password".to_string());
        }
        if host_port.is_empty() {
            return Err("storage location host must not be empty".to_string());
        }
    }
    Ok(())
}

/// A strictly validated, normalized storage location prefix used for credential
/// scoping and location comparison.
///
/// Equality, hashing, and [`Self::covers`] are keyed strictly on
/// `(canonical_scheme, verbatim authority, decoded_segments)` — never on `.host()`
/// alone — preventing Azure cross-container credential bleed (`abfss://c1@acct` vs
/// `abfss://c2@acct`) and port spoofing (`s3://bucket:9000` vs `s3://bucket`).
///
/// Original raw segments are retained separately so callers that preserve percent-encoding
/// spelling (such as Iceberg subprefix alignment) can inspect [`Self::raw_segments`].
#[derive(Debug, Clone)]
pub struct StorageLocationPrefix {
    scheme: String,
    authority: String,
    host: Option<String>,
    username: String,
    raw_segments: Vec<String>,
    decoded_segments: Vec<String>,
}

impl PartialEq for StorageLocationPrefix {
    fn eq(&self, other: &Self) -> bool {
        self.scheme == other.scheme
            && self.authority == other.authority
            && self.decoded_segments == other.decoded_segments
    }
}

impl Eq for StorageLocationPrefix {}

impl Hash for StorageLocationPrefix {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.scheme.hash(state);
        self.authority.hash(state);
        self.decoded_segments.hash(state);
    }
}

impl fmt::Display for StorageLocationPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_canonical_string())
    }
}

impl StorageLocationPrefix {
    /// Parses and strictly validates an explicit URL credential prefix.
    ///
    /// Rejects control characters (checked before trimming), empty inputs, `"/"`,
    /// `"file:///"`, bare local paths, query/fragment/backslash characters,
    /// non-`://` non-`file:/` schemes, empty non-`file` authorities, passwords,
    /// non-Azure usernames, repeated slashes, invalid UTF-8 percent-encoding,
    /// and raw or single-layer percent-decoded `.`, `..`, `/`, `\`, or ASCII
    /// control characters (validated before `Url::parse` to prevent WHATWG
    /// `%2e`/`%2e%2e` collapse).
    ///
    /// Cloud bucket/container roots (empty path segments) are accepted so
    /// [`Self::covers`] can evaluate them; callers that disallow bucket-root
    /// routes can check [`Self::is_bucket_root`].
    pub fn parse_credential_prefix(raw: &str) -> Result<Self, String> {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err("storage location must not contain ASCII control characters".to_string());
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("storage location must not be empty".to_string());
        }

        let (raw_segments, decoded_segments) = if let Some((raw_scheme, rest)) =
            trimmed.split_once("://")
        {
            if !is_valid_storage_scheme(raw_scheme) {
                return Err(format!("invalid storage location scheme '{raw_scheme}'"));
            }
            if rest.contains(['?', '#', '\\']) {
                return Err("storage location URL must not contain '?', '#', or '\\'".to_string());
            }
            let canonical_scheme = canonical_storage_scheme(raw_scheme);
            let (raw_authority, raw_path) = if canonical_scheme == "file" {
                rest.split_once('/').ok_or_else(|| {
                    "file storage location URL must include an absolute path".to_string()
                })?
            } else {
                rest.split_once('/').unwrap_or((rest, ""))
            };
            validate_raw_authority(raw_authority, canonical_scheme.as_ref())?;
            validate_and_split_raw_url_path(raw_path)?
        } else if let Some((raw_scheme, rest)) = trimmed.split_once(':') {
            if !is_valid_storage_scheme(raw_scheme) {
                return Err("storage location must be a valid URL".to_string());
            }
            if !raw_scheme.eq_ignore_ascii_case("file") {
                return Err("storage location URL must use 'scheme://authority' format".to_string());
            }
            let Some(raw_path) = rest.strip_prefix('/') else {
                return Err("file storage location URL must use an absolute path".to_string());
            };
            if rest.contains(['?', '#', '\\']) {
                return Err("storage location URL must not contain '?', '#', or '\\'".to_string());
            }
            validate_and_split_raw_url_path(raw_path)?
        } else {
            return Err("storage location must be an explicit URL with a scheme".to_string());
        };

        let url = Url::parse(trimmed).map_err(|e| format!("invalid storage location URL: {e}"))?;
        if url.cannot_be_a_base() {
            return Err("storage location URL must be hierarchical".to_string());
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err("storage location URL must not contain a query or fragment".to_string());
        }
        if url.password().is_some() {
            return Err("storage location URL must not contain a password".to_string());
        }

        let scheme = canonical_storage_scheme(url.scheme()).into_owned();
        if !url.username().is_empty() && !is_azure_scheme(&scheme) {
            return Err(format!(
                "storage location scheme '{scheme}' must not contain a username"
            ));
        }

        let authority = url.authority().to_string();
        if scheme != "file" && authority.is_empty() {
            return Err("storage location authority must not be empty".to_string());
        }

        let url_raw_path = url.path().trim_prefix('/');
        let (_, url_decoded_segments) = validate_and_split_raw_url_path(url_raw_path)?;
        if url_decoded_segments != decoded_segments {
            return Err(
                "storage location path normalization mismatch after URL parsing".to_string(),
            );
        }

        if scheme == "file" && decoded_segments.is_empty() {
            return Err("file:// root path is not allowed as a storage prefix".to_string());
        }

        Ok(Self {
            scheme,
            authority,
            host: url.host_str().map(str::to_string),
            username: url.username().to_string(),
            raw_segments,
            decoded_segments,
        })
    }

    /// Parses an absolute local filesystem path into a canonical `file://`
    /// [`StorageLocationPrefix`] via [`Url::from_file_path`], rejecting ASCII
    /// control characters (before trimming), backslashes, root `"/"`, and raw
    /// `.`, `..`, or `//` segments while preserving valid local filenames such
    /// as `/tmp/a?b` or `/tmp/100%`.
    pub fn from_local_path(raw: &str) -> Result<Self, String> {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err("local storage path must not contain ASCII control characters".to_string());
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("local storage path must not be empty".to_string());
        }
        if trimmed.contains('\\') {
            return Err("local storage path must not contain '\\'".to_string());
        }
        let Some(after_root) = trimmed.strip_prefix('/') else {
            return Err("local storage path must be absolute".to_string());
        };
        if after_root.is_empty() {
            return Err("local storage path must not be root '/'".to_string());
        }
        let stripped = after_root.trim_suffix('/');
        let mut decoded_segments = Vec::new();
        for segment in stripped.split('/') {
            if segment.is_empty() {
                return Err(
                    "local storage path must not contain empty segments or '//'".to_string()
                );
            }
            if segment == "." || segment == ".." {
                return Err("local storage path must not contain '.' or '..' segments".to_string());
            }
            decoded_segments.push(segment.to_string());
        }

        let url = Url::from_file_path(trimmed)
            .map_err(|()| "local storage path must be a valid absolute file path".to_string())?;
        let url_stripped = url.path().trim_prefix('/').trim_suffix('/');
        let raw_segments = if url_stripped.is_empty() {
            Vec::new()
        } else {
            url_stripped.split('/').map(str::to_string).collect()
        };
        if raw_segments.len() != decoded_segments.len() {
            return Err("local storage path normalization mismatch".to_string());
        }

        Ok(Self {
            scheme: "file".to_string(),
            authority: url.authority().to_string(),
            host: url.host_str().map(str::to_string),
            username: url.username().to_string(),
            raw_segments,
            decoded_segments,
        })
    }

    /// Parses either an explicit storage URL (using [`Self::parse_credential_prefix`])
    /// or an absolute local filesystem path (using [`Self::from_local_path`]).
    pub fn parse_location(raw: &str) -> Result<Self, String> {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err("storage location must not contain ASCII control characters".to_string());
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("storage location must not be empty".to_string());
        }
        let looks_like_url = trimmed.contains("://")
            || trimmed
                .split_once(':')
                .is_some_and(|(scheme, _)| is_valid_storage_scheme(scheme));
        if looks_like_url {
            Self::parse_credential_prefix(raw)
        } else {
            Self::from_local_path(raw)
        }
    }

    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    pub fn authority(&self) -> &str {
        &self.authority
    }

    /// The authority used by object-store routes, without changing prefix equality.
    pub fn route_authority(&self) -> Cow<'_, str> {
        route_authority(
            self.scheme(),
            self.authority(),
            self.username(),
            self.host(),
        )
    }

    pub fn host(&self) -> Option<&str> {
        self.host.as_deref()
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn raw_segments(&self) -> &[String] {
        &self.raw_segments
    }

    pub fn decoded_segments(&self) -> &[String] {
        &self.decoded_segments
    }

    /// Returns `true` when this prefix refers to a cloud bucket/container root
    /// with no path segments.
    pub fn is_bucket_root(&self) -> bool {
        self.decoded_segments.is_empty()
    }

    /// Returns `true` if `self` covers `other` on a decoded path-segment boundary
    /// within the same canonical scheme and verbatim authority.
    pub fn covers(&self, other: &Self) -> bool {
        self.scheme == other.scheme
            && self.authority == other.authority
            && other.decoded_segments.starts_with(&self.decoded_segments)
    }

    /// Returns the parent directory prefix by removing the final path segment, or
    /// `None` if already at a root (or if removing the final segment of a `file://`
    /// prefix would yield the disallowed root `file:///`).
    pub fn parent_directory(&self) -> Option<Self> {
        if self.decoded_segments.is_empty()
            || (self.scheme == "file" && self.decoded_segments.len() == 1)
        {
            return None;
        }
        let mut parent = self.clone();
        parent.raw_segments.pop();
        parent.decoded_segments.pop();
        Some(parent)
    }

    /// Formats the canonical normalized URL string (canonical scheme, verbatim
    /// authority, RFC 3986 percent-encoded segments, no trailing slash).
    pub fn to_canonical_string(&self) -> String {
        let mut out = format!("{}://{}", self.scheme, self.authority);
        for segment in &self.decoded_segments {
            out.push('/');
            for part in utf8_percent_encode(segment, PATH_SEGMENT_ENCODE_SET) {
                out.push_str(part);
            }
        }
        out
    }
}

/// Returns whether two storage locations (explicit URLs or absolute local paths)
/// resolve to the exact same canonical `(scheme, authority, decoded_segments)`.
/// Returns `false` if either input is invalid.
pub fn same_storage_location(left: &str, right: &str) -> bool {
    matches!(
        (
            StorageLocationPrefix::parse_location(left),
            StorageLocationPrefix::parse_location(right),
        ),
        (Ok(left), Ok(right)) if left == right
    )
}

/// The access level of a storage credential issued by a catalog.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum StorageAccess {
    Read,
    ReadWrite,
}

/// An S3-compatible storage (or AWS S3 configuration override) that a catalog names
/// for a location.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct S3Endpoint {
    /// Custom S3-compatible endpoint URL, or `None` for standard AWS S3.
    pub url: Option<String>,
    /// The region that the requests are signed with.
    pub region: Option<String>,
    /// Whether to use path-style addressing (`Some(true)`) or virtual-hosted-style
    /// addressing (`Some(false)`). When `None`, custom endpoints default to path-style
    /// addressing and AWS S3 keeps the default of the environment/client.
    pub path_style_access: Option<bool>,
}

impl S3Endpoint {
    /// Validates an S3-compatible endpoint URL, requiring `http` or `https` with a host
    /// and rejecting embedded userinfo, query parameters, and fragments.
    pub fn validate_url(raw: &str) -> Result<Url, &'static str> {
        let parsed = Url::parse(raw).map_err(|_| "invalid S3 endpoint URL")?;
        if !matches!(parsed.scheme(), "http" | "https") || !parsed.has_host() {
            return Err("S3 endpoint URL must use http or https with a host");
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err("S3 endpoint URL must not contain userinfo");
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err("S3 endpoint URL must not contain a query or fragment");
        }
        Ok(parsed)
    }
}

/// A required S3-compatible storage endpoint accessed using ambient environment
/// credentials (used by [`StorageCredential::S3Environment`]).
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct S3EnvironmentEndpoint {
    pub url: String,
    /// The region that the requests are signed with.
    pub region: Option<String>,
    /// Whether to use path-style addressing (`Some(true)`) or virtual-hosted-style
    /// addressing (`Some(false)`). When `None`, custom endpoints default to path-style
    /// addressing.
    pub path_style_access: Option<bool>,
}

impl From<&S3EnvironmentEndpoint> for S3Endpoint {
    fn from(endpoint: &S3EnvironmentEndpoint) -> Self {
        Self {
            url: Some(endpoint.url.clone()),
            region: endpoint.region.clone(),
            path_style_access: endpoint.path_style_access,
        }
    }
}

impl From<S3EnvironmentEndpoint> for S3Endpoint {
    fn from(endpoint: S3EnvironmentEndpoint) -> Self {
        Self {
            url: Some(endpoint.url),
            region: endpoint.region,
            path_style_access: endpoint.path_style_access,
        }
    }
}

/// A temporary storage credential issued by a catalog.
///
/// The credential is not serializable and its secret values are not shown
/// when it is formatted, so that it does not end up in plans, logs, or errors.
#[derive(Clone, Eq, PartialEq)]
pub enum StorageCredential {
    S3 {
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
        /// The storage that the credential is for, if it is not AWS S3.
        endpoint: Option<S3Endpoint>,
    },
    /// No credential for an S3-compatible storage, which is accessed with the
    /// credentials of the environment.
    S3Environment {
        endpoint: S3EnvironmentEndpoint,
    },
    AzureSas {
        token: String,
    },
    OneLakeBearer {
        token: String,
    },
    GcsOauth {
        token: String,
    },
}

impl fmt::Debug for StorageCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::S3 { .. } => "S3",
            Self::S3Environment { .. } => "S3Environment",
            Self::AzureSas { .. } => "AzureSas",
            Self::OneLakeBearer { .. } => "OneLakeBearer",
            Self::GcsOauth { .. } => "GcsOauth",
        };
        write!(f, "StorageCredential::{kind}(<redacted>)")
    }
}

/// The storage credential issued by a catalog for the storage location of a table.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct TableStorageCredentials {
    pub credential: StorageCredential,
    /// The time when the credential expires, in milliseconds since the Unix epoch.
    pub expires_at_ms: Option<i64>,
    /// The access that the credential is known to give. A credential from a catalog
    /// can give more than the requested access. A credential that a worker gets from
    /// its session has the requested access here, whatever the credential gives.
    pub access: StorageAccess,
}

/// How a catalog-scoped storage location prefix should be accessed.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ScopedStorageCredentials {
    /// Access the prefix using vended credentials issued by the catalog.
    Vended(TableStorageCredentials),
    /// Authoritatively route the prefix to the environment's default object store,
    /// overriding any broader vended ancestor prefix without falling back to it.
    DefaultStore,
}

/// Temporary storage credentials (or an explicit default-store override) issued by a
/// catalog for a specific storage location prefix of a table.
///
/// Like [`TableStorageCredentials`], this type is not serializable and its secret
/// values are redacted when formatted with [`fmt::Debug`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ScopedTableStorageCredentials {
    pub location: String,
    pub credentials: ScopedStorageCredentials,
}

impl ScopedTableStorageCredentials {
    pub fn vended(location: impl Into<String>, credentials: TableStorageCredentials) -> Self {
        Self {
            location: location.into(),
            credentials: ScopedStorageCredentials::Vended(credentials),
        }
    }

    pub fn default_store(location: impl Into<String>) -> Self {
        Self {
            location: location.into(),
            credentials: ScopedStorageCredentials::DefaultStore,
        }
    }
}

struct TableAccessCleanupInner {
    cleanup: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl TableAccessCleanupInner {
    fn run_now(&self) {
        // Recover from lock poisoning rather than panicking inside cleanup or Drop.
        let cleanup = match self.cleanup.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(cleanup) = cleanup {
            cleanup();
        }
    }
}

impl Drop for TableAccessCleanupInner {
    fn drop(&mut self) {
        self.run_now();
    }
}

/// Shared RAII handle that runs an idempotent cleanup callback at most once, either
/// explicitly via [`Self::run_now`] or automatically when the last clone is dropped.
///
/// Cloning shares ownership of the same cleanup action, so temporary plan clones
/// created during optimization or physical planning do not trigger cleanup while a
/// live plan still holds a clone.
#[derive(Clone)]
pub struct TableAccessCleanup(Arc<TableAccessCleanupInner>);

impl TableAccessCleanup {
    pub fn new(cleanup: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self(Arc::new(TableAccessCleanupInner {
            cleanup: Mutex::new(Some(Box::new(cleanup))),
        }))
    }

    /// Runs the cleanup callback synchronously if it has not already been executed.
    pub fn run_now(&self) {
        self.0.run_now();
    }
}

impl fmt::Debug for TableAccessCleanup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TableAccessCleanup")
    }
}

/// Scope guard that executes one or more [`TableAccessCleanup`] handles either
/// explicitly via [`Self::run_now`] or automatically when dropped.
#[derive(Debug, Default)]
pub struct TableAccessCleanupGuard {
    cleanups: Vec<TableAccessCleanup>,
}

impl TableAccessCleanupGuard {
    pub fn new(cleanups: impl IntoIterator<Item = TableAccessCleanup>) -> Self {
        Self {
            cleanups: cleanups.into_iter().collect(),
        }
    }

    pub fn push(&mut self, cleanup: TableAccessCleanup) {
        self.cleanups.push(cleanup);
    }

    pub fn extend(&mut self, cleanups: impl IntoIterator<Item = TableAccessCleanup>) {
        self.cleanups.extend(cleanups);
    }

    pub fn is_empty(&self) -> bool {
        self.cleanups.is_empty()
    }

    /// Transfers ownership of all cleanup handles out of this guard without
    /// running them.
    pub fn take(&mut self) -> Vec<TableAccessCleanup> {
        std::mem::take(&mut self.cleanups)
    }

    /// Drops this guard's cleanup handles without calling [`TableAccessCleanup::run_now`].
    /// When another live clone owns the cleanup, execution is deferred to that owner.
    pub fn defuse(&mut self) {
        self.cleanups.clear();
    }

    pub fn run_now(&mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup.run_now();
        }
    }
}

impl Drop for TableAccessCleanupGuard {
    fn drop(&mut self) {
        self.run_now();
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use super::{
        StorageLocationPrefix, TableAccessCleanup, TableAccessCleanupGuard, onelake_paired_host,
        same_storage_location,
    };

    #[test]
    fn onelake_workspace_keys_decode_once_and_preserve_case() {
        let key = |workspace: &str, domain: &str| {
            let url =
                url::Url::parse(&format!("abfss://{workspace}@onelake.dfs.{domain}/lh")).unwrap();
            super::canonical_storage_key(&url)
        };
        let fabric = "fabric.microsoft.com";
        let azure = "core.windows.net";
        let plain = key("R&D+test", fabric);
        assert_eq!(plain, key("R%26D%2btest", fabric));
        assert_eq!(plain, key("R%26D%2Btest", "Fabric.Microsoft.com"));
        for other in ["R%2526D+test", "R&D%20test", "r&D+test"] {
            assert_ne!(plain, key(other, fabric));
        }
        assert_ne!(key("R&D", azure), key("R%26D", azure));
    }

    #[test]
    fn onelake_host_pairs_preserve_the_account_and_private_link_zone() {
        for account in ["onelake", "westus-onelake", "workspace.z28"] {
            let dfs = format!("{account}.dfs.fabric.microsoft.com");
            let blob = format!("{account}.blob.fabric.microsoft.com");
            assert_eq!(
                onelake_paired_host(&dfs.to_ascii_uppercase()),
                Some(blob.clone())
            );
            assert_eq!(onelake_paired_host(&blob), Some(dfs));
        }
        for host in [
            "workspace.z28.onelake.fabric.microsoft.com",
            "workspace.invalid.dfs.fabric.microsoft.com",
            "onelake.dfs.fabric.microsoft.com.example.org",
            "account.blob.core.windows.net",
        ] {
            assert_eq!(onelake_paired_host(host), None);
        }
    }

    fn normalize_storage_location(raw: &str) -> Result<String, String> {
        StorageLocationPrefix::parse_location(raw).map(|prefix| prefix.to_canonical_string())
    }

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn table_access_cleanup_runs_once_via_run_now_and_ignores_subsequent_drops() {
        let count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&count);
        let cleanup = TableAccessCleanup::new(move || {
            count_clone.fetch_add(1, AtomicOrdering::SeqCst);
        });
        let clone_a = cleanup.clone();
        let clone_b = cleanup.clone();

        drop(clone_a);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        cleanup.run_now();
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);

        // Subsequent explicit calls and drops of remaining clones are no-ops.
        cleanup.run_now();
        clone_b.run_now();
        drop(clone_b);
        drop(cleanup);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn table_access_cleanup_runs_once_when_last_clone_drops() {
        let count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&count);
        let cleanup = TableAccessCleanup::new(move || {
            count_clone.fetch_add(1, AtomicOrdering::SeqCst);
        });
        let temp_clone = cleanup.clone();

        // Dropping a temporary clone while a live handle remains must not evict prematurely.
        drop(temp_clone);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        // Dropping the final handle evicts immediately.
        drop(cleanup);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn table_access_cleanup_guard_supports_multiple_handles_take_and_defuse() {
        let count = Arc::new(AtomicUsize::new(0));
        let make = || {
            let c = Arc::clone(&count);
            TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        };

        let mut guard = TableAccessCleanupGuard::new(Some(make()));
        guard.push(make());
        assert!(!guard.is_empty());

        let taken = guard.take();
        assert!(guard.is_empty());
        drop(guard);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        let keep_alive = taken.clone();
        let mut guard2 = TableAccessCleanupGuard::new(taken);
        guard2.defuse();
        drop(guard2);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        let mut guard3 = TableAccessCleanupGuard::new(keep_alive);
        guard3.run_now();
        assert_eq!(count.load(AtomicOrdering::SeqCst), 2);
    }

    #[test]
    fn storage_location_prefix_rejects_traversal_encoding_control_and_malformed_urls() {
        let invalid_cases = [
            "",
            "   ",
            "/",
            "file:///",
            "file:/",
            "file://localhost/",
            "s3://",
            "s3:///",
            "s3:///bucket/a",
            "s3://bucket//",
            "s3://bucket//a",
            "s3://bucket/a//b",
            "s3://bucket/a/b//",
            "s3://bucket/./a",
            "s3://bucket/../a",
            "s3://bucket/a/..",
            // WHATWG url-2.5.9 silently collapses %2e / %2e%2e unless rejected pre-parse.
            "s3://bucket/%2e/a",
            "s3://bucket/%2E/a",
            "s3://bucket/%2e%2e/a",
            "s3://bucket/%2E%2E/a",
            "s3://bucket/%2e./a",
            "s3://bucket/.%2e/a",
            "file:///tmp/%2e%2e/etc/passwd",
            "file:/tmp/%2e%2e/etc/passwd",
            // Encoded slashes, backslashes, control chars, invalid UTF-8.
            "s3://bucket/a%2fb",
            "s3://bucket/a%2Fb",
            "s3://bucket/a%5cb",
            "s3://bucket/a%5Cb",
            "s3://bucket/a\\b",
            "s3://bucket/a?foo=1",
            "s3://bucket/a#frag",
            "s3://bucket/a/%00/b",
            "s3://bucket/a/%0a/b",
            "s3://bucket/a/%7f/b",
            "s3://bucket/%ff/b",
            // Control chars before trim.
            "\ns3://bucket/a",
            "s3://bucket/a\n",
            "\ts3://bucket/a",
            "s3://bucket/a\r",
            "s3://bucket/a\x00",
            // Non-:// non-file forms.
            "http:example.com/a",
            "s3:/bucket/a",
            "s3:bucket/a",
            "file:relative/path",
            // Bare local paths are rejected for credential prefixes.
            "/tmp/warehouse/tbl",
            // Passwords & non-Azure usernames.
            "s3://user@bucket/a",
            "s3://user:pass@bucket/a",
            "s3://:pass@bucket/a",
            "s3://@bucket/a",
            "gs://user@bucket/a",
            "http://user@host/a",
            "https://user:pass@host/a",
            "file://user@localhost/tmp/a",
            "abfss://c1:secret@acct.dfs.core.windows.net/a",
            "abfss://c1:@acct.dfs.core.windows.net/a",
            "abfss://@acct.dfs.core.windows.net/a",
            "abfss://c1@c2@acct.dfs.core.windows.net/a",
            "abfss://c1@/a",
        ];

        for case in invalid_cases {
            assert!(
                StorageLocationPrefix::parse_credential_prefix(case).is_err(),
                "expected invalid credential prefix to be rejected: {case:?}"
            );
        }
    }

    #[test]
    fn storage_location_prefix_isolates_azure_containers_and_ports() {
        let c1 = StorageLocationPrefix::parse_credential_prefix(
            "abfss://c1@acct.dfs.core.windows.net/dir",
        )
        .unwrap();
        let c2 = StorageLocationPrefix::parse_credential_prefix(
            "abfss://c2@acct.dfs.core.windows.net/dir",
        )
        .unwrap();
        assert_eq!(c1.scheme(), "abfs");
        assert_eq!(c1.authority(), "c1@acct.dfs.core.windows.net");
        assert_eq!(c1.username(), "c1");
        assert_eq!(c1.host(), Some("acct.dfs.core.windows.net"));
        assert_ne!(c1, c2);
        assert!(!c1.covers(&c2));
        assert!(!c2.covers(&c1));

        let with_port =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket:9000/dir").unwrap();
        let without_port =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket/dir").unwrap();
        assert_ne!(with_port, without_port);
        assert!(!with_port.covers(&without_port));
        assert!(!without_port.covers(&with_port));
    }

    #[test]
    fn storage_location_prefix_bucket_root_covers_parent_and_encoding_equivalence() {
        let root = StorageLocationPrefix::parse_credential_prefix("s3a://My-Bucket/").unwrap();
        assert!(root.is_bucket_root());
        assert_eq!(root.scheme(), "s3");
        assert_eq!(root.authority(), "My-Bucket");
        assert!(root.decoded_segments().is_empty());
        assert!(root.parent_directory().is_none());

        let child =
            StorageLocationPrefix::parse_credential_prefix("s3://My-Bucket/db/tbl/").unwrap();
        assert!(!child.is_bucket_root());
        assert!(root.covers(&child));
        assert!(!child.covers(&root));

        let sibling =
            StorageLocationPrefix::parse_credential_prefix("s3://My-Bucket/db/tbl2").unwrap();
        assert!(!child.covers(&sibling));

        let parent = child.parent_directory().unwrap();
        assert_eq!(parent.decoded_segments(), &["db".to_string()]);
        assert!(parent.covers(&child));
        assert!(parent.covers(&sibling));
        assert_eq!(parent.parent_directory().unwrap(), root);

        let file_top = StorageLocationPrefix::parse_credential_prefix("file:///tmp").unwrap();
        assert!(file_top.parent_directory().is_none());
        let file_child =
            StorageLocationPrefix::parse_credential_prefix("file:/tmp/table/").unwrap();
        assert_eq!(file_child.parent_directory().unwrap(), file_top);

        // Encoding-spelling equivalence: same Eq/Hash/covers, distinct raw_segments.
        let lower =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket/p%3a1/k=v").unwrap();
        let upper =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket/p%3A1/k%3Dv").unwrap();
        assert_eq!(lower, upper);
        assert_eq!(hash_of(&lower), hash_of(&upper));
        assert_eq!(lower.raw_segments(), &["p%3a1", "k=v"]);
        assert_eq!(upper.raw_segments(), &["p%3A1", "k%3Dv"]);
        assert_eq!(lower.decoded_segments(), &["p:1", "k=v"]);
        assert_eq!(lower.to_canonical_string(), upper.to_canonical_string());
    }

    #[test]
    fn normalize_and_same_storage_location_handle_local_paths_safely() {
        assert_eq!(
            normalize_storage_location("/tmp/a?b").unwrap(),
            "file:///tmp/a%3Fb"
        );
        assert_eq!(
            normalize_storage_location("/tmp/100%").unwrap(),
            "file:///tmp/100%25"
        );
        assert!(same_storage_location("/tmp/a?b", "file:///tmp/a%3Fb"));
        assert!(same_storage_location("/tmp/100%", "file:///tmp/100%25"));
        assert!(same_storage_location("/tmp/dir/", "file:///tmp/dir"));
        assert!(same_storage_location("s3a://Bucket/a/", "s3://Bucket/a"));

        for bad_local in [
            "/",
            "/tmp//a",
            "/tmp/a//",
            "/tmp/./a",
            "/tmp/../a",
            "/tmp/a\\b",
            "/tmp/a\nb",
            "relative/path",
        ] {
            assert!(
                normalize_storage_location(bad_local).is_err(),
                "expected invalid local path to be rejected: {bad_local:?}"
            );
            assert!(!same_storage_location(bad_local, bad_local));
        }
    }
}
