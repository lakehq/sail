// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt;
use std::sync::{Arc, Mutex};

use url::Url;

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

/// Returns the canonical `(scheme, authority)` key for `url`, normalizing scheme aliases
/// via [`canonical_storage_scheme`] while preserving the exact authority.
///
/// Authority case is preserved verbatim so cache keys always match the bucket, container,
/// or account name passed to the underlying object-store builders (for example S3, GCS,
/// and Azure).
pub fn canonical_storage_key(url: &Url) -> (String, String) {
    let scheme = canonical_storage_scheme(url.scheme()).into_owned();
    let authority = url.authority().to_string();
    (scheme, authority)
}

/// Returns a canonical storage location prefix suitable for prefix matching:
/// trims surrounding whitespace, normalizes equivalent schemes via
/// [`canonical_storage_scheme`], preserves authority case verbatim, and strips
/// trailing slashes.
pub fn canonical_storage_location(location: &str) -> String {
    let trimmed = location.trim();
    if let Ok(url) = Url::parse(trimmed)
        && !url.cannot_be_a_base()
    {
        let scheme = canonical_storage_scheme(url.scheme());
        let authority = url.authority();
        let path = url.path().trim_end_matches('/');
        return format!("{scheme}://{authority}{path}");
    }
    let trimmed = trimmed.trim_end_matches('/');
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return trimmed.to_string();
    };
    let normalized_scheme = canonical_storage_scheme(scheme);
    format!("{normalized_scheme}://{rest}")
}

/// Returns whether a percent-decoded URL path segment contains empty sub-segments
/// (for example from `%2F`), dot traversal (`.` / `..`), or ASCII control characters.
pub fn is_unsafe_decoded_path_segment(decoded: &str) -> bool {
    decoded
        .split('/')
        .any(|part| part.is_empty() || part == "." || part == "..")
        || decoded.bytes().any(|b| b.is_ascii_control())
}

/// The access level of a storage credential issued by a catalog.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum StorageAccess {
    Read,
    ReadWrite,
}

/// An S3-compatible storage (or AWS S3 configuration override) that a catalog names
/// for a location.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct S3Endpoint {
    pub url: String,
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
        endpoint: S3Endpoint,
    },
    AzureSas {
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
            Self::GcsOauth { .. } => "GcsOauth",
        };
        write!(f, "StorageCredential::{kind}(<redacted>)")
    }
}

impl StorageCredential {
    /// The S3-compatible storage that the credential is for, if any.
    pub fn s3_endpoint(&self) -> Option<&S3Endpoint> {
        match self {
            Self::S3 { endpoint, .. } => endpoint.as_ref(),
            Self::S3Environment { endpoint } => Some(endpoint),
            Self::AzureSas { .. } | Self::GcsOauth { .. } => None,
        }
    }

    /// Whether an object store that is created for the other credential can be used
    /// with this credential.
    pub fn is_for_storage_of(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
            && self.s3_endpoint() == other.s3_endpoint()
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

/// Temporary storage credentials issued by a catalog for a specific storage location
/// prefix of a table.
///
/// Like [`TableStorageCredentials`], this type is not serializable and its secret
/// values are redacted when formatted with [`fmt::Debug`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ScopedTableStorageCredentials {
    pub location: String,
    pub credentials: TableStorageCredentials,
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

/// Scope guard that executes an optional [`TableAccessCleanup`] either explicitly via
/// [`Self::run_now`] or automatically when dropped.
pub struct TableAccessCleanupGuard {
    cleanup: Option<TableAccessCleanup>,
}

impl TableAccessCleanupGuard {
    pub fn new(cleanup: Option<TableAccessCleanup>) -> Self {
        Self { cleanup }
    }

    pub fn run_now(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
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
mod tests {
    use std::borrow::Cow;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use super::{
        TableAccessCleanup, canonical_storage_key, canonical_storage_location,
        canonical_storage_scheme,
    };

    #[test]
    fn canonical_storage_scheme_normalizes_aliases_and_case() {
        for (input, expected) in [
            ("s3", "s3"),
            ("S3", "s3"),
            ("s3a", "s3"),
            ("S3A", "s3"),
            ("s3n", "s3"),
            ("S3n", "s3"),
            ("abfs", "abfs"),
            ("ABFS", "abfs"),
            ("abfss", "abfs"),
            ("ABFSS", "abfs"),
            ("wasb", "wasb"),
            ("wasbs", "wasb"),
            ("WASBS", "wasb"),
            ("gs", "gs"),
            ("GS", "gs"),
            ("gcs", "gs"),
            ("GCS", "gs"),
            ("file", "file"),
            ("memory", "memory"),
            ("oss", "oss"),
            ("HTTP", "http"),
        ] {
            assert_eq!(canonical_storage_scheme(input).as_ref(), expected);
        }
        assert!(matches!(
            canonical_storage_scheme("file"),
            Cow::Borrowed("file")
        ));
        assert!(matches!(canonical_storage_scheme("HTTP"), Cow::Owned(_)));
    }

    #[test]
    fn canonical_storage_key_and_location_fold_scheme_aliases_and_preserve_authority_case()
    -> Result<(), url::ParseError> {
        // S3 folds scheme aliases while preserving exact bucket case.
        assert_eq!(
            canonical_storage_location("s3a://TestBucket/wh/tbl/"),
            "s3://TestBucket/wh/tbl"
        );
        assert_eq!(
            canonical_storage_location("S3N://TestBucket/wh/tbl"),
            "s3://TestBucket/wh/tbl"
        );
        assert_ne!(
            canonical_storage_location("s3://TestBucket/wh/tbl"),
            canonical_storage_location("s3://testbucket/wh/tbl")
        );

        // GCS folds gcs -> gs while preserving exact bucket case.
        assert_eq!(
            canonical_storage_location("gcs://mybucket/wh/tbl/"),
            "gs://mybucket/wh/tbl"
        );
        assert_eq!(
            canonical_storage_location("GS://mybucket/wh/tbl"),
            "gs://mybucket/wh/tbl"
        );
        assert_eq!(
            canonical_storage_location("gcs://MyBucket/wh/tbl/"),
            "gs://MyBucket/wh/tbl"
        );
        assert_ne!(
            canonical_storage_location("gs://MyBucket/wh/tbl"),
            canonical_storage_location("gs://mybucket/wh/tbl")
        );

        // ADLS / WASB fold scheme aliases while preserving exact authority case.
        assert_eq!(
            canonical_storage_location("abfss://container@account.dfs.core.windows.net/wh/tbl/"),
            "abfs://container@account.dfs.core.windows.net/wh/tbl"
        );
        assert_eq!(
            canonical_storage_location("wasbs://container@account.blob.core.windows.net/wh/tbl/"),
            "wasb://container@account.blob.core.windows.net/wh/tbl"
        );
        assert_ne!(
            canonical_storage_location("abfss://container@MyAccount.dfs.core.windows.net/wh/tbl/"),
            canonical_storage_location("abfs://container@myaccount.dfs.core.windows.net/wh/tbl")
        );

        let s3_url = url::Url::parse("s3a://TestBucket/a")?;
        assert_eq!(
            canonical_storage_key(&s3_url),
            ("s3".to_string(), "TestBucket".to_string())
        );
        let gcs_upper = url::Url::parse("gcs://ANACONDA-PUBLIC-DATA/a")?;
        let gs_lower = url::Url::parse("gs://anaconda-public-data/a")?;
        assert_eq!(
            canonical_storage_key(&gcs_upper),
            ("gs".to_string(), "ANACONDA-PUBLIC-DATA".to_string())
        );
        assert_ne!(
            canonical_storage_key(&gcs_upper),
            canonical_storage_key(&gs_lower)
        );
        let gcs_lower = url::Url::parse("gcs://anaconda-public-data/b")?;
        assert_eq!(
            canonical_storage_key(&gcs_lower),
            canonical_storage_key(&gs_lower)
        );
        Ok(())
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
}
