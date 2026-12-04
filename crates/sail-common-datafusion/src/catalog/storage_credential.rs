// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt;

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

/// The access level of a storage credential issued by a catalog.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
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

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::canonical_storage_scheme;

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
}
