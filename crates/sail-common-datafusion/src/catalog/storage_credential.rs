// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt;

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

/// Normalizes the authority portion of a storage URL for a canonical scheme returned by
/// [`canonical_storage_scheme`].
///
/// For non-special cloud schemes with case-insensitive DNS hosts (`gs`, `abfs`, `wasb`),
/// `url::Url` preserves ASCII host case, so the host portion of the authority is
/// lowercased while preserving any userinfo (for example, an ADLS container name before
/// `@`). S3 (`s3`) preserves exact bucket name case because `parse_s3_url` passes the
/// bucket name verbatim and S3-compatible stores can have case-sensitive bucket names.
pub fn canonical_storage_authority<'a>(canonical_scheme: &str, authority: &'a str) -> Cow<'a, str> {
    if !matches!(canonical_scheme, "gs" | "abfs" | "wasb") {
        return Cow::Borrowed(authority);
    }
    if let Some((userinfo, host_port)) = authority.rsplit_once('@') {
        if !host_port.bytes().any(|b| b.is_ascii_uppercase()) {
            Cow::Borrowed(authority)
        } else {
            Cow::Owned(format!("{userinfo}@{}", host_port.to_ascii_lowercase()))
        }
    } else if !authority.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Borrowed(authority)
    } else {
        Cow::Owned(authority.to_ascii_lowercase())
    }
}

/// Returns the canonical `(scheme, authority)` key for `url`, normalizing scheme aliases
/// via [`canonical_storage_scheme`] and authority case via [`canonical_storage_authority`].
pub fn canonical_storage_key(url: &Url) -> (String, String) {
    let scheme = canonical_storage_scheme(url.scheme()).into_owned();
    let authority = canonical_storage_authority(&scheme, url.authority()).into_owned();
    (scheme, authority)
}

/// Returns a canonical storage location prefix suitable for prefix matching:
/// trims surrounding whitespace, normalizes equivalent schemes and authority case using
/// [`canonical_storage_scheme`] and [`canonical_storage_authority`], and strips trailing
/// slashes.
pub fn canonical_storage_location(location: &str) -> String {
    let trimmed = location.trim();
    if let Ok(url) = Url::parse(trimmed)
        && !url.cannot_be_a_base()
    {
        let (scheme, authority) = canonical_storage_key(&url);
        let path = url.path().trim_end_matches('/');
        return format!("{scheme}://{authority}{path}");
    }
    let trimmed = trimmed.trim_end_matches('/');
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return trimmed.to_string();
    };
    let normalized_scheme = canonical_storage_scheme(scheme);
    let normalized_rest = match rest.split_once('/') {
        Some((authority, path)) => format!(
            "{}/{path}",
            canonical_storage_authority(&normalized_scheme, authority)
        ),
        None => canonical_storage_authority(&normalized_scheme, rest).into_owned(),
    };
    format!("{normalized_scheme}://{normalized_rest}")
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

    use super::{
        canonical_storage_authority, canonical_storage_key, canonical_storage_location,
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
    fn canonical_storage_authority_and_location_preserve_s3_case_and_fold_gcs_azure_hosts()
    -> Result<(), url::ParseError> {
        // S3 preserves exact bucket case while folding scheme aliases.
        assert_eq!(
            canonical_storage_authority("s3", "TestBucket").as_ref(),
            "TestBucket"
        );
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

        // GCS folds gcs -> gs and lowercases bucket/host.
        assert_eq!(
            canonical_storage_location("gcs://MyBucket/wh/tbl/"),
            "gs://mybucket/wh/tbl"
        );
        assert_eq!(
            canonical_storage_location("GS://mybucket/wh/tbl"),
            "gs://mybucket/wh/tbl"
        );

        // ADLS / WASB fold scheme aliases and lowercase host while preserving container/userinfo case.
        assert_eq!(
            canonical_storage_location(
                "abfss://MyContainer@MyAccount.dfs.core.windows.net/wh/tbl/"
            ),
            "abfs://MyContainer@myaccount.dfs.core.windows.net/wh/tbl"
        );
        assert_eq!(
            canonical_storage_location(
                "wasbs://MyContainer@MyAccount.blob.core.windows.net/wh/tbl/"
            ),
            "wasb://MyContainer@myaccount.blob.core.windows.net/wh/tbl"
        );

        let url = url::Url::parse("s3a://TestBucket/a")?;
        assert_eq!(
            canonical_storage_key(&url),
            ("s3".to_string(), "TestBucket".to_string())
        );
        let gcs_url = url::Url::parse("gcs://MyBucket/a")?;
        assert_eq!(
            canonical_storage_key(&gcs_url),
            ("gs".to_string(), "mybucket".to_string())
        );
        Ok(())
    }
}
