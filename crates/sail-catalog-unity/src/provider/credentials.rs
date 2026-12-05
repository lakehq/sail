// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential retrieval and selection for Unity Catalog Delta tables.

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::TableStorageCredentialsRequest;
use sail_catalog::provider::Namespace;
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials, canonical_storage_key,
    canonical_storage_location,
};

use super::delta_api::{DeltaCommitApi, delta_error_message};
use super::{UnityCatalogProvider, request_error};
use crate::delta_gen;

/// The keys of a storage credential for an S3-compatible storage: the endpoint of the
/// storage, and the region that the requests are signed with. The keys are experimental
/// and are not in the specification of the released servers. A credential with the
/// endpoint is never used for AWS S3. The credential has the endpoint and the region only
/// when the client is to use its own keys, and its expiration time is not the time when
/// the keys expire unless it has a session token.
///
/// See: <https://github.com/unitycatalog/unitycatalog/blob/d5b5b0de3d84688332619d561e4daa4d031356b7/api/delta.yaml#L614-L648>
const S3_ENDPOINT_STORAGE_CREDENTIAL_KEY: &str = "s3.endpoint";
const S3_REGION_STORAGE_CREDENTIAL_KEY: &str = "client.region";

impl UnityCatalogProvider {
    pub(super) async fn get_table_storage_credentials_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let client = self.get_delta_client().await?;
        // The legacy API does not issue credentials with the Delta REST API.
        if self
            .get_delta_commit_api(&client, &catalog_name, &schema_name, table)
            .await?
            == DeltaCommitApi::Preview
        {
            return Ok(None);
        }
        // The response body and the error are not reported in full, since a response
        // that is not understood can contain credentials.
        let result = if let Some(table_id) = request.staging_table_id {
            client
                .get_staging_table_credentials(table_id)
                .await
                .map_err(|e| (e.status(), delta_error_message(&e)))
        } else {
            let operation = match request.access {
                StorageAccess::Read => delta_gen::DeltaCredentialOperation::Read,
                StorageAccess::ReadWrite => delta_gen::DeltaCredentialOperation::ReadWrite,
            };
            client
                .get_table_credentials(
                    catalog_name.clone(),
                    schema_name.clone(),
                    table.to_string(),
                    operation,
                )
                .await
                .map_err(|e| (e.status(), delta_error_message(&e)))
        };
        let (status, message) = match result {
            Ok(response) => {
                return select_storage_credentials(
                    response.inner,
                    &request.location,
                    request.access,
                );
            }
            Err(error) => error,
        };
        let name = quote_names_if_needed(&[&catalog_name, &schema_name, table]);
        let message = message.map(|x| format!(": {x}")).unwrap_or_default();
        match status {
            Some(status) => {
                let message = format!(
                    "Failed to get storage credentials for table {name} from Unity Catalog: \
                     HTTP {status}{message}"
                );
                match status {
                    // The server answers that it issues no credentials for the table. This is
                    // how a server without credentials for the storage answers, in which case
                    // the storage is accessed with the credentials of the environment, but
                    // also how a server refuses the client or the table. The answer does not
                    // tell which, so the caller always gets the answer of the server.
                    reqwest::StatusCode::BAD_REQUEST => Err(CatalogError::CredentialUnavailable(
                        crate::config::bad_request_message(message),
                    )),
                    reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::NOT_IMPLEMENTED => {
                        Err(CatalogError::CredentialUnavailable(message))
                    }
                    status => Err(request_error(Some(status), message)),
                }
            }
            None => Err(CatalogError::External(format!(
                "Failed to get storage credentials for table {name} from Unity Catalog"
            ))),
        }
    }
}

fn is_valid_url_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn has_unsafe_path_tail(path_and_tail: &str, is_special_scheme: bool) -> bool {
    let raw_path = match path_and_tail.find(['?', '#']) {
        Some(idx) => path_and_tail.get(..idx).unwrap_or(path_and_tail),
        None => path_and_tail,
    };
    if raw_path.starts_with('/') || (is_special_scheme && raw_path.starts_with('\\')) {
        return true;
    }
    let raw_path = raw_path.strip_suffix('/').unwrap_or(raw_path);
    if raw_path.is_empty() {
        return false;
    }
    raw_path
        .split(|c| c == '/' || (is_special_scheme && c == '\\'))
        .any(|segment| {
            if segment.is_empty() {
                return true;
            }
            let Ok(decoded) = percent_encoding::percent_decode_str(segment).decode_utf8() else {
                return true;
            };
            if decoded.bytes().any(|b| b.is_ascii_control()) {
                return true;
            }
            decoded
                .split(|c| c == '/' || (is_special_scheme && c == '\\'))
                .any(|part| part.is_empty() || part == "." || part == "..")
        })
}

fn is_special_url_scheme(scheme: &str) -> bool {
    ["file", "http", "https", "ftp", "ws", "wss"]
        .iter()
        .any(|s| scheme.eq_ignore_ascii_case(s))
}

fn strip_two_special_slashes(s: &str) -> Option<&str> {
    let mut chars = s.chars();
    let is_slash = |c: char| matches!(c, '/' | '\\');
    if chars.next().is_some_and(is_slash) && chars.next().is_some_and(is_slash) {
        Some(chars.as_str())
    } else {
        None
    }
}

fn authority_path_tail(rest: &str, is_special_scheme: bool) -> Option<&str> {
    let delim_idx =
        rest.find(|c| c == '/' || c == '?' || c == '#' || (is_special_scheme && c == '\\'))?;
    let delim = rest.as_bytes().get(delim_idx).copied()?;
    if delim != b'/' && !(is_special_scheme && delim == b'\\') {
        return None;
    }
    rest.get(delim_idx.saturating_add(1)..)
}

/// Returns `true` if `location` contains ASCII control characters or has a hierarchical URL path
/// containing empty segments (`//`), invalid UTF-8 percent-encoding, decoded control characters,
/// or dot segments (`.`, `..`, `%2e`, `%2e%2e`, etc.) that WHATWG `Url::parse` would silently
/// strip or collapse.
fn has_unsafe_url_path_segments(location: &str) -> bool {
    if location.bytes().any(|b| b.is_ascii_control()) {
        return true;
    }
    let Some((scheme, after_colon)) = location.split_once(':') else {
        return false;
    };
    if !is_valid_url_scheme(scheme) {
        return false;
    }
    let is_special = is_special_url_scheme(scheme);
    let path_and_tail = if scheme.eq_ignore_ascii_case("file") {
        if let Some(rest) = strip_two_special_slashes(after_colon) {
            let Some(tail) = authority_path_tail(rest, true) else {
                return false;
            };
            tail
        } else {
            after_colon.strip_prefix(['/', '\\']).unwrap_or(after_colon)
        }
    } else if is_special {
        let rest = after_colon.trim_start_matches(['/', '\\']);
        let Some(tail) = authority_path_tail(rest, true) else {
            return false;
        };
        tail
    } else if let Some(rest) = after_colon.strip_prefix("//") {
        let Some(tail) = authority_path_tail(rest, false) else {
            return false;
        };
        tail
    } else if let Some(tail) = after_colon.strip_prefix('/') {
        tail
    } else {
        return false;
    };
    has_unsafe_path_tail(path_and_tail, is_special)
}

/// Normalized representation of a storage location for segment-boundary prefix matching.
///
/// Parseable hierarchical URLs are compared by canonical scheme (folding aliases such as
/// `s3a`/`s3n` -> `s3`, `gcs` -> `gs`, `abfss` -> `abfs`, `wasbs` -> `wasb`), verbatim
/// authority case, and percent-decoded path segments (matching `Path::from_url_path` in
/// Delta storage I/O so RFC 3986 percent-encoding hex case and raw UTF-8 match identically).
/// Locations with unsafe path segments (`.`, `..`, `%2e`, `%2e%2e`, `//`, invalid UTF-8)
/// are rejected completely before `Url::parse` can collapse them. Unparseable non-URL
/// locations without unsafe path segments fall back to [`canonical_storage_location`].
#[derive(Debug, Clone, Eq, PartialEq)]
enum NormalizedStorageLocation {
    Parsed {
        scheme: String,
        authority: String,
        segments: Vec<String>,
    },
    Raw(String),
}

impl NormalizedStorageLocation {
    fn parse(location: &str) -> Option<Self> {
        if location.bytes().any(|b| b.is_ascii_control()) {
            return None;
        }
        let trimmed = location.trim();
        if has_unsafe_url_path_segments(trimmed) {
            return None;
        }
        if let Ok(url) = reqwest::Url::parse(trimmed)
            && !url.cannot_be_a_base()
        {
            let Ok(decoded) = percent_encoding::percent_decode_str(url.path()).decode_utf8() else {
                return None;
            };
            if decoded.bytes().any(|b| b.is_ascii_control()) {
                return None;
            }
            let path = decoded.strip_prefix('/').unwrap_or(&decoded);
            let path = path.strip_suffix('/').unwrap_or(path);
            let segments: Vec<String> = if path.is_empty() {
                Vec::new()
            } else {
                path.split('/').map(ToOwned::to_owned).collect()
            };
            if segments
                .iter()
                .any(|segment| segment.is_empty() || segment == "." || segment == "..")
            {
                return None;
            }
            let (scheme, authority) = canonical_storage_key(&url);
            return Some(Self::Parsed {
                scheme,
                authority,
                segments,
            });
        }
        Some(Self::Raw(canonical_storage_location(trimmed)))
    }

    /// Returns a specificity rank if `self` covers `target` on a path segment boundary.
    fn covers(&self, target: &Self) -> Option<usize> {
        match (self, target) {
            (
                Self::Parsed {
                    scheme: prefix_scheme,
                    authority: prefix_authority,
                    segments: prefix_segments,
                },
                Self::Parsed {
                    scheme: target_scheme,
                    authority: target_authority,
                    segments: target_segments,
                },
            ) if prefix_scheme == target_scheme
                && prefix_authority == target_authority
                && target_segments.starts_with(prefix_segments) =>
            {
                Some(prefix_segments.len())
            }
            (Self::Raw(prefix), Self::Raw(target))
                if target
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/')) =>
            {
                Some(prefix.len())
            }
            _ => None,
        }
    }
}

/// Selects the credential with the longest prefix that covers the storage location
/// among the credentials issued for the access, preferring a credential issued for
/// exactly the access. A credential for reading and writing can be used for reading,
/// and a credential without an operation is assumed to be issued for the access.
/// Returns nothing if no credential that the client can use covers the location.
/// Fails if the selected credential is for an S3-compatible storage and is not valid, so
/// that the location is not accessed with other credentials or in AWS S3.
pub(super) fn select_storage_credentials(
    response: delta_gen::DeltaCredentialsResponse,
    location: &str,
    access: StorageAccess,
) -> CatalogResult<Option<TableStorageCredentials>> {
    let raw_location = location.trim_end_matches('/');
    let normalized_location = NormalizedStorageLocation::parse(location);
    // The prefixes of the credentials that are not for the location.
    let mut other_prefixes = vec![];
    let selected = response
        .storage_credentials
        .unwrap_or_default()
        .into_iter()
        .filter_map(|item| {
            let prefix = item.prefix.as_deref()?;
            let raw_prefix = prefix.trim_end_matches('/');
            let Some(length) = normalized_location
                .as_ref()
                .zip(NormalizedStorageLocation::parse(prefix))
                .and_then(|(target, normalized_prefix)| normalized_prefix.covers(target))
            else {
                other_prefixes.push(raw_prefix.to_string());
                return None;
            };
            let granted_write = item
                .operation
                .as_deref()
                .is_some_and(|x| x.eq_ignore_ascii_case("READ_WRITE"));
            let exact = match (item.operation.as_deref(), access) {
                (None, _) => false,
                (Some(x), StorageAccess::Read) if x.eq_ignore_ascii_case("READ") => true,
                (Some(x), StorageAccess::ReadWrite) if x.eq_ignore_ascii_case("READ_WRITE") => true,
                (Some(x), StorageAccess::Read) if x.eq_ignore_ascii_case("READ_WRITE") => false,
                (Some(_), _) => return None,
            };
            let mut config = item.config?;
            let mut take = |key: &str| config.remove(key).flatten().filter(|x| !x.is_empty());
            let endpoint = take(S3_ENDPOINT_STORAGE_CREDENTIAL_KEY).map(|url| S3Endpoint {
                url,
                region: take(S3_REGION_STORAGE_CREDENTIAL_KEY),
                path_style_access: None,
            });
            let keys = (take("s3.access-key-id"), take("s3.secret-access-key"));
            let session_token = take("s3.session-token");
            if let Some(endpoint) = &endpoint {
                let valid = reqwest::Url::parse(&endpoint.url).is_ok_and(|x| {
                    matches!(x.scheme(), "http" | "https")
                        && x.has_host()
                        && x.username().is_empty()
                        && x.password().is_none()
                        && x.query().is_none()
                        && x.fragment().is_none()
                });
                let complete = match keys {
                    (Some(_), Some(_)) => true,
                    (None, None) => session_token.is_none(),
                    _ => false,
                };
                if !valid || !complete {
                    return Some(((length, exact), None));
                }
            }
            let mut expires_at_ms = item.expiration_time_ms;
            if endpoint.is_some() && session_token.is_none() {
                // The time is when to ask again, which is done regularly without it.
                expires_at_ms = None;
            }
            let credential = if let (Some(access_key_id), Some(secret_access_key)) = keys {
                StorageCredential::S3 {
                    access_key_id,
                    secret_access_key,
                    session_token,
                    endpoint,
                }
            } else if let Some(endpoint) = endpoint {
                StorageCredential::S3Environment { endpoint }
            } else if let Some(token) = take("azure.sas-token") {
                StorageCredential::AzureSas { token }
            } else {
                StorageCredential::GcsOauth {
                    token: take("gcs.oauth-token")?,
                }
            };
            Some((
                (length, exact),
                Some(TableStorageCredentials {
                    credential,
                    expires_at_ms,
                    access: if granted_write {
                        StorageAccess::ReadWrite
                    } else {
                        access
                    },
                }),
            ))
        })
        .max_by_key(|(key, _)| *key);
    match selected {
        Some((_, None)) => Err(CatalogError::NotSupported(format!(
            "Unity Catalog issued a storage credential for {raw_location} with the key \
             {S3_ENDPOINT_STORAGE_CREDENTIAL_KEY} for an S3-compatible storage, whose endpoint \
             is not an HTTP URL or whose keys are incomplete"
        ))),
        Some((_, credentials)) => Ok(credentials),
        // The server issued credentials, but not for the location, so the answer is not
        // that the server has no credentials to issue.
        None if !other_prefixes.is_empty() => {
            other_prefixes.sort();
            Err(CatalogError::CredentialUnavailable(format!(
                "Unity Catalog issued storage credentials for {}, which does not cover the \
                 table location {raw_location}",
                other_prefixes.join(", ")
            )))
        }
        None => Ok(None),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn s3_response(entries: &[(&str, &str)]) -> delta_gen::DeltaCredentialsResponse {
        delta_gen::DeltaCredentialsResponse {
            storage_credentials: Some(
                entries
                    .iter()
                    .map(|(prefix, key_id)| delta_gen::DeltaStorageCredential {
                        prefix: Some((*prefix).to_string()),
                        operation: Some("READ_WRITE".to_string()),
                        config: Some(HashMap::from([
                            ("s3.access-key-id".to_string(), Some((*key_id).to_string())),
                            (
                                "s3.secret-access-key".to_string(),
                                Some("secret".to_string()),
                            ),
                        ])),
                        expiration_time_ms: None,
                    })
                    .collect(),
            ),
        }
    }

    fn access_key(creds: Option<TableStorageCredentials>) -> Option<String> {
        match creds?.credential {
            StorageCredential::S3 { access_key_id, .. } => Some(access_key_id),
            _ => None,
        }
    }

    #[test]
    fn matches_rfc3986_percent_encoding_hex_case_and_raw_utf8() {
        for (location, prefix) in [
            ("s3://bucket/uc/caf%c3%a9/t1", "s3://bucket/uc/caf%C3%A9/t1"),
            ("s3://bucket/uc/caf%c3%a9/t1", "s3://bucket/uc/café/t1"),
            ("s3://bucket/uc/café/t1", "s3://bucket/uc/caf%c3%a9/t1"),
            ("s3://bucket/uc/caf%c3%a9/t1/sub", "s3://bucket/uc/café/t1"),
            ("s3://bucket/uc/my%20table/t1", "s3://bucket/uc/my table/t1"),
        ] {
            let selected = select_storage_credentials(
                s3_response(&[(prefix, "KEY_MATCH")]),
                location,
                StorageAccess::Read,
            )
            .unwrap();
            assert_eq!(
                access_key(selected).as_deref(),
                Some("KEY_MATCH"),
                "location={location}, prefix={prefix}"
            );
        }
    }

    #[test]
    fn matches_scheme_aliases_and_preserves_bucket_case() {
        for (location, prefix) in [
            ("s3a://bucket/uc/t1", "s3://bucket/uc/t1"),
            ("s3n://bucket/uc/t1", "s3a://bucket/uc"),
            ("gcs://bucket/uc/t1", "gs://bucket/uc"),
            (
                "abfss://c@acct.dfs.core.windows.net/uc/t1",
                "abfs://c@acct.dfs.core.windows.net/uc",
            ),
            (
                "wasbs://c@acct.blob.core.windows.net/uc/t1",
                "wasb://c@acct.blob.core.windows.net/uc",
            ),
        ] {
            let selected = select_storage_credentials(
                s3_response(&[(prefix, "KEY_ALIAS")]),
                location,
                StorageAccess::Read,
            )
            .unwrap();
            assert_eq!(
                access_key(selected).as_deref(),
                Some("KEY_ALIAS"),
                "location={location}, prefix={prefix}"
            );
        }

        // Mixed-case bucket names must NOT match each other.
        let err = select_storage_credentials(
            s3_response(&[("s3://MixedBucket/uc/t1", "KEY_MIXED")]),
            "s3://mixedbucket/uc/t1",
            StorageAccess::Read,
        )
        .unwrap_err();
        assert!(matches!(err, CatalogError::CredentialUnavailable(_)));
    }

    #[test]
    fn enforces_segment_boundaries_and_selects_longest_prefix() {
        // Sibling prefix `uc/t` must not match `uc/t2`.
        let err = select_storage_credentials(
            s3_response(&[("s3://bucket/uc/t", "KEY_T")]),
            "s3://bucket/uc/t2",
            StorageAccess::Read,
        )
        .unwrap_err();
        assert!(matches!(err, CatalogError::CredentialUnavailable(_)));

        // Longest matching prefix wins, including bucket-root vs nested path.
        let selected = select_storage_credentials(
            s3_response(&[
                ("s3://bucket/", "KEY_ROOT"),
                ("s3://bucket/uc", "KEY_UC"),
                ("s3://bucket/uc/café", "KEY_CAFE"),
            ]),
            "s3://bucket/uc/caf%c3%a9/t1",
            StorageAccess::Read,
        )
        .unwrap();
        assert_eq!(access_key(selected).as_deref(), Some("KEY_CAFE"));
    }

    #[test]
    fn rejects_dot_and_empty_path_segments_before_url_normalization() {
        for (location, unsafe_prefix) in [
            ("s3://bucket/uc/other3/tbl", "s3://bucket/uc/safe3/.."),
            ("s3://bucket/uc/safe2/tbl", "s3://bucket/uc/other/../safe2"),
            (
                "s3://bucket/uc/safe1/tbl",
                "s3://bucket/uc/other/%2e%2e/safe1",
            ),
            (
                "s3://bucket/uc/safe1/tbl",
                "s3://bucket/uc/other/%2E%2E/safe1",
            ),
            ("s3://bucket/uc/t1", "s3://bucket/uc/./t1"),
            ("s3://bucket/uc/t1", "s3://bucket/uc/%2e/t1"),
            ("s3://bucket/uc/t1", "s3://bucket/uc//t1"),
            ("s3://bucket/uc/t1", "s3://bucket/uc//"),
            ("s3://bucket/uc/t1", "s3://bucket//"),
            // WHATWG ASCII control-character stripping bypasses
            ("s3://bucket/uc/other5/tbl", "s3://bucket/uc/safe5/.\t."),
            ("s3://bucket/uc/other6/tbl", "s3://bucket/uc/safe6/.\n."),
            ("s3://bucket/uc/other7/tbl", "s3://bucket/uc/safe7/%2e\r%2e"),
            ("s3://bucket/uc/other8/tbl", "s3:\t//bucket/uc/safe8/.."),
            (
                "s3://bucket/uc/safe9/tbl",
                "s3://bucket/uc/other/.\t./safe9",
            ),
            ("s3://bucket/uc/other3/tbl", "s3://bucket/uc/safe3/..\x01"),
            ("s3://bucket/uc/safe5/tbl", "s3://bucket/uc/safe5/%2e%09%2e"),
            // Single-slash and backslash hierarchical file URLs without `://`
            ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/../safe1"),
            ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/./safe1"),
            (
                "file:///tmp/uc/safe1/tbl",
                "file:/tmp/uc/other/%2e%2e/safe1",
            ),
            ("file:///tmp/uc/safe1/tbl", r"file:\tmp\uc\other\..\safe1"),
            ("file:///tmp/uc/safe1/tbl", "file:tmp/uc/other/../safe1"),
            // Single-slash/backslash/scheme-relative URLs with `://` in query or fragment
            ("file:///tmp/uc/other_tbl", "file:/tmp/uc/safe1/..#://"),
            ("file:///tmp/uc/other_tbl", r"file:\tmp\uc\safe1\..#://"),
            (
                "file:///tmp/uc/safe1/tbl",
                "file:/tmp/uc/other/../safe1?x=a://b",
            ),
            ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/./safe1#://"),
            (
                "file:///tmp/uc/safe1/tbl",
                "file:/tmp/uc/other/%2e%2e/safe1?x=://",
            ),
            (
                "file:///tmp/uc/safe1/tbl",
                "file:/tmp/uc/bad%00/../safe1#://",
            ),
            ("http://host/safe1/tbl", "http:host/other/../safe1#://"),
            ("http://host/safe1/tbl", "http:/host/other/../safe1#://"),
            (
                "file:///tmp/uc/safe1/tbl",
                r"file:\\\tmp\uc\other\..\safe1#://",
            ),
            ("file://host/safe1/tbl", r"file:/\host/other/../safe1#://"),
            (
                "s3:/bucket/uc/safe1/tbl",
                "s3:/bucket/uc/other/../safe1#://",
            ),
        ] {
            assert!(
                NormalizedStorageLocation::parse(unsafe_prefix).is_none(),
                "expected unsafe prefix to be rejected: {unsafe_prefix}"
            );
            let err = select_storage_credentials(
                s3_response(&[(unsafe_prefix, "KEY_UNSAFE")]),
                location,
                StorageAccess::Read,
            )
            .unwrap_err();
            assert!(
                matches!(err, CatalogError::CredentialUnavailable(_)),
                "location={location}, prefix={unsafe_prefix}, err={err:?}"
            );
        }

        // Valid single-slash `file:/...` prefix without unsafe segments still matches `file:///...`.
        let selected = select_storage_credentials(
            s3_response(&[("file:/tmp/uc/safe1", "KEY_FILE_SINGLE")]),
            "file:///tmp/uc/safe1/tbl",
            StorageAccess::Read,
        )
        .unwrap();
        assert_eq!(access_key(selected).as_deref(), Some("KEY_FILE_SINGLE"));

        // Percent-encoded slashes still match Delta `Path::from_url_path` segments.
        let selected = select_storage_credentials(
            s3_response(&[("s3://bucket/uc/p%2Fq", "KEY_PCT2F")]),
            "s3://bucket/uc/p/q/tbl",
            StorageAccess::Read,
        )
        .unwrap();
        assert_eq!(access_key(selected).as_deref(), Some("KEY_PCT2F"));
    }
}
