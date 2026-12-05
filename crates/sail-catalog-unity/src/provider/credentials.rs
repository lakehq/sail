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

/// Normalized representation of a storage location for segment-boundary prefix matching.
///
/// Parseable hierarchical URLs are compared by canonical scheme (folding aliases such as
/// `s3a`/`s3n` -> `s3`, `gcs` -> `gs`, `abfss` -> `abfs`, `wasbs` -> `wasb`), verbatim
/// authority case, and percent-decoded path segments (matching `Path::from_url_path` in
/// Delta storage I/O so RFC 3986 percent-encoding hex case and raw UTF-8 match identically).
/// Unparseable locations fall back to [`canonical_storage_location`].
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
    fn parse(location: &str) -> Self {
        let trimmed = location.trim();
        if let Ok(url) = reqwest::Url::parse(trimmed)
            && !url.cannot_be_a_base()
            && let Ok(decoded) = percent_encoding::percent_decode_str(url.path()).decode_utf8()
        {
            let path = decoded.strip_prefix('/').unwrap_or(&decoded);
            let path = path.strip_suffix('/').unwrap_or(path);
            let segments: Vec<String> = if path.is_empty() {
                Vec::new()
            } else {
                path.split('/').map(ToOwned::to_owned).collect()
            };
            if !segments
                .iter()
                .any(|segment| segment.is_empty() || segment == "." || segment == "..")
            {
                let (scheme, authority) = canonical_storage_key(&url);
                return Self::Parsed {
                    scheme,
                    authority,
                    segments,
                };
            }
        }
        Self::Raw(canonical_storage_location(trimmed))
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
    let normalized_location = NormalizedStorageLocation::parse(raw_location);
    // The prefixes of the credentials that are not for the location.
    let mut other_prefixes = vec![];
    let selected = response
        .storage_credentials
        .unwrap_or_default()
        .into_iter()
        .filter_map(|item| {
            let raw_prefix = item.prefix.as_deref()?.trim_end_matches('/');
            let normalized_prefix = NormalizedStorageLocation::parse(raw_prefix);
            let Some(length) = normalized_prefix.covers(&normalized_location) else {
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
}
