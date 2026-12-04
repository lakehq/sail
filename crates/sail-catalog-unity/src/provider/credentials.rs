// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential retrieval and selection for Unity Catalog Delta tables.

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::TableStorageCredentialsRequest;
use sail_catalog::provider::Namespace;
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials, canonical_storage_scheme,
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

/// Returns the storage location in the form used to compare locations.
pub(super) fn storage_location_key(location: &str) -> &str {
    location.trim_end_matches('/')
}

/// Normalizes equivalent cloud storage URL schemes (`s3a`/`s3n` -> `s3`, `abfss` -> `abfs`),
/// lowercases the scheme and cloud hostname, and strips trailing slashes so prefix matching
/// succeeds when a table location and a vended credential prefix use equivalent aliases or
/// hostname casing.
fn normalize_storage_location_for_prefix_match(location: &str) -> String {
    let trimmed = location.trim();
    if let Ok(url) = reqwest::Url::parse(trimmed) {
        let scheme = canonical_storage_scheme(url.scheme());
        let mut out = format!("{scheme}://");
        if !url.username().is_empty() {
            out.push_str(url.username());
            if let Some(password) = url.password() {
                out.push(':');
                out.push_str(password);
            }
            out.push('@');
        }
        if let Some(host) = url.host_str() {
            out.push_str(&host.to_ascii_lowercase());
        }
        if let Some(port) = url.port() {
            out.push(':');
            out.push_str(&port.to_string());
        }
        out.push_str(url.path().trim_end_matches('/'));
        return out;
    }
    let trimmed = storage_location_key(trimmed);
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return trimmed.to_string();
    };
    let normalized_scheme = canonical_storage_scheme(scheme);
    format!("{normalized_scheme}://{rest}")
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
    let raw_location = storage_location_key(location);
    let normalized_location = normalize_storage_location_for_prefix_match(raw_location);
    // The prefixes of the credentials that are not for the location.
    let mut other_prefixes = vec![];
    let selected = response
        .storage_credentials
        .unwrap_or_default()
        .into_iter()
        .filter_map(|item| {
            let raw_prefix = storage_location_key(item.prefix.as_deref()?);
            let normalized_prefix = normalize_storage_location_for_prefix_match(raw_prefix);
            if !normalized_location
                .strip_prefix(&normalized_prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            {
                other_prefixes.push(raw_prefix.to_string());
                return None;
            }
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
            let length = normalized_prefix.len();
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
