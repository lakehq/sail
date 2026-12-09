// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential retrieval and selection for Unity Catalog Delta tables.

use std::cmp::Reverse;

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::TableStorageCredentialsRequest;
use sail_catalog::provider::Namespace;
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::{
    CloudBackendKind, S3Endpoint, S3EnvironmentEndpoint, StorageAccess, StorageCredential,
    StorageLocationPrefix, TableStorageCredentials,
};

use super::delta_api::ResolvedDeltaCommitApi;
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
const S3_PATH_STYLE_ACCESS_STORAGE_CREDENTIAL_KEY: &str = "s3.path-style-access";

impl UnityCatalogProvider {
    pub(super) async fn get_table_storage_credentials_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let probe_table = request
            .staging_table_id
            .is_none()
            .then_some((schema_name.as_str(), table));
        // The legacy API does not issue credentials with the Delta REST API.
        let ResolvedDeltaCommitApi::V1 { .. } = self
            .resolve_delta_commit_api(&catalog_name, probe_table)
            .await?
        else {
            return Ok(None);
        };
        let (status, error_type, error_detail) = if let Some(table_id) = request.staging_table_id {
            match self
                .send_delta_with_resends(|client| {
                    let table_id = table_id.clone();
                    async move { client.get_staging_table_credentials(table_id).await }
                })
                .await?
            {
                Ok(response) => {
                    return select_storage_credentials(
                        response.inner,
                        &request.location,
                        request.access,
                    );
                }
                Err(e) => (
                    e.status(),
                    e.error_type().map(str::to_string),
                    e.to_string(),
                ),
            }
        } else {
            let operation = match request.access {
                StorageAccess::Read => delta_gen::DeltaCredentialOperation::Read,
                StorageAccess::ReadWrite => delta_gen::DeltaCredentialOperation::ReadWrite,
            };
            match self
                .send_delta_with_resends(|client| {
                    let catalog_name = catalog_name.clone();
                    let schema_name = schema_name.clone();
                    let table = table.to_string();
                    let operation = operation.clone();
                    async move {
                        client
                            .get_table_credentials(catalog_name, schema_name, table, operation)
                            .await
                    }
                })
                .await?
            {
                Ok(response) => {
                    return select_storage_credentials(
                        response.inner,
                        &request.location,
                        request.access,
                    );
                }
                Err(e) => (
                    e.status(),
                    e.error_type().map(str::to_string),
                    e.to_string(),
                ),
            }
        };
        let name = quote_names_if_needed(&[&catalog_name, &schema_name, table]);
        let message = format!(
            "Failed to get storage credentials for table {name} from Unity Catalog: {error_detail}"
        );
        match status {
            // The server answers that it issues no credentials for the table. This is
            // how a server without credentials for the storage answers, in which case
            // the storage is accessed with the credentials of the environment, but
            // also how a server refuses the client or the table. The answer does not
            // tell which, so the caller always gets the answer of the server.
            Some(reqwest::StatusCode::BAD_REQUEST) => Err(CatalogError::CredentialUnavailable(
                crate::config::bad_request_message(error_type.as_deref(), message),
            )),
            Some(reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::NOT_IMPLEMENTED) => {
                Err(CatalogError::CredentialUnavailable(message))
            }
            status => Err(request_error(status, error_type.as_deref(), message)),
        }
    }
}

type StorageCredentialRank = (usize, bool, Reverse<usize>);
type RankedStorageCredential = (
    StorageCredentialRank,
    CatalogResult<TableStorageCredentials>,
);

/// Selects the credential with the longest prefix that covers the storage location
/// among the credentials issued for the access, preferring a credential issued for
/// exactly the access, with deterministic tie-breaking by response order.
///
/// A credential for reading and writing can be used for reading, and a credential without
/// an operation is assumed to be issued for the access. Extraction dispatches strictly by
/// the canonical scheme of the normalized location, trims values, and fails closed on
/// partial S3 keys (with or without `s3.endpoint`) or invalid `s3.endpoint` URLs.
pub(super) fn select_storage_credentials(
    response: delta_gen::DeltaCredentialsResponse,
    location: &str,
    access: StorageAccess,
) -> CatalogResult<Option<TableStorageCredentials>> {
    let raw_location = location.trim_end_matches('/');
    let normalized_location = StorageLocationPrefix::parse_location(location).ok();
    let mut other_prefixes = Vec::new();
    let mut insufficient_access_prefixes = Vec::new();
    let mut best: Option<RankedStorageCredential> = None;

    for (item_index, item) in response
        .storage_credentials
        .unwrap_or_default()
        .into_iter()
        .enumerate()
    {
        let Some(prefix) = item.prefix.as_deref() else {
            continue;
        };
        let raw_prefix = prefix.trim_end_matches('/');
        let Some(target) = normalized_location.as_ref() else {
            other_prefixes.push(raw_prefix.to_string());
            continue;
        };
        let Ok(normalized_prefix) = StorageLocationPrefix::parse_credential_prefix(prefix) else {
            other_prefixes.push(raw_prefix.to_string());
            continue;
        };
        let Some(length) = normalized_prefix.logical_cloud_cover_depth(target) else {
            other_prefixes.push(raw_prefix.to_string());
            continue;
        };

        let operation = item.operation.as_deref().map(str::trim);
        let granted_write = operation.is_some_and(|x| x.eq_ignore_ascii_case("READ_WRITE"));
        let exact = match (operation, access) {
            (None | Some(""), _) => false,
            (Some(x), StorageAccess::Read) if x.eq_ignore_ascii_case("READ") => true,
            (Some(x), StorageAccess::ReadWrite) if x.eq_ignore_ascii_case("READ_WRITE") => true,
            (Some(x), StorageAccess::Read) if x.eq_ignore_ascii_case("READ_WRITE") => false,
            (Some(_), _) => {
                insufficient_access_prefixes.push(raw_prefix.to_string());
                continue;
            }
        };

        let Some(config) = item.config else {
            continue;
        };
        let get_str = |key: &str| -> Option<String> {
            config
                .get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .map(str::to_string)
        };

        let backend = target
            .to_logical_cloud_location()
            .map(|loc| loc.backend)
            .or_else(|| match target.scheme() {
                "s3" => Some(CloudBackendKind::S3),
                "abfs" | "wasb" | "az" | "adl" => Some(CloudBackendKind::Azure),
                "gs" => Some(CloudBackendKind::Gcs),
                "http" | "https" => {
                    if get_str("azure.sas-token").is_some() {
                        Some(CloudBackendKind::Azure)
                    } else if get_str("gcs.oauth-token").is_some() {
                        Some(CloudBackendKind::Gcs)
                    } else if get_str("s3.access-key-id").is_some()
                        || get_str("s3.secret-access-key").is_some()
                        || get_str("s3.session-token").is_some()
                        || get_str(S3_ENDPOINT_STORAGE_CREDENTIAL_KEY).is_some()
                        || config.contains_key(S3_PATH_STYLE_ACCESS_STORAGE_CREDENTIAL_KEY)
                    {
                        Some(CloudBackendKind::S3)
                    } else {
                        None
                    }
                }
                _ => None,
            });

        let candidate = match backend {
            Some(CloudBackendKind::S3) => {
                let endpoint_url = get_str(S3_ENDPOINT_STORAGE_CREDENTIAL_KEY);
                let region = get_str(S3_REGION_STORAGE_CREDENTIAL_KEY);
                let access_key_id = get_str("s3.access-key-id");
                let secret_access_key = get_str("s3.secret-access-key");
                let session_token = get_str("s3.session-token");
                let path_style_access =
                    match config.get(S3_PATH_STYLE_ACCESS_STORAGE_CREDENTIAL_KEY) {
                        None | Some(serde_json::Value::Null) => Ok(None),
                        Some(serde_json::Value::Bool(value)) => Ok(Some(*value)),
                        Some(serde_json::Value::String(raw)) => {
                            let trimmed = raw.trim();
                            if trimmed.is_empty() {
                                Ok(None)
                            } else if trimmed.eq_ignore_ascii_case("true") {
                                Ok(Some(true))
                            } else if trimmed.eq_ignore_ascii_case("false") {
                                Ok(Some(false))
                            } else {
                                Err(CatalogError::NotSupported(format!(
                                    "Unity Catalog issued invalid boolean value `{trimmed}` for \
                                 `{S3_PATH_STYLE_ACCESS_STORAGE_CREDENTIAL_KEY}` on {raw_location}"
                                )))
                            }
                        }
                        Some(other) => Err(CatalogError::NotSupported(format!(
                            "Unity Catalog issued invalid value `{other}` for \
                         `{S3_PATH_STYLE_ACCESS_STORAGE_CREDENTIAL_KEY}` on {raw_location}"
                        ))),
                    };

                let keys_complete = match (&access_key_id, &secret_access_key) {
                    (Some(_), Some(_)) => true,
                    (None, None) => session_token.is_none(),
                    _ => false,
                };
                if let Err(err) = path_style_access {
                    Err(err)
                } else if !keys_complete {
                    Err(CatalogError::NotSupported(format!(
                        "Unity Catalog issued incomplete S3 storage credentials for {raw_location}"
                    )))
                } else if let Some(url) = &endpoint_url
                    && S3Endpoint::validate_url(url).is_err()
                {
                    Err(CatalogError::NotSupported(format!(
                        "Unity Catalog issued a storage credential for {raw_location} with the \
                         key {S3_ENDPOINT_STORAGE_CREDENTIAL_KEY} for an S3-compatible storage, \
                         whose endpoint is not a valid HTTP(S) URL"
                    )))
                } else {
                    let path_style_access = path_style_access.unwrap_or(None);
                    let mut expires_at_ms = item.expiration_time_ms;
                    if endpoint_url.is_some() && session_token.is_none() {
                        // The time is when to ask again, which is done regularly without it.
                        expires_at_ms = None;
                    }
                    let credential = match (access_key_id, secret_access_key, endpoint_url) {
                        (Some(access_key_id), Some(secret_access_key), endpoint_url) => {
                            let endpoint = (endpoint_url.is_some()
                                || region.is_some()
                                || path_style_access.is_some())
                            .then_some(S3Endpoint {
                                url: endpoint_url,
                                region,
                                path_style_access,
                            });
                            StorageCredential::S3 {
                                access_key_id,
                                secret_access_key,
                                session_token,
                                endpoint,
                            }
                        }
                        (None, None, Some(url)) => StorageCredential::S3Environment {
                            endpoint: S3EnvironmentEndpoint {
                                url,
                                region,
                                path_style_access,
                            },
                        },
                        _ => continue,
                    };
                    Ok(TableStorageCredentials {
                        credential,
                        expires_at_ms,
                        access: if granted_write {
                            StorageAccess::ReadWrite
                        } else {
                            access
                        },
                    })
                }
            }
            Some(CloudBackendKind::Azure) => {
                let Some(token) = get_str("azure.sas-token") else {
                    continue;
                };
                Ok(TableStorageCredentials {
                    credential: StorageCredential::AzureSas { token },
                    expires_at_ms: item.expiration_time_ms,
                    access: if granted_write {
                        StorageAccess::ReadWrite
                    } else {
                        access
                    },
                })
            }
            Some(CloudBackendKind::Gcs) => {
                let Some(token) = get_str("gcs.oauth-token") else {
                    continue;
                };
                Ok(TableStorageCredentials {
                    credential: StorageCredential::GcsOauth { token },
                    expires_at_ms: item.expiration_time_ms,
                    access: if granted_write {
                        StorageAccess::ReadWrite
                    } else {
                        access
                    },
                })
            }
            None => continue,
        };

        let rank = (length, exact, Reverse(item_index));
        if best.as_ref().is_none_or(|(best_rank, _)| rank > *best_rank) {
            best = Some((rank, candidate));
        }
    }

    match best {
        Some((_, Ok(credentials))) => Ok(Some(credentials)),
        Some((_, Err(err))) => Err(err),
        None if !insufficient_access_prefixes.is_empty() => {
            insufficient_access_prefixes.sort();
            insufficient_access_prefixes.dedup();
            Err(CatalogError::CredentialUnavailable(format!(
                "Unity Catalog issued storage credentials for {} with insufficient access \
                 (requested {access:?}) for table location {raw_location}",
                insufficient_access_prefixes.join(", ")
            )))
        }
        // The server issued credentials, but not for the location, so the answer is not
        // that the server has no credentials to issue.
        None if !other_prefixes.is_empty() => {
            other_prefixes.sort();
            other_prefixes.dedup();
            Err(CatalogError::CredentialUnavailable(format!(
                "Unity Catalog issued storage credentials for {}, which does not cover the \
                 table location {raw_location}",
                other_prefixes.join(", ")
            )))
        }
        None => Ok(None),
    }
}
