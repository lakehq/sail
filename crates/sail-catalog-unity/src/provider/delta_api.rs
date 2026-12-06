// SPDX-License-Identifier: Apache-2.0

//! Delta REST API (`/delta/v1`) capability detection, retry helpers, table state
//! discovery, and wire conversion helpers.

use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::Duration;

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::LakehouseResolvedTable;
use sail_catalog::provider::Namespace;
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaCatalogState, DeltaMetadataInfo, DeltaProtocolInfo,
};
use tokio::sync::OnceCell;

use super::commit::delta_ratified_commits_from_load_table;
use super::{UnityCatalogProvider, request_error};
use crate::data_type::flatten_spark_field_metadata;
use crate::{delta_gen, r#gen};

/// The highest version of the Unity Catalog Delta REST API supported by the client.
const DELTA_API_PROTOCOL_VERSIONS: &str = "1.0";

/// The number of times that a request to read from the Delta REST API (loading a table or
/// its configuration) is sent again after a transient failure, as a Delta commit is sent
/// again after one.
pub(super) const MAX_LOAD_TABLE_RESENDS: u32 = 3;

/// The number of times that a Delta table is loaded again after a request timeout, so a
/// server that does not answer delays the load by about twice the request timeout at most.
pub(super) const MAX_LOAD_TABLE_TIMEOUT_RESENDS: u32 = 1;

/// The base time before a Delta table is loaded again for the first time. The delay
/// doubles for each subsequent retry and includes small jitter.
const LOAD_TABLE_RESEND_BACKOFF: Duration = Duration::from_millis(200);

/// The longest time that a `Retry-After` header of the server makes a request wait.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(10);

/// The Unity Catalog API that a catalog has for Delta tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeltaCommitApi {
    /// The Delta REST API (`/delta/v1`).
    V1,
    /// The legacy API (`/delta/preview/commits`) for servers without the Delta REST API.
    Preview,
}

/// Resolved Delta commit API along with a lazily constructed Delta REST API client when `V1`.
pub(super) enum ResolvedDeltaCommitApi {
    V1 {
        client: delta_gen::ApiClient,
        probed_table: Option<Box<delta_gen::DeltaLoadTableResponse>>,
    },
    Preview,
}

/// Parses an HTTP `Retry-After` header value as either delta-seconds or an HTTP-date.
pub(super) fn parse_retry_after(value: &str) -> Option<Duration> {
    let trimmed = value.trim();
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let target = chrono::DateTime::parse_from_rfc2822(trimmed).ok()?;
    let now = chrono::Utc::now();
    let delta_ms = target.signed_duration_since(now).num_milliseconds().max(0);
    let ms = u64::try_from(delta_ms).unwrap_or(u64::MAX);
    Some(Duration::from_millis(ms))
}

/// Extracts and parses an HTTP `Retry-After` header value (delta-seconds or HTTP-date).
pub(super) fn retry_after_header(headers: Option<&reqwest::header::HeaderMap>) -> Option<Duration> {
    headers?
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()
        .and_then(parse_retry_after)
}

/// Common error inspection interface for OpenAPI client errors eligible for idempotent
/// read retries.
pub(super) trait ApiRetryError {
    fn status(&self) -> Option<reqwest::StatusCode>;
    fn headers(&self) -> Option<&reqwest::header::HeaderMap>;
    fn request_error(&self) -> Option<&reqwest::Error>;
}

impl<E> ApiRetryError for delta_gen::ApiError<E> {
    fn status(&self) -> Option<reqwest::StatusCode> {
        delta_gen::ApiError::status(self)
    }

    fn headers(&self) -> Option<&reqwest::header::HeaderMap> {
        delta_gen::ApiError::headers(self)
    }

    fn request_error(&self) -> Option<&reqwest::Error> {
        match self {
            Self::Request(error) => Some(error),
            Self::Sign(_) | Self::Response(_) | Self::Unknown(_) => None,
        }
    }
}

impl<E> ApiRetryError for r#gen::ApiError<E> {
    fn status(&self) -> Option<reqwest::StatusCode> {
        r#gen::ApiError::status(self)
    }

    fn headers(&self) -> Option<&reqwest::header::HeaderMap> {
        r#gen::ApiError::headers(self)
    }

    fn request_error(&self) -> Option<&reqwest::Error> {
        match self {
            Self::Request(error) => Some(error),
            Self::Sign(_) | Self::Response(_) | Self::Unknown(_) => None,
        }
    }
}

/// Computes an exponential backoff duration with small jitter (`0.75..=1.0` of the nominal
/// schedule) so concurrent callers do not synchronize retries.
pub(super) fn jittered_backoff(resends: u32) -> Duration {
    let multiplier = 1u128.checked_shl(resends).unwrap_or(u128::MAX);
    let base_ms = LOAD_TABLE_RESEND_BACKOFF
        .as_millis()
        .saturating_mul(multiplier);
    let sample = RandomState::new().build_hasher().finish();
    // Spread uniformly across [750, 1000] thousandths (25% jitter below nominal).
    let factor_thousandths = 750u128.saturating_add(u128::from(sample % 251));
    let jittered_ms = base_ms.saturating_mul(factor_thousandths) / 1000;
    let ms = u64::try_from(jittered_ms).unwrap_or(u64::MAX);
    Duration::from_millis(ms)
}

/// The time to wait before a request that failed with the error is sent again, or `None`
/// when the failure is not transient: timeouts, connection failures, responses whose body
/// cannot be read to the end, server errors other than 501, and 429, whose `Retry-After`
/// header is followed.
fn transient_failure_delay<E: ApiRetryError>(error: &E, resends: u32) -> Option<Duration> {
    if let Some(req_err) = error.request_error()
        && (req_err.is_timeout()
            || req_err.is_connect()
            || req_err.is_request()
            || req_err.is_body()
            || req_err.is_decode())
    {
        return Some(jittered_backoff(resends));
    }
    let status = error.status()?;
    let transient = status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || (status.is_server_error() && status != reqwest::StatusCode::NOT_IMPLEMENTED);
    if !transient {
        return None;
    }
    let retry_after =
        retry_after_header(error.headers()).map(|duration| duration.min(MAX_RETRY_AFTER));
    Some(retry_after.unwrap_or_else(|| jittered_backoff(resends)))
}

/// Reuses a `DeltaLoadTableResponse` already fetched during API probing, or loads the
/// table from the Delta REST API with transient-failure retries.
pub(super) async fn load_table_or_probed(
    client: &delta_gen::ApiClient,
    probed_table: Option<Box<delta_gen::DeltaLoadTableResponse>>,
    catalog_name: &str,
    schema_name: &str,
    table: &str,
) -> Result<delta_gen::DeltaLoadTableResponse, delta_gen::ApiError<delta_gen::LoadTableError>> {
    match probed_table {
        Some(response) => Ok(*response),
        None => get_with_resends(|| {
            client.load_table(
                catalog_name.to_string(),
                schema_name.to_string(),
                table.to_string(),
            )
        })
        .await
        .map(|response| response.inner),
    }
}

/// Sends an idempotent read request again after a transient failure.
pub(super) async fn get_with_resends<T, E, F, Fut>(mut load: F) -> Result<T, E>
where
    E: ApiRetryError,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut resends = 0u32;
    let mut timeout_resends = 0u32;
    loop {
        let result = load().await;
        if let Err(error) = &result
            && resends < MAX_LOAD_TABLE_RESENDS
            && let Some(delay) = transient_failure_delay(error, resends)
        {
            let timeout = error
                .request_error()
                .is_some_and(reqwest::Error::is_timeout);
            if !timeout || timeout_resends < MAX_LOAD_TABLE_TIMEOUT_RESENDS {
                timeout_resends = timeout_resends.saturating_add(u32::from(timeout));
                tokio::time::sleep(delay).await;
                resends = resends.saturating_add(1);
                continue;
            }
        }
        return result;
    }
}

impl UnityCatalogProvider {
    fn delta_commit_api_cell(
        &self,
        catalog_name: &str,
    ) -> CatalogResult<Arc<OnceCell<DeltaCommitApi>>> {
        let mut cache = self.delta_commit_apis.lock().map_err(|e| {
            CatalogError::Internal(format!("Unity Catalog Delta commit API cache: {e}"))
        })?;
        Ok(Arc::clone(
            cache
                .entry(catalog_name.to_string())
                .or_insert_with(|| Arc::new(OnceCell::new())),
        ))
    }

    /// Determines which API the catalog has for Delta tables.
    pub(super) async fn get_delta_commit_api(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
    ) -> CatalogResult<DeltaCommitApi> {
        if let Some(api) = self.fixed_delta_commit_api {
            return Ok(api);
        }
        let cell = self.delta_commit_api_cell(catalog_name)?;
        if let Some(api) = cell.get().copied() {
            return Ok(api);
        }
        let client = self.get_delta_client().await?;
        let (api, _) = self
            .init_delta_commit_api_with_probe(&cell, &client, catalog_name, schema_name, table)
            .await?;
        Ok(api)
    }

    /// Resolves the Delta commit API and lazily obtains a Delta REST API client only when
    /// needed (for an uncached capability probe or a confirmed `V1` catalog).
    pub(super) async fn resolve_delta_commit_api(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
    ) -> CatalogResult<ResolvedDeltaCommitApi> {
        let api = if let Some(api) = self.fixed_delta_commit_api {
            api
        } else {
            let cell = self.delta_commit_api_cell(catalog_name)?;
            if let Some(api) = cell.get().copied() {
                api
            } else {
                let client = self.get_delta_client().await?;
                let (api, probed_table) = self
                    .init_delta_commit_api_with_probe(
                        &cell,
                        &client,
                        catalog_name,
                        schema_name,
                        table,
                    )
                    .await?;
                return Ok(match api {
                    DeltaCommitApi::V1 => ResolvedDeltaCommitApi::V1 {
                        client,
                        probed_table: probed_table.map(Box::new),
                    },
                    DeltaCommitApi::Preview => ResolvedDeltaCommitApi::Preview,
                });
            }
        };
        Ok(match api {
            DeltaCommitApi::V1 => ResolvedDeltaCommitApi::V1 {
                client: self.get_delta_client().await?,
                probed_table: None,
            },
            DeltaCommitApi::Preview => ResolvedDeltaCommitApi::Preview,
        })
    }

    /// Determines which API the catalog has for Delta tables with per-catalog single-flight
    /// coalescing (`OnceCell`), never caching transient errors.
    ///
    /// When `/delta/v1/config` is refused and the fallback probe of `load_table` succeeds for
    /// this caller, returns the probed `DeltaLoadTableResponse` so the caller can reuse it
    /// directly without issuing a second `load_table` request.
    ///
    /// Decision rules:
    /// - `2xx` on `/delta/v1/config` -> `DeltaCommitApi::V1`
    /// - `404` + `NoSuchCatalogException` -> `CatalogError::NotFound(Catalog)` (not cached)
    /// - Other 4xx (not 429) or 501 on `/delta/v1/config` -> probe `GET /delta/v1/.../tables/{t}`:
    ///   - `2xx` or Delta REST API error envelope -> `DeltaCommitApi::V1`
    ///   - Both `/config` (`400`/`404`/`405`/`501`) and `load_table` (`404`/`405`/`501` without
    ///     Delta error envelope) missing -> `DeltaCommitApi::Preview`
    ///   - Otherwise (e.g. genuine `401`/`403` auth errors) -> surface error without caching
    /// - Transient failures (`429`/`5xx`/network) -> surface error without caching
    async fn init_delta_commit_api_with_probe(
        &self,
        cell: &OnceCell<DeltaCommitApi>,
        client: &delta_gen::ApiClient,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
    ) -> CatalogResult<(DeltaCommitApi, Option<delta_gen::DeltaLoadTableResponse>)> {
        let mut probed_table = None;
        let api = *cell
            .get_or_try_init(|| async {
                let config = get_with_resends(|| {
                    client.get_config(
                        catalog_name.to_string(),
                        DELTA_API_PROTOCOL_VERSIONS.to_string(),
                    )
                })
                .await;
                match config {
                    Ok(_) => Ok(DeltaCommitApi::V1),
                    Err(e) if e.status().is_some_and(|status| status.is_success()) => {
                        Ok(DeltaCommitApi::V1)
                    }
                    // The server has the endpoint but not the catalog.
                    Err(e)
                        if e.status() == Some(reqwest::StatusCode::NOT_FOUND)
                            && delta_error_type(&e).as_deref()
                                == Some("NoSuchCatalogException") =>
                    {
                        Err(CatalogError::NotFound(
                            CatalogObject::Catalog,
                            quote_names_if_needed(&[catalog_name]),
                        ))
                    }
                    // The server refuses the request, which does not tell whether it has the
                    // Delta REST API for the table.
                    Err(config_error)
                        if config_error.status().is_some_and(|status| {
                            (status.is_client_error()
                                && status != reqwest::StatusCode::TOO_MANY_REQUESTS)
                                || status == reqwest::StatusCode::NOT_IMPLEMENTED
                        }) =>
                    {
                        let no_endpoint = |status: Option<reqwest::StatusCode>| {
                            matches!(
                                status,
                                Some(
                                    reqwest::StatusCode::NOT_FOUND
                                        | reqwest::StatusCode::METHOD_NOT_ALLOWED
                                        | reqwest::StatusCode::NOT_IMPLEMENTED
                                )
                            )
                        };
                        let no_config = no_endpoint(config_error.status())
                            || config_error.status() == Some(reqwest::StatusCode::BAD_REQUEST);
                        match get_with_resends(|| {
                            client.load_table(
                                catalog_name.to_string(),
                                schema_name.to_string(),
                                table.to_string(),
                            )
                        })
                        .await
                        {
                            Ok(response) => {
                                probed_table = Some(response.inner);
                                Ok(DeltaCommitApi::V1)
                            }
                            Err(e) if e.status().is_some_and(|status| status.is_success()) => {
                                Ok(DeltaCommitApi::V1)
                            }
                            Err(e) if delta_error_type(&e).is_some() => Ok(DeltaCommitApi::V1),
                            Err(e) if no_config && no_endpoint(e.status()) => {
                                Ok(DeltaCommitApi::Preview)
                            }
                            Err(e) => {
                                // The answer of the Delta REST API for the table is the error,
                                // unless the server does not have the endpoint.
                                let status = if no_endpoint(e.status()) {
                                    config_error.status()
                                } else {
                                    e.status()
                                };
                                Err(request_error(
                                    status,
                                    format!(
                                        "Failed to determine the Delta API of catalog {catalog_name} \
                                         from Unity Catalog: configuration: {config_error}; \
                                         table {table}: {e}"
                                    ),
                                ))
                            }
                        }
                    }
                    Err(e) => Err(request_error(
                        e.status(),
                        format!(
                            "Failed to get the Delta API configuration of catalog {catalog_name} \
                             from Unity Catalog: {e}"
                        ),
                    )),
                }
            })
            .await?;
        Ok((api, probed_table))
    }

    /// Asks the catalog whether a managed Delta table is catalog-managed.
    ///
    /// A catalog with the Delta REST API states it when it loads the table, and the
    /// response has the ratified commits of the table as well. On a confirmed V1 server,
    /// errors (`400`, `404`, `501`, auth, transient) are surfaced rather than swallowed,
    /// except for `400 UnsupportedTableFormatException` which explicitly signals that the
    /// table format is not served by the Delta REST API.
    pub(super) async fn get_delta_catalog_state(
        &self,
        database: &Namespace,
        table: &str,
        resolved: &LakehouseResolvedTable,
    ) -> CatalogResult<DeltaCatalogState> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let from_properties = |registered_before_log| {
            let catalog_managed = resolved
                .status
                .display_properties
                .iter()
                .any(|(key, value)| is_catalog_managed_property(key, Some(value)));
            DeltaCatalogState {
                catalog_managed: if catalog_managed {
                    DeltaCatalogManaged::Yes
                } else {
                    DeltaCatalogManaged::Undetermined
                },
                commits: None,
                registered_before_log,
            }
        };
        let ResolvedDeltaCommitApi::V1 {
            client,
            probed_table,
        } = self
            .resolve_delta_commit_api(&catalog_name, &schema_name, table)
            .await?
        else {
            // The legacy API registers a table before version 0 of the table is written.
            return Ok(from_properties(true));
        };
        let result =
            load_table_or_probed(&client, probed_table, &catalog_name, &schema_name, table).await;
        match result {
            Ok(response) if is_catalog_managed_load_table(&response) => {
                let table_id = resolved.execution.table_identity.table_id.as_deref();
                let commits = delta_ratified_commits_from_load_table(
                    response,
                    table,
                    table_id.unwrap_or_default(),
                )?;
                Ok(DeltaCatalogState {
                    catalog_managed: DeltaCatalogManaged::Yes,
                    commits: Some(commits),
                    registered_before_log: false,
                })
            }
            Ok(_) => Ok(DeltaCatalogState {
                catalog_managed: DeltaCatalogManaged::No,
                commits: None,
                registered_before_log: false,
            }),
            Err(e)
                if e.status() == Some(reqwest::StatusCode::BAD_REQUEST)
                    && delta_error_type(&e).as_deref()
                        == Some("UnsupportedTableFormatException") =>
            {
                Ok(from_properties(false))
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                ))
            }
            Err(e) => Err(request_error(
                e.status(),
                format!(
                    "Failed to load Delta table {} from Unity Catalog: {e}",
                    quote_names_if_needed(&[&catalog_name, &schema_name, table])
                ),
            )),
        }
    }
}

/// Whether the table properties state that the table is catalog-managed.
fn is_catalog_managed_property(key: &str, value: Option<&str>) -> bool {
    key.eq_ignore_ascii_case("delta.feature.catalogManaged")
        && value.is_some_and(|value| value.eq_ignore_ascii_case("supported"))
}

/// Whether the table loaded via the Delta REST API is catalog-managed, which it is if and
/// only if its properties have the `delta.feature.catalogManaged` property with the
/// `supported` value.
fn is_catalog_managed_load_table(response: &delta_gen::DeltaLoadTableResponse) -> bool {
    response
        .metadata
        .properties
        .iter()
        .flatten()
        .any(|(key, value)| is_catalog_managed_property(key, value.as_str()))
}

/// Returns the sanitized error message that the server reports in the error response of a
/// Delta REST API request.
pub(super) fn delta_error_message<E>(error: &delta_gen::ApiError<E>) -> Option<String> {
    error.message().map(str::to_string)
}

/// Returns the error type in the error response of the Delta REST API.
pub(super) fn delta_error_type<E>(error: &delta_gen::ApiError<E>) -> Option<String> {
    let body = serde_json::from_str::<serde_json::Value>(error.body()?).ok()?;
    body.get("error")?.get("type")?.as_str().map(str::to_string)
}

fn is_delta_already_exists_type(error_type: &str, allow_generic_code: bool) -> bool {
    let error_type = error_type.trim();
    error_type.eq_ignore_ascii_case("AlreadyExistsException")
        || error_type.eq_ignore_ascii_case("TableAlreadyExistsException")
        || error_type.eq_ignore_ascii_case("TABLE_ALREADY_EXISTS")
        || (allow_generic_code && error_type.eq_ignore_ascii_case("ALREADY_EXISTS"))
}

/// Whether an error from a Delta REST API create/stage call indicates the table already exists.
pub(super) fn is_delta_already_exists_error<E>(error: &delta_gen::ApiError<E>) -> bool {
    let allow_generic_code = match error.status() {
        Some(reqwest::StatusCode::CONFLICT) => true,
        Some(reqwest::StatusCode::BAD_REQUEST) => false,
        _ => return false,
    };
    let Some(body) = error
        .body()
        .and_then(|body| serde_json::from_str::<serde_json::Value>(body).ok())
    else {
        return false;
    };
    body.get("error")
        .and_then(|error| error.get("type"))
        .and_then(serde_json::Value::as_str)
        .or_else(|| body.get("error_code").and_then(serde_json::Value::as_str))
        .is_some_and(|t| is_delta_already_exists_type(t, allow_generic_code))
}

/// Returns the protocol of a Delta table in the form of the Delta REST API.
pub(super) fn delta_protocol(protocol: DeltaProtocolInfo) -> delta_gen::DeltaProtocol {
    let DeltaProtocolInfo {
        min_reader_version,
        min_writer_version,
        reader_features,
        writer_features,
    } = protocol;
    delta_gen::DeltaProtocol {
        min_reader_version,
        min_writer_version,
        reader_features,
        writer_features,
    }
}

/// Returns the schema of a metadata action of the Delta log.
pub(super) fn delta_schema(metadata: &DeltaMetadataInfo) -> Result<serde_json::Value, String> {
    serde_json::from_str(&metadata.schema_string).map_err(|e| format!("invalid schema: {e}"))
}

/// Converts a data type in the schema of the Delta log to its form in the Delta REST API,
/// where the properties of array types and map types are named differently, and the
/// entries of the Spark field metadata are entries of the field metadata rather than the
/// JSON object under a single key. This is how the field metadata is sent to the servers
/// without the Delta REST API as well.
pub(super) fn delta_schema_to_wire_type(
    data_type: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    let Some(object) = data_type.as_object() else {
        return Ok(data_type.clone());
    };
    let get_or_null = |key: &str| object.get(key).unwrap_or(&serde_json::Value::Null);
    let convert = |key: &str| delta_schema_to_wire_type(get_or_null(key));
    Ok(
        match object.get("type").and_then(serde_json::Value::as_str) {
            Some("struct") => {
                let fields = object
                    .get("fields")
                    .and_then(serde_json::Value::as_array)
                    .map(|fields| {
                        fields
                            .iter()
                            .map(|field| {
                                let mut field = field.clone();
                                if let Some(field) = field.as_object_mut() {
                                    if let Some(data_type) = field.get_mut("type") {
                                        *data_type = delta_schema_to_wire_type(data_type)?;
                                    }
                                    let metadata = field
                                        .entry("metadata")
                                        .or_insert_with(|| serde_json::json!({}));
                                    if let Some(object) = metadata.as_object_mut() {
                                        *object = flatten_spark_field_metadata(object)?;
                                    }
                                }
                                Ok(field)
                            })
                            .collect::<Result<Vec<_>, String>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                serde_json::json!({ "type": "struct", "fields": fields })
            }
            Some("array") => serde_json::json!({
                "type": "array",
                "element-type": convert("elementType")?,
                "contains-null": get_or_null("containsNull"),
            }),
            Some("map") => serde_json::json!({
                "type": "map",
                "key-type": convert("keyType")?,
                "value-type": convert("valueType")?,
                "value-contains-null": get_or_null("valueContainsNull"),
            }),
            _ => data_type.clone(),
        },
    )
}
