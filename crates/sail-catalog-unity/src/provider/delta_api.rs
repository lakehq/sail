// SPDX-License-Identifier: Apache-2.0

//! Delta REST API (`/delta/v1`) capability detection, retry helpers, table state
//! discovery, and wire conversion helpers.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::LakehouseResolvedTable;
use sail_catalog::openapi::ApiError;
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaCatalogState, DeltaMetadataInfo, DeltaProtocolInfo,
};
use sail_common_datafusion::catalog::{TableKind, same_storage_location};
use sail_common_datafusion::utils::retry::parse_retry_after;
use tokio::sync::OnceCell;

use super::commit::delta_ratified_commits_from_load_table;
use super::{UnityCatalogProvider, ensure_table_access, legacy_error_code, request_error};
use crate::legacy_commit::DeltaStructSchema;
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

/// Endpoints that a Unity Catalog Delta REST API server can advertise in
/// `GET /delta/v1/config` (`endpoints`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum DeltaEndpoint {
    CreateStagingTable,
    CreateTable,
    ListTables,
    LoadTable,
    UpdateTable,
    DeleteTable,
    TableExists,
    RenameTable,
    GetTableCredentials,
    ReportMetrics,
    GetStagingTableCredentials,
    GetTemporaryPathCredentials,
}

fn is_path_placeholder(segment: &str) -> bool {
    segment.starts_with('{') && segment.ends_with('}') && segment.len() > 2
}

fn is_catalog_segment(segment: &str, catalog_name: &str) -> bool {
    if is_path_placeholder(segment) || segment.eq_ignore_ascii_case(catalog_name) {
        return true;
    }
    percent_encoding::percent_decode_str(segment)
        .decode_utf8()
        .is_ok_and(|decoded| decoded.eq_ignore_ascii_case(catalog_name))
}

/// Parses an endpoint declaration from `GET /delta/v1/config` into a canonical [`DeltaEndpoint`].
///
/// Accepts both template `{catalog}` placeholders and resolved catalog names (including
/// case-insensitive or percent-encoded forms), as well as `/v1/...` or `/delta/v1/...` paths.
pub(super) fn parse_delta_endpoint(raw: &str, catalog_name: &str) -> Option<DeltaEndpoint> {
    let mut parts = raw.split_whitespace();
    let method = parts.next()?.to_ascii_uppercase();
    let path = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let trimmed = path.trim_matches('/');
    let mut segments: Vec<&str> = trimmed.split('/').collect();
    if segments
        .first()
        .is_some_and(|s| s.eq_ignore_ascii_case("delta"))
        && segments
            .get(1)
            .is_some_and(|s| s.eq_ignore_ascii_case("v1"))
    {
        segments.remove(0);
    }
    if !segments
        .first()
        .is_some_and(|s| s.eq_ignore_ascii_case("v1"))
    {
        return None;
    }
    match (method.as_str(), segments.as_slice()) {
        ("POST", [_, "catalogs", c, "schemas", s, "staging-tables"])
            if is_catalog_segment(c, catalog_name) && is_path_placeholder(s) =>
        {
            Some(DeltaEndpoint::CreateStagingTable)
        }
        ("POST", [_, "catalogs", c, "schemas", s, "tables"])
            if is_catalog_segment(c, catalog_name) && is_path_placeholder(s) =>
        {
            Some(DeltaEndpoint::CreateTable)
        }
        ("GET", [_, "catalogs", c, "schemas", s, "tables"])
            if is_catalog_segment(c, catalog_name) && is_path_placeholder(s) =>
        {
            Some(DeltaEndpoint::ListTables)
        }
        ("GET", [_, "catalogs", c, "schemas", s, "tables", t])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::LoadTable)
        }
        ("POST", [_, "catalogs", c, "schemas", s, "tables", t])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::UpdateTable)
        }
        ("DELETE", [_, "catalogs", c, "schemas", s, "tables", t])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::DeleteTable)
        }
        ("HEAD", [_, "catalogs", c, "schemas", s, "tables", t])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::TableExists)
        }
        ("POST", [_, "catalogs", c, "schemas", s, "tables", t, "rename"])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::RenameTable)
        }
        ("GET", [_, "catalogs", c, "schemas", s, "tables", t, "credentials"])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::GetTableCredentials)
        }
        ("POST", [_, "catalogs", c, "schemas", s, "tables", t, "metrics"])
            if is_catalog_segment(c, catalog_name)
                && is_path_placeholder(s)
                && is_path_placeholder(t) =>
        {
            Some(DeltaEndpoint::ReportMetrics)
        }
        ("GET", [_, "staging-tables", tid, "credentials"]) if is_path_placeholder(tid) => {
            Some(DeltaEndpoint::GetStagingTableCredentials)
        }
        ("GET", [_, "temporary-path-credentials"]) => {
            Some(DeltaEndpoint::GetTemporaryPathCredentials)
        }
        _ => None,
    }
}

/// Cached capabilities of a catalog's Delta REST API (`/delta/v1`), parsed from
/// `GET /delta/v1/config` and refined with runtime endpoint-unavailability learning.
#[derive(Debug)]
pub(super) struct DeltaApiCapabilities {
    protocol_version: Option<String>,
    /// Endpoints explicitly advertised in `GET /delta/v1/config`.
    /// `None` means the server did not advertise an explicit endpoint list (or V1 was
    /// discovered via fallback `load_table`), so endpoint support is probed lazily.
    advertised_endpoints: Option<HashSet<DeltaEndpoint>>,
    /// Latched when `POST /delta/v1/.../rename` returns a missing-endpoint response at runtime.
    rename_unavailable: AtomicBool,
}

impl DeltaApiCapabilities {
    pub(super) fn from_config(config: delta_gen::DeltaCatalogConfig, catalog_name: &str) -> Self {
        let protocol_version = config
            .protocol_version
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        // An explicit list can contain no endpoints supported by this client.
        let advertised_endpoints = config.endpoints.map(|endpoints| {
            endpoints
                .iter()
                .filter_map(|endpoint| parse_delta_endpoint(endpoint, catalog_name))
                .collect()
        });
        let capabilities = Self {
            protocol_version,
            advertised_endpoints,
            rename_unavailable: AtomicBool::new(false),
        };
        log::debug!(
            "Resolved Unity Catalog Delta REST API config for catalog {catalog_name}: \
             protocol_version={:?}, advertised_endpoints={:?}",
            capabilities.protocol_version,
            capabilities.advertised_endpoints,
        );
        capabilities
    }

    pub(super) fn unknown() -> Self {
        Self {
            protocol_version: None,
            advertised_endpoints: None,
            rename_unavailable: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    pub(super) fn protocol_version(&self) -> Option<&str> {
        self.protocol_version.as_deref()
    }

    /// Returns whether the catalog advertised `endpoint` in `GET /delta/v1/config`.
    /// `None` means the server did not advertise an explicit endpoint list.
    pub(super) fn supports_endpoint(&self, endpoint: DeltaEndpoint) -> Option<bool> {
        self.advertised_endpoints
            .as_ref()
            .map(|endpoints| endpoints.contains(&endpoint))
    }

    pub(super) fn supports_load_table(&self) -> bool {
        self.supports_endpoint(DeltaEndpoint::LoadTable) != Some(false)
    }

    pub(super) fn supports_update_table(&self) -> bool {
        self.supports_endpoint(DeltaEndpoint::UpdateTable) != Some(false)
    }

    pub(super) fn supports_v1_staging(&self) -> bool {
        self.supports_endpoint(DeltaEndpoint::CreateStagingTable) != Some(false)
            && self.supports_endpoint(DeltaEndpoint::CreateTable) != Some(false)
    }

    pub(super) fn supports_table_credentials(&self) -> bool {
        self.supports_endpoint(DeltaEndpoint::GetTableCredentials) != Some(false)
    }

    pub(super) fn supports_staging_credentials(&self) -> bool {
        self.supports_endpoint(DeltaEndpoint::GetStagingTableCredentials) != Some(false)
    }

    pub(super) fn supports_rename(&self) -> bool {
        !self.rename_unavailable.load(Ordering::Relaxed)
            && self.supports_endpoint(DeltaEndpoint::RenameTable) != Some(false)
    }

    pub(super) fn mark_rename_unavailable(&self) {
        self.rename_unavailable.store(true, Ordering::Relaxed);
    }
}

/// The Unity Catalog API that a catalog has for Delta tables.
#[derive(Debug, Clone)]
pub(super) enum DeltaCommitApi {
    /// The Delta REST API (`/delta/v1`), with cached server capabilities.
    V1(Arc<DeltaApiCapabilities>),
    /// The legacy API (`/delta/preview/commits`) for servers without the Delta REST API.
    Preview,
}

/// The wire mode persisted in `StagedTableCreate::staging_context`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeltaStagingApi {
    V1,
    Preview,
}

impl DeltaStagingApi {
    pub(super) const fn staging_context(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::Preview => "preview",
        }
    }

    pub(super) fn from_staging_context(value: &str) -> CatalogResult<Self> {
        match value {
            "v1" => Ok(Self::V1),
            "preview" => Ok(Self::Preview),
            other => Err(CatalogError::Internal(format!(
                "unknown Unity Catalog Delta staging context: {other}"
            ))),
        }
    }
}

/// Result of a fallback `GET /delta/v1/.../tables/{table}` probe performed while
/// discovering whether a catalog supports the Delta REST API.
pub(super) enum ProbedTable {
    Response(Box<delta_gen::DeltaLoadTableResponse>),
    Error(Box<ApiError<delta_gen::LoadTableError>>),
}

/// Resolved Delta commit API along with any probed table outcome from fallback discovery.
pub(super) enum ResolvedDeltaCommitApi {
    V1 {
        capabilities: Arc<DeltaApiCapabilities>,
        probed_table: Option<ProbedTable>,
    },
    Preview,
}

enum ProbeError {
    /// `/delta/v1/config` returned an unstructured missing-endpoint status while no table
    /// was available to probe; return `Preview` for this call without latching `OnceCell`.
    UnlatchedPreview,
    Catalog(CatalogError),
}

/// Extracts and parses an HTTP `Retry-After` header value (delta-seconds or HTTP-date).
pub(super) fn retry_after_header(headers: Option<&reqwest::header::HeaderMap>) -> Option<Duration> {
    headers?
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()
        .and_then(parse_retry_after)
}

/// Computes an exponential backoff duration with small jitter (`0.75..=1.0` of the nominal
/// schedule) so concurrent callers do not synchronize retries.
fn jittered_backoff(resends: u32) -> Duration {
    sail_common_datafusion::utils::retry::jittered_backoff(
        LOAD_TABLE_RESEND_BACKOFF,
        resends,
        MAX_RETRY_AFTER,
    )
}

/// The time to wait before a request that failed with the error is sent again, or `None`
/// when the failure is not transient: timeouts, connection failures, responses whose body
/// cannot be read to the end, server errors other than 501, and 429, whose `Retry-After`
/// header is followed.
fn transient_failure_delay<E>(error: &ApiError<E>, resends: u32) -> Option<Duration> {
    if let ApiError::Request(req_err) = error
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
    Some(sail_common_datafusion::utils::retry::jittered_retry_delay(
        LOAD_TABLE_RESEND_BACKOFF,
        resends,
        retry_after,
        MAX_RETRY_AFTER,
    ))
}

fn no_endpoint(status: Option<reqwest::StatusCode>) -> bool {
    matches!(
        status,
        Some(
            reqwest::StatusCode::NOT_FOUND
                | reqwest::StatusCode::METHOD_NOT_ALLOWED
                | reqwest::StatusCode::NOT_IMPLEMENTED
        )
    )
}

fn is_recognized_config_delta_error(error: &ApiError<delta_gen::GetConfigError>) -> bool {
    let ApiError::Response(response) = error else {
        return false;
    };
    let delta_response = match &response.inner {
        delta_gen::GetConfigError::BadRequest(r)
        | delta_gen::GetConfigError::Unauthorized(r)
        | delta_gen::GetConfigError::Forbidden(r)
        | delta_gen::GetConfigError::NotFound(r)
        | delta_gen::GetConfigError::InternalServerError(r)
        | delta_gen::GetConfigError::ServiceUnavailable(r) => r,
    };
    !matches!(
        delta_response.error.r#type.as_ref(),
        delta_gen::DeltaErrorType::Unknown(s) if s.trim().is_empty()
    )
}

fn is_endpoint_not_found_type(error_type: Option<&str>) -> bool {
    error_type.is_some_and(|t| t.trim().eq_ignore_ascii_case("ENDPOINT_NOT_FOUND"))
}

fn is_patch_rename_endpoint_unavailable<E>(error: &ApiError<E>) -> bool {
    match error.status() {
        Some(reqwest::StatusCode::METHOD_NOT_ALLOWED | reqwest::StatusCode::NOT_IMPLEMENTED) => {
            true
        }
        Some(reqwest::StatusCode::NOT_FOUND) => {
            let code = legacy_error_code(error);
            is_endpoint_not_found_type(code.as_deref()) || code.is_none()
        }
        Some(reqwest::StatusCode::BAD_REQUEST) => {
            // Unity Catalog OSS v0.8.0 introduced `PATCH /tables/{full_name}` for owner
            // transfer only: it ignores `new_name` and fails with `INVALID_ARGUMENT`
            // ("New owner must be specified.").
            legacy_error_code(error)
                .as_deref()
                .is_some_and(|code| code.eq_ignore_ascii_case("INVALID_ARGUMENT"))
                && error
                    .message()
                    .or_else(|| error.body())
                    .is_some_and(|text| {
                        text.to_ascii_lowercase()
                            .contains("new owner must be specified")
                    })
        }
        _ => false,
    }
}

fn is_patch_already_exists_error<E>(error: &ApiError<E>) -> bool {
    let allow_generic_code = match error.status() {
        Some(reqwest::StatusCode::CONFLICT) => true,
        Some(reqwest::StatusCode::BAD_REQUEST) => false,
        _ => return false,
    };
    legacy_error_code(error)
        .as_deref()
        .is_some_and(|t| is_delta_already_exists_type(t, allow_generic_code))
}

fn rename_table_recognized_delta_error(error: &ApiError<delta_gen::RenameTableError>) -> bool {
    let ApiError::Response(response) = error else {
        return false;
    };
    let delta_response = match &response.inner {
        delta_gen::RenameTableError::BadRequest(r)
        | delta_gen::RenameTableError::Unauthorized(r)
        | delta_gen::RenameTableError::Forbidden(r)
        | delta_gen::RenameTableError::NotFound(r)
        | delta_gen::RenameTableError::Conflict(r) => r,
    };
    !matches!(
        delta_response.error.r#type.as_ref(),
        delta_gen::DeltaErrorType::Unknown(s) if s.trim().is_empty()
    )
}

fn load_table_recognized_delta_error(
    error: &ApiError<delta_gen::LoadTableError>,
) -> Option<&delta_gen::DeltaErrorType> {
    let ApiError::Response(response) = error else {
        return None;
    };
    let delta_response = match &response.inner {
        delta_gen::LoadTableError::BadRequest(r)
        | delta_gen::LoadTableError::Unauthorized(r)
        | delta_gen::LoadTableError::Forbidden(r)
        | delta_gen::LoadTableError::NotFound(r) => r,
    };
    let error_type = delta_response.error.r#type.as_ref();
    if matches!(error_type, delta_gen::DeltaErrorType::Unknown(s) if s.trim().is_empty()) {
        return None;
    }
    Some(error_type)
}

impl UnityCatalogProvider {
    pub(super) async fn send_with_resends_inner<C, T, E, B, BFut, F, Fut>(
        &self,
        mut build_client: B,
        mut load: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        B: FnMut() -> BFut,
        BFut: Future<Output = CatalogResult<(C, Option<String>)>>,
        F: FnMut(C) -> Fut,
        Fut: Future<Output = Result<T, ApiError<E>>>,
    {
        let mut resends = 0u32;
        let mut timeout_resends = 0u32;
        let mut auth_refreshed = false;
        let mut next_client: Option<(C, Option<String>)> = None;
        loop {
            let (client, token) = match next_client.take() {
                Some(pair) => pair,
                None => build_client().await?,
            };
            let result = load(client).await;
            if let Err(error) = &result {
                if error.status() == Some(reqwest::StatusCode::UNAUTHORIZED)
                    && !auth_refreshed
                    && let Some(rejected) = token.as_deref()
                {
                    auth_refreshed = true;
                    self.options.credentials.invalidate(rejected).await;
                    let (refreshed_client, refreshed_token) = build_client().await?;
                    if refreshed_token.as_deref() != Some(rejected) {
                        next_client = Some((refreshed_client, refreshed_token));
                        continue;
                    }
                    return Ok(result);
                }
                if resends < MAX_LOAD_TABLE_RESENDS
                    && let Some(delay) = transient_failure_delay(error, resends)
                {
                    let timeout = matches!(error, ApiError::Request(req) if req.is_timeout());
                    if !timeout || timeout_resends < MAX_LOAD_TABLE_TIMEOUT_RESENDS {
                        timeout_resends = timeout_resends.saturating_add(u32::from(timeout));
                        tokio::time::sleep(delay).await;
                        resends = resends.saturating_add(1);
                        continue;
                    }
                }
            }
            return Ok(result);
        }
    }

    async fn send_with_auth_refresh_inner<C, T, E, B, BFut, F, Fut>(
        &self,
        mut build_client: B,
        mut send: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        B: FnMut() -> BFut,
        BFut: Future<Output = CatalogResult<(C, Option<String>)>>,
        F: FnMut(C) -> Fut,
        Fut: Future<Output = Result<T, ApiError<E>>>,
    {
        let (client, token) = build_client().await?;
        let result = send(client).await;
        if let Err(error) = &result
            && error.status() == Some(reqwest::StatusCode::UNAUTHORIZED)
            && let Some(rejected) = token.as_deref()
        {
            self.options.credentials.invalidate(rejected).await;
            let (refreshed_client, refreshed_token) = build_client().await?;
            if refreshed_token.as_deref() != Some(rejected) {
                return Ok(send(refreshed_client).await);
            }
        }
        Ok(result)
    }

    /// Sends an idempotent Delta REST API request with per-attempt bearer capture,
    /// single-401 credential invalidation/refresh, and transient-failure retries.
    pub(super) async fn send_delta_with_resends<T, E, F, Fut>(
        &self,
        load: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: FnMut(delta_gen::ApiClient) -> Fut,
        Fut: Future<Output = Result<T, ApiError<E>>>,
    {
        self.send_with_resends_inner(|| self.get_delta_client_with_token(), load)
            .await
    }

    /// Sends an idempotent legacy Unity Catalog API request with per-attempt bearer capture,
    /// single-401 credential invalidation/refresh, and transient-failure retries.
    pub(super) async fn send_legacy_with_resends<T, E, F, Fut>(
        &self,
        load: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: FnMut(r#gen::ApiClient) -> Fut,
        Fut: Future<Output = Result<T, ApiError<E>>>,
    {
        self.send_with_resends_inner(|| self.get_client_with_token(), load)
            .await
    }

    /// Sends a mutating Delta REST API request with single-401 credential refresh (no 5xx retries).
    pub(super) async fn send_delta_with_auth_refresh<T, E, F, Fut>(
        &self,
        send: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: FnMut(delta_gen::ApiClient) -> Fut,
        Fut: Future<Output = Result<T, ApiError<E>>>,
    {
        self.send_with_auth_refresh_inner(|| self.get_delta_client_with_token(), send)
            .await
    }

    /// Sends a legacy Unity Catalog API request with single-401 credential refresh (no 5xx retries).
    pub(super) async fn send_legacy_with_auth_refresh<T, E, F, Fut>(
        &self,
        send: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: FnMut(r#gen::ApiClient) -> Fut,
        Fut: Future<Output = Result<T, ApiError<E>>>,
    {
        self.send_with_auth_refresh_inner(|| self.get_client_with_token(), send)
            .await
    }

    /// Reuses a `ProbedTable` outcome already fetched during API probing, or loads the
    /// table from the Delta REST API with transient-failure retries and single-401 refresh.
    pub(super) async fn load_table_or_probed(
        &self,
        probed_table: Option<ProbedTable>,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
    ) -> CatalogResult<Result<delta_gen::DeltaLoadTableResponse, ApiError<delta_gen::LoadTableError>>>
    {
        match probed_table {
            Some(ProbedTable::Response(response)) => Ok(Ok(*response)),
            Some(ProbedTable::Error(error)) => Ok(Err(*error)),
            None => self
                .send_delta_with_resends(|client| {
                    let catalog_name = catalog_name.to_string();
                    let schema_name = schema_name.to_string();
                    let table = table.to_string();
                    async move { client.load_table(catalog_name, schema_name, table).await }
                })
                .await
                .map(|result| result.map(|response| response.inner)),
        }
    }

    fn delta_commit_api_cell(
        &self,
        catalog_name: &str,
    ) -> CatalogResult<Arc<OnceCell<DeltaCommitApi>>> {
        let mut cache = self.delta_commit_apis.lock().map_err(|e| {
            CatalogError::Internal(format!("Unity Catalog Delta commit API cache: {e}"))
        })?;
        Ok(Arc::clone(
            cache
                .entry(catalog_name.to_owned())
                .or_insert_with(|| Arc::new(OnceCell::new())),
        ))
    }

    fn evict_empty_delta_commit_api_cell(
        &self,
        catalog_name: &str,
        cell: &Arc<OnceCell<DeltaCommitApi>>,
    ) {
        if let Ok(mut cache) = self.delta_commit_apis.lock()
            && let Some(existing) = cache.get(catalog_name)
            && Arc::ptr_eq(existing, cell)
            && cell.get().is_none()
            && Arc::strong_count(cell) == 2
        {
            cache.remove(catalog_name);
        }
    }

    /// Returns `true` when the catalog is already known to expose the Delta REST API (`v1`)
    /// and its `loadTable` endpoint is not explicitly excluded by `/delta/v1/config`.
    pub(super) fn is_delta_v1_latched(&self, catalog_name: &str) -> bool {
        if self.use_legacy_delta_api {
            return false;
        }
        matches!(
            self.delta_commit_api_cell(catalog_name)
                .ok()
                .and_then(|cell| cell.get().cloned()),
            Some(DeltaCommitApi::V1(capabilities)) if capabilities.supports_load_table()
        )
    }

    #[cfg(test)]
    pub(super) fn cached_delta_capabilities(
        &self,
        catalog_name: &str,
    ) -> Option<Arc<DeltaApiCapabilities>> {
        if self.use_legacy_delta_api {
            return None;
        }
        match self
            .delta_commit_api_cell(catalog_name)
            .ok()
            .and_then(|cell| cell.get().cloned())
        {
            Some(DeltaCommitApi::V1(capabilities)) => Some(capabilities),
            _ => None,
        }
    }

    /// Resolves the Delta commit API for `catalog_name` using per-catalog single-flight
    /// caching (`OnceCell`), never latching transient, auth, or unprobed errors.
    ///
    /// Pass `probe_table = Some((schema, table))` when an existing table is available for
    /// fallback probing if `/delta/v1/config` is missing. When `probe_table` is `None` and
    /// `/delta/v1/config` returns an unstructured `404`/`405`/`501`, returns `Preview` for
    /// this call without latching the cache so a subsequent existing-table access can probe
    /// `load_table`.
    pub(super) async fn resolve_delta_commit_api(
        &self,
        catalog_name: &str,
        probe_table: Option<(&str, &str)>,
    ) -> CatalogResult<ResolvedDeltaCommitApi> {
        if self.use_legacy_delta_api {
            return Ok(ResolvedDeltaCommitApi::Preview);
        }
        let cell = self.delta_commit_api_cell(catalog_name)?;
        if let Some(api) = cell.get() {
            return Ok(match api {
                DeltaCommitApi::V1(capabilities) => ResolvedDeltaCommitApi::V1 {
                    capabilities: Arc::clone(capabilities),
                    probed_table: None,
                },
                DeltaCommitApi::Preview => ResolvedDeltaCommitApi::Preview,
            });
        }

        let mut probed_table = None;
        let init_result = cell
            .get_or_try_init(|| async {
                let config = self
                    .send_delta_with_resends(|client| {
                        let catalog_name = catalog_name.to_string();
                        async move {
                            client
                                .get_config(catalog_name, DELTA_API_PROTOCOL_VERSIONS.to_string())
                                .await
                        }
                    })
                    .await
                    .map_err(ProbeError::Catalog)?;
                match config {
                    Ok(response) => Ok(DeltaCommitApi::V1(Arc::new(
                        DeltaApiCapabilities::from_config(response.inner, catalog_name),
                    ))),
                    // The server has the endpoint but not the catalog.
                    Err(e)
                        if e.status() == Some(reqwest::StatusCode::NOT_FOUND)
                            && e.error_type() == Some("NoSuchCatalogException") =>
                    {
                        Err(ProbeError::Catalog(CatalogError::NotFound(
                            CatalogObject::Catalog,
                            quote_names_if_needed(&[catalog_name]),
                        )))
                    }
                    // Authentication/authorization failures must surface immediately without
                    // falling back or poisoning the cache.
                    Err(e)
                        if matches!(
                            e.status(),
                            Some(
                                reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                            )
                        ) =>
                    {
                        Err(ProbeError::Catalog(request_error(
                            e.status(),
                            e.error_type(),
                            format!(
                                "Failed to get the Delta API configuration of catalog \
                                 {catalog_name} from Unity Catalog: {e}"
                            ),
                        )))
                    }
                    Err(config_error)
                        if no_endpoint(config_error.status())
                            || (config_error.status()
                                == Some(reqwest::StatusCode::BAD_REQUEST)
                                && !is_recognized_config_delta_error(&config_error)
                                && config_error.error_type().is_none()) =>
                    {
                        let unstructured_no_endpoint = no_endpoint(config_error.status())
                            && !is_recognized_config_delta_error(&config_error)
                            && config_error.error_type().is_none();
                        let unstructured_bad_request = config_error.status()
                            == Some(reqwest::StatusCode::BAD_REQUEST)
                            && !is_recognized_config_delta_error(&config_error)
                            && config_error.error_type().is_none();
                        let no_config = unstructured_no_endpoint || unstructured_bad_request;

                        let Some((schema_name, table)) = probe_table else {
                            if unstructured_no_endpoint {
                                return Err(ProbeError::UnlatchedPreview);
                            }
                            return Err(ProbeError::Catalog(request_error(
                                config_error.status(),
                                config_error.error_type(),
                                format!(
                                    "Failed to get the Delta API configuration of catalog \
                                     {catalog_name} from Unity Catalog: {config_error}"
                                ),
                            )));
                        };

                        let load_result = self
                            .send_delta_with_resends(|client| {
                                let catalog_name = catalog_name.to_string();
                                let schema_name = schema_name.to_string();
                                let table = table.to_string();
                                async move {
                                    client.load_table(catalog_name, schema_name, table).await
                                }
                            })
                            .await
                            .map_err(ProbeError::Catalog)?;
                        match load_result {
                            Ok(response) => {
                                probed_table =
                                    Some(ProbedTable::Response(Box::new(response.inner)));
                                Ok(DeltaCommitApi::V1(
                                    Arc::new(DeltaApiCapabilities::unknown()),
                                ))
                            }
                            Err(e) => {
                                if matches!(
                                    e.status(),
                                    Some(
                                        reqwest::StatusCode::UNAUTHORIZED
                                            | reqwest::StatusCode::FORBIDDEN
                                    )
                                ) {
                                    Err(ProbeError::Catalog(request_error(
                                        e.status(),
                                        e.error_type(),
                                        format!(
                                            "Failed to load Delta table {} from Unity Catalog: {e}",
                                            quote_names_if_needed(&[
                                                catalog_name,
                                                schema_name,
                                                table,
                                            ])
                                        ),
                                    )))
                                } else if let Some(error_type) =
                                    load_table_recognized_delta_error(&e)
                                {
                                    if matches!(
                                        error_type,
                                        delta_gen::DeltaErrorType::NoSuchCatalogException
                                    ) {
                                        Err(ProbeError::Catalog(CatalogError::NotFound(
                                            CatalogObject::Catalog,
                                            quote_names_if_needed(&[catalog_name]),
                                        )))
                                    } else {
                                        probed_table = Some(ProbedTable::Error(Box::new(e)));
                                        Ok(DeltaCommitApi::V1(Arc::new(
                                            DeltaApiCapabilities::unknown(),
                                        )))
                                    }
                                } else if no_config && no_endpoint(e.status()) {
                                    Ok(DeltaCommitApi::Preview)
                                } else {
                                    let (status, error_type) = if no_endpoint(e.status()) {
                                        (config_error.status(), config_error.error_type())
                                    } else {
                                        (e.status(), e.error_type())
                                    };
                                    Err(ProbeError::Catalog(request_error(
                                        status,
                                        error_type,
                                        format!(
                                            "Failed to determine the Delta API of catalog \
                                             {catalog_name} from Unity Catalog: configuration: \
                                             {config_error}; table {table}: {e}"
                                        ),
                                    )))
                                }
                            }
                        }
                    }
                    Err(e) => Err(ProbeError::Catalog(request_error(
                        e.status(),
                        e.error_type(),
                        format!(
                            "Failed to get the Delta API configuration of catalog {catalog_name} \
                             from Unity Catalog: {e}"
                        ),
                    ))),
                }
            })
            .await;

        match init_result {
            Ok(DeltaCommitApi::V1(capabilities)) => Ok(ResolvedDeltaCommitApi::V1 {
                capabilities: Arc::clone(capabilities),
                probed_table,
            }),
            Ok(DeltaCommitApi::Preview) => Ok(ResolvedDeltaCommitApi::Preview),
            Err(ProbeError::UnlatchedPreview) => {
                self.evict_empty_delta_commit_api_cell(catalog_name, &cell);
                Ok(ResolvedDeltaCommitApi::Preview)
            }
            Err(ProbeError::Catalog(error)) => {
                self.evict_empty_delta_commit_api_cell(catalog_name, &cell);
                Err(error)
            }
        }
    }

    /// Asks the catalog whether a managed Delta table is catalog-managed.
    ///
    /// A catalog with the Delta REST API states it when it loads the table, and the
    /// response has the ratified commits of the table as well. On a confirmed V1 server,
    /// errors (`400`, `404`, `501`, auth, transient) are surfaced rather than swallowed,
    /// except for `400 UnsupportedTableFormatException` which explicitly signals that the
    /// table format is not served by the Delta REST API.
    pub(super) async fn get_delta_catalog_state_with_probed(
        &self,
        database: &Namespace,
        table: &str,
        resolved: &LakehouseResolvedTable,
        prefetched_table: Option<ProbedTable>,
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
                data_reorganization_allowed: false,
                data_cleanup_allowed: false,
                registered_before_log,
            }
        };
        let probed_table = if prefetched_table.is_some() {
            prefetched_table
        } else {
            let ResolvedDeltaCommitApi::V1 {
                capabilities,
                probed_table,
            } = self
                .resolve_delta_commit_api(&catalog_name, Some((&schema_name, table)))
                .await?
            else {
                // The legacy API registers a table before version 0 of the table is written.
                return Ok(from_properties(true));
            };
            if probed_table.is_none() && !capabilities.supports_load_table() {
                // Missing V1 endpoints do not imply the table was registered before version 0.
                return Ok(from_properties(false));
            }
            probed_table
        };
        let result = self
            .load_table_or_probed(probed_table, &catalog_name, &schema_name, table)
            .await?;
        match result {
            Ok(response) if is_catalog_managed_load_table(&response) => {
                let allowed = response
                    .allowed_maintenance_operations
                    .as_deref()
                    .unwrap_or_default();
                let data_reorganization_allowed =
                    allowed.iter().any(|op| op == "DATA_REORGANIZATION");
                // Bind the grant to the same managed location as the table API.
                let identity = &resolved.execution.table_identity;
                let cleanup_granted = allowed.iter().any(|op| op == "DATA_CLEANUP")
                    && response.metadata.table_type.as_deref() == Some("MANAGED")
                    && identity
                        .table_uri
                        .as_deref()
                        .zip(response.metadata.location.as_ref())
                        .is_some_and(|(uri, location)| {
                            same_storage_location(uri, &self.normalize_location(location.clone()))
                        })
                    && response
                        .latest_table_version
                        .is_some_and(|version| version >= 0)
                    && response.commits.is_some();
                let table_id = identity.table_id.as_deref();
                let commits = delta_ratified_commits_from_load_table(
                    response,
                    table,
                    table_id.unwrap_or_default(),
                )?;
                // The Delta API returns a contiguous suffix of staged file names. A
                // published <version>.json is never authoritative for a listed commit.
                let data_cleanup_allowed = cleanup_granted
                    && commits.commits.iter().all(|commit| {
                        !commit.file_name.contains('/')
                            && commit
                                .file_name
                                .strip_suffix(".json")
                                .is_some_and(|stem| stem.contains('.'))
                    })
                    && commits
                        .commits
                        .iter()
                        .rev()
                        .map(|commit| commit.version)
                        .eq((1..=commits.latest_table_version)
                            .rev()
                            .take(commits.commits.len()));
                Ok(DeltaCatalogState {
                    catalog_managed: DeltaCatalogManaged::Yes,
                    commits: Some(commits),
                    data_reorganization_allowed,
                    data_cleanup_allowed,
                    registered_before_log: false,
                })
            }
            Ok(_) => Ok(DeltaCatalogState {
                catalog_managed: DeltaCatalogManaged::No,
                commits: None,
                data_reorganization_allowed: false,
                data_cleanup_allowed: false,
                registered_before_log: false,
            }),
            Err(e)
                if e.status() == Some(reqwest::StatusCode::BAD_REQUEST)
                    && e.error_type() == Some("UnsupportedTableFormatException") =>
            {
                Ok(from_properties(false))
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => Err(
                delta_not_found_error(&e, &catalog_name, &schema_name, Some(table)),
            ),
            Err(e) => Err(request_error(
                e.status(),
                e.error_type(),
                format!(
                    "Failed to load Delta table {} from Unity Catalog: {e}",
                    quote_names_if_needed(&[&catalog_name, &schema_name, table])
                ),
            )),
        }
    }

    /// Renames a Delta table within the same Unity Catalog catalog and schema.
    ///
    /// Uses the Delta REST API (`POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/rename`)
    /// when available, falling back to `PATCH /tables/{full_name}` (`new_name`) on Unity Catalog
    /// servers that expose table rename on the core REST API instead of `/delta/v1`.
    pub(super) async fn rename_delta_table_impl(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let (source_catalog, source_schema) = self.get_catalog_and_schema_name(database)?;
        let (dest_catalog, dest_schema) = self.get_catalog_and_schema_name(destination_database)?;
        if table.trim().is_empty() || destination_table.trim().is_empty() {
            return Err(CatalogError::InvalidArgument(
                "Unity Catalog table name cannot be empty".to_string(),
            ));
        }
        if !source_catalog.eq_ignore_ascii_case(&dest_catalog)
            || !source_schema.eq_ignore_ascii_case(&dest_schema)
        {
            return Err(CatalogError::NotSupported(
                "Unity Catalog only supports renaming a table within the same catalog and schema"
                    .to_string(),
            ));
        }

        if self.use_legacy_delta_api {
            return Err(CatalogError::NotSupported(format!(
                "RENAME TABLE for Unity Catalog {} requires the Delta REST API",
                self.get_name()
            )));
        }

        let source_status = self.get_table(database, table).await?;
        ensure_table_access(&source_status)?;
        let is_delta = matches!(
            &source_status.kind,
            TableKind::Table { format, .. } if format.eq_ignore_ascii_case("delta")
        );
        if !is_delta {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog RENAME TABLE is only supported for Delta tables: {}",
                quote_names_if_needed(&[&source_catalog, &source_schema, table])
            )));
        }

        // A server may fold names or store both spellings as distinct schemas.
        // Only accept a case variant if the server resolves it to the source schema.
        if (source_catalog != dest_catalog || source_schema != dest_schema)
            && self.get_database(destination_database).await?.database != source_status.database
        {
            return Err(CatalogError::NotSupported(
                "Unity Catalog only supports renaming a table within the same catalog and schema"
                    .to_string(),
            ));
        }

        let source_table_id = source_status
            .catalog_metadata_value("table_id")
            .map(str::to_string);
        let source_catalog = source_status
            .database
            .first()
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or(source_catalog);
        let source_schema = source_status
            .database
            .get(1)
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or(source_schema);
        let canonical_source_name = if source_status.name.is_empty() {
            table.to_string()
        } else {
            source_status.name.clone()
        };
        if canonical_source_name == destination_table {
            return Ok(());
        }

        let resolved_api = self
            .resolve_delta_commit_api(
                &source_catalog,
                Some((&source_schema, &canonical_source_name)),
            )
            .await?;

        if let ResolvedDeltaCommitApi::V1 { capabilities, .. } = resolved_api
            && capabilities.supports_rename()
        {
            let request = delta_gen::DeltaRenameTableRequest {
                new_name: destination_table.to_string(),
            };
            let result = self
                .send_delta_with_auth_refresh(|client| {
                    let catalog_name = source_catalog.clone();
                    let schema_name = source_schema.clone();
                    let table_name = canonical_source_name.clone();
                    let request = request.clone();
                    async move {
                        client
                            .rename_table(catalog_name, schema_name, table_name, request)
                            .await
                    }
                })
                .await?;

            match result {
                Ok(_) => return Ok(()),
                Err(e) if e.status().is_some_and(|s| s.is_success()) => return Ok(()),
                Err(e)
                    if matches!(
                        e.status(),
                        Some(
                            reqwest::StatusCode::METHOD_NOT_ALLOWED
                                | reqwest::StatusCode::NOT_IMPLEMENTED
                        )
                    ) =>
                {
                    capabilities.mark_rename_unavailable();
                }
                Err(e) if is_delta_already_exists_error(&e) => {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        quote_names_if_needed(&[&dest_catalog, &dest_schema, destination_table]),
                    ));
                }
                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                    let code = legacy_error_code(&e);
                    if is_endpoint_not_found_type(code.as_deref()) {
                        capabilities.mark_rename_unavailable();
                    } else if code.is_some() || rename_table_recognized_delta_error(&e) {
                        return Err(delta_not_found_error(
                            &e,
                            &source_catalog,
                            &source_schema,
                            Some(&canonical_source_name),
                        ));
                    }
                    // A bare 404 can also mean the table disappeared. Try PATCH for
                    // this rename without disabling V1 for other tables.
                }
                Err(e)
                    if e.status() == Some(reqwest::StatusCode::BAD_REQUEST)
                        && e.error_type() == Some("UnsupportedTableFormatException") =>
                {
                    return Err(CatalogError::NotSupported(format!(
                        "Unity Catalog RENAME TABLE is only supported for Delta tables: {e}"
                    )));
                }
                Err(e)
                    if e.status().is_some_and(|s| {
                        s.is_client_error()
                            && s != reqwest::StatusCode::REQUEST_TIMEOUT
                            && s != reqwest::StatusCode::TOO_MANY_REQUESTS
                    }) =>
                {
                    return Err(request_error(
                        e.status(),
                        e.error_type(),
                        format!(
                            "Failed to rename Delta table {} to {} in Unity Catalog: {e}",
                            quote_names_if_needed(&[&source_catalog, &source_schema, table]),
                            quote_names_if_needed(&[
                                &dest_catalog,
                                &dest_schema,
                                destination_table
                            ])
                        ),
                    ));
                }
                Err(e) if matches!(&e, ApiError::Request(req) if req.is_builder()) => {
                    return Err(CatalogError::External(format!(
                        "Failed to build Unity Catalog rename request for {}: {e}",
                        quote_names_if_needed(&[&source_catalog, &source_schema, table])
                    )));
                }
                Err(e) => {
                    return self
                        .confirm_rename_by_table_id(
                            database,
                            &canonical_source_name,
                            destination_database,
                            destination_table,
                            source_table_id.as_deref(),
                            &source_catalog,
                            &source_schema,
                            table,
                            &dest_catalog,
                            &dest_schema,
                            &e,
                        )
                        .await;
                }
            }
        }

        self.rename_table_via_patch(
            database,
            &source_catalog,
            &source_schema,
            table,
            &canonical_source_name,
            destination_database,
            &dest_catalog,
            &dest_schema,
            destination_table,
            source_table_id.as_deref(),
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn rename_table_via_patch(
        &self,
        database: &Namespace,
        source_catalog: &str,
        source_schema: &str,
        table: &str,
        canonical_source_name: &str,
        destination_database: &Namespace,
        dest_catalog: &str,
        dest_schema: &str,
        destination_table: &str,
        source_table_id: Option<&str>,
    ) -> CatalogResult<()> {
        let full_name = Self::full_name(&[source_catalog, source_schema, canonical_source_name]);
        let request = r#gen::UpdateTable {
            columns: None,
            comment: None,
            new_name: Some(destination_table.to_string()),
            owner: None,
            properties: None,
            view_definition: None,
            view_dependencies: None,
        };
        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let full_name = full_name.clone();
                let request = request.clone();
                async move { client.update_table(full_name, request).await }
            })
            .await?;

        match result {
            Ok(_) => Ok(()),
            Err(e) if e.status().is_some_and(|s| s.is_success()) => Ok(()),
            Err(e) if is_patch_already_exists_error(&e) => Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                quote_names_if_needed(&[dest_catalog, dest_schema, destination_table]),
            )),
            Err(e) if is_patch_rename_endpoint_unavailable(&e) => Err(CatalogError::NotSupported(
                format!("Unity Catalog server does not support RENAME TABLE: {e}"),
            )),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(delta_not_found_error(
                    &e,
                    source_catalog,
                    source_schema,
                    Some(canonical_source_name),
                ))
            }
            Err(e)
                if e.status().is_some_and(|s| {
                    s.is_client_error()
                        && s != reqwest::StatusCode::REQUEST_TIMEOUT
                        && s != reqwest::StatusCode::TOO_MANY_REQUESTS
                }) =>
            {
                Err(request_error(
                    e.status(),
                    legacy_error_code(&e).as_deref(),
                    format!(
                        "Failed to rename Delta table {} to {} in Unity Catalog: {e}",
                        quote_names_if_needed(&[source_catalog, source_schema, table]),
                        quote_names_if_needed(&[dest_catalog, dest_schema, destination_table])
                    ),
                ))
            }
            Err(e) if matches!(&e, ApiError::Request(req) if req.is_builder()) => {
                Err(CatalogError::External(format!(
                    "Failed to build Unity Catalog rename request for {}: {e}",
                    quote_names_if_needed(&[source_catalog, source_schema, table])
                )))
            }
            Err(e) => {
                self.confirm_rename_by_table_id(
                    database,
                    canonical_source_name,
                    destination_database,
                    destination_table,
                    source_table_id,
                    source_catalog,
                    source_schema,
                    table,
                    dest_catalog,
                    dest_schema,
                    &e,
                )
                .await
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn confirm_rename_by_table_id<E: std::fmt::Display>(
        &self,
        database: &Namespace,
        canonical_source_name: &str,
        destination_database: &Namespace,
        destination_table: &str,
        source_table_id: Option<&str>,
        source_catalog: &str,
        source_schema: &str,
        table: &str,
        dest_catalog: &str,
        dest_schema: &str,
        error: &E,
    ) -> CatalogResult<()> {
        // Indeterminate outcome (timeout, connection drop, 408/429/5xx): confirm via
        // readback using the source table UUID before surfacing CommitStateUnknown.
        if let Some(expected_table_id) = source_table_id.filter(|id| !id.is_empty()) {
            let original = self.get_table(database, canonical_source_name).await;
            let renamed = self
                .get_table(destination_database, destination_table)
                .await;
            let source_gone = match original {
                Err(CatalogError::NotFound(_, _)) => true,
                Ok(current_source) => current_source
                    .catalog_metadata_value("table_id")
                    .is_some_and(|id| !id.is_empty() && id != expected_table_id),
                Err(_) => false,
            };
            if source_gone
                && let Ok(renamed) = renamed
                && renamed.catalog_metadata_value("table_id") == Some(expected_table_id)
            {
                return Ok(());
            }
        }
        Err(CatalogError::CommitStateUnknown(
            format!(
                "Could not confirm Unity Catalog rename of {} to {}: {error}",
                quote_names_if_needed(&[source_catalog, source_schema, table]),
                quote_names_if_needed(&[dest_catalog, dest_schema, destination_table])
            )
            .into(),
        ))
    }
}

/// Maps a `/delta/v1` HTTP 404 error to the appropriate [`CatalogError::NotFound`] object.
pub(super) fn delta_not_found_error<E>(
    error: &ApiError<E>,
    catalog_name: &str,
    schema_name: &str,
    table: Option<&str>,
) -> CatalogError {
    match legacy_error_code(error).as_deref() {
        Some(t)
            if t.eq_ignore_ascii_case("NoSuchCatalogException")
                || t.eq_ignore_ascii_case("CATALOG_DOES_NOT_EXIST")
                || t.eq_ignore_ascii_case("CATALOG_NOT_FOUND") =>
        {
            CatalogError::NotFound(
                CatalogObject::Catalog,
                quote_names_if_needed(&[catalog_name]),
            )
        }
        Some(t)
            if t.eq_ignore_ascii_case("NoSuchSchemaException")
                || t.eq_ignore_ascii_case("SCHEMA_DOES_NOT_EXIST")
                || t.eq_ignore_ascii_case("SCHEMA_NOT_FOUND") =>
        {
            CatalogError::NotFound(
                CatalogObject::Schema,
                quote_names_if_needed(&[catalog_name, schema_name]),
            )
        }
        _ => match table {
            Some(table) => CatalogError::NotFound(
                CatalogObject::Table,
                quote_names_if_needed(&[catalog_name, schema_name, table]),
            ),
            None => CatalogError::NotFound(
                CatalogObject::Schema,
                quote_names_if_needed(&[catalog_name, schema_name]),
            ),
        },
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

fn is_delta_already_exists_type(error_type: &str, allow_generic_code: bool) -> bool {
    let error_type = error_type.trim();
    error_type.eq_ignore_ascii_case("AlreadyExistsException")
        || error_type.eq_ignore_ascii_case("TableAlreadyExistsException")
        || error_type.eq_ignore_ascii_case("TABLE_ALREADY_EXISTS")
        || error_type.eq_ignore_ascii_case("RESOURCE_ALREADY_EXISTS")
        || (allow_generic_code && error_type.eq_ignore_ascii_case("ALREADY_EXISTS"))
}

/// Whether an error from a Delta REST API create/stage call indicates the table already exists.
pub(super) fn is_delta_already_exists_error<E>(error: &ApiError<E>) -> bool {
    let allow_generic_code = match error.status() {
        Some(reqwest::StatusCode::CONFLICT) => true,
        Some(reqwest::StatusCode::BAD_REQUEST) => false,
        _ => return false,
    };
    error
        .error_type()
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

/// Parses and validates a Delta log metadata schema and encodes it for the Delta REST API (`v1`).
pub(super) fn delta_schema_wire_json(
    metadata: &DeltaMetadataInfo,
) -> CatalogResult<serde_json::Value> {
    Ok(DeltaStructSchema::parse(&metadata.schema_string)?.to_delta_wire_json())
}
