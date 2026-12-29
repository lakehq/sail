// SPDX-License-Identifier: Apache-2.0

//! Delta ratified commit ratification, ratified commit discovery, and Delta REST API
//! update/metadata/domain-metadata translation.

use std::collections::{BTreeMap, HashMap};

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaCommitOutcome, DeltaRatifiedCommit, DeltaRatifiedCommitRequest,
    DeltaRatifiedCommitResponse, resolve_lakehouse_table_status,
};
use sail_catalog::openapi::ApiError;
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCatalogMetadataSync, DeltaCommitActions, DeltaDomainMetadataInfo,
    DeltaMetadataHistory, DeltaMetadataInfo, DeltaProtocolInfo,
};
use sail_common_datafusion::catalog::same_storage_location;

use super::delta_api::{
    ResolvedDeltaCommitApi, delta_not_found_error, delta_protocol, retry_after_header,
};
use super::{UnityCatalogProvider, ensure_table_access, legacy_error_code, request_error};
use crate::legacy_commit::{DeltaStructSchema, legacy_commit_columns};
use crate::{delta_gen, r#gen};

/// Maximum number of pages read from the legacy Preview `get_commits` endpoint for a single
/// ratified-commit range request.
const MAX_COMMIT_PAGES: usize = 10_000;

impl UnityCatalogProvider {
    pub(super) async fn commit_delta_table_impl(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let (status, error_type, error, retry_after, unpublished_commit_limit, request_failed) =
            match self
                .resolve_delta_commit_api(&catalog_name, Some((&schema_name, table)))
                .await?
            {
                ResolvedDeltaCommitApi::V1 { capabilities, .. } => {
                    if !capabilities.supports_update_table() {
                        return Err(CatalogError::NotSupported(format!(
                            "Unity Catalog {} does not advertise support for Delta table updates \
                             (POST /v1/catalogs/{catalog_name}/schemas/{{schema}}/tables/{{table}})",
                            self.get_name()
                        )));
                    }
                    let request = delta_update_table_request(commit)?;
                    match self
                        .send_delta_with_auth_refresh(|client| {
                            let catalog_name = catalog_name.clone();
                            let schema_name = schema_name.clone();
                            let table = table.to_string();
                            let request = request.clone();
                            async move {
                                client
                                    .update_table(catalog_name, schema_name, table, request)
                                    .await
                            }
                        })
                        .await?
                    {
                        Ok(_) => return Ok(DeltaCommitOutcome::Committed),
                        Err(e) => (
                            e.status(),
                            e.error_type().map(str::to_string),
                            e.to_string(),
                            retry_after_header(e.headers()),
                            e.error_type() == Some("ResourceExhaustedException"),
                            matches!(&e, ApiError::Request(req) if !req.is_builder()),
                        ),
                    }
                }
                ResolvedDeltaCommitApi::Preview => {
                    let legacy_commit = legacy_delta_commit(commit)?;
                    match self
                        .send_legacy_with_auth_refresh(|client| {
                            let legacy_commit = legacy_commit.clone();
                            async move { client.commit(legacy_commit).await }
                        })
                        .await?
                    {
                        Ok(_) => return Ok(DeltaCommitOutcome::Committed),
                        Err(e) => {
                            let error_code = legacy_error_code(&e);
                            let unpublished = error_code.as_deref() == Some("RESOURCE_EXHAUSTED");
                            (
                                e.status(),
                                error_code,
                                e.to_string(),
                                retry_after_header(e.headers()),
                                unpublished,
                                matches!(&e, ApiError::Request(req) if !req.is_builder()),
                            )
                        }
                    }
                }
            };
        match status {
            // The commit is accepted by the server if the status code indicates success,
            // even if the response body cannot be deserialized.
            // The OSS Unity Catalog server currently returns a plain "200 OK" body
            // for legacy Delta commits even though the OpenAPI spec declares a JSON response.
            // Such responses are considered unknown errors since JSON deserialization fails.
            Some(s) if s.is_success() => Ok(DeltaCommitOutcome::Committed),
            Some(reqwest::StatusCode::CONFLICT) => Ok(DeltaCommitOutcome::Conflict(format!(
                "Unity Catalog Delta commit conflict: {error}"
            ))),
            // The table or the commit endpoint does not exist, so the commit is not ratified.
            Some(reqwest::StatusCode::NOT_FOUND) => Err(CatalogError::CommitRejected(format!(
                "Unity Catalog did not find the table of the Delta commit, \
                 which may have been dropped or replaced: {error}"
            ))),
            // The server refuses new commits until the ratified commits of the table are
            // published, which is not the same as a request that the server throttles.
            Some(reqwest::StatusCode::TOO_MANY_REQUESTS) if unpublished_commit_limit => {
                Ok(DeltaCommitOutcome::BackfillRequired(format!(
                    "Unity Catalog Delta commit refused until ratified commits are published: {error}"
                )))
            }
            Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => Ok(DeltaCommitOutcome::Throttled {
                message: format!("Unity Catalog Delta commit rate limited: {error}"),
                retry_after,
            }),
            // Request timeout is ambiguous: the server may have ratified the commit.
            Some(reqwest::StatusCode::REQUEST_TIMEOUT) => Ok(DeltaCommitOutcome::Unknown(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
            // Deterministic 4xx (other than 404/408/409/429) and 501 mean the server refused
            // the commit before ratification.
            Some(s) if s.is_client_error() || s == reqwest::StatusCode::NOT_IMPLEMENTED => {
                Err(request_error(
                    Some(s),
                    error_type.as_deref(),
                    format!("Failed to commit Delta table to Unity Catalog: {error}"),
                ))
            }
            // The server may have ratified the commit when it reports a server error or
            // another status that is not documented for the request, and when the request
            // fails over the wire without a response (timeout or network error).
            Some(_) => Ok(DeltaCommitOutcome::Unknown(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
            None if request_failed => Ok(DeltaCommitOutcome::Unknown(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
            // The request was not sent (e.g. signing error or local request builder error).
            _ => Err(CatalogError::External(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
        }
    }

    /// Synchronizes post-commit Delta metadata for a non-catalog-managed (filesystem-committed)
    /// Delta table to Unity Catalog via `POST /delta/v1/.../tables/{table}` when applicable.
    ///
    /// - For **external** Delta tables (`sync.is_external`), sends metadata/protocol/domain
    ///   updates with `update-metadata-snapshot-version` when the server supports external
    ///   `/delta/v1` updates, and falls back to Delta-log-only (latching per catalog) on
    ///   legacy `/api/2.1/unity-catalog` servers without `/delta/v1` or managed-only `/delta/v1`
    ///   servers.
    /// - For classic non-catalog-managed **managed** Delta tables (`!sync.is_external`), skips
    ///   `/delta/v1` metadata-only updates immediately and returns `Ok(true)` (Delta-log-only),
    ///   because Unity Catalog's `/delta/v1` managed table contract requires catalog-managed
    ///   protocol/commit actions (`minReaderVersion >= 3`, `catalogManaged`, `add-commit` /
    ///   `set-latest-backfilled-version`) and must not fail or latch external sync off.
    pub(super) async fn sync_delta_table_metadata_impl(
        &self,
        database: &Namespace,
        table: &str,
        sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        if !sync.is_external {
            return Ok(true);
        }
        if self.is_external_delta_sync_unsupported(&catalog_name) {
            return Ok(true);
        }
        let ResolvedDeltaCommitApi::V1 {
            capabilities,
            probed_table,
        } = self
            .resolve_delta_commit_api(&catalog_name, Some((&schema_name, table)))
            .await?
        else {
            // Legacy Unity Catalog servers without `/delta/v1` (and Unity-compatible endpoints
            // pinned to Preview) have no external Delta metadata update endpoint; the Delta
            // transaction log remains the sole authority.
            return Ok(true);
        };
        if !capabilities.supports_load_table() || !capabilities.supports_update_table() {
            return Ok(true);
        }
        let version = sync.version;
        let unchanged = sync.delta_log.metadata.is_none()
            && sync.delta_log.protocol.is_none()
            && sync.delta_log.domain_metadata.is_empty();
        if unchanged && sync.delta_log.base_metadata.is_none() {
            return Ok(true);
        }
        // External updates are not serialized by the Delta commit coordinator. Probe the
        // table endpoint before requiring `table_id` so managed-only servers fall back cleanly,
        // and guard against both a replaced table and a newer or concurrent catalog update.
        let metadata = match self
            .load_table_or_probed(probed_table, &catalog_name, &schema_name, table)
            .await?
        {
            Ok(response) => response.metadata,
            Err(e) => return self.external_sync_error(&catalog_name, &schema_name, table, e),
        };
        let table_id = self.resolve_external_sync_table_id(
            &catalog_name,
            &schema_name,
            table,
            sync.table_id.as_deref(),
            sync.table_uri.as_deref(),
            &metadata,
        )?;
        if let Some(newer) = metadata.last_commit_version.filter(|v| *v > version) {
            return Err(CatalogError::Conflict(format!(
                "Unity Catalog already has a newer metadata version {newer} for {} \
                 than version {version}",
                quote_names_if_needed(&[&catalog_name, &schema_name, table]),
            )));
        }
        if unchanged && metadata.last_commit_version == Some(version) {
            return Ok(true);
        }
        // A retry with no new commit still has to repair the entire definition,
        // even when only the immediately preceding publication was missed.
        let gap = unchanged || metadata.last_commit_version.is_none_or(|v| v < version - 1);
        let base = sync.delta_log.base_metadata.as_ref();
        let changed = sync.delta_log.metadata.as_ref();
        let candidates = metadata
            .properties
            .iter()
            .flatten()
            .filter(|(key, _)| {
                gap && !is_delta_derived_property(key)
                    && base.is_none_or(|m| !m.configuration.contains_key(*key))
                    && changed.is_none_or(|m| !m.configuration.contains_key(*key))
            })
            .filter_map(|(key, value)| Some((key.as_str(), value.as_str()?)))
            .collect::<Vec<_>>();
        let needs_history = !candidates.is_empty();
        let published = match (&sync.history, metadata.last_commit_version) {
            (Some(history), Some(v)) if v >= 0 && (unchanged || needs_history) => {
                history.definition(v).await?
            }
            _ => None,
        };
        if unchanged
            && published
                .as_ref()
                .is_some_and(|published| same_published_definition(published, &sync.delta_log))
        {
            // Only data changed since the catalog's last metadata update.
            return Ok(true);
        }
        let (version, timestamp) = if unchanged && let Some(history) = &sync.history {
            let min_start = (version - METADATA_RECOVERY_HISTORY_LIMIT + 1).max(0);
            let clamped = metadata
                .last_commit_version
                .is_some_and(|v| v.saturating_add(1) < min_start);
            let start = metadata
                .last_commit_version
                .map_or(min_start, |v| v.saturating_add(1).max(min_start));
            let Some(commit) = history.latest_metadata_commit(start, version).await? else {
                if clamped {
                    if published.is_some() {
                        return Err(CatalogError::Conflict(format!(
                            "Unity Catalog metadata for {} is out of sync with the Delta log, \
                             and no metadata commit was found within the last \
                             {METADATA_RECOVERY_HISTORY_LIMIT} versions (latest version {version}). \
                             Refresh the catalog from the Delta log before retrying.",
                            quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                        )));
                    }
                    log::warn!(
                        "No metadata change found within the last {METADATA_RECOVERY_HISTORY_LIMIT} \
                         Delta versions for {} (latest version {version}). Leaving the catalog \
                         version unchanged.",
                        quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                    );
                }
                return Ok(true);
            };
            if metadata.last_commit_version.is_none()
                && metadata
                    .created_time
                    .is_some_and(|created| commit.1 < created)
            {
                // A metadata change before registration cannot be a missed publication.
                return Ok(true);
            }
            commit
        } else {
            (version, sync.timestamp)
        };
        let prior_properties = if needs_history {
            let published_config = published
                .and_then(|p| p.base_metadata)
                .map(|m| m.configuration);
            if let Some(history) = &sync.history {
                let end = if unchanged { version } else { version - 1 };
                Some(
                    removed_property_evidence(
                        history.as_ref(),
                        metadata.last_commit_version,
                        metadata.created_time,
                        published_config.as_ref(),
                        candidates,
                        end,
                    )
                    .await?,
                )
            } else {
                published_config
            }
        } else {
            published
                .and_then(|p| p.base_metadata)
                .map(|m| m.configuration)
        };
        let Some(mut request) = delta_external_metadata_sync_request(
            table_id,
            version,
            timestamp,
            sync.delta_log,
            &metadata,
            gap,
            prior_properties.as_ref(),
        )?
        else {
            return Ok(true);
        };
        if let Some(etag) = metadata.etag {
            request
                .requirements
                .push(delta_gen::DeltaTableRequirement::AssertEtag { etag });
        }
        let result = self
            .send_delta_with_auth_refresh(|client| {
                let catalog_name = catalog_name.clone();
                let schema_name = schema_name.clone();
                let table = table.to_string();
                let request = request.clone();
                async move {
                    client
                        .update_table(catalog_name, schema_name, table, request)
                        .await
                }
            })
            .await?;
        match result {
            Ok(_) => Ok(true),
            Err(e) if e.status().is_some_and(|s| s.is_success()) => Ok(true),
            Err(e) => self.external_sync_error(&catalog_name, &schema_name, table, e),
        }
    }

    fn resolve_external_sync_table_id(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        expected_table_id: Option<&str>,
        expected_table_uri: Option<&str>,
        metadata: &delta_gen::DeltaLoadTableMetadata,
    ) -> CatalogResult<String> {
        let name = || quote_names_if_needed(&[catalog_name, schema_name, table]);
        if let Some(table_id) = expected_table_id.filter(|id| !id.is_empty()) {
            if !metadata.table_uuid.is_empty()
                && !metadata.table_uuid.eq_ignore_ascii_case(table_id)
            {
                return Err(CatalogError::Conflict(format!(
                    "Unity Catalog table {} was replaced (expected table ID `{table_id}`, got `{}`)",
                    name(),
                    metadata.table_uuid
                )));
            }
            return Ok(table_id.to_string());
        }
        if metadata
            .table_type
            .as_deref()
            .is_some_and(|t| !t.eq_ignore_ascii_case("EXTERNAL"))
        {
            return Err(CatalogError::Conflict(format!(
                "Unity Catalog table {} is no longer an external table",
                name()
            )));
        }
        let Some(expected_uri) = expected_table_uri.filter(|uri| !uri.is_empty()) else {
            return Err(CatalogError::InvalidArgument(format!(
                "Unity Catalog Delta table `{table}` has no table ID"
            )));
        };
        let Some(actual_location) = metadata.location.as_deref().filter(|loc| !loc.is_empty())
        else {
            return Err(CatalogError::InvalidArgument(format!(
                "Unity Catalog Delta table `{table}` has no table ID"
            )));
        };
        if !same_storage_location(
            expected_uri,
            &self.normalize_location(actual_location.to_string()),
        ) {
            return Err(CatalogError::Conflict(format!(
                "Unity Catalog table {} was replaced at a different location",
                name()
            )));
        }
        if metadata
            .table_type
            .as_deref()
            .is_none_or(|t| !t.eq_ignore_ascii_case("EXTERNAL"))
            || metadata.table_uuid.is_empty()
        {
            return Err(CatalogError::InvalidArgument(format!(
                "Unity Catalog Delta table `{table}` has no table ID"
            )));
        }
        Ok(metadata.table_uuid.clone())
    }

    fn external_sync_error<E>(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        error: ApiError<E>,
    ) -> CatalogResult<bool> {
        let status = error.status();
        if is_external_delta_sync_unsupported(status, error.error_type(), &error.to_string()) {
            self.mark_external_delta_sync_unsupported(catalog_name);
            log::warn!(
                "Unity Catalog server does not support external Delta table \
                 metadata updates via /delta/v1 for catalog `{catalog_name}` ({error}); changes \
                 were committed to the Delta transaction log only. Run \
                 `REPAIR TABLE <table> SYNC METADATA` on platforms that cache table metadata \
                 separately."
            );
            return Ok(true);
        }
        let name = quote_names_if_needed(&[catalog_name, schema_name, table]);
        match status {
            Some(reqwest::StatusCode::NOT_FOUND) => Err(delta_not_found_error(
                &error,
                catalog_name,
                schema_name,
                Some(table),
            )),
            Some(reqwest::StatusCode::CONFLICT) => Err(CatalogError::Conflict(format!(
                "Syncing Delta table {name} metadata to Unity Catalog conflicted: {error}",
            ))),
            _ => Err(request_error(
                status,
                error.error_type(),
                format!("Syncing Delta table {name} metadata to Unity Catalog failed: {error}",),
            )),
        }
    }

    pub(super) async fn get_delta_ratified_commits_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let resolved_api = self
            .resolve_delta_commit_api(&catalog_name, Some((&schema_name, table)))
            .await?;
        let identity = &request.context.table_identity;
        match resolved_api {
            ResolvedDeltaCommitApi::V1 {
                capabilities,
                probed_table,
            } => {
                if probed_table.is_none() && !capabilities.supports_load_table() {
                    return Err(CatalogError::NotSupported(format!(
                        "Unity Catalog {} does not advertise support for loading Delta tables \
                         (GET /v1/catalogs/{catalog_name}/schemas/{{schema}}/tables/{{table}})",
                        self.get_name()
                    )));
                }
                // On V1, `load_table` only needs `table_id` (to verify `table_uuid`), so
                // skip legacy `GET /tables` even when `table_uri` is absent.
                let table_id = match identity.table_id.as_deref().filter(|id| !id.is_empty()) {
                    Some(table_id) => table_id.to_string(),
                    None => {
                        let status = self.get_table(database, table).await?;
                        ensure_table_access(&status)?;
                        resolve_lakehouse_table_status(
                            self.get_name(),
                            request.context.catalog_table.clone(),
                            &status,
                            request.context.operation,
                            &self.lakehouse_capabilities(),
                        )
                        .execution
                        .table_identity
                        .table_id
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| {
                            CatalogError::InvalidArgument(format!(
                                "Unity Catalog Delta table `{table}` has no table ID"
                            ))
                        })?
                    }
                };
                let result = self
                    .load_table_or_probed(probed_table, &catalog_name, &schema_name, table)
                    .await?;
                match result {
                    Ok(response) => {
                        let mut commits =
                            delta_ratified_commits_from_load_table(response, table, &table_id)?;
                        // The server returns every ratified commit that is not reported
                        // as published, without version filtering.
                        commits.commits.retain(|commit| {
                            commit.version >= request.start_version
                                && request.end_version.is_none_or(|end| commit.version <= end)
                        });
                        Ok(commits)
                    }
                    Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => Err(
                        delta_not_found_error(&e, &catalog_name, &schema_name, Some(table)),
                    ),
                    Err(e) => Err(request_error(
                        e.status(),
                        e.error_type(),
                        format!("Failed to get Delta commits from Unity Catalog: {e}"),
                    )),
                }
            }
            ResolvedDeltaCommitApi::Preview => {
                let (table_id, table_uri) = match (
                    identity.table_id.as_deref().filter(|id| !id.is_empty()),
                    identity.table_uri.as_deref().filter(|uri| !uri.is_empty()),
                ) {
                    (Some(table_id), Some(table_uri)) => {
                        (table_id.to_string(), table_uri.to_string())
                    }
                    _ => {
                        let status = self.get_table(database, table).await?;
                        ensure_table_access(&status)?;
                        let resolved_identity = resolve_lakehouse_table_status(
                            self.get_name(),
                            request.context.catalog_table.clone(),
                            &status,
                            request.context.operation,
                            &self.lakehouse_capabilities(),
                        )
                        .execution
                        .table_identity;
                        let table_id = resolved_identity
                            .table_id
                            .filter(|id| !id.is_empty())
                            .ok_or_else(|| {
                                CatalogError::InvalidArgument(format!(
                                    "Unity Catalog Delta table `{table}` has no table ID"
                                ))
                            })?;
                        let table_uri = resolved_identity
                            .table_uri
                            .filter(|uri| !uri.is_empty())
                            .ok_or_else(|| {
                            CatalogError::InvalidArgument(format!(
                                "Unity Catalog Delta table `{table}` has no location"
                            ))
                        })?;
                        (table_id, table_uri)
                    }
                };
                self.get_preview_ratified_commits(
                    &catalog_name,
                    &schema_name,
                    table,
                    &table_id,
                    &table_uri,
                    &request,
                )
                .await
            }
        }
    }

    /// Paginates Preview `GET /delta/preview/commits` so callers always receive the full
    /// `[start_version, end_version]` range up to page 1's `latest_table_version`.
    async fn get_preview_ratified_commits(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        table_id: &str,
        table_uri: &str,
        request: &DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let mut next_start = request.start_version;
        let end_version = request.end_version;
        let mut pinned_latest: Option<i64> = None;
        let mut pinned_end: Option<i64> = end_version;
        let mut all_commits: Vec<DeltaRatifiedCommit> = Vec::new();
        let mut pages = 0usize;

        loop {
            if pages >= MAX_COMMIT_PAGES {
                return Err(CatalogError::External(format!(
                    "Failed to get Delta commits from Unity Catalog: the server returned more \
                     than {MAX_COMMIT_PAGES} commit pages"
                )));
            }
            pages = pages.saturating_add(1);

            let legacy_request = r#gen::DeltaGetCommits {
                end_version: pinned_end,
                start_version: next_start,
                table_id: table_id.to_string(),
                table_uri: table_uri.to_string(),
            };
            let page = match self
                .send_legacy_with_resends(|client| {
                    let legacy_request = legacy_request.clone();
                    async move { client.get_commits(legacy_request).await }
                })
                .await?
            {
                Ok(response) => response.inner,
                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        quote_names_if_needed(&[catalog_name, schema_name, table]),
                    ));
                }
                Err(e) => {
                    return Err(request_error(
                        e.status(),
                        legacy_error_code(&e).as_deref(),
                        format!("Failed to get Delta commits from Unity Catalog: {e}"),
                    ));
                }
            };

            let latest_table_version = *pinned_latest.get_or_insert(page.latest_table_version);
            let effective_end =
                end_version.map_or(latest_table_version, |end| end.min(latest_table_version));
            pinned_end = Some(effective_end);

            if page.commits.is_empty() {
                break;
            }

            let Some(page_max) = page.commits.iter().map(|c| c.version).max() else {
                break;
            };
            if page_max < next_start {
                return Err(CatalogError::External(format!(
                    "Failed to get Delta commits from Unity Catalog: non-progressing commit \
                     page with max version {page_max} < requested start version {next_start}"
                )));
            }

            for commit in page.commits {
                if commit.version >= next_start && commit.version <= effective_end {
                    all_commits.push(DeltaRatifiedCommit {
                        version: commit.version,
                        timestamp: commit.timestamp,
                        file_name: commit.file_name,
                        file_size: commit.file_size,
                        file_modification_timestamp: commit.file_modification_timestamp,
                    });
                }
            }

            if page_max >= effective_end {
                break;
            }
            next_start = page_max.checked_add(1).ok_or_else(|| {
                CatalogError::External(
                    "Failed to get Delta commits from Unity Catalog: commit version overflow"
                        .to_string(),
                )
            })?;
        }

        all_commits.sort_by_key(|commit| commit.version);
        Ok(DeltaRatifiedCommitResponse {
            latest_table_version: pinned_latest.unwrap_or(-1),
            commits: all_commits,
        })
    }
}

/// Converts the table loaded via the Delta REST API to its latest version and all its
/// ratified commits that are not reported as published, in ascending version order.
pub(super) fn delta_ratified_commits_from_load_table(
    response: delta_gen::DeltaLoadTableResponse,
    table: &str,
    table_id: &str,
) -> CatalogResult<DeltaRatifiedCommitResponse> {
    let actual_table_id = response.metadata.table_uuid.as_str();
    if !actual_table_id.eq_ignore_ascii_case(table_id) {
        return Err(CatalogError::InvalidArgument(format!(
            "Unity Catalog Delta table id mismatch for `{table}`: expected `{table_id}`, got `{actual_table_id}`"
        )));
    }
    if let Some(version) = response.latest_table_version
        && version < -1
    {
        return Err(CatalogError::External(format!(
            "Unity Catalog returned an invalid latest table version {version} for Delta table `{table}`"
        )));
    }
    let commits = response.commits.unwrap_or_default();
    // A response without `latest-table-version` uses the version of its latest commit when
    // unbackfilled commits are present, and `-1` (no tracked latest version, matching
    // upstream Delta's `UCDeltaTokenBasedRestClient`) when empty.
    let latest_table_version = response
        .latest_table_version
        .or_else(|| commits.iter().map(|commit| commit.version).max())
        .unwrap_or(-1);
    let mut commits = commits
        .into_iter()
        .map(|commit| DeltaRatifiedCommit {
            version: commit.version,
            timestamp: commit.timestamp,
            file_name: commit.file_name,
            file_size: commit.file_size,
            file_modification_timestamp: commit.file_modification_timestamp,
        })
        .collect::<Vec<_>>();
    commits.sort_by_key(|commit| commit.version);
    Ok(DeltaRatifiedCommitResponse {
        latest_table_version,
        commits,
    })
}

/// Converts a Delta commit directly to a typed [`r#gen::DeltaCommit`] of the legacy Delta
/// commit API without `serde_json::Value` round-tripping.
fn legacy_delta_commit(commit: DeltaCatalogCommit) -> CatalogResult<r#gen::DeltaCommit> {
    let DeltaCatalogCommit {
        table_id,
        table_uri,
        commit_info,
        latest_backfilled_version,
        delta_log,
    } = commit;
    if commit_info.is_none() && latest_backfilled_version.is_none() {
        return Err(CatalogError::InvalidArgument(
            "Unity Catalog Delta commit requires commit_info or latest_backfilled_version"
                .to_string(),
        ));
    }
    let metadata = legacy_commit_metadata(&delta_log)?.map(Box::new);
    Ok(r#gen::DeltaCommit {
        table_id,
        table_uri,
        commit_info: commit_info.map(|info| {
            Box::new(r#gen::DeltaCommitInfo {
                version: info.version,
                timestamp: info.timestamp,
                file_name: info.file_name,
                file_size: info.file_size,
                file_modification_timestamp: info.file_modification_timestamp,
            })
        }),
        latest_backfilled_version,
        metadata,
        uniform: None,
    })
}

/// The legacy API replaces the entire property map. Overlay the staged actions on
/// the snapshot used for this commit so the catalog ratifies one consistent definition.
fn legacy_commit_metadata(
    actions: &DeltaCommitActions,
) -> CatalogResult<Option<r#gen::DeltaMetadata>> {
    if actions.metadata.is_none()
        && actions.protocol.is_none()
        && actions.domain_metadata.is_empty()
    {
        return Ok(None);
    }
    let metadata = actions
        .metadata
        .as_ref()
        .or(actions.base_metadata.as_ref())
        .ok_or_else(|| {
            CatalogError::InvalidArgument("Legacy Delta commit requires table metadata".to_string())
        })?;
    let protocol = actions
        .protocol
        .as_ref()
        .or(actions.base_protocol.as_ref())
        .ok_or_else(|| {
            CatalogError::InvalidArgument(
                "Legacy Delta commit requires a table protocol".to_string(),
            )
        })?;
    let domain = |name: &str| {
        actions
            .base_domain_metadata
            .iter()
            .chain(&actions.domain_metadata)
            .rev()
            .find(|action| action.domain == name)
            .filter(|action| !action.removed)
    };
    let clustering = domain("delta.clustering")
        .map(domain_configuration::<delta_gen::DeltaClusteringDomainMetadata>)
        .transpose()?;
    let row_tracking = domain("delta.rowTracking")
        .map(row_tracking_domain_configuration)
        .transpose()?;
    let properties = legacy_delta_properties(
        metadata,
        protocol,
        row_tracking.map(|domain| domain.row_id_high_water_mark),
        clustering
            .as_ref()
            .map(|domain| domain.clustering_columns.as_slice()),
    )?;
    // A domain or protocol change alone must not rewrite the columns or comment.
    let columns = actions
        .metadata
        .as_ref()
        .map(legacy_commit_columns)
        .transpose()?;
    Ok(Some(r#gen::DeltaMetadata {
        description: actions
            .metadata
            .as_ref()
            .and_then(|m| m.description.clone()),
        schema: columns.map(|columns| {
            Box::new(r#gen::ColumnInfos {
                columns: Some(columns),
            })
        }),
        properties: Some(Box::new(r#gen::DeltaCommitMetadataProperties {
            properties: Some(Box::new(properties)),
        })),
    }))
}

/// Legacy creation and commit requests have no protocol or domain fields. Project
/// them into table properties, including for tables that later switch to Delta v1.
pub(super) fn legacy_delta_properties(
    metadata: &DeltaMetadataInfo,
    protocol: &DeltaProtocolInfo,
    row_id_high_water_mark: Option<i64>,
    clustering_columns: Option<&[Vec<String>]>,
) -> CatalogResult<r#gen::SecurablePropertiesMap> {
    let mut props: HashMap<String, String> = metadata
        .configuration
        .iter()
        .filter(|(key, _)| !is_delta_derived_property(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    props.insert(
        "delta.minReaderVersion".to_string(),
        protocol.min_reader_version.to_string(),
    );
    props.insert(
        "delta.minWriterVersion".to_string(),
        protocol.min_writer_version.to_string(),
    );
    for feature in protocol
        .reader_features
        .iter()
        .flatten()
        .chain(protocol.writer_features.iter().flatten())
    {
        props.insert(format!("delta.feature.{feature}"), "supported".to_string());
    }
    if let Some(row_id_high_water_mark) = row_id_high_water_mark {
        props.insert(
            "delta.rowTracking.rowIdHighWaterMark".to_string(),
            row_id_high_water_mark.to_string(),
        );
    }
    if let Some(clustering_columns) = clustering_columns {
        props.insert(
            "clusteringColumns".to_string(),
            serde_json::to_string(clustering_columns).map_err(|e| {
                CatalogError::Internal(format!("Failed to serialize Delta clustering columns: {e}"))
            })?,
        );
    }
    Ok(r#gen::SecurablePropertiesMap(props))
}

/// Converts a Delta commit to an update table request of the Delta REST API.
/// The changes of the commit to the metadata and the protocol of the table are sent with
/// the commit, so that the table in the catalog stays consistent with the Delta log.
fn delta_update_table_request(
    commit: DeltaCatalogCommit,
) -> CatalogResult<delta_gen::DeltaUpdateTableRequest> {
    let DeltaCatalogCommit {
        table_id,
        table_uri: _,
        commit_info,
        latest_backfilled_version,
        delta_log,
    } = commit;
    let mut updates = Vec::new();
    // Emit `SetLatestBackfilledVersion` before `AddCommit` so the server can free
    // unpublished-commit capacity before ratifying the new commit.
    if let Some(latest_published_version) = latest_backfilled_version {
        updates.push(delta_gen::DeltaTableUpdate::SetLatestBackfilledVersion {
            latest_published_version,
        });
    }
    if let Some(commit_info) = commit_info {
        updates.push(delta_gen::DeltaTableUpdate::AddCommit {
            commit: Box::new(delta_gen::DeltaCommit {
                version: commit_info.version,
                timestamp: commit_info.timestamp,
                file_name: commit_info.file_name,
                file_size: commit_info.file_size,
                file_modification_timestamp: commit_info.file_modification_timestamp,
            }),
            uniform: None,
        });
    }
    let DeltaCommitActions {
        metadata,
        base_metadata,
        protocol,
        base_protocol,
        domain_metadata,
        ..
    } = delta_log;
    match (metadata, base_metadata) {
        (Some(metadata), Some(base)) if metadata == base => {}
        (Some(metadata), Some(base)) => {
            delta_metadata_updates(&base, &metadata, None, None, &mut updates)?
        }
        (Some(_), None) => {
            return Err(CatalogError::InvalidArgument(
                "Unity Catalog Delta commit that changes the table metadata expects the current table metadata"
                    .to_string(),
            ));
        }
        (None, _) => {}
    }
    if let Some(protocol) = protocol.filter(|protocol| base_protocol.as_ref() != Some(protocol)) {
        updates.push(delta_gen::DeltaTableUpdate::SetProtocol {
            protocol: Box::new(delta_protocol(protocol)),
        });
    }
    delta_domain_metadata_updates(&domain_metadata, &mut updates)?;
    if updates.is_empty() {
        return Err(CatalogError::InvalidArgument(
            "Unity Catalog Delta commit requires commit_info or latest_backfilled_version"
                .to_string(),
        ));
    }
    Ok(delta_gen::DeltaUpdateTableRequest {
        requirements: vec![delta_gen::DeltaTableRequirement::AssertTableUuid { uuid: table_id }],
        updates,
    })
}

// Bound backward history recovery for both unstamped registrations and long-lived
// tables whose last published catalog version has been cleaned up or lagged behind data writes.
const METADATA_RECOVERY_HISTORY_LIMIT: i64 = 64;

/// Recover evidence for user keys missing from the latest Delta configuration.
/// Checks the published Delta snapshot (when available) and then the state just before
/// each recent unpublished definition change, stopping as soon as every candidate is
/// accounted for.
async fn removed_property_evidence(
    history: &dyn DeltaMetadataHistory,
    published_version: Option<i64>,
    created_time: Option<i64>,
    published_properties: Option<&BTreeMap<String, String>>,
    mut candidates: Vec<(&str, &str)>,
    mut end: i64,
) -> CatalogResult<BTreeMap<String, String>> {
    let mut found = BTreeMap::new();
    if let Some(published) = published_properties {
        candidates.retain(|&(key, value)| {
            if published.get(key).is_some_and(|old| old == value) {
                found.insert(key.to_string(), value.to_string());
                false
            } else {
                true
            }
        });
    }
    let min_start = (end - METADATA_RECOVERY_HISTORY_LIMIT + 1).max(1);
    let start = published_version.map_or(min_start, |v| v.saturating_add(1).max(min_start));
    while end >= start && !candidates.is_empty() {
        let Some((changed, timestamp)) = history.latest_metadata_commit(start, end).await? else {
            break;
        };
        if published_version.is_none() && created_time.is_some_and(|created| timestamp < created) {
            break;
        }
        end = changed - 1;
        if published_version == Some(end) {
            break;
        }
        let Some(previous) = history.definition(end).await?.and_then(|p| p.base_metadata) else {
            break;
        };
        candidates.retain(|&(key, value)| {
            if previous
                .configuration
                .get(key)
                .is_some_and(|old| old == value)
            {
                found.insert(key.to_string(), value.to_string());
                false
            } else {
                true
            }
        });
    }
    if published_version.is_none() && created_time.is_none() && !found.is_empty() {
        return Err(CatalogError::Conflict(
            "Unity Catalog supplied neither a metadata version nor a creation time to verify \
             property removals. Refresh the catalog from the Delta log before retrying."
                .to_string(),
        ));
    }
    Ok(found)
}

/// Converts a post-commit metadata sync of an external Delta table into a
/// `/delta/v1` `updateTable` request. Returns `Ok(None)` when no catalog-visible metadata,
/// protocol, or domain metadata changed.
fn delta_external_metadata_sync_request(
    table_id: String,
    version: i64,
    timestamp: i64,
    delta_log: DeltaCommitActions,
    catalog: &delta_gen::DeltaLoadTableMetadata,
    gap: bool,
    prior_properties: Option<&BTreeMap<String, String>>,
) -> CatalogResult<Option<delta_gen::DeltaUpdateTableRequest>> {
    let mut updates = Vec::new();
    let DeltaCommitActions {
        metadata,
        base_metadata,
        protocol,
        base_protocol,
        domain_metadata,
        base_domain_metadata,
    } = delta_log;
    // The catalog may have missed earlier metadata commits, including the one being
    // retried. Compare the committed definition with the catalog, not just the prior log.
    if let Some(base) = base_metadata.as_ref() {
        let current = metadata.as_ref().unwrap_or(base);
        let prior_properties = if gap {
            prior_properties
        } else {
            Some(&base.configuration)
        };
        delta_metadata_updates(base, current, Some(catalog), prior_properties, &mut updates)?;
        // The v1 response can omit the table comment. Recover a missed clear even if
        // this commit and its predecessor both have no description.
        if gap
            && catalog.comment.is_none()
            && base.description.is_none()
            && current.description.is_none()
        {
            updates.push(delta_gen::DeltaTableUpdate::SetTableComment {
                comment: String::new(),
            });
        }
    } else if metadata.is_some() {
        return Err(CatalogError::InvalidArgument(
            "Unity Catalog Delta metadata sync expects the current table metadata".to_string(),
        ));
    }
    // A gap can also hide a previous protocol or domain change. The catalog exposes
    // only their property projections, so publish the effective actions together.
    let protocol = if gap {
        protocol.or(base_protocol)
    } else {
        protocol.filter(|protocol| base_protocol.as_ref() != Some(protocol))
    };
    if let Some(protocol) = protocol {
        updates.push(delta_gen::DeltaTableUpdate::SetProtocol {
            protocol: Box::new(delta_protocol(protocol)),
        });
    }
    let mut domains = if gap { base_domain_metadata } else { vec![] };
    domains.extend(domain_metadata);
    if gap && let Some(properties) = &catalog.properties {
        for (domain, keys) in [
            (
                "delta.clustering",
                &["clusteringColumns", "delta.clusteringColumns"][..],
            ),
            (
                "delta.rowTracking",
                &["delta.rowTracking.rowIdHighWaterMark"][..],
            ),
        ] {
            if keys.iter().any(|key| properties.contains_key(*key))
                && !domains.iter().any(|d| d.domain == domain)
            {
                domains.push(DeltaDomainMetadataInfo {
                    domain: domain.to_string(),
                    removed: true,
                    ..Default::default()
                });
            }
        }
    }
    delta_domain_metadata_updates(&domains, &mut updates)?;
    if updates.is_empty() {
        return Ok(None);
    }
    updates.push(delta_gen::DeltaTableUpdate::UpdateMetadataSnapshotVersion {
        last_commit_version: version,
        last_commit_timestamp_ms: timestamp,
    });
    Ok(Some(delta_gen::DeltaUpdateTableRequest {
        requirements: vec![delta_gen::DeltaTableRequirement::AssertTableUuid { uuid: table_id }],
        updates,
    }))
}

/// Returns `true` when an error from `POST /delta/v1/.../tables/{table}` indicates that the
/// Unity Catalog server does not support external Delta table metadata updates over
/// `/delta/v1` (for example, managed-only `/delta/v1` servers that reject external tables or
/// require `add-commit` / `set-latest-backfilled-version`, or servers returning `405`/`501`).
fn is_external_delta_sync_unsupported(
    status: Option<reqwest::StatusCode>,
    error_type: Option<&str>,
    message: &str,
) -> bool {
    match status {
        Some(reqwest::StatusCode::METHOD_NOT_ALLOWED | reqwest::StatusCode::NOT_IMPLEMENTED) => {
            true
        }
        Some(reqwest::StatusCode::BAD_REQUEST) => {
            // A table replaced with a non-Delta table also produces
            // UnsupportedTableFormatException. Only cache explicit capability errors.
            let lower = message.to_ascii_lowercase();
            let managed_only = error_type.is_some_and(|t| {
                t.eq_ignore_ascii_case("UnsupportedTableFormatException")
                    || t.eq_ignore_ascii_case("NotImplementedException")
            }) && (lower.contains("only managed delta tables")
                || lower.contains("external table updates are not implemented"));
            let requires_managed_commit_action = error_type
                .is_some_and(|t| t.eq_ignore_ascii_case("InvalidParameterValueException"))
                && lower.contains("add-commit")
                && lower.contains("set-latest-backfilled-version")
                && lower.contains("required");
            let unknown_snapshot_version_action = error_type
                .is_some_and(|t| t.eq_ignore_ascii_case("BadRequestException"))
                && lower.contains("could not resolve type id")
                && lower.contains("update-metadata-snapshot-version");
            managed_only || requires_managed_commit_action || unknown_snapshot_version_action
        }
        Some(reqwest::StatusCode::FORBIDDEN) => {
            let lower = message.to_ascii_lowercase();
            lower.contains("can only be changed from a cluster or warehouse")
        }
        _ => false,
    }
}

/// Compare managed changes to the base log and external changes to the catalog snapshot.
fn delta_metadata_updates(
    base: &DeltaMetadataInfo,
    metadata: &DeltaMetadataInfo,
    catalog: Option<&delta_gen::DeltaLoadTableMetadata>,
    prior_properties: Option<&BTreeMap<String, String>>,
    updates: &mut Vec<delta_gen::DeltaTableUpdate>,
) -> CatalogResult<()> {
    let new_schema = DeltaStructSchema::parse(&metadata.schema_string)?;
    let schema_changed = match catalog.and_then(|c| c.columns.as_ref()) {
        Some(columns) => columns["fields"] != new_schema.to_delta_wire_json()["fields"],
        None => DeltaStructSchema::parse(&base.schema_string)? != new_schema,
    };
    if schema_changed {
        updates.push(delta_gen::DeltaTableUpdate::SetColumns {
            columns: Box::new(new_schema.to_delta_wire_json()),
        });
    }
    let partitions = catalog
        .and_then(|c| c.partition_columns.as_ref())
        .unwrap_or(&base.partition_columns);
    if partitions != &metadata.partition_columns {
        updates.push(delta_gen::DeltaTableUpdate::SetPartitionColumns {
            partition_columns: metadata.partition_columns.clone(),
        });
    }
    // Some v1 servers omit the table comment from loadTable.
    if base.description != metadata.description
        || catalog.is_some_and(|c| {
            c.comment.as_deref().unwrap_or_default()
                != metadata.description.as_deref().unwrap_or_default()
        })
    {
        updates.push(delta_gen::DeltaTableUpdate::SetTableComment {
            comment: metadata.description.clone().unwrap_or_default(),
        });
    }
    // The properties that the catalog derives are not table properties.
    let properties = |metadata: &DeltaMetadataInfo| {
        metadata
            .configuration
            .iter()
            .filter(|(key, _)| !is_delta_derived_property(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<HashMap<_, _>>()
    };
    let base_properties = if let Some(stored) = catalog.and_then(|c| c.properties.as_ref()) {
        stored
            .iter()
            .filter_map(|(key, value)| {
                let value = value.as_str()?;
                // A missing key can be catalog-only, regardless of its name.
                // For an earlier UNSET, require evidence of the same key and
                // value in Delta before removing it from the catalog.
                let catalog_only = !base.configuration.contains_key(key)
                    && prior_properties
                        .and_then(|previous| previous.get(key))
                        .map(String::as_str)
                        != Some(value);
                if is_delta_derived_property(key) || catalog_only {
                    return None;
                }
                Some((key.clone(), value.to_string()))
            })
            .collect()
    } else {
        properties(base)
    };
    let mut new_properties = properties(metadata);
    let mut removals = base_properties
        .keys()
        .filter(|key| !new_properties.contains_key(*key))
        .cloned()
        .collect::<Vec<_>>();
    removals.sort();
    new_properties.retain(|key, value| base_properties.get(key) != Some(value));
    if !new_properties.is_empty() {
        updates.push(delta_gen::DeltaTableUpdate::SetProperties {
            updates: new_properties,
        });
    }
    if !removals.is_empty() {
        updates.push(delta_gen::DeltaTableUpdate::RemoveProperties { removals });
    }
    Ok(())
}

enum DomainUpdate<T> {
    Unchanged,
    Set(T),
    Removed,
}

fn domain_configuration<T: serde::de::DeserializeOwned>(
    action: &DeltaDomainMetadataInfo,
) -> CatalogResult<T> {
    serde_json::from_str(&action.configuration).map_err(|e| {
        CatalogError::InvalidArgument(format!(
            "Invalid Delta commit payload: configuration of domain {}: {e}",
            action.domain
        ))
    })
}

/// Parses `delta.rowTracking` domain metadata, accepting both JSON integers and integer strings
/// to match Delta snapshot parsing.
fn row_tracking_domain_configuration(
    action: &DeltaDomainMetadataInfo,
) -> CatalogResult<delta_gen::DeltaRowTrackingDomainMetadata> {
    let invalid = |reason: &str| {
        CatalogError::InvalidArgument(format!(
            "Invalid Delta commit payload: configuration of domain {}: {reason}",
            action.domain
        ))
    };
    let value: serde_json::Value =
        serde_json::from_str(&action.configuration).map_err(|e| invalid(&e.to_string()))?;
    let high_water_mark = value
        .as_object()
        .and_then(|object| object.get("rowIdHighWaterMark"))
        .ok_or_else(|| invalid("missing rowIdHighWaterMark"))?;
    let row_id_high_water_mark = match high_water_mark {
        serde_json::Value::Number(number) => number
            .as_i64()
            .ok_or_else(|| invalid("rowIdHighWaterMark must be representable as i64"))?,
        serde_json::Value::String(string) => string
            .parse::<i64>()
            .map_err(|_| invalid("rowIdHighWaterMark must be an integer string"))?,
        _ => {
            return Err(invalid(
                "rowIdHighWaterMark must be a JSON number or string",
            ));
        }
    };
    Ok(delta_gen::DeltaRowTrackingDomainMetadata {
        row_id_high_water_mark,
    })
}

/// Adds the updates of the Delta REST API for the domain metadata actions of a Delta commit.
/// The catalog keeps the row tracking and clustering domains only.
fn delta_domain_metadata_updates(
    domain_metadata: &[DeltaDomainMetadataInfo],
    updates: &mut Vec<delta_gen::DeltaTableUpdate>,
) -> CatalogResult<()> {
    let mut row_tracking = DomainUpdate::Unchanged;
    let mut clustering = DomainUpdate::Unchanged;
    for action in domain_metadata {
        let domain = &action.domain;
        if action.removed {
            // The catalog keeps only these domains and refuses the removal of any other.
            match domain.as_str() {
                "delta.rowTracking" => row_tracking = DomainUpdate::Removed,
                "delta.clustering" => clustering = DomainUpdate::Removed,
                _ => {}
            }
        } else if domain == "delta.rowTracking" {
            row_tracking = DomainUpdate::Set(row_tracking_domain_configuration(action)?);
        } else if domain == "delta.clustering" {
            clustering = DomainUpdate::Set(domain_configuration(action)?);
        } else {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog Delta commit that sets the metadata domain {domain}"
            )));
        }
    }

    let mut removals = Vec::new();
    let set_row_tracking = match row_tracking {
        DomainUpdate::Unchanged => None,
        DomainUpdate::Set(value) => Some(Box::new(value)),
        DomainUpdate::Removed => {
            removals.push("delta.rowTracking".to_string());
            None
        }
    };
    let set_clustering = match clustering {
        DomainUpdate::Unchanged => None,
        DomainUpdate::Set(value) => Some(Box::new(value)),
        DomainUpdate::Removed => {
            removals.push("delta.clustering".to_string());
            None
        }
    };
    if set_row_tracking.is_some() || set_clustering.is_some() {
        updates.push(delta_gen::DeltaTableUpdate::SetDomainMetadata {
            updates: Box::new(delta_gen::DeltaDomainMetadataUpdates {
                delta_clustering: set_clustering,
                delta_row_tracking: set_row_tracking,
            }),
        });
    }
    if !removals.is_empty() {
        updates.push(delta_gen::DeltaTableUpdate::RemoveDomainMetadata { domains: removals });
    }
    Ok(())
}

/// Compares two snapshot definitions for DDL-visible equivalence, ignoring
/// high-water-mark-only changes in active `delta.rowTracking` domain metadata
/// while retaining checks for domain presence and removal.
fn same_published_definition(published: &DeltaCommitActions, current: &DeltaCommitActions) -> bool {
    published.metadata == current.metadata
        && published.base_metadata == current.base_metadata
        && published.protocol == current.protocol
        && published.base_protocol == current.base_protocol
        && published.domain_metadata == current.domain_metadata
        && same_base_domain_metadata(
            &published.base_domain_metadata,
            &current.base_domain_metadata,
        )
}

fn same_base_domain_metadata(
    left: &[DeltaDomainMetadataInfo],
    right: &[DeltaDomainMetadataInfo],
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut left_sorted: Vec<_> = left.iter().collect();
    let mut right_sorted: Vec<_> = right.iter().collect();
    left_sorted.sort_by(|a, b| a.domain.cmp(&b.domain));
    right_sorted.sort_by(|a, b| a.domain.cmp(&b.domain));
    left_sorted.into_iter().zip(right_sorted).all(|(a, b)| {
        if a.domain != b.domain {
            return false;
        }
        if a.domain == "delta.rowTracking" {
            same_row_tracking_domain(a, b)
        } else {
            a == b
        }
    })
}

fn same_row_tracking_domain(
    left: &DeltaDomainMetadataInfo,
    right: &DeltaDomainMetadataInfo,
) -> bool {
    if left.removed != right.removed {
        return false;
    }
    if left.removed {
        return true;
    }
    if row_tracking_domain_configuration(left).is_err()
        || row_tracking_domain_configuration(right).is_err()
    {
        return left.configuration == right.configuration;
    }
    let (Ok(mut left_json), Ok(mut right_json)) = (
        serde_json::from_str::<serde_json::Value>(&left.configuration),
        serde_json::from_str::<serde_json::Value>(&right.configuration),
    ) else {
        return left.configuration == right.configuration;
    };
    if let Some(obj) = left_json.as_object_mut() {
        obj.remove("rowIdHighWaterMark");
    }
    if let Some(obj) = right_json.as_object_mut() {
        obj.remove("rowIdHighWaterMark");
    }
    left_json == right_json
}

/// Whether the catalog derives the table property from the protocol, the domain metadata,
/// or the commits of the Delta table, so that it is never set or removed by a commit.
/// The server refuses a commit that sets or removes one of these properties.
pub(super) fn is_delta_derived_property(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    key.starts_with("delta.feature.")
        || matches!(
            key.as_str(),
            "delta.minreaderversion"
                | "delta.minwriterversion"
                | "clusteringcolumns"
                | "delta.clusteringcolumns"
                | "delta.rowtracking.rowidhighwatermark"
                | "delta.lastupdateversion"
                | "delta.lastcommittimestamp"
        )
}
