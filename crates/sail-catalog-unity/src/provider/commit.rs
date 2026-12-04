// SPDX-License-Identifier: Apache-2.0

//! Delta ratified commit ratification, ratified commit discovery, and Delta REST API
//! update/metadata/domain-metadata translation.

use std::collections::HashMap;

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaCommitOutcome, DeltaRatifiedCommit, DeltaRatifiedCommitRequest,
    DeltaRatifiedCommitResponse, resolve_lakehouse_table_status,
};
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCommitActions, DeltaDomainMetadataInfo, DeltaMetadataInfo,
};

use super::delta_api::{
    DeltaCommitApi, delta_error_type, delta_protocol, delta_schema, delta_schema_to_wire_type,
    load_table_or_probed, parse_retry_after,
};
use super::{UnityCatalogProvider, ensure_table_access, legacy_error_code, request_error};
use crate::legacy_commit::legacy_commit_metadata;
use crate::{delta_gen, r#gen};

impl UnityCatalogProvider {
    pub(super) async fn commit_delta_table_impl(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let delta_client = self.get_delta_client().await?;
        let (status, error, retry_after_secs, unpublished_commit_limit, request_failed) = match self
            .get_delta_commit_api(&delta_client, &catalog_name, &schema_name, table)
            .await?
        {
            DeltaCommitApi::V1 => {
                let request = delta_update_table_request(commit)?;
                match delta_client
                    .update_table(catalog_name, schema_name, table.to_string(), request)
                    .await
                {
                    Ok(_) => return Ok(DeltaCommitOutcome::Committed),
                    Err(e) => {
                        let headers = match &e {
                            delta_gen::ApiError::Response(response) => Some(&response.headers),
                            delta_gen::ApiError::Unknown(response) => Some(&response.headers),
                            delta_gen::ApiError::Sign(_) | delta_gen::ApiError::Request(_) => None,
                        };
                        (
                            e.status(),
                            e.to_string(),
                            retry_after_header_seconds(headers),
                            delta_error_type(&e).as_deref() == Some("ResourceExhaustedException"),
                            matches!(e, delta_gen::ApiError::Request(_)),
                        )
                    }
                }
            }
            DeltaCommitApi::Preview => {
                let commit = legacy_delta_commit(commit)?;
                let client = self.get_client().await?;
                match client.commit(commit).await {
                    Ok(_) => return Ok(DeltaCommitOutcome::Committed),
                    Err(e) => {
                        let headers = match &e {
                            r#gen::ApiError::Response(response) => Some(&response.headers),
                            r#gen::ApiError::Unknown(response) => Some(&response.headers),
                            r#gen::ApiError::Sign(_) | r#gen::ApiError::Request(_) => None,
                        };
                        (
                            e.status(),
                            e.to_string(),
                            retry_after_header_seconds(headers),
                            legacy_error_code(&e).as_deref() == Some("RESOURCE_EXHAUSTED"),
                            matches!(e, r#gen::ApiError::Request(_)),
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
            Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => {
                let message = match retry_after_secs {
                    Some(secs) => {
                        format!(
                            "Unity Catalog Delta commit rate limited (Retry-After: {secs}): {error}"
                        )
                    }
                    None => format!("Unity Catalog Delta commit rate limited: {error}"),
                };
                Ok(DeltaCommitOutcome::Throttled(message))
            }
            // The server refuses the commit.
            Some(
                reqwest::StatusCode::BAD_REQUEST
                | reqwest::StatusCode::UNAUTHORIZED
                | reqwest::StatusCode::FORBIDDEN
                | reqwest::StatusCode::NOT_IMPLEMENTED,
            ) => Err(request_error(
                status,
                format!("Failed to commit Delta table to Unity Catalog: {error}"),
            )),
            // The server may have ratified the commit when it reports a server error or
            // another status that is not documented for the request (e.g. a gateway that
            // reports a timeout), and when the request fails without a response
            // (a timeout or a network error).
            Some(_) => Ok(DeltaCommitOutcome::Unknown(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
            None if request_failed => Ok(DeltaCommitOutcome::Unknown(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
            // The request was not sent.
            _ => Err(CatalogError::External(format!(
                "Failed to commit Delta table to Unity Catalog: {error}"
            ))),
        }
    }

    pub(super) async fn get_delta_ratified_commits_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let delta_client = self.get_delta_client().await?;
        let (api, probed_table) = self
            .get_delta_commit_api_with_probe(&delta_client, &catalog_name, &schema_name, table)
            .await?;
        // The table is the one that the catalog resolved, so it is not looked up again. A
        // table that the statement itself registered is resolved without its ID, and is
        // looked up.
        let identity = &request.context.table_identity;
        let (table_id, table_uri) = match (&identity.table_id, &identity.table_uri) {
            (Some(table_id), Some(table_uri)) => (table_id.clone(), table_uri.clone()),
            _ => {
                let status = self.get_table(database, table).await?;
                ensure_table_access(&status)?;
                let identity = resolve_lakehouse_table_status(
                    self.get_name(),
                    request.context.catalog_table.clone(),
                    &status,
                    request.context.operation,
                    &self.lakehouse_capabilities(),
                )
                .execution
                .table_identity;
                match (identity.table_id, identity.table_uri) {
                    (Some(table_id), Some(table_uri)) => (table_id, table_uri),
                    _ => {
                        return Err(CatalogError::InvalidArgument(format!(
                            "Unity Catalog Delta table `{table}` has no table ID or no location"
                        )));
                    }
                }
            }
        };
        let (table_id, table_uri) = (&table_id, &table_uri);
        let (status, error) = match api {
            DeltaCommitApi::V1 => {
                let result = load_table_or_probed(
                    &delta_client,
                    probed_table,
                    &catalog_name,
                    &schema_name,
                    table,
                )
                .await;
                match result {
                    Ok(response) => {
                        let mut commits =
                            delta_ratified_commits_from_load_table(response, table, table_id)?;
                        // The server returns every ratified commit that is not reported
                        // as published, without version filtering.
                        commits.commits.retain(|commit| {
                            commit.version >= request.start_version
                                && request.end_version.is_none_or(|end| commit.version <= end)
                        });
                        return Ok(commits);
                    }
                    Err(e) => (e.status(), e.to_string()),
                }
            }
            DeltaCommitApi::Preview => {
                let legacy_request = r#gen::DeltaGetCommits {
                    end_version: request.end_version,
                    start_version: request.start_version,
                    table_id: table_id.clone(),
                    table_uri: table_uri.clone(),
                };
                let client = self.get_client().await?;
                match client.get_commits(legacy_request).await {
                    Ok(response) => {
                        let response = response.inner;
                        return Ok(DeltaRatifiedCommitResponse {
                            latest_table_version: response.latest_table_version,
                            commits: response
                                .commits
                                .into_iter()
                                .map(|commit| DeltaRatifiedCommit {
                                    version: commit.version,
                                    timestamp: commit.timestamp,
                                    file_name: commit.file_name,
                                    file_size: commit.file_size,
                                    file_modification_timestamp: commit.file_modification_timestamp,
                                })
                                .collect(),
                        });
                    }
                    Err(e) => (e.status(), e.to_string()),
                }
            }
        };
        match status {
            Some(reqwest::StatusCode::NOT_FOUND) => Err(CatalogError::NotFound(
                CatalogObject::Table,
                quote_names_if_needed(&[&catalog_name, &schema_name, table]),
            )),
            status => Err(request_error(
                status,
                format!("Failed to get Delta commits from Unity Catalog: {error}"),
            )),
        }
    }
}

/// Extracts an HTTP `Retry-After` header (delta-seconds or HTTP-date) as whole seconds.
fn retry_after_header_seconds(headers: Option<&reqwest::header::HeaderMap>) -> Option<u64> {
    let value = headers?
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(seconds);
    }
    let duration = parse_retry_after(value)?;
    Some(
        duration
            .as_secs()
            .saturating_add(u64::from(duration.subsec_nanos() > 0)),
    )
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

/// Converts a Delta commit to a commit of the legacy Delta commit API, with the table
/// metadata of the metadata action of the commit.
fn legacy_delta_commit(commit: DeltaCatalogCommit) -> CatalogResult<r#gen::DeltaCommit> {
    let DeltaCatalogCommit {
        table_id,
        table_uri,
        commit_info,
        latest_backfilled_version,
        delta_log,
    } = commit;
    let mut commit = serde_json::json!({
        "table_id": table_id,
        "table_uri": table_uri,
        "commit_info": commit_info,
    });
    if let Some(latest_backfilled_version) = latest_backfilled_version {
        commit["latest_backfilled_version"] = serde_json::json!(latest_backfilled_version);
    }
    if let Some(metadata) = &delta_log.metadata {
        commit["metadata"] = legacy_commit_metadata(metadata).map_err(|error| {
            CatalogError::NotSupported(format!("Unity Catalog Delta commit metadata: {error}"))
        })?;
    }
    serde_json::from_value(commit)
        .map_err(|e| CatalogError::InvalidArgument(format!("Invalid Delta commit payload: {e}")))
}

/// Converts a Delta commit to an update table request of the Delta REST API.
/// The changes of the commit to the metadata and the protocol of the table are sent with
/// the commit, so that the table in the catalog stays consistent with the Delta log.
pub(super) fn delta_update_table_request(
    commit: DeltaCatalogCommit,
) -> CatalogResult<delta_gen::DeltaUpdateTableRequest> {
    let DeltaCatalogCommit {
        table_id,
        table_uri: _,
        commit_info,
        latest_backfilled_version,
        delta_log,
    } = commit;
    let mut updates = vec![delta_gen::DeltaTableUpdate::AddCommit {
        commit: Box::new(delta_gen::DeltaCommit {
            version: commit_info.version,
            timestamp: commit_info.timestamp,
            file_name: commit_info.file_name,
            file_size: commit_info.file_size,
            file_modification_timestamp: commit_info.file_modification_timestamp,
        }),
        uniform: None,
    }];
    if let Some(latest_published_version) = latest_backfilled_version {
        updates.push(delta_gen::DeltaTableUpdate::SetLatestBackfilledVersion {
            latest_published_version,
        });
    }
    let DeltaCommitActions {
        metadata,
        base_metadata,
        protocol,
        base_protocol,
        domain_metadata,
    } = delta_log;
    match (metadata, base_metadata) {
        (Some(metadata), Some(base)) if metadata == base => {}
        (Some(metadata), Some(base)) => delta_metadata_updates(&base, &metadata, &mut updates)?,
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
    Ok(delta_gen::DeltaUpdateTableRequest {
        requirements: vec![delta_gen::DeltaTableRequirement::AssertTableUuid { uuid: table_id }],
        updates,
    })
}

/// Adds the updates of the Delta REST API for the differences between two metadata actions
/// of the Delta log.
pub(super) fn delta_metadata_updates(
    base: &DeltaMetadataInfo,
    metadata: &DeltaMetadataInfo,
    updates: &mut Vec<delta_gen::DeltaTableUpdate>,
) -> CatalogResult<()> {
    let invalid =
        |e: String| CatalogError::InvalidArgument(format!("Invalid Delta commit payload: {e}"));
    let new_schema = delta_schema(metadata).map_err(invalid)?;
    if delta_schema(base).map_err(invalid)? != new_schema {
        updates.push(delta_gen::DeltaTableUpdate::SetColumns {
            columns: Box::new(delta_schema_to_wire_type(&new_schema).map_err(invalid)?),
        });
    }
    if base.partition_columns != metadata.partition_columns {
        updates.push(delta_gen::DeltaTableUpdate::SetPartitionColumns {
            partition_columns: metadata.partition_columns.clone(),
        });
    }
    if base.description != metadata.description {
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
    let base_properties = properties(base);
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

/// Adds the updates of the Delta REST API for the domain metadata actions of a Delta commit.
/// The catalog keeps the row tracking and clustering domains only.
fn delta_domain_metadata_updates(
    domain_metadata: &[DeltaDomainMetadataInfo],
    updates: &mut Vec<delta_gen::DeltaTableUpdate>,
) -> CatalogResult<()> {
    let mut row_tracking = None;
    let mut clustering = None;
    let mut removals = vec![];
    let invalid = |domain: &str, e: serde_json::Error| {
        CatalogError::InvalidArgument(format!(
            "Invalid Delta commit payload: configuration of domain {domain}: {e}"
        ))
    };
    for DeltaDomainMetadataInfo {
        domain,
        configuration,
        removed,
    } in domain_metadata
    {
        if *removed {
            // The catalog keeps only these domains and refuses the removal of any other.
            if matches!(domain.as_str(), "delta.rowTracking" | "delta.clustering") {
                removals.push(domain.clone());
            }
        } else if domain == "delta.rowTracking" {
            row_tracking = Some(
                serde_json::from_str::<delta_gen::DeltaRowTrackingDomainMetadata>(configuration)
                    .map_err(|e| invalid(domain, e))?,
            );
        } else if domain == "delta.clustering" {
            clustering = Some(
                serde_json::from_str::<delta_gen::DeltaClusteringDomainMetadata>(configuration)
                    .map_err(|e| invalid(domain, e))?,
            );
        } else {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog Delta commit that sets the metadata domain {domain}"
            )));
        }
    }
    if row_tracking.is_some() || clustering.is_some() {
        updates.push(delta_gen::DeltaTableUpdate::SetDomainMetadata {
            updates: Box::new(delta_gen::DeltaDomainMetadataUpdates {
                delta_clustering: clustering.map(Box::new),
                delta_row_tracking: row_tracking.map(Box::new),
            }),
        });
    }
    if !removals.is_empty() {
        updates.push(delta_gen::DeltaTableUpdate::RemoveDomainMetadata { domains: removals });
    }
    Ok(())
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
