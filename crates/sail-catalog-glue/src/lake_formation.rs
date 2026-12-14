// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use aws_sdk_glue::types::{DatabaseIdentifier, Table};
use aws_sdk_lakeformation::Client;
use aws_sdk_lakeformation::config::{Builder, Region};
use aws_sdk_lakeformation::operation::get_temporary_glue_table_credentials::GetTemporaryGlueTableCredentialsOutput;
use aws_sdk_lakeformation::primitives::DateTime;
use aws_sdk_lakeformation::types::Permission;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::hive_format::file_source_location;
use sail_catalog::lakehouse::TableStorageCredentialsRequest;
use sail_catalog::storage_credentials::storage_route_matches_prefix;
use sail_common::telemetry::SENSITIVE_CREDENTIAL_REQUEST;
use sail_common_datafusion::catalog::{
    LakehouseFormat, StorageAccess, StorageCredential, StorageLocationPrefix,
    TableStorageCredentials, canonical_storage_scheme,
};
use tracing::dispatcher::Dispatch;
use tracing::instrument::WithSubscriber;
use tracing::level_filters::LevelFilter;

/// Only set on registered tables. Keep this separate from user-defined table properties.
pub(super) const TABLE_ARN: &str = "lake_formation_table_arn";
pub(super) const RESOLUTION: &str = "lake_formation_resolution";
pub(super) const REGISTRATION_UNKNOWN: &str = "lake_formation_registration_unknown";

// Catalog metadata can be shared across provider instances by the table cache.
pub(super) fn next_resolution() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

// Identify the scheme independently of path validation. An invalid S3 path must
// still trigger an authoritative registration lookup when hydrating a listing.
pub(super) fn is_s3_location(location: &str) -> bool {
    location.split_once(':').is_some_and(|(scheme, _)| {
        // URL parsing discards leading C0 controls and embedded tabs and newlines.
        // Only normalize for detection. Validate the original value below.
        let scheme = scheme.trim_start_matches(|c: char| c <= ' ' || c.is_whitespace());
        canonical_storage_scheme(&scheme.replace(['\t', '\r', '\n'], "")) == "s3"
    })
}

// Glue and Lake Formation return S3 keys with literal percent signs. Iceberg
// preserves these in its URLs. Hive URLs are already escaped by table_to_status.
fn raw_s3_location(location: &str) -> Option<StorageLocationPrefix> {
    s3_location(&file_source_location(location.to_string()))
}

fn s3_location(location: &str) -> Option<StorageLocationPrefix> {
    if location.trim() != location {
        return None;
    }
    StorageLocationPrefix::parse_credential_prefix(location)
        .ok()
        .filter(|prefix| prefix.scheme() == "s3")
}

/// Glue follows resource links. Use the returned target identity for Lake Formation
/// while keeping the local namespace and name for session routing.
pub(super) fn table_arn(
    table: &Table,
    target_database: Option<&DatabaseIdentifier>,
    database: &str,
    catalog_id: Option<&str>,
    region: Option<&str>,
) -> CatalogResult<String> {
    let target = table.target_table();
    let region = target
        .and_then(|t| t.region())
        .or_else(|| target_database.and_then(|d| d.region()))
        .or(region)
        .ok_or_else(|| {
            CatalogError::InvalidArgument("Lake Formation requires an AWS region".into())
        })?;
    let catalog_id = target
        .and_then(|t| t.catalog_id())
        .or_else(|| target_database.and_then(|d| d.catalog_id()))
        .or(table.catalog_id())
        .or(catalog_id)
        .ok_or_else(|| {
            CatalogError::RemoteProtocol(
                "Glue returned no catalog ID for a Lake Formation table".into(),
            )
        })?;
    let database = target
        .and_then(|t| t.database_name())
        .or_else(|| target_database.and_then(|d| d.database_name()))
        .or(table.database_name())
        .unwrap_or(database);
    let name = target
        .and_then(|t| t.name())
        .unwrap_or_else(|| table.name());
    let partition = match region {
        r if r.starts_with("cn-") => "aws-cn",
        r if r.starts_with("us-gov-") => "aws-us-gov",
        r if r.starts_with("us-iso-") => "aws-iso",
        r if r.starts_with("us-isob-") => "aws-iso-b",
        r if r.starts_with("eu-isoe-") => "aws-iso-e",
        r if r.starts_with("us-isof-") => "aws-iso-f",
        r if r.starts_with("eusc-") => "aws-eusc",
        _ => "aws",
    };
    // Child catalogs qualify the account ID with a colon in Glue API calls,
    // but their path is part of the resource in the table ARN.
    let (account, path) = match catalog_id.split_once(':') {
        Some((account, path)) => (account, format!("{path}/")),
        None => (catalog_id, String::new()),
    };
    Ok(format!(
        "arn:{partition}:glue:{region}:{account}:table/{path}{database}/{name}"
    ))
}

// URL parsing can collapse encoded dots or truncate an Iceberg key at '?' or '#'.
// Check before cache lookup and when fetching credentials for a storage request.
pub(super) fn validated_location(
    location: &str,
    format: &LakehouseFormat,
) -> CatalogResult<Option<StorageLocationPrefix>> {
    if !is_s3_location(location) {
        return Ok(None);
    }
    let prefix = match format {
        LakehouseFormat::Iceberg => raw_s3_location(location),
        _ => s3_location(location),
    }
    .ok_or_else(|| CatalogError::RemoteProtocol("Invalid registered Glue S3 location".into()))?;
    if !storage_route_matches_prefix(location, format, &prefix) {
        return Err(CatalogError::RemoteProtocol(
            "Glue table location does not match the storage route".into(),
        ));
    }
    Ok(Some(prefix))
}

pub(super) async fn fetch(
    client: &Client,
    request: TableStorageCredentialsRequest,
) -> CatalogResult<Option<TableStorageCredentials>> {
    let (Some(arn), Some(location)) = (
        request.table_id,
        validated_location(&request.location, &request.format)?,
    ) else {
        return Ok(None);
    };
    // Sail supports full table access only. Do not advertise support for filters.
    let permission = match request.access {
        StorageAccess::Read => Permission::Select,
        StorageAccess::ReadWrite => Permission::All,
    };
    // A resource link can refer to a table in a different region.
    let region = arn
        .split(':')
        .nth(3)
        .ok_or_else(|| CatalogError::InvalidArgument("Invalid Glue table ARN".into()))?;
    let config = Builder::new().region(Region::new(region.to_string()));
    let request_future = client
        .get_temporary_glue_table_credentials()
        .table_arn(arn)
        .permissions(permission)
        .customize()
        .config_override(config)
        .send();

    // Smithy traces both the response body and the unredacted deserialized output.
    // Suppress forwarding to the Sail logger and any active tracing subscriber.
    // Installing a dispatcher when none exists would disable tracing-to-log forwarding
    // for the entire process, including unrelated calls.
    let output = SENSITIVE_CREDENTIAL_REQUEST
        .scope((), async {
            if LevelFilter::current() == LevelFilter::OFF {
                request_future.await
            } else {
                request_future.with_subscriber(Dispatch::none()).await
            }
        })
        .await
        .map_err(|error| {
            // Never include a raw response or service-provided message in diagnostics.
            let error = error.into_service_error();
            if error.is_access_denied_exception() {
                CatalogError::Forbidden("Lake Formation denied table access".into())
            } else if error.is_permission_type_mismatch_exception() {
                CatalogError::NotSupported(
                    "Lake Formation requires fine-grained access controls".into(),
                )
            } else if error.is_entity_not_found_exception() || error.is_invalid_input_exception() {
                CatalogError::CredentialUnavailable(
                    "Lake Formation rejected the table credentials request".into(),
                )
            } else {
                CatalogError::External(
                    "Lake Formation GetTemporaryGlueTableCredentials failed".into(),
                )
            }
        })?;
    credentials(output, &location, request.access).map(Some)
}

fn credentials(
    output: GetTemporaryGlueTableCredentialsOutput,
    location: &StorageLocationPrefix,
    access: StorageAccess,
) -> CatalogResult<TableStorageCredentials> {
    if let Some(paths) = &output.vended_s3_path
        && !paths
            .iter()
            .filter_map(|p| raw_s3_location(p))
            .any(|p| p.covers(location))
    {
        return Err(CatalogError::RemoteProtocol(
            "Lake Formation credentials do not cover the table location".into(),
        ));
    }
    let invalid = || {
        CatalogError::RemoteProtocol(
            "Lake Formation returned incomplete or expired table credentials".into(),
        )
    };
    let required =
        |value: Option<String>| value.filter(|s| !s.trim().is_empty()).ok_or_else(invalid);
    let expiration = output
        .expiration
        .filter(|expiration| *expiration > DateTime::from(SystemTime::now()))
        .and_then(|expiration| expiration.to_millis().ok())
        .ok_or_else(invalid)?;
    Ok(TableStorageCredentials {
        credential: StorageCredential::S3 {
            access_key_id: required(output.access_key_id)?,
            secret_access_key: required(output.secret_access_key)?,
            session_token: Some(required(output.session_token)?),
            endpoint: None,
        },
        expires_at_ms: Some(expiration),
        access,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_registered_keys_are_distinct_from_non_s3_locations() {
        for format in [LakehouseFormat::Iceberg, LakehouseFormat::Delta] {
            for location in [
                "s3://bucket/tenant/../items",
                "s3a://bucket/items ",
                "s3n://bucket/a\\b",
                "S3://bucket/a//b",
                "\u{1}s3://bucket/items",
                "s\t3://bucket/items",
            ] {
                assert!(
                    matches!(
                        validated_location(location, &format),
                        Err(CatalogError::RemoteProtocol(_))
                    ),
                    "{location}"
                );
            }
            assert!(matches!(
                validated_location("file:///tmp/items", &format),
                Ok(None)
            ));
        }
    }

    #[test]
    fn iceberg_routes_must_preserve_literal_s3_keys() {
        for (key, matches) in [
            ("warehouse/tenant/%2e%2e/", false),
            ("warehouse/tenant/.%2E/", false),
            ("warehouse#v1", false),
            ("warehouse?version", false),
            ("warehouse/tenant%2F/", true),
        ] {
            let result =
                validated_location(&format!("s3://bucket/{key}"), &LakehouseFormat::Iceberg);
            assert_eq!(matches!(result, Ok(Some(_))), matches, "{key}");
        }
    }
}
