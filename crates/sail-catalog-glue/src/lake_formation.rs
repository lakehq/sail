// SPDX-License-Identifier: Apache-2.0

use std::time::SystemTime;

use aws_sdk_lakeformation::Client;
use aws_sdk_lakeformation::operation::get_temporary_glue_table_credentials::GetTemporaryGlueTableCredentialsOutput;
use aws_sdk_lakeformation::primitives::DateTime;
use aws_sdk_lakeformation::types::Permission;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::{TableStorageCredentialsRequest, TableStorageCredentialsUpdate};
use sail_common_datafusion::catalog::{
    StorageAccess, StorageCredential, StorageLocationPrefix, TableStatus, TableStorageCredentials,
};

/// Only set on registered tables. Keep this separate from user-defined table properties.
pub(super) const CATALOG_ID: &str = "lake_formation_catalog_id";

fn s3_location(location: &str) -> Option<StorageLocationPrefix> {
    StorageLocationPrefix::parse_credential_prefix(location)
        .ok()
        .filter(|prefix| prefix.scheme() == "s3")
}

pub(super) fn credential_update(
    status: &TableStatus,
    catalog_id: &str,
    region: &str,
) -> TableStorageCredentialsUpdate {
    if status.kind.location().and_then(s3_location).is_none() {
        return TableStorageCredentialsUpdate::NoneIssued;
    }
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
    let database = status.database.join(".");
    let table = &status.name;
    TableStorageCredentialsUpdate::FetchById(format!(
        "arn:{partition}:glue:{region}:{catalog_id}:table/{database}/{table}"
    ))
}

pub(super) async fn fetch(
    client: &Client,
    request: TableStorageCredentialsRequest,
) -> CatalogResult<Option<TableStorageCredentials>> {
    let (Some(arn), Some(location)) = (request.table_id, s3_location(&request.location)) else {
        return Ok(None);
    };
    // Sail supports full table access only. Do not advertise support for filters.
    let permission = match request.access {
        StorageAccess::Read => Permission::Select,
        StorageAccess::ReadWrite => Permission::All,
    };
    let output = client
        .get_temporary_glue_table_credentials()
        .table_arn(arn)
        .permissions(permission)
        .send()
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
            .filter_map(|p| s3_location(p))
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
