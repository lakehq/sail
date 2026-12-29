// SPDX-License-Identifier: Apache-2.0

//! Hand-written wire types overriding selected OpenAPI schemas in [`crate::delta_gen`].
//!
//! These overrides keep the Delta REST API client tolerant of optional server fields,
//! bare-string primitive Delta types, secret redaction in `Debug`, and direct construction
//! of [`sail_common_datafusion::catalog::TableStatus`] from create/load responses.

use std::collections::HashMap;

use crate::delta_gen::{DeltaCommit, DeltaProtocol};

// The column data type is defined manually since primitive types are bare JSON strings
// (e.g. `"long"`) on the wire while complex types are JSON objects.
/// Column data type.
pub type DeltaDataType = serde_json::Value;

// The struct type is defined manually so that the field types and the field metadata
// are sent as they are written in the Delta log.
/// Struct type containing named fields.
pub type DeltaStructType = serde_json::Value;

// The catalog configuration response is defined manually with `#[serde(default)]`
// so servers omitting optional fields are accepted while non-JSON 2xx responses
// (such as proxy HTML pages) still fail deserialization.
#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(default)]
pub struct DeltaCatalogConfig {
    pub endpoints: Option<Vec<String>>,
    #[serde(rename = "protocol-version")]
    pub protocol_version: Option<String>,
}

// The response of creating a staging table is defined manually with only the fields
// used for creating the table, so that the other fields are not validated.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct DeltaStagingTableResponse {
    #[serde(rename = "table-id")]
    pub table_id: String,
    pub location: String,
    #[serde(rename = "required-protocol", default)]
    pub required_protocol: Option<DeltaProtocol>,
    #[serde(rename = "required-properties", default)]
    pub required_properties: Option<HashMap<String, Option<String>>>,
    /// The storage credentials for writing version 0 of the table.
    #[serde(rename = "storage-credentials", default)]
    pub storage_credentials: Option<Vec<DeltaStorageCredential>>,
}

// The response of loading a table is defined manually with only the fields used for
// commit discovery and table registration, so that the other fields are not validated.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct DeltaLoadTableResponse {
    pub metadata: DeltaLoadTableMetadata,
    #[serde(default)]
    pub commits: Option<Vec<DeltaCommit>>,
    #[serde(rename = "latest-table-version", default)]
    pub latest_table_version: Option<i64>,
    #[serde(rename = "allowed-maintenance-operations", default)]
    pub allowed_maintenance_operations: Option<Vec<String>>,
}

// The storage credentials are defined manually so that servers that issue no
// credentials for a location are accepted, and so that the secret values are not
// shown when the response is formatted.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct DeltaCredentialsResponse {
    #[serde(rename = "storage-credentials", default)]
    pub storage_credentials: Option<Vec<DeltaStorageCredential>>,
}

#[derive(Clone, serde::Deserialize)]
pub struct DeltaStorageCredential {
    #[serde(default)]
    pub prefix: Option<String>,
    /// The operation that the credential is issued for, such as `READ` or `READ_WRITE`.
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default)]
    pub config: Option<HashMap<String, serde_json::Value>>,
    #[serde(rename = "expiration-time-ms", default)]
    pub expiration_time_ms: Option<i64>,
}

impl std::fmt::Debug for DeltaStorageCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaStorageCredential")
            .field("prefix", &self.prefix)
            .field("operation", &self.operation)
            .field("expiration_time_ms", &self.expiration_time_ms)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
pub struct DeltaLoadTableMetadata {
    #[serde(rename = "table-uuid")]
    pub table_uuid: String,
    #[serde(default)]
    pub etag: Option<String>,
    #[serde(default)]
    pub columns: Option<DeltaStructType>,
    #[serde(rename = "last-commit-version", default)]
    pub last_commit_version: Option<i64>,
    #[serde(default)]
    pub location: Option<String>,
    #[serde(rename = "table-type", default)]
    pub table_type: Option<String>,
    #[serde(rename = "partition-columns", default)]
    pub partition_columns: Option<Vec<String>>,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(rename = "created-time", default)]
    pub created_time: Option<i64>,
    #[serde(rename = "updated-time", default)]
    pub updated_time: Option<i64>,
    /// The property values are not validated.
    #[serde(default)]
    pub properties: Option<HashMap<String, serde_json::Value>>,
}
