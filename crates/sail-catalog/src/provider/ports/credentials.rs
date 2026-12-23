// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::catalog::{TableStatus, TableStorageCredentials};

use crate::error::CatalogResult;
use crate::lakehouse::{TableStorageCredentialsRequest, TableStorageCredentialsUpdate};
use crate::provider::{CreateTableOptions, Namespace};

/// Port for catalogs that vend temporary storage credentials (AWS Glue Lake Formation,
/// Unity Catalog, Iceberg REST).
#[async_trait::async_trait]
pub trait CredentialVendorPort: Send + Sync {
    /// Whether vended storage credentials are enabled for this catalog instance.
    fn vended_credentials_enabled(&self) -> bool;

    /// Fetches temporary storage credentials issued by the catalog for a table.
    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>>;

    /// Optionally creates a table and returns any initial storage credentials vended
    /// inline by the create response. Returning `Ok(None)` delegates to
    /// `CatalogProvider::create_table` with `TableStorageCredentialsUpdate::NotLoaded`.
    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<Option<(TableStatus, TableStorageCredentialsUpdate)>> {
        let _ = (database, table, options);
        Ok(None)
    }
}
