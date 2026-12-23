// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::catalog::TableStatus;

use crate::error::CatalogResult;
use crate::lakehouse::{
    LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    ResolveLakehouseTableRequest,
};
use crate::provider::{CreateTableMetadataRequirement, CreateTableOptions, Namespace};

/// Optional lakehouse table resolution & create-planning hooks for providers that
/// attach extra catalog state (single-roundtrip `get_lakehouse_table`, Lake Formation
/// registration refresh, Unity Delta staging, or option validation).
#[async_trait::async_trait]
pub trait LakehouseResolverPort: Send + Sync {
    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        let _ = options;
        Ok(CreateTableMetadataRequirement::None)
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<Option<(TableStatus, LakehouseResolvedTable)>> {
        let _ = (database, table, request);
        Ok(None)
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<Option<LakehouseResolvedTable>> {
        let _ = (database, table, status, request);
        Ok(None)
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<Option<LakehouseCreatePlan>> {
        let _ = (database, table, request);
        Ok(None)
    }
}
