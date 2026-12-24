// SPDX-License-Identifier: Apache-2.0

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, LakehouseCommitOutcome, LakehouseCommitRequest,
    LakehouseScanPlanningRequest, LakehouseScanPlanningResponse, StagedTableReplacement,
    TableAccessSession,
};
use crate::provider::{Namespace, RegisteredIcebergSnapshot, StageTableOptions};

/// Port for format-native Iceberg REST catalog protocol operations (Polaris,
/// Lakekeeper, Tabular, etc.).
#[async_trait::async_trait]
pub trait IcebergRestPort: Send + Sync {
    /// Whether the server supports `stage-create` for catalog-managed Iceberg creation.
    fn supports_staged_create(&self) -> bool {
        true
    }

    /// Whether the server supports REST server-side scan planning.
    fn supports_server_side_scan_planning(&self) -> bool {
        false
    }

    /// Registers an existing Iceberg metadata file on the catalog server.
    async fn register_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let _ = (database, table, metadata_file);
        Err(CatalogError::UnsupportedCapability(
            "server-side Iceberg table registration".into(),
        ))
    }

    /// Stages a table creation or replacement via the Iceberg REST protocol.
    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let _ = (database, table, options);
        Ok(None)
    }

    /// Begins an operation-scoped table access session (access delegation, scan mode,
    /// temporary credentials).
    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "table access sessions".to_string(),
        ))
    }

    /// Plans a lakehouse scan server-side.
    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "lakehouse scan planning".to_string(),
        ))
    }

    /// Commits structured `requirements + updates` to the Iceberg REST server.
    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "lakehouse table commits".to_string(),
        ))
    }
}
