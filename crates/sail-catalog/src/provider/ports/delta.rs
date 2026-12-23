// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::catalog::delta::DeltaCatalogCommit;

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    DeltaCommitOutcome, DeltaInPlaceReplacePlan, DeltaInPlaceReplaceRequest,
    DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse, RegisterStagedDeltaTableRequest,
};
use crate::provider::Namespace;

/// Port for catalog-managed Delta coordinated / ratified commits (e.g. Unity Catalog
/// Managed Delta).
#[async_trait::async_trait]
pub trait DeltaRatifiedPort: Send + Sync {
    /// Registers a catalog-staged Delta table after version 0 has been committed at
    /// its staging location.
    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let _ = (database, table, request);
        Err(CatalogError::NotSupported(
            "staged Delta table registration".to_string(),
        ))
    }

    /// Validates and prepares an in-place Delta table replacement that keeps the
    /// existing catalog entry and storage location.
    async fn prepare_delta_in_place_replace(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let _ = (database, table, request);
        Ok(None)
    }

    /// Commits a staged commit of a catalog-managed Delta table to the catalog.
    async fn commit_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let _ = (database, table, commit);
        Err(CatalogError::UnsupportedCapability(
            "Delta table commits".to_string(),
        ))
    }

    /// Fetches ratified commits of a catalog-managed Delta table.
    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "Delta ratified commits".to_string(),
        ))
    }
}
