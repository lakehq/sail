// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};

use crate::error::CatalogResult;
use crate::lakehouse::LakehouseCommitRequest;
use crate::provider::Namespace;

/// Single table commit entry in a multi-table atomic catalog transaction.
#[derive(Debug, Clone, PartialEq)]
pub struct MultiTableCommitEntry {
    pub database: Namespace,
    pub table: String,
    pub request: LakehouseCommitRequest,
}

/// Request to atomically commit changes across multiple tables in one catalog transaction.
#[derive(Debug, Clone, PartialEq)]
pub struct MultiTableCommitRequest {
    pub commits: Vec<MultiTableCommitEntry>,
}

/// Outcome of a multi-table atomic catalog transaction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MultiTableCommitOutcome {
    Committed,
    RetryableConflict { message: String },
    StateUnknown { message: String },
    Rejected { message: String },
}

/// Port for catalogs supporting atomic multi-table transactions (e.g. Iceberg REST
/// `POST /v1/{prefix}/transactions/commit`, or future Unity / versioned catalogs).
#[async_trait::async_trait]
pub trait MultiTableCommitPort: Send + Sync {
    async fn commit_transaction(
        &self,
        request: MultiTableCommitRequest,
    ) -> CatalogResult<MultiTableCommitOutcome>;
}
