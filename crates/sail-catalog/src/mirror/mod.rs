// SPDX-License-Identifier: Apache-2.0

//! Metadata mirror port and coordinator for catalogs that mirror authoritative
//! storage-level table metadata (Memory, HMS, AWS Glue, Unity External).
//!
//! All metadata-mirror catalogs share the same five isomorphic distributed
//! state-machine concerns:
//! 1. Storage-truth projection & catalog-private property preservation ([`projection`])
//! 2. Managed table location occupancy guard ([`projection`])
//! 3. Optimistic CAS update, idempotent retry, and uncertain-write readback reconciliation ([`reconcile`])
//! 4. Storage-to-catalog drift reconciliation ([`reconcile`])
//! 5. Revision-checked safe rollback ([`reconcile`])

mod iceberg;
mod port;
mod projection;
mod reconcile;
#[cfg(test)]
mod tests;
mod types;

pub use port::MetadataMirrorPort;
pub use types::{
    AuthoritativeTableState, MetadataMirrorCapabilities, MirrorColumnFeatures,
    MirrorReadbackPolicy, MirrorRevision, MirrorSyncOutcome, MirrorTableCreate, MirrorTableEntry,
    MirrorTableUpdate, MirrorWriteResult, ProjectedProperties,
};

/// Shared state-machine coordinator for all metadata-mirror catalogs
/// (Memory, HMS, AWS Glue, Unity External).
pub struct MetadataMirrorCoordinator;
