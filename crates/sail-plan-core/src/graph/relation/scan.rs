// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::deferred::Deferred;
use crate::graph::id::{ExpressionId, SiteId, SnapshotId, SourceId, SymbolId};

/// Key-value read option captured on an unresolved scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceOption {
    pub key: SymbolId,
    pub value: SymbolId,
}

/// Unresolved source syntax preserved until asynchronous catalog or provider lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceSyntax {
    NamedTable {
        name: Vec<SymbolId>,
        options: Vec<SourceOption>,
    },
    DataSource {
        format: Option<SymbolId>,
        paths: Vec<SymbolId>,
        options: Vec<SourceOption>,
    },
}

/// Unresolved snapshot selector preserved until source resolution pins a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotSelector {
    Latest,
    Version(i64),
    TimestampMicroseconds(i64),
    BranchOrTag(SymbolId),
}

/// Single filter predicate pushed to a scan provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PushedFilter {
    pub expression: ExpressionId,
    pub exact: bool,
}

/// Resolved read decisions owned by an individual scan site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanRead {
    /// Selected column positions in `SourceDefinition.schema`. `None` reads all source columns.
    pub projection: Option<Vec<u32>>,
    /// Filters pushed to the provider, tagged as exact or inexact.
    pub pushed_filters: Vec<PushedFilter>,
    /// Number of partitions planned for the scan.
    pub partition_count: u32,
}

/// Scan operator keeping source, snapshot, and read decisions independent per scan site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scan {
    pub site: SiteId,
    pub source: Deferred<SourceId, SourceSyntax>,
    pub snapshot: Deferred<Option<SnapshotId>, SnapshotSelector>,
    pub read: Deferred<ScanRead>,
}
