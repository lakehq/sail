// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::expression::CallArgument;
use crate::graph::id::{ExpressionId, SiteId, SnapshotId, SourceId, SymbolId};

/// Key-value read option captured on an unresolved scan.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct SourceOption {
    pub key: SymbolId,
    pub value: SymbolId,
}

/// Unresolved source syntax preserved until asynchronous catalog or provider lookup.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum SourceSyntax {
    NamedTable {
        name: Vec<SymbolId>,
        options: Vec<SourceOption>,
    },
    DataSource {
        format: Option<SymbolId>,
        schema: Option<Schema>,
        paths: Vec<SymbolId>,
        options: Vec<SourceOption>,
        predicates: Vec<ExpressionId>,
        is_streaming: bool,
    },
    TableFunction {
        name: Vec<SymbolId>,
        arguments: Vec<CallArgument>,
        options: Vec<SourceOption>,
        payload_id: Option<u32>,
    },
    DynamicTable {
        name_expression: ExpressionId,
        options: Vec<SourceOption>,
    },
}

/// Unresolved snapshot selector preserved until source resolution pins a snapshot.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SnapshotSelector {
    Latest,
    Version(i64),
    VersionExpression(ExpressionId),
    TimestampMicroseconds(i64),
    TimestampExpression(ExpressionId),
    BranchOrTag(SymbolId),
}

/// Single filter predicate pushed to a scan provider.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PushedFilter {
    pub expression: ExpressionId,
    pub exact: bool,
}

/// Resolved read decisions owned by an individual scan site.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ScanRead {
    /// Selected column positions in `SourceDefinition.schema`. `None` reads all source columns.
    pub projection: Option<Vec<u32>>,
    /// Filters pushed to the provider, tagged as exact or inexact.
    pub pushed_filters: Vec<PushedFilter>,
    /// Number of partitions planned for the scan.
    pub partition_count: u32,
}

/// Scan operator keeping source, snapshot, and read decisions independent per scan site.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Scan {
    pub site: SiteId,
    pub source: Deferred<SourceId, SourceSyntax>,
    pub snapshot: Deferred<Option<SnapshotId>, SnapshotSelector>,
    pub read: Deferred<ScanRead>,
}
