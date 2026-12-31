// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{CallArgument, SortOrderExpression};
use crate::graph::id::{ExpressionId, SiteId, SnapshotId, SourceId, SymbolId};
use crate::graph::value::TypedValue;

/// Precision tag distinguishing exact evidence from heuristic estimates.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum StatisticPrecision {
    Exact(u64),
    Estimate(u64),
    Unknown,
}

impl StatisticPrecision {
    pub const fn value(self) -> Option<u64> {
        match self {
            Self::Exact(v) | Self::Estimate(v) => Some(v),
            Self::Unknown => None,
        }
    }

    pub const fn exact_value(self) -> Option<u64> {
        match self {
            Self::Exact(v) => Some(v),
            Self::Estimate(_) | Self::Unknown => None,
        }
    }
}

/// Column-level statistics carried for cardinality estimation and metadata shortcuts.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ColumnStatistics {
    pub null_count: StatisticPrecision,
    pub distinct_count: StatisticPrecision,
    pub min_value: Option<TypedValue>,
    pub max_value: Option<TypedValue>,
    pub exact_min_max: bool,
}

impl ColumnStatistics {
    pub const fn unknown() -> Self {
        Self {
            null_count: StatisticPrecision::Unknown,
            distinct_count: StatisticPrecision::Unknown,
            min_value: None,
            max_value: None,
            exact_min_max: false,
        }
    }
}

/// Relation-level statistics carried across optimization rules.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RelationStatistics {
    pub row_count: StatisticPrecision,
    pub total_byte_size: StatisticPrecision,
}

impl RelationStatistics {
    pub const fn unknown() -> Self {
        Self {
            row_count: StatisticPrecision::Unknown,
            total_byte_size: StatisticPrecision::Unknown,
        }
    }
}

/// Full scan-site statistics imported from the source provider.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ScanStatistics {
    pub relation: RelationStatistics,
    pub columns: Vec<ColumnStatistics>,
}

impl ScanStatistics {
    pub fn unknown() -> Self {
        Self {
            relation: RelationStatistics::unknown(),
            columns: Vec::new(),
        }
    }
}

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
    /// Optional row limit pushed down to the scan provider.
    pub limit: Option<u64>,
    /// Imported table and column statistics for cost-based physical optimization.
    pub statistics: ScanStatistics,
    /// Whether this scan reads from files that can supply `input_file_name()` metadata.
    pub is_file_scan: bool,
    /// Whether the scan source must be wrapped in `InputFileMetadataSource`.
    pub wrap_input_file_metadata: bool,
    /// Whether Parquet row-group repartitioning should align file groups during backend building.
    pub optimize_row_group_partitions: bool,
    /// Whether the provider supports limit pushdown.
    pub supports_limit_pushdown: bool,
    /// Known output ordering of the scan, if any.
    pub output_ordering: Vec<SortOrderExpression>,
}

impl ScanRead {
    pub fn simple(
        projection: Option<Vec<u32>>,
        pushed_filters: Vec<PushedFilter>,
        partition_count: u32,
    ) -> Self {
        Self {
            projection,
            pushed_filters,
            partition_count,
            limit: None,
            statistics: ScanStatistics::unknown(),
            is_file_scan: false,
            wrap_input_file_metadata: false,
            optimize_row_group_partitions: false,
            supports_limit_pushdown: false,
            output_ordering: Vec::new(),
        }
    }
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
