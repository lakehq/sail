// SPDX-License-Identifier: Apache-2.0

/// Precision tag distinguishing exact evidence from heuristic estimates.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum StatisticPrecision {
    Exact(u64),
    Estimate(u64),
    Unknown,
}

/// Column-level statistics carried for cardinality estimation and metadata shortcuts.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ColumnStatistics {
    pub null_count: StatisticPrecision,
    pub distinct_count: StatisticPrecision,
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
