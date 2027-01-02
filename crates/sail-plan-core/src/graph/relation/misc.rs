// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::command::CommandEffects;
use crate::graph::id::{ExpressionId, RelationId, SiteId, SymbolId};

/// Inline table of row expressions (`VALUES (...), (...)`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Values {
    pub rows: Vec<Vec<ExpressionId>>,
}

/// Integer sequence generator (`RANGE(start, end, step)`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Range {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub num_partitions: Option<u32>,
}

/// Local inline Arrow batch relation pinned in the resource registry by `binding_id`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LocalRelation {
    pub site: SiteId,
    pub binding_id: SymbolId,
}

/// Generator expansion operator (`EXPLODE`, `POSEXPLODE`, `INLINE`, `STACK`, `LATERAL VIEW`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Generate {
    pub input: RelationId,
    pub generator: ExpressionId,
    pub outer: bool,
    pub qualifier: Option<SymbolId>,
    pub column_names: Vec<SymbolId>,
}

/// Repartitioning scheme.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum RepartitionKind {
    RoundRobin,
    Coalesce,
    Hash(Vec<ExpressionId>),
}

/// Explicit repartitioning operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Repartition {
    pub input: RelationId,
    pub kind: RepartitionKind,
    pub num_partitions: Option<u32>,
}

/// Bernoulli / range sampling operator.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Sample {
    pub input: RelationId,
    pub lower_bound_bits: u64,
    pub upper_bound_bits: u64,
    pub with_replacement: bool,
    pub seed: Option<i64>,
    pub deterministic_order: bool,
}

/// Appends a monotonically increasing ID column at a fixed evaluation site.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct MonotonicId {
    pub input: RelationId,
    pub column_name: SymbolId,
}

/// Appends the current Spark partition ID column at a fixed evaluation site.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SparkPartitionId {
    pub input: RelationId,
    pub column_name: SymbolId,
}

/// Appends a deterministic seeded random value column at a fixed evaluation site.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SeededRandom {
    pub input: RelationId,
    pub column_name: SymbolId,
    pub seed: i64,
}

/// Pivots input columns into a schema summary table.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SchemaPivot {
    pub input: RelationId,
    pub names: Vec<SymbolId>,
    pub values: Vec<SymbolId>,
}

/// Opaque extension operator for format-specific, Python UDF, or checkpoint relations pinned in
/// the resource registry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RelationExtension {
    pub site: SiteId,
    pub kind: SymbolId,
    pub payload_id: u32,
    pub inputs: Vec<RelationId>,
    pub effect: CommandEffects,
}
