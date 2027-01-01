// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::command::CommandEffects;
use crate::graph::expression::SortOrderExpression;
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
    pub byte_size: Option<u64>,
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
    /// Explicit user-requested round-robin repartition (`ExplicitRepartitionExec`).
    RoundRobin,
    /// Explicit user-requested coalesce (`ExplicitRepartitionExec`).
    Coalesce,
    /// Explicit user-requested hash repartition (`ExplicitRepartitionExec`).
    Hash(Vec<ExpressionId>),
    /// Explicit user-requested range repartition (`RangeRepartitionExec`).
    Range { order: Vec<SortOrderExpression> },
    /// Optimizer-inserted round-robin repartition (`RepartitionExec`).
    OptimizerRoundRobin,
    /// Optimizer-inserted hash repartition (`RepartitionExec`).
    OptimizerHash {
        keys: Vec<ExpressionId>,
        preserve_order: bool,
    },
    /// Lowered multi-partition coalesce (`CoalesceExec`).
    LoweredCoalesce,
    /// Single-partition coalesce (`CoalescePartitionsExec`) with optional `fetch`.
    Single { fetch: Option<u64> },
    /// Sort-preserving merge to single partition (`SortPreservingMergeExec`).
    SortPreservingMerge {
        order: Vec<SortOrderExpression>,
        fetch: Option<u64>,
    },
    /// Key distribution requirement (`KeyDistributionExec`).
    KeyDistribution(Vec<ExpressionId>),
}

/// Probe-side buffering operator (`BufferExec`) inserted by `HashJoinBuffering`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Buffer {
    pub input: RelationId,
    pub capacity: u64,
}

/// Cooperative multitasking boundary (`CooperativeExec`) inserted by `EnsureCooperative`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Cooperative {
    pub input: RelationId,
}

/// Distribution requirement carried on a temporary `OutputRequirement` boundary.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum OutputRequirementDistribution {
    Unspecified,
    Single,
}

/// Temporary physical optimizer boundary recording output ordering and distribution requirements.
/// Inserted by `OutputRequirements(Add)` and removed by `OutputRequirements(Remove)`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct OutputRequirement {
    pub input: RelationId,
    pub ordering: Vec<SortOrderExpression>,
    pub distribution: OutputRequirementDistribution,
    pub fetch: Option<u64>,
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

/// Single expression column evaluated once per partition by `SeededRandom`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SeededRandomColumn {
    pub name: SymbolId,
    pub expression: ExpressionId,
}

/// Appends deterministic seeded random expression columns evaluated once per partition.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SeededRandom {
    pub input: RelationId,
    pub columns: Vec<SeededRandomColumn>,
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
    pub volatile: bool,
}
