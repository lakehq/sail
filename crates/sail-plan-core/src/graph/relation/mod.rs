// SPDX-License-Identifier: Apache-2.0

mod aggregate;
mod exchange;
mod filter;
mod join;
mod misc;
mod ops;
mod project;
mod scan;
mod set_op;
mod sort;
mod surface;
mod window;

use alloc::vec::Vec;

use crate::graph::data_type::RelationSchema;
use crate::graph::deferred::Deferred;
use crate::graph::id::{FragmentInputId, RelationId, SymbolId};
use crate::graph::origin::Origin;
pub use crate::graph::relation::aggregate::{
    Aggregate, AggregateMode, AggregateOutputSlot, AggregateSlotMapping, Distinct,
};
pub use crate::graph::relation::exchange::{
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, ExchangeRead, ExchangeWrite,
    TaskPlacement,
};
pub use crate::graph::relation::filter::Filter;
pub use crate::graph::relation::join::{
    Join, JoinCondition, JoinCriteriaSyntax, JoinDataType, JoinKeyPair, JoinKind, JoinStrategy,
    LateralJoin,
};
pub use crate::graph::relation::misc::{
    Generate, LocalRelation, MonotonicId, Range, RelationExtension, Repartition, RepartitionKind,
    Sample, SchemaPivot, SeededRandom, SparkPartitionId, Values,
};
pub use crate::graph::relation::project::Project;
pub use crate::graph::relation::scan::{
    PushedFilter, Scan, ScanRead, SnapshotSelector, SourceOption, SourceSyntax,
};
pub use crate::graph::relation::set_op::{SetOpKind, SetOperation};
pub use crate::graph::relation::sort::{Limit, Sort, Tail};
pub use crate::graph::relation::surface::{
    Hint, NamedWindows, PivotSyntax, PivotValueSyntax, PlanIdScope, ResolvedPivotData,
    ResolvedPivotValue, SampleFraction, SurfaceRelationOp, TableSampleMethod, UnpivotSyntax,
    UnpivotValueSyntax, ValueReplacement, WithCtes, WithParameters, WithRelations,
};
pub use crate::graph::relation::window::{WindowItem, WindowRelation};

/// Empty leaf relation producing either zero rows or one zero-column row.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Empty {
    pub produce_one_row: bool,
}

/// Subquery or table alias introducing a qualifier scope and optional column aliases.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SubqueryAlias {
    pub input: RelationId,
    pub alias: SymbolId,
    pub qualifier: Vec<SymbolId>,
    pub columns: Vec<SymbolId>,
}

/// Closed set of relational operators in a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum RelationKind {
    // Core relational operators.
    Scan(Scan),
    Project(Project),
    Filter(Filter),
    Join(Join),
    Aggregate(Aggregate),
    Window(WindowRelation),
    Sort(Sort),
    Limit(Limit),
    Distinct(Distinct),
    SetOperation(SetOperation),
    Values(Values),
    Range(Range),
    LocalRelation(LocalRelation),
    Empty(Empty),
    Generate(Generate),
    LateralJoin(LateralJoin),
    Repartition(Repartition),
    Sample(Sample),
    Tail(Tail),
    MonotonicId(MonotonicId),
    SparkPartitionId(SparkPartitionId),
    SeededRandom(SeededRandom),
    SchemaPivot(SchemaPivot),
    Extension(RelationExtension),
    // Exchange and fragment operators.
    ExchangeWrite(ExchangeWrite),
    ExchangeRead(ExchangeRead),
    FragmentInput(FragmentInputId),
    // Surface syntax operators lowered during analysis.
    SubqueryAlias(SubqueryAlias),
    WithCtes(WithCtes),
    WithRelations(WithRelations),
    WithParameters(WithParameters),
    NamedWindows(NamedWindows),
    PlanIdScope(PlanIdScope),
    Hint(Hint),
    SurfaceOp(SurfaceRelationOp),
}

/// Relation arena entry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Relation {
    pub kind: RelationKind,
    pub schema: Deferred<RelationSchema>,
    pub origin: Origin,
}

impl Relation {
    pub fn new(kind: RelationKind, origin: Origin) -> Self {
        Self {
            kind,
            schema: Deferred::pending(),
            origin,
        }
    }
}
