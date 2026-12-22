// SPDX-License-Identifier: Apache-2.0

pub mod exchange;
pub mod filter;
pub mod project;
pub mod scan;

use crate::graph::data_type::RelationSchema;
use crate::graph::deferred::Deferred;
use crate::graph::id::{FragmentInputId, RelationId, SymbolId};
use crate::graph::origin::Origin;
pub use crate::graph::relation::exchange::{
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, ExchangeRead, ExchangeWrite,
    TaskPlacement,
};
pub use crate::graph::relation::filter::Filter;
pub use crate::graph::relation::project::Project;
pub use crate::graph::relation::scan::{
    PushedFilter, Scan, ScanRead, SnapshotSelector, SourceOption, SourceSyntax,
};

/// Empty leaf relation producing either zero rows or one zero-column row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Empty {
    pub produce_one_row: bool,
}

/// Subquery alias introducing a qualifier scope over a relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubqueryAlias {
    pub input: RelationId,
    pub alias: SymbolId,
}

/// Closed set of relational operators in a `PlanGraph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationKind {
    Scan(Scan),
    Project(Project),
    Filter(Filter),
    SubqueryAlias(SubqueryAlias),
    Empty(Empty),
    ExchangeWrite(ExchangeWrite),
    ExchangeRead(ExchangeRead),
    FragmentInput(FragmentInputId),
}

impl RelationKind {
    /// Returns the single child relation for unary relational operators, if any.
    pub fn single_input(&self) -> Option<RelationId> {
        match self {
            Self::Project(project) => Some(project.input),
            Self::Filter(filter) => Some(filter.input),
            Self::SubqueryAlias(alias) => Some(alias.input),
            Self::ExchangeWrite(write) => Some(write.input),
            Self::ExchangeRead(read) => Some(read.producer),
            Self::Scan(_) | Self::Empty(_) | Self::FragmentInput(_) => None,
        }
    }
}

/// Relation arena entry.
#[derive(Debug, Clone, PartialEq, Eq)]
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
