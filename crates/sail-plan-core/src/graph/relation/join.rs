// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::deferred::Deferred;
use crate::graph::id::{ExpressionId, RelationId, SymbolId};

/// Logical join type.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum JoinKind {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    LeftSemi,
    RightSemi,
    LeftAnti,
    RightAnti,
    Cross,
    LeftMark,
    RightMark,
}

/// Unresolved join criteria syntax preserved until column resolution.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum JoinCriteriaSyntax {
    Natural,
    On(ExpressionId),
    Using(Vec<SymbolId>),
    None,
}

/// Single equality key pair extracted from a join condition.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct JoinKeyPair {
    pub left: ExpressionId,
    pub right: ExpressionId,
    pub null_safe: bool,
}

/// Resolved join condition separating equality keys from residual predicates.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct JoinCondition {
    pub equi_keys: Vec<JoinKeyPair>,
    pub filter: Option<ExpressionId>,
    pub null_aware: bool,
}

/// Optional struct-wrapping flags for Spark Connect `joinWith` semantics.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct JoinDataType {
    pub is_left_struct: bool,
    pub is_right_struct: bool,
}

/// Partitioning mode selected for a physical hash join.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum JoinPartitionMode {
    Auto,
    CollectLeft,
    Partitioned,
}

/// Physical join execution strategy selected during physical planning.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum JoinStrategy {
    Hash {
        mode: JoinPartitionMode,
        projection: Option<Vec<u32>>,
    },
    SortMerge,
    NestedLoop {
        projection: Option<Vec<u32>>,
    },
    Cross,
}

/// Join relation operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Join {
    pub left: RelationId,
    pub right: RelationId,
    pub kind: JoinKind,
    pub condition: Deferred<JoinCondition, JoinCriteriaSyntax>,
    pub join_data_type: Option<JoinDataType>,
    pub strategy: Deferred<JoinStrategy>,
}

/// Lateral join operator where `right` may reference columns from `left`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LateralJoin {
    pub left: RelationId,
    pub right: RelationId,
    pub kind: JoinKind,
    pub condition: Option<ExpressionId>,
}
