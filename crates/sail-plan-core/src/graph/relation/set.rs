// SPDX-License-Identifier: Apache-2.0

use crate::graph::id::RelationId;

/// Binary set operation kind.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SetOpKind {
    Union,
    Intersect,
    Except,
}

/// Binary set operation (`UNION`, `INTERSECT`, `EXCEPT`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SetOperation {
    pub left: RelationId,
    pub right: RelationId,
    pub kind: SetOpKind,
    pub is_all: bool,
    pub by_name: bool,
    pub allow_missing_columns: bool,
}
