// SPDX-License-Identifier: Apache-2.0

use crate::graph::id::{ExpressionId, RelationId};

/// Filter operator with a boolean predicate over one child relation.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Filter {
    pub input: RelationId,
    pub predicate: ExpressionId,
}
