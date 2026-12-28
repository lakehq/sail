// SPDX-License-Identifier: Apache-2.0

use crate::graph::id::{ExpressionId, RelationId};

/// Filter operator with a boolean predicate over one child relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filter {
    pub input: RelationId,
    pub predicate: ExpressionId,
}
