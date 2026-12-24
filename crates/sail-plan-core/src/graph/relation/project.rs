// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::expression::SelectItem;
use crate::graph::id::RelationId;

/// Projection operator over one child relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Project {
    pub input: RelationId,
    pub items: Vec<SelectItem>,
}
