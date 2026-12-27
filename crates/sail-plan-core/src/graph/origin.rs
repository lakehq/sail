// SPDX-License-Identifier: Apache-2.0

use crate::graph::id::OriginId;

/// Lightweight reference to source span or protocol location stored outside the graph.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
pub struct Origin {
    pub id: Option<OriginId>,
}

impl Origin {
    pub const fn none() -> Self {
        Self { id: None }
    }

    pub const fn new(id: OriginId) -> Self {
        Self { id: Some(id) }
    }
}
