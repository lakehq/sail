// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanRoot;
use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::origin::Origin;

/// Publication and effect policy declared by a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandEffect {
    ReadOnly,
    SessionState,
    CatalogMetadata,
    DataPublication,
}

/// Closed set of command kinds in a `PlanGraph`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandKind {
    Explain { target: PlanRoot },
    Noop,
}

/// Command arena entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub kind: CommandKind,
    pub schema: Deferred<Schema>,
    pub effect: Deferred<CommandEffect>,
    pub origin: Origin,
}

impl Command {
    pub fn new(kind: CommandKind, origin: Origin) -> Self {
        Self {
            kind,
            schema: Deferred::pending(),
            effect: Deferred::pending(),
            origin,
        }
    }
}
