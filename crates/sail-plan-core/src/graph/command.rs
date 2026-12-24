// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanRoot;
use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::id::{RelationId, SiteId, SymbolId};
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandKind {
    Explain {
        target: PlanRoot,
    },
    Noop,
    ShowString {
        input: RelationId,
        num_rows: u32,
        truncate: u32,
        vertical: bool,
    },
    HtmlString {
        input: RelationId,
        num_rows: u32,
        truncate: u32,
    },
    Action {
        site: SiteId,
        kind: SymbolId,
        inputs: Vec<RelationId>,
        declared_effect: CommandEffect,
    },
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

    /// Pushes all direct child relation IDs referenced by this command onto `stack`.
    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match &self.kind {
            CommandKind::Noop => {}
            CommandKind::Explain {
                target: PlanRoot::Relation(relation_id),
            } => stack.push(*relation_id),
            CommandKind::Explain {
                target: PlanRoot::Command(_),
            } => {}
            CommandKind::ShowString { input, .. } | CommandKind::HtmlString { input, .. } => {
                stack.push(*input);
            }
            CommandKind::Action { inputs, .. } => {
                for &input in inputs {
                    stack.push(input);
                }
            }
        }
    }
}
