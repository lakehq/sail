// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::{map_command, map_relation};
use crate::graph::id::{CommandId, RelationId};
use crate::graph::origin::Origin;
use crate::graph::{PlanGraph, PlanRoot};

/// Portable explain mode preserved natively on `CommandKind::Explain`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExplainMode {
    Unspecified,
    Simple,
    Analyze,
    Verbose,
    Extended,
    Codegen,
    Cost,
    Formatted,
}

/// Inspect a query or command plan without executing its mutations.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Explain {
    pub mode: ExplainMode,
    pub target: PlanRoot,
}

impl Explain {
    pub fn declared_effects(&self) -> CommandEffects {
        CommandEffects::read_only()
    }

    pub(crate) fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        if let PlanRoot::Relation(relation_id) = self.target {
            out.push(relation_id);
        }
    }

    pub(crate) fn push_nested_commands(&self, out: &mut Vec<CommandId>) {
        if let PlanRoot::Command(command_id) = self.target {
            out.push(command_id);
        }
    }

    pub(crate) fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        command_map: Option<&[Option<CommandId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        let target = match self.target {
            PlanRoot::Relation(relation_id) => {
                PlanRoot::Relation(map_relation(relation_map, relation_id, origin)?)
            }
            PlanRoot::Command(command_id) => {
                PlanRoot::Command(map_command(command_map, command_id, origin)?)
            }
        };
        Ok(Self {
            mode: self.mode,
            target,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        match self.target {
            PlanRoot::Relation(relation_id) => (relation_id.0 as usize) < graph.relations().len(),
            PlanRoot::Command(command_id) => (command_id.0 as usize) < max_command_rank,
        }
    }
}
