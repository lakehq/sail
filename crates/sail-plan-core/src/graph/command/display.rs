// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::map_relation;
use crate::graph::id::RelationId;
use crate::graph::origin::Origin;

/// Formatted table display (`df.show()`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowString {
    pub input: RelationId,
    pub num_rows: u32,
    pub truncate: u32,
    pub vertical: bool,
}

/// HTML table display (`df._repr_html_()`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct HtmlString {
    pub input: RelationId,
    pub num_rows: u32,
    pub truncate: u32,
}

/// Commands producing formatted representations of query results.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DisplayCommand {
    ShowString(ShowString),
    HtmlString(HtmlString),
}

impl DisplayCommand {
    pub fn declared_effects(&self) -> CommandEffects {
        CommandEffects::read_only()
    }

    pub(crate) fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        match self {
            DisplayCommand::ShowString(cmd) => out.push(cmd.input),
            DisplayCommand::HtmlString(cmd) => out.push(cmd.input),
        }
    }

    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            DisplayCommand::ShowString(cmd) => Ok(DisplayCommand::ShowString(ShowString {
                input: map_relation(relation_map, cmd.input, origin)?,
                num_rows: cmd.num_rows,
                truncate: cmd.truncate,
                vertical: cmd.vertical,
            })),
            DisplayCommand::HtmlString(cmd) => Ok(DisplayCommand::HtmlString(HtmlString {
                input: map_relation(relation_map, cmd.input, origin)?,
                num_rows: cmd.num_rows,
                truncate: cmd.truncate,
            })),
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            DisplayCommand::ShowString(cmd) => (cmd.input.0 as usize) < graph.relations().len(),
            DisplayCommand::HtmlString(cmd) => (cmd.input.0 as usize) < graph.relations().len(),
        }
    }
}
