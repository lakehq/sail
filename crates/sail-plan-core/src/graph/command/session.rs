// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::{
    ObjectName, is_name_valid, is_optional_symbol_valid, is_relation_valid, is_symbol_valid,
    map_relation,
};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SetCurrentCatalog {
    pub catalog: SymbolId,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SetCurrentDatabase {
    pub database: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SetCurrentNamespace {
    pub name: ObjectName,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SetVariable {
    pub variable: SymbolId,
    pub value: SymbolId,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ResetVariable {
    pub variable: Option<SymbolId>,
}

/// User-requested relation checkpoint scoped to the current session.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Checkpoint {
    pub relation_id: SymbolId,
    pub input: RelationId,
}

/// Commands managing session configuration, context, and session-scoped resources.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SessionCommand {
    CurrentCatalog,
    CurrentDatabase,
    SetCurrentCatalog(SetCurrentCatalog),
    SetCurrentDatabase(SetCurrentDatabase),
    SetCurrentNamespace(SetCurrentNamespace),
    SetVariable(SetVariable),
    ResetVariable(ResetVariable),
    Checkpoint(Checkpoint),
}

impl SessionCommand {
    pub fn declared_effects(&self) -> CommandEffects {
        match self {
            SessionCommand::CurrentCatalog | SessionCommand::CurrentDatabase => {
                CommandEffects::read_only()
            }
            SessionCommand::SetCurrentCatalog(_)
            | SessionCommand::SetCurrentDatabase(_)
            | SessionCommand::SetCurrentNamespace(_)
            | SessionCommand::SetVariable(_)
            | SessionCommand::ResetVariable(_)
            | SessionCommand::Checkpoint(_) => CommandEffects::session_only(),
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        if let SessionCommand::Checkpoint(cmd) = self {
            out.push(cmd.input);
        }
    }

    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            SessionCommand::Checkpoint(cmd) => Ok(SessionCommand::Checkpoint(Checkpoint {
                relation_id: cmd.relation_id,
                input: map_relation(relation_map, cmd.input, origin)?,
            })),
            SessionCommand::CurrentCatalog
            | SessionCommand::CurrentDatabase
            | SessionCommand::SetCurrentCatalog(_)
            | SessionCommand::SetCurrentDatabase(_)
            | SessionCommand::SetCurrentNamespace(_)
            | SessionCommand::SetVariable(_)
            | SessionCommand::ResetVariable(_) => Ok(self.clone()),
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            SessionCommand::CurrentCatalog | SessionCommand::CurrentDatabase => true,
            SessionCommand::SetCurrentCatalog(cmd) => is_symbol_valid(graph, cmd.catalog),
            SessionCommand::SetCurrentDatabase(cmd) => is_name_valid(graph, &cmd.database),
            SessionCommand::SetCurrentNamespace(cmd) => is_name_valid(graph, &cmd.name),
            SessionCommand::SetVariable(cmd) => {
                is_symbol_valid(graph, cmd.variable) && is_symbol_valid(graph, cmd.value)
            }
            SessionCommand::ResetVariable(cmd) => is_optional_symbol_valid(graph, cmd.variable),
            SessionCommand::Checkpoint(cmd) => {
                is_symbol_valid(graph, cmd.relation_id) && is_relation_valid(graph, cmd.input)
            }
        }
    }
}
