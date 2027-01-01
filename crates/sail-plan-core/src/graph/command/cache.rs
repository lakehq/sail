// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::{
    ObjectName, is_name_valid, is_optional_relation_valid, map_optional_relation,
};
use crate::graph::id::RelationId;
use crate::graph::origin::Origin;

/// Storage level for `CacheTable`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct StorageLevel {
    pub use_disk: bool,
    pub use_memory: bool,
    pub use_off_heap: bool,
    pub deserialized: bool,
    pub replication: u32,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct IsCached {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CacheTable {
    pub table: ObjectName,
    pub lazy: bool,
    pub storage_level: Option<StorageLevel>,
    pub query: Option<RelationId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct UncacheTable {
    pub table: ObjectName,
    pub if_exists: bool,
}

/// Commands managing explicitly cached datasets.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CacheCommand {
    IsCached(IsCached),
    Cache(CacheTable),
    Uncache(UncacheTable),
    Clear,
}

impl CacheCommand {
    pub fn declared_effects(&self) -> CommandEffects {
        match self {
            CacheCommand::IsCached(_) => CommandEffects::read_only(),
            CacheCommand::Cache(_) | CacheCommand::Uncache(_) | CacheCommand::Clear => {
                CommandEffects::session_only()
            }
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        if let CacheCommand::Cache(cmd) = self
            && let Some(query) = cmd.query
        {
            out.push(query);
        }
    }

    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            CacheCommand::Cache(cmd) => Ok(CacheCommand::Cache(CacheTable {
                table: cmd.table.clone(),
                lazy: cmd.lazy,
                storage_level: cmd.storage_level,
                query: map_optional_relation(relation_map, cmd.query, origin)?,
            })),
            CacheCommand::IsCached(_) | CacheCommand::Uncache(_) | CacheCommand::Clear => {
                Ok(self.clone())
            }
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            CacheCommand::IsCached(cmd) => is_name_valid(graph, &cmd.table),
            CacheCommand::Cache(cmd) => {
                is_name_valid(graph, &cmd.table) && is_optional_relation_valid(graph, cmd.query)
            }
            CacheCommand::Uncache(cmd) => is_name_valid(graph, &cmd.table),
            CacheCommand::Clear => true,
        }
    }
}
