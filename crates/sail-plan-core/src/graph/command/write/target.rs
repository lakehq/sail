// SPDX-License-Identifier: Apache-2.0

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::{
    TableFileFormat, TableRowFormat, file_format_ok, row_format_ok,
};
use crate::graph::command::{ObjectName, map_rel, name_ok, opt_sym_ok, rel_ok};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Path destination for an input-driven write (`INSERT OVERWRITE DIRECTORY` or path save).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PathTarget {
    pub location: Option<SymbolId>,
    pub provider: Option<SymbolId>,
    pub local: bool,
    pub file_format: Option<TableFileFormat>,
    pub row_format: Option<TableRowFormat>,
    pub is_directory_insert: bool,
}

impl PathTarget {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_sym_ok(graph, self.location)
            && opt_sym_ok(graph, self.provider)
            && file_format_ok(graph, &self.file_format)
            && row_format_ok(graph, &self.row_format)
    }
}

/// Sink destination without an explicit path or catalog table (for example `noop` or `console`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SinkTarget {
    pub provider: Option<SymbolId>,
}

impl SinkTarget {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_sym_ok(graph, self.provider)
    }
}

/// Destination for input-driven writes.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteTarget {
    Table(ObjectName),
    Path(PathTarget),
    Sink(SinkTarget),
}

impl WriteTarget {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            WriteTarget::Table(name) => name_ok(graph, name),
            WriteTarget::Path(path) => path.is_valid(graph),
            WriteTarget::Sink(sink) => sink.is_valid(graph),
        }
    }
}

/// Existing table whose rows participate in expression resolution (`DELETE`, `UPDATE`, `MERGE`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TargetRelation {
    pub name: ObjectName,
    pub alias: Option<SymbolId>,
    pub relation: RelationId,
}

impl TargetRelation {
    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            name: self.name.clone(),
            alias: self.alias,
            relation: map_rel(relation_map, self.relation, origin)?,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.name) && opt_sym_ok(graph, self.alias) && rel_ok(graph, self.relation)
    }
}
