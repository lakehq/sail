// SPDX-License-Identifier: Apache-2.0

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::{
    TableFileFormat, TableRowFormat, is_file_format_valid, is_row_format_valid,
};
use crate::graph::command::{
    ObjectName, is_name_valid, is_optional_symbol_valid, is_relation_valid, map_relation,
};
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
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_symbol_valid(graph, self.location)
            && is_optional_symbol_valid(graph, self.provider)
            && is_file_format_valid(graph, &self.file_format)
            && is_row_format_valid(graph, &self.row_format)
    }
}

/// Sink destination without an explicit path or catalog table (for example `noop` or `console`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SinkTarget {
    pub provider: Option<SymbolId>,
}

impl SinkTarget {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_symbol_valid(graph, self.provider)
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
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            WriteTarget::Table(name) => is_name_valid(graph, name),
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
    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            name: self.name.clone(),
            alias: self.alias,
            relation: map_relation(relation_map, self.relation, origin)?,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.name)
            && is_optional_symbol_valid(graph, self.alias)
            && is_relation_valid(graph, self.relation)
    }
}
