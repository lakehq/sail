// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::{
    BucketBy, PartitionTransform, all_partition_transforms_ok, bucket_by_ok,
};
use crate::graph::command::{
    CommandOption, WriteSortColumn, all_write_sorts_ok, map_rel, opt_sym_ok, options_ok, rel_ok,
    syms_ok,
};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Column assignment policy for input-driven writes.
#[expect(clippy::enum_variant_names)]
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnMapping {
    ByPosition,
    ByName,
    ByColumns(Vec<SymbolId>),
}

impl ColumnMapping {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            ColumnMapping::ByPosition | ColumnMapping::ByName => true,
            ColumnMapping::ByColumns(cols) => syms_ok(graph, cols.as_slice()),
        }
    }
}

/// Shared write configuration attached to input-driven writes and streaming sinks.
#[derive(Clone, Default)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WriteOptions {
    pub options: Vec<CommandOption>,
    pub sort_columns: Vec<WriteSortColumn>,
    pub partitioning_columns: Vec<PartitionTransform>,
    pub clustering_columns: Vec<SymbolId>,
    pub bucket_by: Option<BucketBy>,
    pub table_properties: Vec<CommandOption>,
    pub provider: Option<SymbolId>,
}

impl WriteOptions {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        options_ok(graph, self.options.as_slice())
            && all_write_sorts_ok(graph, self.sort_columns.as_slice())
            && all_partition_transforms_ok(graph, self.partitioning_columns.as_slice())
            && syms_ok(graph, self.clustering_columns.as_slice())
            && bucket_by_ok(graph, &self.bucket_by)
            && options_ok(graph, self.table_properties.as_slice())
            && opt_sym_ok(graph, self.provider)
    }
}

/// Input relation and associated write semantics shared by `Insert` and `CreateTable`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WriteInput {
    pub relation: RelationId,
    pub mapping: ColumnMapping,
    pub options: WriteOptions,
}

impl WriteInput {
    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            relation: map_rel(relation_map, self.relation, origin)?,
            mapping: self.mapping.clone(),
            options: self.options.clone(),
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        rel_ok(graph, self.relation) && self.mapping.is_valid(graph) && self.options.is_valid(graph)
    }
}
