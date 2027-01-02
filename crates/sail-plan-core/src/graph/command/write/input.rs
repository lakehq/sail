// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::{
    BucketBy, PartitionTransform, are_partition_transforms_valid, is_bucket_by_valid,
};
use crate::graph::command::{
    CommandOption, WriteSortColumn, are_options_valid, are_symbols_valid, are_write_sorts_valid,
    is_optional_symbol_valid, is_relation_valid, map_relation,
};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Column assignment policy for input-driven writes.
#[expect(
    clippy::enum_variant_names,
    reason = "variant names reflect the distinct column mapping policies"
)]
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ColumnMapping {
    ByPosition,
    ByName,
    ByColumns(Vec<SymbolId>),
}

impl ColumnMapping {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            ColumnMapping::ByPosition | ColumnMapping::ByName => true,
            ColumnMapping::ByColumns(cols) => are_symbols_valid(graph, cols.as_slice()),
        }
    }
}

/// Shared write configuration attached to input-driven writes and streaming sinks.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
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
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        are_options_valid(graph, self.options.as_slice())
            && are_write_sorts_valid(graph, self.sort_columns.as_slice())
            && are_partition_transforms_valid(graph, self.partitioning_columns.as_slice())
            && are_symbols_valid(graph, self.clustering_columns.as_slice())
            && is_bucket_by_valid(graph, &self.bucket_by)
            && are_options_valid(graph, self.table_properties.as_slice())
            && is_optional_symbol_valid(graph, self.provider)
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
    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            relation: map_relation(relation_map, self.relation, origin)?,
            mapping: self.mapping.clone(),
            options: self.options.clone(),
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_relation_valid(graph, self.relation)
            && self.mapping.is_valid(graph)
            && self.options.is_valid(graph)
    }
}
