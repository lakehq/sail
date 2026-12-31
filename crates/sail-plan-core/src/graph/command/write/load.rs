// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::{
    PartitionItem, are_partition_items_valid, map_partition_items,
    push_partition_scoped_expressions,
};
use crate::graph::command::{ObjectName, is_name_valid, is_symbol_valid};
use crate::graph::id::{ExpressionId, SymbolId};
use crate::graph::origin::Origin;

/// `LOAD DATA` write command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Load {
    pub local: bool,
    pub location: SymbolId,
    pub target: ObjectName,
    pub overwrite: bool,
    pub partition: Vec<PartitionItem>,
}

impl Load {
    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        push_partition_scoped_expressions(self.partition.as_slice(), out);
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        let mut i = 0usize;
        while i < self.partition.len() {
            if let Some(expr) = self.partition[i].value {
                out.push(expr);
            }
            i += 1;
        }
    }

    pub(crate) fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            local: self.local,
            location: self.location,
            target: self.target.clone(),
            overwrite: self.overwrite,
            partition: map_partition_items(self.partition.as_slice(), expression_map, origin)?,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_symbol_valid(graph, self.location)
            && is_name_valid(graph, &self.target)
            && are_partition_items_valid(graph, self.partition.as_slice())
    }
}
