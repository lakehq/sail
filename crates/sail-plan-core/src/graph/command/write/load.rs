// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::{
    PartitionItem, map_partition_items, partition_items_ok, push_partition_scoped_expressions,
};
use crate::graph::command::{ObjectName, name_ok, sym_ok};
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
    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        push_partition_scoped_expressions(self.partition.as_slice(), out);
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        let mut i = 0usize;
        while i < self.partition.len() {
            if let Some(expr) = self.partition[i].value {
                out.push(expr);
            }
            i += 1;
        }
    }

    pub fn remap_expressions(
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

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        sym_ok(graph, self.location)
            && name_ok(graph, &self.target)
            && partition_items_ok(graph, self.partition.as_slice())
    }
}
