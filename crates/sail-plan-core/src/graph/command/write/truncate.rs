// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::{
    PartitionItem, map_partition_items, partition_items_ok, push_partition_scoped_expressions,
};
use crate::graph::command::{ObjectName, name_ok};
use crate::graph::id::ExpressionId;
use crate::graph::origin::Origin;

/// `TRUNCATE TABLE` write command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Truncate {
    pub table: ObjectName,
    pub partition: Vec<PartitionItem>,
}

impl Truncate {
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
            table: self.table.clone(),
            partition: map_partition_items(self.partition.as_slice(), expression_map, origin)?,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table) && partition_items_ok(graph, self.partition.as_slice())
    }
}
