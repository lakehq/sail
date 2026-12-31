// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::are_table_columns_valid;
use crate::graph::command::catalog::table::{
    CommentOnColumn, CommentOnTable, ConvertTable, DescribeQuery, DescribeTable, DropTable,
    GetTable, ListColumns, ListTables, ShowCreateTable, ShowPartitions, ShowTableExtended,
    ShowTableProperties, ShowTables, TableExists,
};
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::{
    are_partition_items_valid, map_partition_items, push_partition_scoped_expressions,
};
use crate::graph::command::{
    is_column_path_valid, is_name_valid, is_optional_column_path_valid, is_optional_name_valid,
    is_optional_symbol_valid, is_relation_valid, is_symbol_valid, map_relation,
};
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::origin::Origin;

impl ShowTables {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl ShowTableExtended {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database) && is_symbol_valid(graph, self.pattern)
    }
}

impl ListTables {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl GetTable {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl TableExists {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl ListColumns {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl ShowPartitions {
    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        push_partition_scoped_expressions(self.partition.as_slice(), out);
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        let mut i = 0usize;
        while i < self.partition.len() {
            if let Some(expression) = self.partition[i].value {
                out.push(expression);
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
            table: self.table.clone(),
            partition: map_partition_items(self.partition.as_slice(), expression_map, origin)?,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
            && are_partition_items_valid(graph, self.partition.as_slice())
    }
}

impl ShowTableProperties {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table) && is_optional_symbol_valid(graph, self.property)
    }
}

impl ShowCreateTable {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl DescribeTable {
    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        push_partition_scoped_expressions(self.partition.as_slice(), out);
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        let mut i = 0usize;
        while i < self.partition.len() {
            if let Some(expression) = self.partition[i].value {
                out.push(expression);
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
            table: self.table.clone(),
            extended: self.extended,
            partition: map_partition_items(self.partition.as_slice(), expression_map, origin)?,
            column: self.column.clone(),
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
            && are_partition_items_valid(graph, self.partition.as_slice())
            && is_optional_column_path_valid(graph, &self.column)
    }
}

impl DescribeQuery {
    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            query: map_relation(relation_map, self.query, origin)?,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_relation_valid(graph, self.query)
    }
}

impl ConvertTable {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
            && is_symbol_valid(graph, self.target_format)
            && are_table_columns_valid(graph, self.partition_by.as_slice())
    }
}

impl DropTable {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl CommentOnTable {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table) && is_optional_symbol_valid(graph, self.value)
    }
}

impl CommentOnColumn {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_column_path_valid(graph, &self.column) && is_optional_symbol_valid(graph, self.value)
    }
}
