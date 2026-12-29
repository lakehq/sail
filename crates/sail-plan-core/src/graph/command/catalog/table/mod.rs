// SPDX-License-Identifier: Apache-2.0

pub mod alter;
pub mod clone;
pub mod create;
pub mod definition;

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
pub use crate::graph::command::catalog::table::alter::AlterTable;
pub use crate::graph::command::catalog::table::clone::{CloneTable, TableTemporal};
pub use crate::graph::command::catalog::table::create::CreateTable;
use crate::graph::command::catalog::table::definition::{
    TableColumnDefinition, are_table_columns_valid,
};
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::{
    PartitionItem, are_partition_items_valid, map_partition_items,
    push_partition_scoped_expressions,
};
use crate::graph::command::{
    ColumnPath, ObjectName, is_column_path_valid, is_name_valid, is_optional_column_path_valid,
    is_optional_name_valid, is_optional_symbol_valid, is_relation_valid, is_symbol_valid,
    map_relation,
};
use crate::graph::id::{ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowTables {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowTableExtended {
    pub database: Option<ObjectName>,
    pub pattern: SymbolId,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListTables {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct GetTable {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableExists {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListColumns {
    pub table: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowPartitions {
    pub table: ObjectName,
    pub partition: Vec<PartitionItem>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowTableProperties {
    pub table: ObjectName,
    pub property: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowCreateTable {
    pub table: ObjectName,
    pub as_serde: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeTable {
    pub table: ObjectName,
    pub extended: bool,
    pub partition: Vec<PartitionItem>,
    pub column: Option<ColumnPath>,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeQuery {
    pub query: RelationId,
}

/// Convert a table to a requested storage format (for example `CONVERT TO DELTA`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ConvertTable {
    pub table: ObjectName,
    pub target_format: SymbolId,
    pub collect_stats: bool,
    pub partition_by: Vec<TableColumnDefinition>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DropTable {
    pub table: ObjectName,
    pub if_exists: bool,
    pub purge: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommentOnTable {
    pub table: ObjectName,
    pub value: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommentOnColumn {
    pub column: ColumnPath,
    pub value: Option<SymbolId>,
}

impl ShowTables {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl ShowTableExtended {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database) && is_symbol_valid(graph, self.pattern)
    }
}

impl ListTables {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl GetTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl TableExists {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl ListColumns {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl ShowPartitions {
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
        is_name_valid(graph, &self.table)
            && are_partition_items_valid(graph, self.partition.as_slice())
    }
}

impl ShowTableProperties {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table) && is_optional_symbol_valid(graph, self.property)
    }
}

impl ShowCreateTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl DescribeTable {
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
            extended: self.extended,
            partition: map_partition_items(self.partition.as_slice(), expression_map, origin)?,
            column: self.column.clone(),
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
            && are_partition_items_valid(graph, self.partition.as_slice())
            && is_optional_column_path_valid(graph, &self.column)
    }
}

impl DescribeQuery {
    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            query: map_relation(relation_map, self.query, origin)?,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_relation_valid(graph, self.query)
    }
}

impl ConvertTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
            && is_symbol_valid(graph, self.target_format)
            && are_table_columns_valid(graph, self.partition_by.as_slice())
    }
}

impl DropTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table)
    }
}

impl CommentOnTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.table) && is_optional_symbol_valid(graph, self.value)
    }
}

impl CommentOnColumn {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_column_path_valid(graph, &self.column) && is_optional_symbol_valid(graph, self.value)
    }
}
