// SPDX-License-Identifier: Apache-2.0

pub mod alter;
pub mod clone;
pub mod create;
pub mod definition;

use alloc::vec::Vec;

pub use self::alter::AlterTable;
pub use self::clone::{CloneTable, TableTemporal};
pub use self::create::CreateTable;
use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::{TableColumnDef, all_table_cols_ok};
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::{
    PartitionItem, map_partition_items, partition_items_ok, push_partition_scoped_expressions,
};
use crate::graph::command::{
    ColumnPath, ObjectName, column_path_ok, map_rel, name_ok, opt_column_path_ok, opt_name_ok,
    opt_sym_ok, rel_ok, sym_ok,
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
    pub partition_by: Vec<TableColumnDef>,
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
        opt_name_ok(graph, &self.database) && opt_sym_ok(graph, self.pattern)
    }
}

impl ShowTableExtended {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_name_ok(graph, &self.database) && sym_ok(graph, self.pattern)
    }
}

impl ListTables {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_name_ok(graph, &self.database) && opt_sym_ok(graph, self.pattern)
    }
}

impl GetTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table)
    }
}

impl TableExists {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table)
    }
}

impl ListColumns {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table)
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
        name_ok(graph, &self.table) && partition_items_ok(graph, self.partition.as_slice())
    }
}

impl ShowTableProperties {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table) && opt_sym_ok(graph, self.property)
    }
}

impl ShowCreateTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table)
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
        name_ok(graph, &self.table)
            && partition_items_ok(graph, self.partition.as_slice())
            && opt_column_path_ok(graph, &self.column)
    }
}

impl DescribeQuery {
    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            query: map_rel(relation_map, self.query, origin)?,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        rel_ok(graph, self.query)
    }
}

impl ConvertTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table)
            && sym_ok(graph, self.target_format)
            && all_table_cols_ok(graph, self.partition_by.as_slice())
    }
}

impl DropTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table)
    }
}

impl CommentOnTable {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.table) && opt_sym_ok(graph, self.value)
    }
}

impl CommentOnColumn {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        column_path_ok(graph, &self.column) && opt_sym_ok(graph, self.value)
    }
}
