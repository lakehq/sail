// SPDX-License-Identifier: Apache-2.0

pub mod function;
pub mod namespace;
pub mod table;
pub mod view;

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
pub use crate::graph::command::catalog::function::{
    DescribeFunction, DropFunction, FunctionExists, GetFunction, ListFunctions, RefreshFunction,
    RegisterFunction, RegisterTableFunction, ShowFunctions,
};
pub use crate::graph::command::catalog::namespace::{
    AlterDatabase, CommentOnCatalog, CommentOnDatabase, CreateCatalog, CreateDatabase,
    DatabaseExists, DescribeCatalog, DescribeDatabase, DropDatabase, GetDatabase, ListCatalogs,
    ListDatabases,
};
use crate::graph::command::catalog::table::TableTemporal;
pub use crate::graph::command::catalog::table::{
    AlterTable, CloneTable, CommentOnColumn, CommentOnTable, ConvertTable, CreateTable,
    DescribeQuery, DescribeTable, DropTable, GetTable, ListColumns, ListTables, ShowCreateTable,
    ShowPartitions, ShowTableExtended, ShowTableProperties, ShowTables, TableExists,
};
pub use crate::graph::command::catalog::view::{
    AlterView, CreateTemporaryView, CreateView, DropTemporaryView, DropView, ListViews,
};
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::origin::Origin;

/// Commands defining, modifying, and inspecting catalog objects.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CatalogCommand {
    ListCatalogs(ListCatalogs),
    CreateCatalog(CreateCatalog),
    DescribeCatalog(DescribeCatalog),
    CommentOnCatalog(CommentOnCatalog),
    ListDatabases(ListDatabases),
    GetDatabase(GetDatabase),
    DatabaseExists(DatabaseExists),
    CreateDatabase(CreateDatabase),
    AlterDatabase(AlterDatabase),
    DropDatabase(DropDatabase),
    DescribeDatabase(DescribeDatabase),
    CommentOnDatabase(CommentOnDatabase),
    ShowTables(ShowTables),
    ShowTableExtended(ShowTableExtended),
    ListTables(ListTables),
    GetTable(GetTable),
    TableExists(TableExists),
    ListColumns(ListColumns),
    ShowPartitions(ShowPartitions),
    ShowTableProperties(ShowTableProperties),
    ShowCreateTable(ShowCreateTable),
    DescribeTable(DescribeTable),
    DescribeQuery(DescribeQuery),
    CreateTable(CreateTable),
    CloneTable(CloneTable),
    ConvertTable(ConvertTable),
    DropTable(DropTable),
    AlterTable(AlterTable),
    CommentOnTable(CommentOnTable),
    CommentOnColumn(CommentOnColumn),
    ListViews(ListViews),
    CreateView(CreateView),
    DropView(DropView),
    AlterView(AlterView),
    CreateTemporaryView(CreateTemporaryView),
    DropTemporaryView(DropTemporaryView),
    ShowFunctions(ShowFunctions),
    ListFunctions(ListFunctions),
    GetFunction(GetFunction),
    FunctionExists(FunctionExists),
    DescribeFunction(DescribeFunction),
    RegisterFunction(RegisterFunction),
    RegisterTableFunction(RegisterTableFunction),
    RefreshFunction(RefreshFunction),
    DropFunction(DropFunction),
}

impl CatalogCommand {
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        match self {
            CatalogCommand::ListCatalogs(_)
            | CatalogCommand::DescribeCatalog(_)
            | CatalogCommand::ListDatabases(_)
            | CatalogCommand::GetDatabase(_)
            | CatalogCommand::DatabaseExists(_)
            | CatalogCommand::DescribeDatabase(_)
            | CatalogCommand::ShowTables(_)
            | CatalogCommand::ShowTableExtended(_)
            | CatalogCommand::ListTables(_)
            | CatalogCommand::GetTable(_)
            | CatalogCommand::TableExists(_)
            | CatalogCommand::ListColumns(_)
            | CatalogCommand::ShowPartitions(_)
            | CatalogCommand::ShowTableProperties(_)
            | CatalogCommand::ShowCreateTable(_)
            | CatalogCommand::DescribeTable(_)
            | CatalogCommand::DescribeQuery(_)
            | CatalogCommand::ListViews(_)
            | CatalogCommand::ShowFunctions(_)
            | CatalogCommand::ListFunctions(_)
            | CatalogCommand::GetFunction(_)
            | CatalogCommand::FunctionExists(_)
            | CatalogCommand::DescribeFunction(_) => Some(CommandEffects::read_only()),
            CatalogCommand::CreateTemporaryView(_)
            | CatalogCommand::DropTemporaryView(_)
            | CatalogCommand::RegisterFunction(_)
            | CatalogCommand::RegisterTableFunction(_) => Some(CommandEffects::session_only()),
            CatalogCommand::DropFunction(cmd) if cmd.is_temporary => {
                Some(CommandEffects::session_only())
            }
            CatalogCommand::CreateTable(cmd) => cmd.declared_effects(),
            CatalogCommand::CloneTable(_) | CatalogCommand::ConvertTable(_) => {
                Some(CommandEffects::catalog_and_data())
            }
            CatalogCommand::DropTable(_) => None,
            CatalogCommand::CreateCatalog(_)
            | CatalogCommand::CommentOnCatalog(_)
            | CatalogCommand::CreateDatabase(_)
            | CatalogCommand::AlterDatabase(_)
            | CatalogCommand::DropDatabase(_)
            | CatalogCommand::CommentOnDatabase(_)
            | CatalogCommand::AlterTable(_)
            | CatalogCommand::CommentOnTable(_)
            | CatalogCommand::CommentOnColumn(_)
            | CatalogCommand::CreateView(_)
            | CatalogCommand::DropView(_)
            | CatalogCommand::AlterView(_)
            | CatalogCommand::RefreshFunction(_)
            | CatalogCommand::DropFunction(_) => Some(CommandEffects::catalog_only()),
        }
    }

    pub fn default_executable_inputs(&self) -> Vec<RelationId> {
        match self {
            CatalogCommand::CreateTable(cmd) => match &cmd.contents {
                table::create::TableContents::Query(input) => alloc::vec![input.relation],
                table::create::TableContents::Empty | table::create::TableContents::Like(_) => {
                    Vec::new()
                }
            },
            CatalogCommand::ListCatalogs(_)
            | CatalogCommand::CreateCatalog(_)
            | CatalogCommand::DescribeCatalog(_)
            | CatalogCommand::CommentOnCatalog(_)
            | CatalogCommand::ListDatabases(_)
            | CatalogCommand::GetDatabase(_)
            | CatalogCommand::DatabaseExists(_)
            | CatalogCommand::DescribeDatabase(_)
            | CatalogCommand::CreateDatabase(_)
            | CatalogCommand::AlterDatabase(_)
            | CatalogCommand::DropDatabase(_)
            | CatalogCommand::CommentOnDatabase(_)
            | CatalogCommand::ShowTables(_)
            | CatalogCommand::ShowTableExtended(_)
            | CatalogCommand::ListTables(_)
            | CatalogCommand::GetTable(_)
            | CatalogCommand::TableExists(_)
            | CatalogCommand::ListColumns(_)
            | CatalogCommand::ShowPartitions(_)
            | CatalogCommand::ShowTableProperties(_)
            | CatalogCommand::ShowCreateTable(_)
            | CatalogCommand::DescribeTable(_)
            | CatalogCommand::DescribeQuery(_)
            | CatalogCommand::CloneTable(_)
            | CatalogCommand::ConvertTable(_)
            | CatalogCommand::DropTable(_)
            | CatalogCommand::AlterTable(_)
            | CatalogCommand::CommentOnTable(_)
            | CatalogCommand::CommentOnColumn(_)
            | CatalogCommand::ListViews(_)
            | CatalogCommand::CreateView(_)
            | CatalogCommand::DropView(_)
            | CatalogCommand::AlterView(_)
            | CatalogCommand::CreateTemporaryView(_)
            | CatalogCommand::DropTemporaryView(_)
            | CatalogCommand::ShowFunctions(_)
            | CatalogCommand::ListFunctions(_)
            | CatalogCommand::GetFunction(_)
            | CatalogCommand::FunctionExists(_)
            | CatalogCommand::DescribeFunction(_)
            | CatalogCommand::RegisterFunction(_)
            | CatalogCommand::RegisterTableFunction(_)
            | CatalogCommand::RefreshFunction(_)
            | CatalogCommand::DropFunction(_) => Vec::new(),
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        match self {
            CatalogCommand::DescribeQuery(cmd) => out.push(cmd.query),
            CatalogCommand::CreateTable(cmd) => cmd.push_input_relations(out),
            CatalogCommand::CreateView(cmd) => out.push(cmd.input),
            CatalogCommand::CreateTemporaryView(cmd) => out.push(cmd.input),
            CatalogCommand::ListCatalogs(_)
            | CatalogCommand::CreateCatalog(_)
            | CatalogCommand::DescribeCatalog(_)
            | CatalogCommand::CommentOnCatalog(_)
            | CatalogCommand::ListDatabases(_)
            | CatalogCommand::GetDatabase(_)
            | CatalogCommand::DatabaseExists(_)
            | CatalogCommand::DescribeDatabase(_)
            | CatalogCommand::CreateDatabase(_)
            | CatalogCommand::AlterDatabase(_)
            | CatalogCommand::DropDatabase(_)
            | CatalogCommand::CommentOnDatabase(_)
            | CatalogCommand::ShowTables(_)
            | CatalogCommand::ShowTableExtended(_)
            | CatalogCommand::ListTables(_)
            | CatalogCommand::GetTable(_)
            | CatalogCommand::TableExists(_)
            | CatalogCommand::ListColumns(_)
            | CatalogCommand::ShowPartitions(_)
            | CatalogCommand::ShowTableProperties(_)
            | CatalogCommand::ShowCreateTable(_)
            | CatalogCommand::DescribeTable(_)
            | CatalogCommand::CloneTable(_)
            | CatalogCommand::ConvertTable(_)
            | CatalogCommand::DropTable(_)
            | CatalogCommand::AlterTable(_)
            | CatalogCommand::CommentOnTable(_)
            | CatalogCommand::CommentOnColumn(_)
            | CatalogCommand::ListViews(_)
            | CatalogCommand::DropView(_)
            | CatalogCommand::AlterView(_)
            | CatalogCommand::DropTemporaryView(_)
            | CatalogCommand::ShowFunctions(_)
            | CatalogCommand::ListFunctions(_)
            | CatalogCommand::GetFunction(_)
            | CatalogCommand::FunctionExists(_)
            | CatalogCommand::DescribeFunction(_)
            | CatalogCommand::RegisterFunction(_)
            | CatalogCommand::RegisterTableFunction(_)
            | CatalogCommand::RefreshFunction(_)
            | CatalogCommand::DropFunction(_) => {}
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            CatalogCommand::ShowPartitions(cmd) => cmd.push_scoped_expressions(out),
            CatalogCommand::DescribeTable(cmd) => cmd.push_scoped_expressions(out),
            CatalogCommand::CloneTable(cmd) => cmd.push_scoped_expressions(out),
            CatalogCommand::AlterTable(cmd) => cmd.push_scoped_expressions(out),
            CatalogCommand::ListCatalogs(_)
            | CatalogCommand::CreateCatalog(_)
            | CatalogCommand::DescribeCatalog(_)
            | CatalogCommand::CommentOnCatalog(_)
            | CatalogCommand::ListDatabases(_)
            | CatalogCommand::GetDatabase(_)
            | CatalogCommand::DatabaseExists(_)
            | CatalogCommand::DescribeDatabase(_)
            | CatalogCommand::CreateDatabase(_)
            | CatalogCommand::AlterDatabase(_)
            | CatalogCommand::DropDatabase(_)
            | CatalogCommand::CommentOnDatabase(_)
            | CatalogCommand::ShowTables(_)
            | CatalogCommand::ShowTableExtended(_)
            | CatalogCommand::ListTables(_)
            | CatalogCommand::GetTable(_)
            | CatalogCommand::TableExists(_)
            | CatalogCommand::ListColumns(_)
            | CatalogCommand::ShowTableProperties(_)
            | CatalogCommand::ShowCreateTable(_)
            | CatalogCommand::DescribeQuery(_)
            | CatalogCommand::CreateTable(_)
            | CatalogCommand::ConvertTable(_)
            | CatalogCommand::DropTable(_)
            | CatalogCommand::CommentOnTable(_)
            | CatalogCommand::CommentOnColumn(_)
            | CatalogCommand::ListViews(_)
            | CatalogCommand::CreateView(_)
            | CatalogCommand::DropView(_)
            | CatalogCommand::AlterView(_)
            | CatalogCommand::CreateTemporaryView(_)
            | CatalogCommand::DropTemporaryView(_)
            | CatalogCommand::ShowFunctions(_)
            | CatalogCommand::ListFunctions(_)
            | CatalogCommand::GetFunction(_)
            | CatalogCommand::FunctionExists(_)
            | CatalogCommand::DescribeFunction(_)
            | CatalogCommand::RegisterFunction(_)
            | CatalogCommand::RegisterTableFunction(_)
            | CatalogCommand::RefreshFunction(_)
            | CatalogCommand::DropFunction(_) => {}
        }
    }

    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId], cursor: &mut usize) {
        match self {
            CatalogCommand::ShowPartitions(cmd) => {
                crate::graph::command::write::partition::apply_partition_scoped_expressions(
                    cmd.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            CatalogCommand::DescribeTable(cmd) => {
                crate::graph::command::write::partition::apply_partition_scoped_expressions(
                    cmd.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            CatalogCommand::CloneTable(cmd) => {
                if let Some(temporal) = &mut cmd.temporal {
                    match temporal {
                        TableTemporal::Version { value } | TableTemporal::Timestamp { value } => {
                            if *cursor < replacements.len() {
                                *value = replacements[*cursor];
                            }
                            *cursor += 1;
                        }
                    }
                }
            }
            CatalogCommand::AlterTable(cmd) => {
                if let table::alter::AlterTableOperation::AddCheckConstraint {
                    expression, ..
                } = &mut cmd.operation
                {
                    if *cursor < replacements.len() {
                        *expression = replacements[*cursor];
                    }
                    *cursor += 1;
                }
            }
            CatalogCommand::ListCatalogs(_)
            | CatalogCommand::CreateCatalog(_)
            | CatalogCommand::DescribeCatalog(_)
            | CatalogCommand::CommentOnCatalog(_)
            | CatalogCommand::ListDatabases(_)
            | CatalogCommand::GetDatabase(_)
            | CatalogCommand::DatabaseExists(_)
            | CatalogCommand::DescribeDatabase(_)
            | CatalogCommand::CreateDatabase(_)
            | CatalogCommand::AlterDatabase(_)
            | CatalogCommand::DropDatabase(_)
            | CatalogCommand::CommentOnDatabase(_)
            | CatalogCommand::ShowTables(_)
            | CatalogCommand::ShowTableExtended(_)
            | CatalogCommand::ListTables(_)
            | CatalogCommand::GetTable(_)
            | CatalogCommand::TableExists(_)
            | CatalogCommand::ListColumns(_)
            | CatalogCommand::ShowTableProperties(_)
            | CatalogCommand::ShowCreateTable(_)
            | CatalogCommand::DescribeQuery(_)
            | CatalogCommand::CreateTable(_)
            | CatalogCommand::ConvertTable(_)
            | CatalogCommand::DropTable(_)
            | CatalogCommand::CommentOnTable(_)
            | CatalogCommand::CommentOnColumn(_)
            | CatalogCommand::ListViews(_)
            | CatalogCommand::CreateView(_)
            | CatalogCommand::DropView(_)
            | CatalogCommand::AlterView(_)
            | CatalogCommand::CreateTemporaryView(_)
            | CatalogCommand::DropTemporaryView(_)
            | CatalogCommand::ShowFunctions(_)
            | CatalogCommand::ListFunctions(_)
            | CatalogCommand::GetFunction(_)
            | CatalogCommand::FunctionExists(_)
            | CatalogCommand::DescribeFunction(_)
            | CatalogCommand::RegisterFunction(_)
            | CatalogCommand::RegisterTableFunction(_)
            | CatalogCommand::RefreshFunction(_)
            | CatalogCommand::DropFunction(_) => {}
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            CatalogCommand::ShowPartitions(cmd) => cmd.push_all_expressions(out),
            CatalogCommand::DescribeTable(cmd) => cmd.push_all_expressions(out),
            CatalogCommand::CloneTable(cmd) => cmd.push_all_expressions(out),
            CatalogCommand::AlterTable(cmd) => cmd.push_all_expressions(out),
            CatalogCommand::ListCatalogs(_)
            | CatalogCommand::CreateCatalog(_)
            | CatalogCommand::DescribeCatalog(_)
            | CatalogCommand::CommentOnCatalog(_)
            | CatalogCommand::ListDatabases(_)
            | CatalogCommand::GetDatabase(_)
            | CatalogCommand::DatabaseExists(_)
            | CatalogCommand::DescribeDatabase(_)
            | CatalogCommand::CreateDatabase(_)
            | CatalogCommand::AlterDatabase(_)
            | CatalogCommand::DropDatabase(_)
            | CatalogCommand::CommentOnDatabase(_)
            | CatalogCommand::ShowTables(_)
            | CatalogCommand::ShowTableExtended(_)
            | CatalogCommand::ListTables(_)
            | CatalogCommand::GetTable(_)
            | CatalogCommand::TableExists(_)
            | CatalogCommand::ListColumns(_)
            | CatalogCommand::ShowTableProperties(_)
            | CatalogCommand::ShowCreateTable(_)
            | CatalogCommand::DescribeQuery(_)
            | CatalogCommand::CreateTable(_)
            | CatalogCommand::ConvertTable(_)
            | CatalogCommand::DropTable(_)
            | CatalogCommand::CommentOnTable(_)
            | CatalogCommand::CommentOnColumn(_)
            | CatalogCommand::ListViews(_)
            | CatalogCommand::CreateView(_)
            | CatalogCommand::DropView(_)
            | CatalogCommand::AlterView(_)
            | CatalogCommand::CreateTemporaryView(_)
            | CatalogCommand::DropTemporaryView(_)
            | CatalogCommand::ShowFunctions(_)
            | CatalogCommand::ListFunctions(_)
            | CatalogCommand::GetFunction(_)
            | CatalogCommand::FunctionExists(_)
            | CatalogCommand::DescribeFunction(_)
            | CatalogCommand::RegisterFunction(_)
            | CatalogCommand::RegisterTableFunction(_)
            | CatalogCommand::RefreshFunction(_)
            | CatalogCommand::DropFunction(_) => {}
        }
    }

    pub fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            CatalogCommand::ShowPartitions(cmd) => Ok(CatalogCommand::ShowPartitions(
                cmd.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::DescribeTable(cmd) => Ok(CatalogCommand::DescribeTable(
                cmd.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::DescribeQuery(cmd) => Ok(CatalogCommand::DescribeQuery(
                cmd.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::CreateTable(cmd) => Ok(CatalogCommand::CreateTable(
                cmd.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::CloneTable(cmd) => Ok(CatalogCommand::CloneTable(
                cmd.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::AlterTable(cmd) => Ok(CatalogCommand::AlterTable(
                cmd.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::CreateView(cmd) => Ok(CatalogCommand::CreateView(
                cmd.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::CreateTemporaryView(cmd) => Ok(CatalogCommand::CreateTemporaryView(
                cmd.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::ListCatalogs(cmd) => Ok(CatalogCommand::ListCatalogs(*cmd)),
            CatalogCommand::CreateCatalog(cmd) => Ok(CatalogCommand::CreateCatalog(cmd.clone())),
            CatalogCommand::DescribeCatalog(cmd) => {
                Ok(CatalogCommand::DescribeCatalog(cmd.clone()))
            }
            CatalogCommand::CommentOnCatalog(cmd) => {
                Ok(CatalogCommand::CommentOnCatalog(cmd.clone()))
            }
            CatalogCommand::ListDatabases(cmd) => Ok(CatalogCommand::ListDatabases(cmd.clone())),
            CatalogCommand::GetDatabase(cmd) => Ok(CatalogCommand::GetDatabase(cmd.clone())),
            CatalogCommand::DatabaseExists(cmd) => Ok(CatalogCommand::DatabaseExists(cmd.clone())),
            CatalogCommand::DescribeDatabase(cmd) => {
                Ok(CatalogCommand::DescribeDatabase(cmd.clone()))
            }
            CatalogCommand::CreateDatabase(cmd) => Ok(CatalogCommand::CreateDatabase(cmd.clone())),
            CatalogCommand::AlterDatabase(cmd) => Ok(CatalogCommand::AlterDatabase(cmd.clone())),
            CatalogCommand::DropDatabase(cmd) => Ok(CatalogCommand::DropDatabase(cmd.clone())),
            CatalogCommand::CommentOnDatabase(cmd) => {
                Ok(CatalogCommand::CommentOnDatabase(cmd.clone()))
            }
            CatalogCommand::ShowTables(cmd) => Ok(CatalogCommand::ShowTables(cmd.clone())),
            CatalogCommand::ShowTableExtended(cmd) => {
                Ok(CatalogCommand::ShowTableExtended(cmd.clone()))
            }
            CatalogCommand::ListTables(cmd) => Ok(CatalogCommand::ListTables(cmd.clone())),
            CatalogCommand::GetTable(cmd) => Ok(CatalogCommand::GetTable(cmd.clone())),
            CatalogCommand::TableExists(cmd) => Ok(CatalogCommand::TableExists(cmd.clone())),
            CatalogCommand::ListColumns(cmd) => Ok(CatalogCommand::ListColumns(cmd.clone())),
            CatalogCommand::ShowTableProperties(cmd) => {
                Ok(CatalogCommand::ShowTableProperties(cmd.clone()))
            }
            CatalogCommand::ShowCreateTable(cmd) => {
                Ok(CatalogCommand::ShowCreateTable(cmd.clone()))
            }
            CatalogCommand::ConvertTable(cmd) => Ok(CatalogCommand::ConvertTable(cmd.clone())),
            CatalogCommand::DropTable(cmd) => Ok(CatalogCommand::DropTable(cmd.clone())),
            CatalogCommand::CommentOnTable(cmd) => Ok(CatalogCommand::CommentOnTable(cmd.clone())),
            CatalogCommand::CommentOnColumn(cmd) => {
                Ok(CatalogCommand::CommentOnColumn(cmd.clone()))
            }
            CatalogCommand::ListViews(cmd) => Ok(CatalogCommand::ListViews(cmd.clone())),
            CatalogCommand::DropView(cmd) => Ok(CatalogCommand::DropView(cmd.clone())),
            CatalogCommand::AlterView(cmd) => Ok(CatalogCommand::AlterView(cmd.clone())),
            CatalogCommand::DropTemporaryView(cmd) => Ok(CatalogCommand::DropTemporaryView(*cmd)),
            CatalogCommand::ShowFunctions(cmd) => Ok(CatalogCommand::ShowFunctions(cmd.clone())),
            CatalogCommand::ListFunctions(cmd) => Ok(CatalogCommand::ListFunctions(cmd.clone())),
            CatalogCommand::GetFunction(cmd) => Ok(CatalogCommand::GetFunction(cmd.clone())),
            CatalogCommand::FunctionExists(cmd) => Ok(CatalogCommand::FunctionExists(cmd.clone())),
            CatalogCommand::DescribeFunction(cmd) => {
                Ok(CatalogCommand::DescribeFunction(cmd.clone()))
            }
            CatalogCommand::RegisterFunction(cmd) => Ok(CatalogCommand::RegisterFunction(*cmd)),
            CatalogCommand::RegisterTableFunction(cmd) => {
                Ok(CatalogCommand::RegisterTableFunction(*cmd))
            }
            CatalogCommand::RefreshFunction(cmd) => {
                Ok(CatalogCommand::RefreshFunction(cmd.clone()))
            }
            CatalogCommand::DropFunction(cmd) => Ok(CatalogCommand::DropFunction(cmd.clone())),
        }
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            CatalogCommand::ListCatalogs(cmd) => cmd.is_valid(graph),
            CatalogCommand::CreateCatalog(cmd) => cmd.is_valid(graph),
            CatalogCommand::DescribeCatalog(cmd) => cmd.is_valid(graph),
            CatalogCommand::CommentOnCatalog(cmd) => cmd.is_valid(graph),
            CatalogCommand::ListDatabases(cmd) => cmd.is_valid(graph),
            CatalogCommand::GetDatabase(cmd) => cmd.is_valid(graph),
            CatalogCommand::DatabaseExists(cmd) => cmd.is_valid(graph),
            CatalogCommand::CreateDatabase(cmd) => cmd.is_valid(graph),
            CatalogCommand::AlterDatabase(cmd) => cmd.is_valid(graph),
            CatalogCommand::DropDatabase(cmd) => cmd.is_valid(graph),
            CatalogCommand::DescribeDatabase(cmd) => cmd.is_valid(graph),
            CatalogCommand::CommentOnDatabase(cmd) => cmd.is_valid(graph),
            CatalogCommand::ShowTables(cmd) => cmd.is_valid(graph),
            CatalogCommand::ShowTableExtended(cmd) => cmd.is_valid(graph),
            CatalogCommand::ListTables(cmd) => cmd.is_valid(graph),
            CatalogCommand::GetTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::TableExists(cmd) => cmd.is_valid(graph),
            CatalogCommand::ListColumns(cmd) => cmd.is_valid(graph),
            CatalogCommand::ShowPartitions(cmd) => cmd.is_valid(graph),
            CatalogCommand::ShowTableProperties(cmd) => cmd.is_valid(graph),
            CatalogCommand::ShowCreateTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::DescribeTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::DescribeQuery(cmd) => cmd.is_valid(graph),
            CatalogCommand::CreateTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::CloneTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::ConvertTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::DropTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::AlterTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::CommentOnTable(cmd) => cmd.is_valid(graph),
            CatalogCommand::CommentOnColumn(cmd) => cmd.is_valid(graph),
            CatalogCommand::ListViews(cmd) => cmd.is_valid(graph),
            CatalogCommand::CreateView(cmd) => cmd.is_valid(graph),
            CatalogCommand::DropView(cmd) => cmd.is_valid(graph),
            CatalogCommand::AlterView(cmd) => cmd.is_valid(graph),
            CatalogCommand::CreateTemporaryView(cmd) => cmd.is_valid(graph),
            CatalogCommand::DropTemporaryView(cmd) => cmd.is_valid(graph),
            CatalogCommand::ShowFunctions(cmd) => cmd.is_valid(graph),
            CatalogCommand::ListFunctions(cmd) => cmd.is_valid(graph),
            CatalogCommand::GetFunction(cmd) => cmd.is_valid(graph),
            CatalogCommand::FunctionExists(cmd) => cmd.is_valid(graph),
            CatalogCommand::DescribeFunction(cmd) => cmd.is_valid(graph),
            CatalogCommand::RegisterFunction(cmd) => cmd.is_valid(graph),
            CatalogCommand::RegisterTableFunction(cmd) => cmd.is_valid(graph),
            CatalogCommand::RefreshFunction(cmd) => cmd.is_valid(graph),
            CatalogCommand::DropFunction(cmd) => cmd.is_valid(graph),
        }
    }
}
