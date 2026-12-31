// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::{
    AlterTableOperation, CatalogCommand, TableContents, TableTemporal,
};
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::apply_partition_scoped_expressions;
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::origin::Origin;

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
            CatalogCommand::DropFunction(command) if command.is_temporary => {
                Some(CommandEffects::session_only())
            }
            CatalogCommand::CreateTable(command) => command.declared_effects(),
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
            CatalogCommand::CreateTable(command) => match &command.contents {
                TableContents::Query(input) => vec![input.relation],
                TableContents::Empty | TableContents::Like(_) => Vec::new(),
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
            CatalogCommand::DescribeQuery(command) => out.push(command.query),
            CatalogCommand::CreateTable(command) => command.push_input_relations(out),
            CatalogCommand::CreateView(command) => out.push(command.input),
            CatalogCommand::CreateTemporaryView(command) => out.push(command.input),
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

    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            CatalogCommand::ShowPartitions(command) => command.push_scoped_expressions(out),
            CatalogCommand::DescribeTable(command) => command.push_scoped_expressions(out),
            CatalogCommand::CloneTable(command) => command.push_scoped_expressions(out),
            CatalogCommand::AlterTable(command) => command.push_scoped_expressions(out),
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

    pub(crate) fn apply_scoped_expressions(
        &mut self,
        replacements: &[ExpressionId],
        cursor: &mut usize,
    ) {
        match self {
            CatalogCommand::ShowPartitions(command) => {
                apply_partition_scoped_expressions(
                    command.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            CatalogCommand::DescribeTable(command) => {
                apply_partition_scoped_expressions(
                    command.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            CatalogCommand::CloneTable(command) => {
                if let Some(temporal) = &mut command.temporal {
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
            CatalogCommand::AlterTable(command) => {
                if let AlterTableOperation::AddCheckConstraint { expression, .. } =
                    &mut command.operation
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

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            CatalogCommand::ShowPartitions(command) => command.push_all_expressions(out),
            CatalogCommand::DescribeTable(command) => command.push_all_expressions(out),
            CatalogCommand::CloneTable(command) => command.push_all_expressions(out),
            CatalogCommand::AlterTable(command) => command.push_all_expressions(out),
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

    pub(crate) fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            CatalogCommand::ShowPartitions(command) => Ok(CatalogCommand::ShowPartitions(
                command.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::DescribeTable(command) => Ok(CatalogCommand::DescribeTable(
                command.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::DescribeQuery(command) => Ok(CatalogCommand::DescribeQuery(
                command.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::CreateTable(command) => Ok(CatalogCommand::CreateTable(
                command.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::CloneTable(command) => Ok(CatalogCommand::CloneTable(
                command.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::AlterTable(command) => Ok(CatalogCommand::AlterTable(
                command.remap_expressions(expression_map, origin)?,
            )),
            CatalogCommand::CreateView(command) => Ok(CatalogCommand::CreateView(
                command.remap_relations(relation_map, origin)?,
            )),
            CatalogCommand::CreateTemporaryView(command) => Ok(
                CatalogCommand::CreateTemporaryView(command.remap_relations(relation_map, origin)?),
            ),
            CatalogCommand::ListCatalogs(command) => Ok(CatalogCommand::ListCatalogs(*command)),
            CatalogCommand::CreateCatalog(command) => {
                Ok(CatalogCommand::CreateCatalog(command.clone()))
            }
            CatalogCommand::DescribeCatalog(command) => {
                Ok(CatalogCommand::DescribeCatalog(command.clone()))
            }
            CatalogCommand::CommentOnCatalog(command) => {
                Ok(CatalogCommand::CommentOnCatalog(command.clone()))
            }
            CatalogCommand::ListDatabases(command) => {
                Ok(CatalogCommand::ListDatabases(command.clone()))
            }
            CatalogCommand::GetDatabase(command) => {
                Ok(CatalogCommand::GetDatabase(command.clone()))
            }
            CatalogCommand::DatabaseExists(command) => {
                Ok(CatalogCommand::DatabaseExists(command.clone()))
            }
            CatalogCommand::DescribeDatabase(command) => {
                Ok(CatalogCommand::DescribeDatabase(command.clone()))
            }
            CatalogCommand::CreateDatabase(command) => {
                Ok(CatalogCommand::CreateDatabase(command.clone()))
            }
            CatalogCommand::AlterDatabase(command) => {
                Ok(CatalogCommand::AlterDatabase(command.clone()))
            }
            CatalogCommand::DropDatabase(command) => {
                Ok(CatalogCommand::DropDatabase(command.clone()))
            }
            CatalogCommand::CommentOnDatabase(command) => {
                Ok(CatalogCommand::CommentOnDatabase(command.clone()))
            }
            CatalogCommand::ShowTables(command) => Ok(CatalogCommand::ShowTables(command.clone())),
            CatalogCommand::ShowTableExtended(command) => {
                Ok(CatalogCommand::ShowTableExtended(command.clone()))
            }
            CatalogCommand::ListTables(command) => Ok(CatalogCommand::ListTables(command.clone())),
            CatalogCommand::GetTable(command) => Ok(CatalogCommand::GetTable(command.clone())),
            CatalogCommand::TableExists(command) => {
                Ok(CatalogCommand::TableExists(command.clone()))
            }
            CatalogCommand::ListColumns(command) => {
                Ok(CatalogCommand::ListColumns(command.clone()))
            }
            CatalogCommand::ShowTableProperties(command) => {
                Ok(CatalogCommand::ShowTableProperties(command.clone()))
            }
            CatalogCommand::ShowCreateTable(command) => {
                Ok(CatalogCommand::ShowCreateTable(command.clone()))
            }
            CatalogCommand::ConvertTable(command) => {
                Ok(CatalogCommand::ConvertTable(command.clone()))
            }
            CatalogCommand::DropTable(command) => Ok(CatalogCommand::DropTable(command.clone())),
            CatalogCommand::CommentOnTable(command) => {
                Ok(CatalogCommand::CommentOnTable(command.clone()))
            }
            CatalogCommand::CommentOnColumn(command) => {
                Ok(CatalogCommand::CommentOnColumn(command.clone()))
            }
            CatalogCommand::ListViews(command) => Ok(CatalogCommand::ListViews(command.clone())),
            CatalogCommand::DropView(command) => Ok(CatalogCommand::DropView(command.clone())),
            CatalogCommand::AlterView(command) => Ok(CatalogCommand::AlterView(command.clone())),
            CatalogCommand::DropTemporaryView(command) => {
                Ok(CatalogCommand::DropTemporaryView(*command))
            }
            CatalogCommand::ShowFunctions(command) => {
                Ok(CatalogCommand::ShowFunctions(command.clone()))
            }
            CatalogCommand::ListFunctions(command) => {
                Ok(CatalogCommand::ListFunctions(command.clone()))
            }
            CatalogCommand::GetFunction(command) => {
                Ok(CatalogCommand::GetFunction(command.clone()))
            }
            CatalogCommand::FunctionExists(command) => {
                Ok(CatalogCommand::FunctionExists(command.clone()))
            }
            CatalogCommand::DescribeFunction(command) => {
                Ok(CatalogCommand::DescribeFunction(command.clone()))
            }
            CatalogCommand::RegisterFunction(command) => {
                Ok(CatalogCommand::RegisterFunction(*command))
            }
            CatalogCommand::RegisterTableFunction(command) => {
                Ok(CatalogCommand::RegisterTableFunction(*command))
            }
            CatalogCommand::RefreshFunction(command) => {
                Ok(CatalogCommand::RefreshFunction(command.clone()))
            }
            CatalogCommand::DropFunction(command) => {
                Ok(CatalogCommand::DropFunction(command.clone()))
            }
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            CatalogCommand::ListCatalogs(command) => command.is_valid(graph),
            CatalogCommand::CreateCatalog(command) => command.is_valid(graph),
            CatalogCommand::DescribeCatalog(command) => command.is_valid(graph),
            CatalogCommand::CommentOnCatalog(command) => command.is_valid(graph),
            CatalogCommand::ListDatabases(command) => command.is_valid(graph),
            CatalogCommand::GetDatabase(command) => command.is_valid(graph),
            CatalogCommand::DatabaseExists(command) => command.is_valid(graph),
            CatalogCommand::CreateDatabase(command) => command.is_valid(graph),
            CatalogCommand::AlterDatabase(command) => command.is_valid(graph),
            CatalogCommand::DropDatabase(command) => command.is_valid(graph),
            CatalogCommand::DescribeDatabase(command) => command.is_valid(graph),
            CatalogCommand::CommentOnDatabase(command) => command.is_valid(graph),
            CatalogCommand::ShowTables(command) => command.is_valid(graph),
            CatalogCommand::ShowTableExtended(command) => command.is_valid(graph),
            CatalogCommand::ListTables(command) => command.is_valid(graph),
            CatalogCommand::GetTable(command) => command.is_valid(graph),
            CatalogCommand::TableExists(command) => command.is_valid(graph),
            CatalogCommand::ListColumns(command) => command.is_valid(graph),
            CatalogCommand::ShowPartitions(command) => command.is_valid(graph),
            CatalogCommand::ShowTableProperties(command) => command.is_valid(graph),
            CatalogCommand::ShowCreateTable(command) => command.is_valid(graph),
            CatalogCommand::DescribeTable(command) => command.is_valid(graph),
            CatalogCommand::DescribeQuery(command) => command.is_valid(graph),
            CatalogCommand::CreateTable(command) => command.is_valid(graph),
            CatalogCommand::CloneTable(command) => command.is_valid(graph),
            CatalogCommand::ConvertTable(command) => command.is_valid(graph),
            CatalogCommand::DropTable(command) => command.is_valid(graph),
            CatalogCommand::AlterTable(command) => command.is_valid(graph),
            CatalogCommand::CommentOnTable(command) => command.is_valid(graph),
            CatalogCommand::CommentOnColumn(command) => command.is_valid(graph),
            CatalogCommand::ListViews(command) => command.is_valid(graph),
            CatalogCommand::CreateView(command) => command.is_valid(graph),
            CatalogCommand::DropView(command) => command.is_valid(graph),
            CatalogCommand::AlterView(command) => command.is_valid(graph),
            CatalogCommand::CreateTemporaryView(command) => command.is_valid(graph),
            CatalogCommand::DropTemporaryView(command) => command.is_valid(graph),
            CatalogCommand::ShowFunctions(command) => command.is_valid(graph),
            CatalogCommand::ListFunctions(command) => command.is_valid(graph),
            CatalogCommand::GetFunction(command) => command.is_valid(graph),
            CatalogCommand::FunctionExists(command) => command.is_valid(graph),
            CatalogCommand::DescribeFunction(command) => command.is_valid(graph),
            CatalogCommand::RegisterFunction(command) => command.is_valid(graph),
            CatalogCommand::RegisterTableFunction(command) => command.is_valid(graph),
            CatalogCommand::RefreshFunction(command) => command.is_valid(graph),
            CatalogCommand::DropFunction(command) => command.is_valid(graph),
        }
    }
}
