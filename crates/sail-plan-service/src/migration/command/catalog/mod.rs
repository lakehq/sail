// SPDX-License-Identifier: Apache-2.0

mod function;
mod namespace;
mod table;
mod view;

use sail_common::spec;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_catalog_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::ListCatalogs { .. }
            | spec::CommandNode::CreateCatalog { .. }
            | spec::CommandNode::DescribeCatalog { .. }
            | spec::CommandNode::CommentOnCatalog { .. }
            | spec::CommandNode::ListDatabases { .. }
            | spec::CommandNode::GetDatabase { .. }
            | spec::CommandNode::DatabaseExists { .. }
            | spec::CommandNode::CreateDatabase { .. }
            | spec::CommandNode::AlterDatabase { .. }
            | spec::CommandNode::DropDatabase { .. }
            | spec::CommandNode::DescribeDatabase { .. }
            | spec::CommandNode::CommentOnDatabase { .. } => {
                self.translate_namespace_command(node, plan_id)
            }
            spec::CommandNode::ShowTables { .. }
            | spec::CommandNode::ShowTableExtended { .. }
            | spec::CommandNode::ListTables { .. }
            | spec::CommandNode::GetTable { .. }
            | spec::CommandNode::TableExists { .. }
            | spec::CommandNode::ListColumns { .. }
            | spec::CommandNode::ShowPartitions { .. }
            | spec::CommandNode::ShowTableProperties { .. }
            | spec::CommandNode::ShowCreateTable { .. }
            | spec::CommandNode::DescribeTable { .. }
            | spec::CommandNode::DescribeQuery { .. }
            | spec::CommandNode::CreateTable { .. }
            | spec::CommandNode::CreateTableAsSelect { .. }
            | spec::CommandNode::CreateTableLike { .. }
            | spec::CommandNode::CloneTable { .. }
            | spec::CommandNode::ConvertToDelta { .. }
            | spec::CommandNode::DropTable { .. }
            | spec::CommandNode::AlterTable { .. }
            | spec::CommandNode::CommentOnTable { .. }
            | spec::CommandNode::CommentOnColumn { .. } => {
                self.translate_table_command(node, plan_id)
            }
            spec::CommandNode::ListViews { .. }
            | spec::CommandNode::CreateView { .. }
            | spec::CommandNode::DropView { .. }
            | spec::CommandNode::AlterView { .. }
            | spec::CommandNode::CreateTemporaryView { .. }
            | spec::CommandNode::DropTemporaryView { .. } => {
                self.translate_view_command(node, plan_id)
            }
            spec::CommandNode::ShowFunctions { .. }
            | spec::CommandNode::ListFunctions { .. }
            | spec::CommandNode::GetFunction { .. }
            | spec::CommandNode::FunctionExists { .. }
            | spec::CommandNode::DescribeFunction { .. }
            | spec::CommandNode::RegisterFunction(_)
            | spec::CommandNode::RegisterTableFunction(_)
            | spec::CommandNode::RefreshFunction { .. }
            | spec::CommandNode::DropFunction { .. } => {
                self.translate_function_command(node, plan_id)
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in catalog translation".to_string(),
            )),
        }
    }
}
