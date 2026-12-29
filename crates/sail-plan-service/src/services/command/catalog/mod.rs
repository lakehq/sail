// SPDX-License-Identifier: Apache-2.0

pub(crate) mod function;
pub(crate) mod namespace;
pub(crate) mod table;
pub(crate) mod view;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_common_datafusion::catalog::ManagedLocationReservation;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CatalogCommand, CommandEffects, CommandId, PlanGraph};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::diagnostics::OriginMap;
use crate::error::PlanServiceResult;
use crate::operation::PlanningOperation;
use crate::services::command::noop_prepare_response;

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    origins: &mut OriginMap,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    cmd: &CatalogCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    match cmd {
        CatalogCommand::ListCatalogs(_)
        | CatalogCommand::CreateCatalog(_)
        | CatalogCommand::DescribeCatalog(_)
        | CatalogCommand::CommentOnCatalog(_)
        | CatalogCommand::ListDatabases(_)
        | CatalogCommand::GetDatabase(_)
        | CatalogCommand::DatabaseExists(_)
        | CatalogCommand::CreateDatabase(_)
        | CatalogCommand::AlterDatabase(_)
        | CatalogCommand::DropDatabase(_)
        | CatalogCommand::DescribeDatabase(_)
        | CatalogCommand::CommentOnDatabase(_) => {
            namespace::resolve(op, graph, site, scope_id, cmd)
        }
        CatalogCommand::ShowTables(_)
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
        | CatalogCommand::CreateTable(_)
        | CatalogCommand::CloneTable(_)
        | CatalogCommand::ConvertTable(_)
        | CatalogCommand::DropTable(_)
        | CatalogCommand::AlterTable(_)
        | CatalogCommand::CommentOnTable(_)
        | CatalogCommand::CommentOnColumn(_) => {
            table::resolve(op, graph, origins, command_id, site, scope_id, cmd).await
        }
        CatalogCommand::ListViews(_)
        | CatalogCommand::CreateView(_)
        | CatalogCommand::DropView(_)
        | CatalogCommand::AlterView(_)
        | CatalogCommand::CreateTemporaryView(_)
        | CatalogCommand::DropTemporaryView(_) => {
            view::resolve(op, graph, origins, site, scope_id, cmd).await
        }
        CatalogCommand::ShowFunctions(_)
        | CatalogCommand::ListFunctions(_)
        | CatalogCommand::GetFunction(_)
        | CatalogCommand::FunctionExists(_)
        | CatalogCommand::DescribeFunction(_)
        | CatalogCommand::RegisterFunction(_)
        | CatalogCommand::RegisterTableFunction(_)
        | CatalogCommand::RefreshFunction(_)
        | CatalogCommand::DropFunction(_) => function::resolve(op, graph, site, scope_id, cmd),
    }
}

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    _site: u32,
    _scope_id: u32,
    round: u8,
    cmd: &CatalogCommand,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    match cmd {
        CatalogCommand::ShowPartitions(c) => {
            table::analyze_show_partitions(op, graph, command_id, round, c).await
        }
        CatalogCommand::CreateTable(c) => {
            table::create::analyze(op, graph, command_id, round, c).await
        }
        CatalogCommand::AlterTable(c) => table::alter::analyze(op, graph, command_id, c).await,
        CatalogCommand::CloneTable(c) => table::clone::analyze(op, graph, c),
        CatalogCommand::CreateView(c) => view::analyze_create_view(graph, c),
        CatalogCommand::CreateTemporaryView(c) => view::analyze_create_temporary_view(graph, c),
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
        | CatalogCommand::DescribeTable(_)
        | CatalogCommand::DescribeQuery(_)
        | CatalogCommand::ConvertTable(_)
        | CatalogCommand::DropTable(_)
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
        | CatalogCommand::DropFunction(_) => Ok(ExternalCommandAnalysis::done()),
    }
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    for_explain: bool,
    cmd: &CatalogCommand,
) -> PlanServiceResult<CommandPrepareResponse> {
    match cmd {
        CatalogCommand::CreateView(c) => view::prepare_create_view(op, graph, site, scope_id, c),
        CatalogCommand::CreateTemporaryView(c) => {
            view::prepare_create_temp_view(op, graph, site, scope_id, c)
        }
        CatalogCommand::CreateTable(c) => {
            table::create::prepare(op, graph, site, scope_id, for_explain, c).await
        }
        CatalogCommand::CloneTable(c) => table::clone::prepare(op, graph, site, scope_id, c).await,
        CatalogCommand::ShowPartitions(c) => {
            table::prepare_show_partitions(op, graph, site, scope_id, c).await
        }
        CatalogCommand::AlterTable(c) => {
            table::alter::prepare(op, graph, command_id, site, scope_id, c).await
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
        | CatalogCommand::DescribeTable(_)
        | CatalogCommand::DescribeQuery(_)
        | CatalogCommand::ConvertTable(_)
        | CatalogCommand::DropTable(_)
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
        | CatalogCommand::DropFunction(_) => Ok(noop_prepare_response()),
    }
}

pub(crate) fn catalog_builder(
    context: &SessionContext,
    command: HostCatalogCommand,
    effects: CommandEffects,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffects,
    Arc<dyn PinnedPlanBuilder>,
)> {
    catalog_builder_with_reservation(context, command, effects, None)
}

pub(crate) fn catalog_builder_with_reservation(
    context: &SessionContext,
    command: HostCatalogCommand,
    effects: CommandEffects,
    reservation: Option<ManagedLocationReservation>,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffects,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let schema = command.schema(context)?;
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(StaticCatalogCommandBuilder {
        command,
        schema: Arc::clone(&schema),
        reservation,
    });
    Ok((schema, effects, builder))
}

struct StaticCatalogCommandBuilder {
    command: HostCatalogCommand,
    schema: Arc<arrow_schema::Schema>,
    reservation: Option<ManagedLocationReservation>,
}

#[async_trait]
impl PinnedPlanBuilder for StaticCatalogCommandBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(
            CatalogCommandExec::new(self.command.clone(), Arc::clone(&self.schema))
                .with_reservation(self.reservation.clone()),
        ))
    }
}
