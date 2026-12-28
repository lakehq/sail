// SPDX-License-Identifier: Apache-2.0

use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{CommandEffects, DescribeTable, PlanGraph};

use crate::error::PlanServiceResult;
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{make_schema_desc, name_parts};

pub(crate) fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &DescribeTable,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let (schema, effects, builder) = catalog_builder(
        &op.context,
        HostCatalogCommand::DescribeTable {
            redaction: op.config.property_redaction.clone(),
            table: name_parts(graph, &cmd.table)?,
            extended: cmd.extended,
        },
        CommandEffects::read_only(),
    )?;
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    make_schema_desc(&schema, None, effects, req)
}
