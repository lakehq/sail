// SPDX-License-Identifier: Apache-2.0

use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_catalog::provider::{AlterDatabaseOptions, CreateDatabaseOptions, DropDatabaseOptions};
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{AlterDatabaseOp, CatalogCommand, CommandEffects, PlanGraph};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{
    cmd_options, make_schema_desc, name_parts, opt_name_parts, sym_opt, sym_str, sym_vec,
};

pub(crate) fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &CatalogCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    let (schema, effects, builder) = match cmd {
        CatalogCommand::ListCatalogs(c) => catalog_builder(
            context,
            HostCatalogCommand::ListCatalogs {
                pattern: sym_opt(graph, c.pattern)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::CreateCatalog(_) => {
            return Err(PlanServiceError::Unsupported(
                "CREATE CATALOG is not yet supported in unified planner".to_string(),
            ));
        }
        CatalogCommand::DescribeCatalog(_) => {
            return Err(PlanServiceError::Unsupported(
                "DESCRIBE CATALOG is not yet supported in unified planner".to_string(),
            ));
        }
        CatalogCommand::CommentOnCatalog(_) => {
            return Err(PlanServiceError::Unsupported(
                "COMMENT ON CATALOG is not yet supported in unified planner".to_string(),
            ));
        }
        CatalogCommand::ListDatabases(c) => catalog_builder(
            context,
            HostCatalogCommand::ListDatabases {
                qualifier: opt_name_parts(graph, c.qualifier.as_ref())?,
                pattern: sym_opt(graph, c.pattern)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::GetDatabase(c) => catalog_builder(
            context,
            HostCatalogCommand::GetDatabase {
                database: name_parts(graph, &c.database)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::DatabaseExists(c) => catalog_builder(
            context,
            HostCatalogCommand::DatabaseExists {
                database: name_parts(graph, &c.database)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::CreateDatabase(c) => catalog_builder(
            context,
            HostCatalogCommand::CreateDatabase {
                database: name_parts(graph, &c.database)?,
                options: CreateDatabaseOptions {
                    comment: sym_opt(graph, c.comment)?,
                    location: sym_opt(graph, c.location)?,
                    if_not_exists: c.if_not_exists,
                    properties: cmd_options(graph, &c.properties)?,
                },
            },
            CommandEffects::catalog_only(),
        )?,
        CatalogCommand::AlterDatabase(c) => {
            let options = match &c.operation {
                AlterDatabaseOp::SetProperties { properties } => {
                    AlterDatabaseOptions::SetProperties {
                        properties: cmd_options(graph, properties)?,
                    }
                }
                AlterDatabaseOp::UnsetProperties { keys, if_exists } => {
                    AlterDatabaseOptions::UnsetProperties {
                        keys: sym_vec(graph, keys)?,
                        if_exists: *if_exists,
                    }
                }
                AlterDatabaseOp::SetLocation { location } => AlterDatabaseOptions::SetLocation {
                    location: sym_str(graph, *location)?,
                },
            };
            catalog_builder(
                context,
                HostCatalogCommand::AlterDatabase {
                    database: name_parts(graph, &c.database)?,
                    options,
                },
                CommandEffects::catalog_only(),
            )?
        }
        CatalogCommand::DropDatabase(c) => catalog_builder(
            context,
            HostCatalogCommand::DropDatabase {
                database: name_parts(graph, &c.database)?,
                options: DropDatabaseOptions {
                    if_exists: c.if_exists,
                    cascade: c.cascade,
                },
            },
            CommandEffects::catalog_only(),
        )?,
        CatalogCommand::DescribeDatabase(c) => catalog_builder(
            context,
            HostCatalogCommand::DescribeDatabase {
                database: name_parts(graph, &c.database)?,
                extended: c.extended,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::CommentOnDatabase(_) => {
            return Err(PlanServiceError::Unsupported(
                "COMMENT ON DATABASE is not yet supported in unified planner".to_string(),
            ));
        }
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "unexpected catalog command in namespace service".to_string(),
            ));
        }
    };
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    make_schema_desc(&schema, None, effects, req)
}
