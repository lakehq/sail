// SPDX-License-Identifier: Apache-2.0

use sail_catalog::command;
use sail_catalog::provider::{AlterDatabaseOptions, CreateDatabaseOptions, DropDatabaseOptions};
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{AlterDatabaseOperation, CatalogCommand, CommandEffects, PlanGraph};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{
    build_schema_description, command_options, name_parts, optional_name_parts,
    optional_symbol_string, symbol_string, symbol_strings,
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
            command::CatalogCommand::ListCatalogs {
                pattern: optional_symbol_string(graph, c.pattern)?,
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
            command::CatalogCommand::ListDatabases {
                qualifier: optional_name_parts(graph, c.qualifier.as_ref())?,
                pattern: optional_symbol_string(graph, c.pattern)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::GetDatabase(c) => catalog_builder(
            context,
            command::CatalogCommand::GetDatabase {
                database: name_parts(graph, &c.database)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::DatabaseExists(c) => catalog_builder(
            context,
            command::CatalogCommand::DatabaseExists {
                database: name_parts(graph, &c.database)?,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::CreateDatabase(c) => catalog_builder(
            context,
            command::CatalogCommand::CreateDatabase {
                database: name_parts(graph, &c.database)?,
                options: CreateDatabaseOptions {
                    comment: optional_symbol_string(graph, c.comment)?,
                    location: optional_symbol_string(graph, c.location)?,
                    if_not_exists: c.if_not_exists,
                    properties: command_options(graph, &c.properties)?,
                },
            },
            CommandEffects::catalog_only(),
        )?,
        CatalogCommand::AlterDatabase(c) => {
            let options = match &c.operation {
                AlterDatabaseOperation::SetProperties { properties } => {
                    AlterDatabaseOptions::SetProperties {
                        properties: command_options(graph, properties)?,
                    }
                }
                AlterDatabaseOperation::UnsetProperties { keys, if_exists } => {
                    AlterDatabaseOptions::UnsetProperties {
                        keys: symbol_strings(graph, keys)?,
                        if_exists: *if_exists,
                    }
                }
                AlterDatabaseOperation::SetLocation { location } => {
                    AlterDatabaseOptions::SetLocation {
                        location: symbol_string(graph, *location)?,
                    }
                }
            };
            catalog_builder(
                context,
                command::CatalogCommand::AlterDatabase {
                    database: name_parts(graph, &c.database)?,
                    options,
                },
                CommandEffects::catalog_only(),
            )?
        }
        CatalogCommand::DropDatabase(c) => catalog_builder(
            context,
            command::CatalogCommand::DropDatabase {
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
            command::CatalogCommand::DescribeDatabase {
                database: name_parts(graph, &c.database)?,
                extended: c.extended,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::CommentOnDatabase(c) => {
            let options = match optional_symbol_string(graph, c.value)? {
                Some(value) => AlterDatabaseOptions::SetProperties {
                    properties: vec![("comment".to_string(), value)],
                },
                None => AlterDatabaseOptions::UnsetProperties {
                    keys: vec!["comment".to_string()],
                    if_exists: true,
                },
            };
            catalog_builder(
                context,
                command::CatalogCommand::AlterDatabase {
                    database: name_parts(graph, &c.database)?,
                    options,
                },
                CommandEffects::catalog_only(),
            )?
        }
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "unexpected catalog command in namespace service".to_string(),
            ));
        }
    };
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    build_schema_description(&schema, None, effects, req)
}
