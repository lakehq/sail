// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::LogicalPlan;
use sail_catalog::command::CatalogCommand;
use sail_catalog::provider::{AlterDatabaseOptions, CreateDatabaseOptions};
use sail_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;

impl PlanResolver<'_> {
    pub(in super::super) fn resolve_catalog_create_database(
        &self,
        database: spec::ObjectName,
        definition: spec::DatabaseDefinition,
    ) -> PlanResult<LogicalPlan> {
        let spec::DatabaseDefinition {
            if_not_exists,
            comment,
            location,
            properties,
        } = definition;
        let command = CatalogCommand::CreateDatabase {
            database: database.into(),
            options: CreateDatabaseOptions {
                if_not_exists,
                comment,
                location,
                properties,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) fn resolve_catalog_alter_database(
        &self,
        database: spec::ObjectName,
        operation: spec::AlterDatabaseOperation,
    ) -> PlanResult<LogicalPlan> {
        let options = match operation {
            spec::AlterDatabaseOperation::SetProperties { properties } => {
                AlterDatabaseOptions::SetProperties { properties }
            }
            spec::AlterDatabaseOperation::UnsetProperties { keys, if_exists } => {
                AlterDatabaseOptions::UnsetProperties { keys, if_exists }
            }
            spec::AlterDatabaseOperation::SetLocation { location } => {
                AlterDatabaseOptions::SetLocation { location }
            }
        };
        let command = CatalogCommand::AlterDatabase {
            database: database.into(),
            options,
        };
        self.resolve_catalog_command(command)
    }
}
