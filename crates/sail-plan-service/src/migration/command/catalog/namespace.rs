// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    AlterDatabase, AlterDatabaseOperation, CatalogCommand, CommandKind, CommentOnCatalog,
    CommentOnDatabase, CreateCatalog, CreateDatabase, DatabaseExists, DescribeCatalog,
    DescribeDatabase, DropDatabase, GetDatabase, ListCatalogs, ListDatabases,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_namespace_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::ListCatalogs { pattern } => {
                let origin = self.origins.record("ListCatalogs", plan_id);
                let pattern = self.intern_optional_string(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListCatalogs(ListCatalogs { pattern })),
                    origin,
                )
            }
            spec::CommandNode::CreateCatalog {
                catalog,
                definition,
            } => {
                let origin = self.origins.record("CreateCatalog", plan_id);
                let catalog = self.intern(catalog.as_ref())?;
                let options = self.intern_command_options(&definition.options)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateCatalog(CreateCatalog {
                        catalog,
                        options,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeCatalog { catalog, extended } => {
                let origin = self.origins.record("DescribeCatalog", plan_id);
                let catalog = self.intern_name(catalog)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeCatalog(DescribeCatalog {
                        catalog,
                        extended: *extended,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CommentOnCatalog { catalog, value } => {
                let origin = self.origins.record("CommentOnCatalog", plan_id);
                let catalog = self.intern_name(catalog)?;
                let value = self.intern_optional_string(value.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnCatalog(CommentOnCatalog {
                        catalog,
                        value,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ListDatabases { qualifier, pattern } => {
                let origin = self.origins.record("ListDatabases", plan_id);
                let qualifier = self.intern_optional_name(qualifier.as_ref())?;
                let pattern = self.intern_optional_string(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListDatabases(ListDatabases {
                        qualifier,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::GetDatabase { database } => {
                let origin = self.origins.record("GetDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::GetDatabase(GetDatabase { database })),
                    origin,
                )
            }
            spec::CommandNode::DatabaseExists { database } => {
                let origin = self.origins.record("DatabaseExists", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DatabaseExists(DatabaseExists {
                        database,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateDatabase {
                database,
                definition,
            } => {
                let origin = self.origins.record("CreateDatabase", plan_id);
                let database = self.intern_name(database)?;
                let comment = self.intern_optional_string(definition.comment.as_deref())?;
                let location = self.intern_optional_string(definition.location.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateDatabase(CreateDatabase {
                        database,
                        if_not_exists: definition.if_not_exists,
                        comment,
                        location,
                        properties,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AlterDatabase {
                database,
                operation,
            } => {
                let origin = self.origins.record("AlterDatabase", plan_id);
                let database = self.intern_name(database)?;
                let operation = match operation {
                    spec::AlterDatabaseOperation::SetProperties { properties } => {
                        AlterDatabaseOperation::SetProperties {
                            properties: self.intern_command_options(properties)?,
                        }
                    }
                    spec::AlterDatabaseOperation::UnsetProperties { keys, if_exists } => {
                        let mut mapped = Vec::with_capacity(keys.len());
                        for key in keys {
                            mapped.push(self.intern(key)?);
                        }
                        AlterDatabaseOperation::UnsetProperties {
                            keys: mapped,
                            if_exists: *if_exists,
                        }
                    }
                    spec::AlterDatabaseOperation::SetLocation { location } => {
                        AlterDatabaseOperation::SetLocation {
                            location: self.intern(location)?,
                        }
                    }
                };
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::AlterDatabase(AlterDatabase {
                        database,
                        operation,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropDatabase {
                database,
                if_exists,
                cascade,
            } => {
                let origin = self.origins.record("DropDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropDatabase(DropDatabase {
                        database,
                        if_exists: *if_exists,
                        cascade: *cascade,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeDatabase { database, extended } => {
                let origin = self.origins.record("DescribeDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeDatabase(DescribeDatabase {
                        database,
                        extended: *extended,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CommentOnDatabase { database, value } => {
                let origin = self.origins.record("CommentOnDatabase", plan_id);
                let database = self.intern_name(database)?;
                let value = self.intern_optional_string(value.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnDatabase(CommentOnDatabase {
                        database,
                        value,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in namespace translation".to_string(),
            )),
        }
    }
}
