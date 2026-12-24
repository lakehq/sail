// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common_datafusion::catalog::DatabaseStatus;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
use crate::manager::case::{
    find_case_insensitive_database_status_in_provider, is_not_found_or_remote_404,
};
use crate::provider::{
    AlterDatabaseOptions, CreateDatabaseOptions, DropDatabaseOptions, Namespace,
};
use crate::utils::{match_pattern, quote_names_if_needed, quote_namespace_if_needed};

impl CatalogManager {
    pub fn default_database(&self) -> CatalogResult<Namespace> {
        Ok(self.state()?.default_database.clone())
    }

    /// Sets the default database for the current session.
    /// An error is returned if the database does not exist in the default catalog.
    /// Note that even if this method succeeds, the default database may still become
    /// invalid if the database is dropped externally. In this case, subsequent calls
    /// that refer to the default database will return an error.
    pub async fn set_default_database<T: Into<Arc<str>>>(
        &self,
        database: Vec<T>,
    ) -> CatalogResult<()> {
        let database: Namespace = database.try_into()?;
        // Here we lock the state twice, first to get the default catalog provider,
        // and then to set the default database.
        // We do not hold the lock while validating the existence of the default database
        // via an async method call to the catalog provider.
        // This logic is not atomic, but it is acceptable since the database may be
        // modified externally anyway.
        // (We do not use the Tokio mutex since the ability to hold the lock
        // across await points is mostly not needed for the catalog manager.)
        //
        // We could have set the default database without validating its existence,
        // since subsequent calls that refer to the default database will report the error
        // anyway if the database does not exist. But here we follow the Spark behavior
        // where a non-existing default database is detected immediately.
        let provider = {
            let state = self.state()?;
            let default_catalog = state.default_catalog.clone();
            state.get_catalog(&default_catalog)?
        };
        let canonical = match provider.get_database(&database).await {
            Ok(_) => database,
            Err(CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                let Some(matched) =
                    find_case_insensitive_database_status_in_provider(&provider, &database).await?
                else {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(&database),
                    ));
                };
                if matched.database.is_empty() {
                    database
                } else {
                    Namespace::try_from(matched.database)?
                }
            }
            Err(e) => return Err(e),
        };
        self.state()?.default_database = canonical;
        Ok(())
    }

    /// Sets the current catalog and database for a name, as `USE` without a keyword does in
    /// Spark. If the first part of the name is a catalog, it becomes the current catalog, and
    /// the other parts are the current database. A catalog name alone keeps the current
    /// database if the catalog is current already, and sets the default database of the
    /// catalog otherwise. A name that does not start with a catalog is a database of the
    /// current catalog.
    pub async fn set_current_namespace(&self, name: Vec<String>) -> CatalogResult<()> {
        let catalog = name.first().and_then(|first| {
            let state = self.state().ok()?;
            let (catalog, provider) = state.catalogs.get_key_value(first.as_str())?;
            Some((Arc::clone(catalog), Arc::clone(provider)))
        });
        let Some((catalog, provider)) = catalog else {
            return self.set_default_database(name).await;
        };
        let database = match &name[1..] {
            [] if catalog == self.default_catalog()? => return Ok(()),
            [] => provider.default_namespace(),
            database => {
                let database: Namespace = database.to_vec().try_into()?;
                match provider.get_database(&database).await {
                    Ok(_) => database,
                    Err(CatalogError::NotFound(_, _))
                        if self.should_resolve_case_insensitively(provider.as_ref()) =>
                    {
                        let Some(matched) =
                            find_case_insensitive_database_status_in_provider(&provider, &database)
                                .await?
                        else {
                            return Err(CatalogError::NotFound(
                                CatalogObject::Database,
                                quote_namespace_if_needed(&database),
                            ));
                        };
                        if matched.database.is_empty() {
                            database
                        } else {
                            Namespace::try_from(matched.database)?
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        let mut state = self.state()?;
        state.default_catalog = catalog;
        state.default_database = database;
        Ok(())
    }

    pub async fn get_database<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<DatabaseStatus> {
        let (provider, database) = self.resolve_database(database)?;
        self.resolve_existing_database_status(&provider, &database)
            .await
    }

    /// Gets the database status for a given qualifier.
    /// The qualifier is the table name parts except the last part (the table name itself).
    /// If the qualifier is empty, the default database is used.
    pub async fn get_database_by_qualifier<T: AsRef<str>>(
        &self,
        qualifier: &[T],
    ) -> CatalogResult<DatabaseStatus> {
        let (provider, database) = self.resolve_database_by_qualifier(qualifier)?;
        self.resolve_existing_database_status(&provider, &database)
            .await
    }

    pub async fn list_databases<T: AsRef<str>>(
        &self,
        qualifier: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let (provider, prefix) = self.resolve_optional_database(qualifier)?;
        let databases = match provider.list_databases(prefix.as_ref()).await {
            Ok(list)
                if !list.is_empty()
                    || prefix.is_none()
                    || !self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                list
            }
            Ok(list) => {
                if let Some(prefix_ns) = prefix.as_ref() {
                    let resolved = match self
                        .resolve_existing_database_namespace(&provider, prefix_ns)
                        .await?
                    {
                        Some(ns) => Some(ns),
                        None => {
                            self.resolve_case_insensitive_database_prefix(&provider, prefix_ns)
                                .await?
                        }
                    };
                    if let Some(resolved) = resolved
                        && &resolved != prefix_ns
                    {
                        provider.list_databases(Some(&resolved)).await?
                    } else {
                        list
                    }
                } else {
                    list
                }
            }
            Err(err)
                if is_not_found_or_remote_404(&err)
                    && self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(prefix_ns) = prefix.as_ref() {
                    let resolved = match self
                        .resolve_existing_database_namespace(&provider, prefix_ns)
                        .await?
                    {
                        Some(ns) => Some(ns),
                        None => {
                            self.resolve_case_insensitive_database_prefix(&provider, prefix_ns)
                                .await?
                        }
                    };
                    if let Some(resolved) = resolved
                        && &resolved != prefix_ns
                    {
                        provider.list_databases(Some(&resolved)).await?
                    } else {
                        return Err(err);
                    }
                } else {
                    return Err(err);
                }
            }
            Err(e) => return Err(e),
        };
        Ok(databases
            .into_iter()
            .filter(|x| match_pattern(quote_names_if_needed(&x.database).as_str(), pattern))
            .collect())
    }

    pub async fn create_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        // TODO: Add options["owner"] = current user name
        //  https://github.com/apache/spark/blob/3d18fe1927f140b7f2429c7b88e5156a6e9155d7/core/src/main/scala/org/apache/spark/util/Utils.scala#L2429-L2443
        let (provider, mut database) = self.resolve_database(database)?;
        if self.should_resolve_case_insensitively(provider.as_ref()) {
            match self
                .resolve_existing_database_status(&provider, &database)
                .await
            {
                Ok(existing) => {
                    if options.if_not_exists {
                        return Ok(existing);
                    }
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Database,
                        quote_namespace_if_needed(&database),
                    ));
                }
                Err(CatalogError::NotFound(_, _)) => {
                    // For multi-level namespaces, first check if the target itself already
                    // appears as an unmaterialized ancestor prefix of an existing descendant
                    // (e.g. `CREATE DATABASE A_SPLIT` when `a_split.b_child` exists); otherwise
                    // resolve the longest existing ancestor prefix case-insensitively
                    // (e.g. `CREATE DATABASE myroot.mid.leaf` attaches under existing `MyRoot`).
                    if let Some(resolved_prefix) = self
                        .resolve_case_insensitive_database_prefix(&provider, &database)
                        .await?
                    {
                        database = resolved_prefix;
                    } else if !database.tail.is_empty() {
                        for prefix_len in (1..=database.tail.len()).rev() {
                            let parent = Namespace {
                                head: Arc::clone(&database.head),
                                tail: database.tail[..prefix_len - 1].to_vec(),
                            };
                            let resolved_parent = match self
                                .resolve_existing_database_namespace(&provider, &parent)
                                .await?
                            {
                                Some(ns) => Some(ns),
                                None => {
                                    self.resolve_case_insensitive_database_prefix(
                                        &provider, &parent,
                                    )
                                    .await?
                                }
                            };
                            if let Some(resolved_parent) = resolved_parent {
                                let mut parts: Vec<Arc<str>> = resolved_parent.into();
                                parts
                                    .extend(database.tail[prefix_len - 1..].iter().map(Arc::clone));
                                database = Namespace::try_from(parts)?;
                                break;
                            }
                        }
                    }
                }
                Err(CatalogError::Forbidden(_) | CatalogError::Unauthorized(_)) => {}
                Err(e) => return Err(e),
            }
        }
        provider.create_database(&database, options).await
    }

    pub async fn drop_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let (provider, database) = self.resolve_database(database)?;
        if self.should_resolve_case_insensitively(provider.as_ref()) {
            let exact_options = DropDatabaseOptions {
                if_exists: false,
                cascade: options.cascade,
            };
            return match provider.drop_database(&database, exact_options).await {
                Ok(()) => Ok(()),
                Err(err) if is_not_found_or_remote_404(&err) => {
                    match self
                        .resolve_existing_database_namespace(&provider, &database)
                        .await?
                    {
                        Some(resolved) if resolved != database => {
                            provider.drop_database(&resolved, options).await
                        }
                        _ if options.if_exists => Ok(()),
                        _ => Err(err),
                    }
                }
                Err(e) => Err(e),
            };
        }
        provider.drop_database(&database, options).await
    }

    pub async fn alter_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let (provider, database) = self.resolve_database(database)?;
        match provider.alter_database(&database, options.clone()).await {
            Ok(()) => Ok(()),
            Err(err)
                if is_not_found_or_remote_404(&err)
                    && self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(resolved) = self
                    .resolve_existing_database_namespace(&provider, &database)
                    .await?
                    && resolved != database
                {
                    provider.alter_database(&resolved, options).await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }
}
