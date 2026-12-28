// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common_datafusion::catalog::DatabaseStatus;

use crate::error::CatalogResult;
use crate::manager::CatalogManager;
use crate::provider::{
    AlterDatabaseOptions, CreateDatabaseOptions, DropDatabaseOptions, Namespace,
};
use crate::utils::{match_pattern, quote_names_if_needed};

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
        let _ = provider.get_database(&database).await?;
        self.state()?.default_database = database;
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
                let _ = provider.get_database(&database).await?;
                database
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
        provider.get_database(&database).await
    }

    /// Gets the database status for a given qualifier.
    /// The qualifier is the table name parts except the last part (the table name itself).
    /// If the qualifier is empty, the default database is used.
    pub async fn get_database_by_qualifier<T: AsRef<str>>(
        &self,
        qualifier: &[T],
    ) -> CatalogResult<DatabaseStatus> {
        let (provider, database) = self.resolve_database_by_qualifier(qualifier)?;
        provider.get_database(&database).await
    }

    pub async fn list_databases<T: AsRef<str>>(
        &self,
        qualifier: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let (provider, prefix) = self.resolve_optional_database(qualifier)?;
        Ok(provider
            .list_databases(prefix.as_ref())
            .await?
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
        let (provider, database) = self.resolve_database(database)?;
        provider.create_database(&database, options).await
    }

    pub async fn drop_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let (provider, database) = self.resolve_database(database)?;
        provider.drop_database(&database, options).await
    }

    pub async fn alter_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let (provider, database) = self.resolve_database(database)?;
        provider.alter_database(&database, options).await
    }
}
