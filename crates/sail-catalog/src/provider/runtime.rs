// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::sync::Arc;

use sail_common::runtime::HandleExt;
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};
use tokio::runtime::Handle;

use super::{
    AlterTableOptions, CatalogCacheInvalidator, CatalogPorts, CatalogProvider,
    CreateDatabaseOptions, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, Namespace,
};
use crate::error::{CatalogError, CatalogResult};

pub struct RuntimeAwareCatalogProvider<P: CatalogProvider> {
    inner: Arc<P>,
    handle: Handle,
}

impl<P: CatalogProvider> RuntimeAwareCatalogProvider<P> {
    pub fn try_new<F>(initializer: F, handle: Handle) -> CatalogResult<Self>
    where
        F: FnOnce() -> CatalogResult<P>,
    {
        let _guard = handle.enter();
        let inner = Arc::new(initializer()?);
        Ok(Self { inner, handle })
    }
}

impl<P: CatalogProvider + 'static> RuntimeAwareCatalogProvider<P> {
    async fn run_read<T, F, Fut>(&self, op: &'static str, f: F) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<P>) -> Fut + Send + 'static,
        Fut: Future<Output = CatalogResult<T>> + Send,
    {
        let inner = Arc::clone(&self.inner);
        self.handle
            .run(async move { f(inner).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {op}: {e}")))?
    }

    async fn run_write<T, F, Fut>(&self, op: &'static str, f: F) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<P>) -> Fut + Send + 'static,
        Fut: Future<Output = CatalogResult<T>> + Send,
    {
        let inner = Arc::clone(&self.inner);
        self.handle
            .spawn_detached(async move { f(inner).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {op}: {e}")))?
    }

    async fn run_commit<T, F, Fut>(&self, f: F) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<P>) -> Fut + Send + 'static,
        Fut: Future<Output = CatalogResult<T>> + Send,
    {
        let inner = Arc::clone(&self.inner);
        self.handle
            .spawn_detached(async move { f(inner).await })
            .await
            .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }
}

#[async_trait::async_trait]
impl<P: CatalogProvider + 'static> CatalogProvider for RuntimeAwareCatalogProvider<P> {
    fn get_name(&self) -> &str {
        self.inner.get_name()
    }

    fn default_namespace(&self) -> Namespace {
        self.inner.default_namespace()
    }

    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        self.inner.canonical_namespace(database)
    }

    fn is_session_local(&self) -> bool {
        self.inner.is_session_local()
    }

    fn case_insensitive_identifiers(&self) -> bool {
        self.inner.case_insensitive_identifiers()
    }

    fn ports(&self) -> CatalogPorts<'_> {
        self.inner.ports()
    }

    fn execution_runtime(&self) -> Option<&Handle> {
        Some(&self.handle)
    }

    fn cache_invalidator(&self) -> Option<CatalogCacheInvalidator> {
        self.inner.cache_invalidator()
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let database = database.clone();
        self.run_write("create_database", move |inner| async move {
            inner.create_database(&database, options).await
        })
        .await
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let database = database.clone();
        self.run_read("get_database", move |inner| async move {
            inner.get_database(&database).await
        })
        .await
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let prefix = prefix.cloned();
        self.run_read("list_databases", move |inner| async move {
            inner.list_databases(prefix.as_ref()).await
        })
        .await
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        self.run_write("drop_database", move |inner| async move {
            inner.drop_database(&database, options).await
        })
        .await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let table = table.to_string();
        if options.mode.is_replace() {
            self.run_commit(move |inner| async move {
                inner.create_table(&database, &table, options).await
            })
            .await
        } else {
            self.run_write("create_table", move |inner| async move {
                inner.create_table(&database, &table, options).await
            })
            .await
        }
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let table = table.to_string();
        self.run_read("get_table", move |inner| async move {
            inner.get_table(&database, &table).await
        })
        .await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let database = database.clone();
        self.run_read("list_tables", move |inner| async move {
            inner.list_tables(&database).await
        })
        .await
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("drop_table", move |inner| async move {
            inner.drop_table(&database, &table, options).await
        })
        .await
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        let destination_database = destination_database.clone();
        let destination_table = destination_table.to_string();
        self.run_write("rename_table", move |inner| async move {
            inner
                .rename_table(&database, &table, &destination_database, &destination_table)
                .await
        })
        .await
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("alter_table", move |inner| async move {
            inner.alter_table(&database, &table, options).await
        })
        .await
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let view = view.to_string();
        self.run_write("create_view", move |inner| async move {
            inner.create_view(&database, &view, options).await
        })
        .await
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let view = view.to_string();
        self.run_read("get_view", move |inner| async move {
            inner.get_view(&database, &view).await
        })
        .await
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let database = database.clone();
        self.run_read("list_views", move |inner| async move {
            inner.list_views(&database).await
        })
        .await
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let view = view.to_string();
        self.run_write("drop_view", move |inner| async move {
            inner.drop_view(&database, &view, options).await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use sail_common_datafusion::catalog::TableStorageCredentials;

    use super::*;
    use crate::lakehouse::TableStorageCredentialsRequest;
    use crate::provider::{CatalogProviderPortExt, CredentialVendorPort};

    struct DummySessionLocalCatalog {
        session_local: bool,
        vended_credentials: bool,
    }

    #[async_trait::async_trait]
    impl CredentialVendorPort for DummySessionLocalCatalog {
        fn vended_credentials_enabled(&self) -> bool {
            self.vended_credentials
        }

        async fn get_table_storage_credentials(
            &self,
            _database: &Namespace,
            _table: &str,
            _request: TableStorageCredentialsRequest,
        ) -> CatalogResult<Option<TableStorageCredentials>> {
            Ok(None)
        }
    }

    #[async_trait::async_trait]
    impl CatalogProvider for DummySessionLocalCatalog {
        fn get_name(&self) -> &str {
            "dummy"
        }

        fn is_session_local(&self) -> bool {
            self.session_local
        }

        fn ports(&self) -> CatalogPorts<'_> {
            CatalogPorts {
                credential_vendor: Some(self),
                ..Default::default()
            }
        }

        async fn create_database(
            &self,
            _database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unimplemented!()
        }

        async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
            unimplemented!()
        }

        async fn list_databases(
            &self,
            _prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unimplemented!()
        }

        async fn drop_database(
            &self,
            _database: &Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn create_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn get_table(
            &self,
            _database: &Namespace,
            _table: &str,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unimplemented!()
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn create_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unimplemented!()
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_runtime_aware_catalog_provider_forwards_is_session_local() -> CatalogResult<()> {
        let handle = Handle::current();
        let local = RuntimeAwareCatalogProvider::try_new(
            || {
                Ok(DummySessionLocalCatalog {
                    session_local: true,
                    vended_credentials: false,
                })
            },
            handle.clone(),
        )?;
        assert!(local.is_session_local());
        assert!(!local.ports().vended_credentials_enabled());
        let shared = RuntimeAwareCatalogProvider::try_new(
            || {
                Ok(DummySessionLocalCatalog {
                    session_local: false,
                    vended_credentials: true,
                })
            },
            handle,
        )?;
        assert!(!shared.is_session_local());
        assert!(shared.ports().vended_credentials_enabled());
        Ok(())
    }

    struct BlockingCreateCatalog {
        started: Arc<tokio::sync::Notify>,
        proceed: Arc<tokio::sync::Notify>,
        completed: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl CatalogProvider for BlockingCreateCatalog {
        fn get_name(&self) -> &str {
            "blocking"
        }

        async fn create_database(
            &self,
            _database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unimplemented!()
        }

        async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
            unimplemented!()
        }

        async fn list_databases(
            &self,
            _prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unimplemented!()
        }

        async fn drop_database(
            &self,
            _database: &Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn create_table(
            &self,
            database: &Namespace,
            table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            self.started.notify_one();
            self.proceed.notified().await;
            self.completed.notify_one();
            Ok(TableStatus {
                catalog: Some("blocking".to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: sail_common_datafusion::catalog::TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "parquet".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
                catalog_metadata: vec![],
            })
        }

        async fn get_table(
            &self,
            _database: &Namespace,
            _table: &str,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unimplemented!()
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn create_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unimplemented!()
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }
    }

    fn test_create_options(mode: crate::provider::CreateTableMode) -> CreateTableOptions {
        CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        }
    }

    #[tokio::test]
    async fn test_create_table_with_credentials_replace_is_cancel_safe_commit() -> CatalogResult<()>
    {
        let ns = Namespace::try_from(vec!["db"])?;

        // 1. Dropping the caller future during replace still runs detached commit to completion.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let proceed_c = Arc::clone(&proceed);
        let completed_c = Arc::clone(&completed);
        let provider = Arc::new(RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed: proceed_c,
                    completed: completed_c,
                })
            },
            Handle::current(),
        )?);
        let mut fut = Box::pin(provider.create_table_with_credentials_via_port(
            &ns,
            "tbl",
            test_create_options(crate::provider::CreateTableMode::CreateOrReplace),
        ));
        tokio::select! {
            _ = &mut fut => return Err(CatalogError::Internal("unexpected early completion".to_string())),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        completed.notified().await;

        // 2. Runtime task cancellation maps `is_replace()` modes to `CommitStateUnknown`,
        //    whereas non-replace `Create` maps to `External`.
        let replace_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let replace_provider = Arc::new(RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed,
                    completed,
                })
            },
            replace_rt.handle().clone(),
        )?);
        let replace_task = tokio::spawn({
            let ns = ns.clone();
            async move {
                replace_provider
                    .create_table_with_credentials_via_port(
                        &ns,
                        "tbl",
                        test_create_options(crate::provider::CreateTableMode::Replace),
                    )
                    .await
            }
        });
        started.notified().await;
        replace_rt.shutdown_background();
        let replace_res = replace_task
            .await
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        assert!(matches!(
            replace_res,
            Err(CatalogError::CommitStateUnknown(_))
        ));

        let create_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let create_provider = Arc::new(RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed,
                    completed,
                })
            },
            create_rt.handle().clone(),
        )?);
        let create_task = tokio::spawn(async move {
            create_provider
                .create_table_with_credentials_via_port(
                    &ns,
                    "tbl",
                    test_create_options(crate::provider::CreateTableMode::Create),
                )
                .await
        });
        started.notified().await;
        create_rt.shutdown_background();
        let create_res = create_task
            .await
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        assert!(matches!(create_res, Err(CatalogError::External(_))));

        Ok(())
    }
}
