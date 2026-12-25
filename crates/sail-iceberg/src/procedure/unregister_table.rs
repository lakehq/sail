// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureCall;

use super::arguments::{required_string, table_name};

pub(super) async fn execute(
    ctx: &Arc<TaskContext>,
    call: &LakeProcedureCall,
) -> Result<RecordBatch> {
    let manager = ctx.extension::<CatalogManager>()?;
    let target = table_name(&required_string(&call.invocation, "table")?)?;
    if target.first() != Some(&call.catalog) {
        return plan_err!("Unregister target must belong to the procedure catalog");
    }

    let catalog_error = |error: CatalogError| DataFusionError::External(Box::new(error));
    let unregistered = manager
        .unregister_iceberg_table_with_eviction(ctx.as_ref(), &target)
        .await
        .map_err(catalog_error)?;

    Ok(RecordBatch::try_new(
        call.invocation.procedure.schema(),
        vec![
            Arc::new(StringArray::from(vec![unregistered.metadata_location])),
            Arc::new(Int64Array::from(vec![unregistered.current_snapshot_id])),
        ],
    )?)
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use sail_catalog::error::{CatalogError, CatalogResult};
    use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use sail_catalog::provider::{
        AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableOptions,
        CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
        UnregisteredIcebergTable,
    };
    use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};
    use sail_common_datafusion::extension::SessionExtensionAccessor;
    use sail_common_datafusion::lakeprocedure::{
        LakeProcedureCall, LakeProcedureInvocation, LakeProcedureInvocationId, LakeProcedureValue,
    };
    use sail_object_store::{
        TableOwnerKey, VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
    };
    use tokio::sync::Notify;
    use url::Url;

    use super::execute;
    use crate::procedure::descriptor::IcebergProcedureType;

    struct BlockingUnregisterCatalog {
        started: Arc<Notify>,
        proceed: Arc<Notify>,
    }

    #[async_trait]
    impl CatalogProvider for BlockingUnregisterCatalog {
        fn get_name(&self) -> &str {
            "sail"
        }

        async fn create_database(
            &self,
            _: &Namespace,
            _: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn list_databases(
            &self,
            _: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn create_table(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn drop_table(
            &self,
            _: &Namespace,
            _: &str,
            _: DropTableOptions,
        ) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn alter_table(
            &self,
            _: &Namespace,
            _: &str,
            _: AlterTableOptions,
        ) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn create_view(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn unregister_iceberg_table(
            &self,
            _: &Namespace,
            _: &str,
        ) -> CatalogResult<UnregisteredIcebergTable> {
            self.started.notify_one();
            self.proceed.notified().await;
            Ok(UnregisteredIcebergTable {
                metadata_location: "s3://bucket/db/t1/metadata/v1.metadata.json".to_string(),
                current_snapshot_id: Some(7),
            })
        }
    }

    #[tokio::test]
    async fn unregister_table_evicts_credentials_when_caller_cancels_mid_flight() {
        let started = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());
        let provider = Arc::new(BlockingUnregisterCatalog {
            started: Arc::clone(&started),
            proceed: Arc::clone(&proceed),
        });
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: std::iter::once((
                    "sail".to_string(),
                    provider as Arc<dyn CatalogProvider>,
                ))
                .collect(),
                default_catalog: "sail".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .unwrap(),
        );
        let location = "s3://bucket/db/t1";
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let runtime = Arc::new(RuntimeEnv::default());
        runtime.register_object_store(&Url::parse(location).unwrap(), Arc::new(InMemory::new()));
        let stores = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Generic(Arc::clone(&runtime.object_store_registry)),
            factory,
        ));
        let owner = TableOwnerKey::new("sail", &["db".to_string()], "t1", false);
        drop(
            stores
                .bind_table_id(&owner, None, Some(location), 1)
                .await
                .unwrap(),
        );
        assert!(stores.has_table_bindings());

        let config = SessionConfig::new()
            .with_extension(Arc::clone(&manager))
            .with_extension(Arc::clone(&stores));
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .build();
        let ctx = state.task_ctx();
        assert!(ctx.extension::<VendedObjectStores>().is_ok());

        let call = LakeProcedureCall {
            invocation_id: LakeProcedureInvocationId("test-unregister".to_string()),
            catalog: "sail".to_string(),
            namespace: vec!["system".to_string()],
            lake_source: "iceberg".to_string(),
            target: None,
            invocation: LakeProcedureInvocation {
                procedure: IcebergProcedureType::UnregisterTable.descriptor().unwrap(),
                arguments: vec![LakeProcedureValue::Utf8("sail.db.t1".to_string())],
            },
        };

        let mut fut = Box::pin(execute(&ctx, &call));
        tokio::select! {
            _ = &mut fut => panic!("unexpected early completion"),
            () = started.notified() => {}
        }
        // Cancel the caller future while the unregister RPC is in flight.
        drop(fut);
        // Allow the spawned task to finish and verify vended credentials are still evicted.
        proceed.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while stores.has_table_bindings() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok(),
            "vended credentials should still be evicted after caller cancellation"
        );
    }

    struct CaseInsensitiveUnregisterCatalog {
        fail_unknown_on_canonical: bool,
    }

    #[async_trait]
    impl CatalogProvider for CaseInsensitiveUnregisterCatalog {
        fn get_name(&self) -> &str {
            "sail"
        }

        async fn create_database(
            &self,
            _: &Namespace,
            _: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            if database.head.as_ref() == "db" && database.tail.is_empty() {
                Ok(DatabaseStatus {
                    catalog: "sail".to_string(),
                    database: vec!["db".to_string()],
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            } else {
                Err(CatalogError::NotFound(
                    sail_catalog::error::CatalogObject::Database,
                    database.head.to_string(),
                ))
            }
        }

        async fn list_databases(
            &self,
            prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            if prefix.is_some() {
                return Ok(vec![]);
            }
            Ok(vec![DatabaseStatus {
                catalog: "sail".to_string(),
                database: vec!["db".to_string()],
                comment: None,
                location: None,
                properties: vec![],
            }])
        }

        async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn create_table(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            if database.head.as_ref() == "db" && database.tail.is_empty() {
                Ok(vec![TableStatus {
                    catalog: Some("sail".to_string()),
                    database: vec!["db".to_string()],
                    name: "t1".to_string(),
                    kind: sail_common_datafusion::catalog::TableKind::Table {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: Some("s3://bucket/db/t1".to_string()),
                        format: "iceberg".to_string(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        is_external: false,
                        properties: vec![],
                    },
                    catalog_metadata: vec![],
                }])
            } else {
                Err(CatalogError::NotFound(
                    sail_catalog::error::CatalogObject::Database,
                    database.head.to_string(),
                ))
            }
        }

        async fn drop_table(
            &self,
            _: &Namespace,
            _: &str,
            _: DropTableOptions,
        ) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn alter_table(
            &self,
            _: &Namespace,
            _: &str,
            _: AlterTableOptions,
        ) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn create_view(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            Ok(vec![])
        }

        async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
            Err(CatalogError::NotSupported("unsupported".to_string()))
        }

        async fn unregister_iceberg_table(
            &self,
            database: &Namespace,
            table: &str,
        ) -> CatalogResult<UnregisteredIcebergTable> {
            if database.head.as_ref() == "db" && database.tail.is_empty() && table == "t1" {
                if self.fail_unknown_on_canonical {
                    return Err(CatalogError::CommitStateUnknown(
                        "simulated indeterminate unregister".to_string().into(),
                    ));
                }
                Ok(UnregisteredIcebergTable {
                    metadata_location: "s3://bucket/db/t1/metadata/v1.metadata.json".to_string(),
                    current_snapshot_id: Some(9),
                })
            } else {
                Err(CatalogError::NotFound(
                    sail_catalog::error::CatalogObject::Table,
                    table.to_string(),
                ))
            }
        }
    }

    #[tokio::test]
    async fn unregister_table_case_insensitive_evicts_canonical_credentials_on_ok_and_unknown() {
        for fail_unknown_on_canonical in [false, true] {
            let provider = Arc::new(CaseInsensitiveUnregisterCatalog {
                fail_unknown_on_canonical,
            });
            let manager = Arc::new(
                CatalogManager::try_new(CatalogManagerOptions {
                    catalogs: std::iter::once((
                        "sail".to_string(),
                        provider as Arc<dyn CatalogProvider>,
                    ))
                    .collect(),
                    default_catalog: "sail".to_string(),
                    default_database: vec!["default".to_string()],
                    global_temporary_database: vec!["global_temp".to_string()],
                })
                .unwrap(),
            );
            let location = "s3://bucket/db/t1";
            let factory: VendedStoreFactory =
                Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
            let runtime = Arc::new(RuntimeEnv::default());
            runtime
                .register_object_store(&Url::parse(location).unwrap(), Arc::new(InMemory::new()));
            let stores = Arc::new(VendedObjectStores::with_factory(
                VendedRegistryTarget::Generic(Arc::clone(&runtime.object_store_registry)),
                factory,
            ));
            // Credentials installed under canonical lowercase owner key `sail.db.t1`.
            let owner = TableOwnerKey::new("sail", &["db".to_string()], "t1", false);
            drop(
                stores
                    .bind_table_id(&owner, None, Some(location), 1)
                    .await
                    .unwrap(),
            );
            assert!(stores.has_table_bindings());

            let config = SessionConfig::new()
                .with_extension(Arc::clone(&manager))
                .with_extension(Arc::clone(&stores));
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_runtime_env(runtime)
                .build();
            let ctx = state.task_ctx();

            // Invoke procedure with uppercase namespace and table name.
            let call = LakeProcedureCall {
                invocation_id: LakeProcedureInvocationId("test-unregister-ci".to_string()),
                catalog: "sail".to_string(),
                namespace: vec!["system".to_string()],
                lake_source: "iceberg".to_string(),
                target: None,
                invocation: LakeProcedureInvocation {
                    procedure: IcebergProcedureType::UnregisterTable.descriptor().unwrap(),
                    arguments: vec![LakeProcedureValue::Utf8("sail.DB.T1".to_string())],
                },
            };

            let result = execute(&ctx, &call).await;
            if fail_unknown_on_canonical {
                assert!(result.is_err());
            } else {
                assert!(result.is_ok());
            }
            assert!(
                !stores.has_table_bindings(),
                "canonical vended credentials must be evicted after case-insensitive unregister (fail_unknown={fail_unknown_on_canonical})"
            );
        }
    }
}
