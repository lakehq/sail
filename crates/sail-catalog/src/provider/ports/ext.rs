// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use sail_common_datafusion::catalog::delta::DeltaCatalogCommit;
use sail_common_datafusion::catalog::{
    ManagedLocationReservation, TableReplacement, TableStatus, TableStorageCredentials,
};

use super::dispatch::{CacheInvalidation, run_port_commit, run_port_read, run_port_write};
use super::{MultiTableCommitOutcome, MultiTableCommitRequest};
use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan, LakehouseCreateRequest,
    LakehouseResolvedTable, LakehouseScanPlanningRequest, LakehouseScanPlanningResponse,
    PublishIcebergTableRequest, RegisterStagedDeltaTableRequest, ResolveLakehouseTableRequest,
    StagedTableReplacement, TableAccessSession, TableStorageCredentialsRequest,
    TableStorageCredentialsUpdate, plan_lakehouse_create_from_requirement,
    resolve_lakehouse_table_status,
};
use crate::mirror::MetadataMirrorCoordinator;
use crate::provider::{
    AlterTableOptions, CatalogFilePartition, CatalogProvider, CreateFilePartitionOptions,
    CreateTableMetadataRequirement, CreateTableOptions, Namespace, RegisteredIcebergSnapshot,
    StageTableOptions, TablePublication,
};

/// Extension methods executing port operations on any `Arc<P>` (`P: CatalogProvider + ?Sized`),
/// automatically honoring `execution_runtime()` (runtime isolation & detached commits) and
/// `cache_invalidator()` (listing cache invalidation).
#[async_trait::async_trait]
pub trait CatalogProviderPortExt: Send + Sync {
    async fn reserve_managed_table_location_via_port(
        &self,
        database: &Namespace,
        table: &str,
        location: &str,
        local_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<ManagedLocationReservation>>;

    async fn create_table_with_credentials_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)>;

    async fn publish_iceberg_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()>;

    async fn register_iceberg_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>>;

    async fn register_staged_delta_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus>;

    async fn prepare_delta_in_place_replace_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>>;

    async fn stage_table_replacement_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>>;

    async fn publish_table_replacement_via_port(
        &self,
        replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()>;

    fn create_table_metadata_requirement_via_port(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement>;

    async fn get_lakehouse_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)>;

    async fn resolve_lakehouse_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable>;

    async fn plan_lakehouse_create_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan>;

    async fn begin_table_access_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession>;

    async fn get_table_storage_credentials_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>>;

    async fn plan_lakehouse_scan_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse>;

    async fn commit_lakehouse_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome>;

    async fn commit_multi_table_transaction_via_port(
        &self,
        request: MultiTableCommitRequest,
    ) -> CatalogResult<MultiTableCommitOutcome>;

    async fn commit_delta_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome>;

    async fn get_delta_ratified_commits_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse>;

    async fn list_file_partitions_via_port(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<CatalogFilePartition>>>;

    async fn create_file_partitions_via_port(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<CreateFilePartitionOptions>,
        if_not_exists: bool,
    ) -> CatalogResult<()>;

    async fn drop_file_partitions_via_port(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()>;

    fn validate_alter_table_via_port(&self, options: &AlterTableOptions) -> CatalogResult<()>;

    async fn alter_table_with_schema_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()>;

    async fn alter_table_atomically_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()>;
}

#[async_trait::async_trait]
impl<P: CatalogProvider + ?Sized + 'static> CatalogProviderPortExt for Arc<P> {
    async fn reserve_managed_table_location_via_port(
        &self,
        database: &Namespace,
        table: &str,
        location: &str,
        local_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<ManagedLocationReservation>> {
        if let Some(mirror) = self.ports().metadata_mirror {
            MetadataMirrorCoordinator::reserve_location(
                mirror, database, table, location, local_dir, reserve,
            )
            .await
        } else {
            Ok(Some(ManagedLocationReservation::noop()))
        }
    }

    async fn create_table_with_credentials_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        if self.ports().credential_vendor.is_none() {
            let status = self.create_table(database, table, options).await?;
            return Ok((status, TableStorageCredentialsUpdate::NotLoaded));
        }
        let is_replace = options.mode.is_replace();
        let db = database.clone();
        let tbl = table.to_string();
        let invalidation = CacheInvalidation::DatabaseOnOkOrUnknown(database.clone());
        if is_replace {
            run_port_commit(
                self,
                invalidation,
                false,
                |e| Err(CatalogError::CommitStateUnknown(e.into())),
                move |p| async move {
                    if let Some(vendor) = p.ports().credential_vendor
                        && let Some(res) = vendor
                            .create_table_with_credentials(&db, &tbl, options.clone())
                            .await?
                    {
                        return Ok(res);
                    }
                    let status = p.create_table(&db, &tbl, options).await?;
                    Ok((status, TableStorageCredentialsUpdate::NotLoaded))
                },
            )
            .await
        } else {
            run_port_write(
                self,
                "create_table_with_credentials",
                invalidation,
                move |p| async move {
                    if let Some(vendor) = p.ports().credential_vendor
                        && let Some(res) = vendor
                            .create_table_with_credentials(&db, &tbl, options.clone())
                            .await?
                    {
                        return Ok(res);
                    }
                    let status = p.create_table(&db, &tbl, options).await?;
                    Ok((status, TableStorageCredentialsUpdate::NotLoaded))
                },
            )
            .await
        }
    }

    async fn publish_iceberg_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_commit(
            self,
            CacheInvalidation::Database(database.clone()),
            true,
            |e| Err(CatalogError::CommitStateUnknown(e.into())),
            move |p| async move {
                let Some(mirror) = p.ports().metadata_mirror else {
                    return Err(CatalogError::UnsupportedCapability(
                        "Iceberg table publication".to_string(),
                    ));
                };
                MetadataMirrorCoordinator::publish_iceberg_table(
                    p.get_name(),
                    mirror,
                    &db,
                    &tbl,
                    request,
                )
                .await
            },
        )
        .await
    }

    async fn register_iceberg_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let db = database.clone();
        let tbl = table.to_string();
        let metadata_file = metadata_file.to_string();
        run_port_commit(
            self,
            CacheInvalidation::Database(database.clone()),
            false,
            |e| Err(CatalogError::CommitStateUnknown(e.into())),
            move |p| async move {
                let Some(rest) = p.ports().iceberg_rest else {
                    return Err(CatalogError::UnsupportedCapability(
                        "server-side Iceberg table registration".into(),
                    ));
                };
                rest.register_iceberg_table(&db, &tbl, &metadata_file).await
            },
        )
        .await
    }

    async fn register_staged_delta_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_commit(
            self,
            CacheInvalidation::Database(database.clone()),
            false,
            |e| Err(CatalogError::CommitStateUnknown(e.into())),
            move |p| async move {
                let Some(delta) = p.ports().delta_ratified else {
                    return Err(CatalogError::NotSupported(
                        "staged Delta table registration".to_string(),
                    ));
                };
                delta.register_staged_delta_table(&db, &tbl, request).await
            },
        )
        .await
    }

    async fn prepare_delta_in_place_replace_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "prepare_delta_in_place_replace",
            CacheInvalidation::None,
            move |p| async move {
                let Some(delta) = p.ports().delta_ratified else {
                    return Ok(None);
                };
                delta
                    .prepare_delta_in_place_replace(&db, &tbl, request)
                    .await
            },
        )
        .await
    }

    async fn stage_table_replacement_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "stage_table_replacement",
            CacheInvalidation::None,
            move |p| async move {
                let ports = p.ports();
                if let Some(rest) = ports.iceberg_rest {
                    return rest.stage_table_replacement(&db, &tbl, options).await;
                }
                if let Some(mirror) = ports.metadata_mirror {
                    let capabilities = ports.capabilities();
                    return MetadataMirrorCoordinator::stage_iceberg_replacement(
                        p.get_name(),
                        &capabilities,
                        mirror,
                        &db,
                        &tbl,
                        options,
                    )
                    .await;
                }
                Ok(None)
            },
        )
        .await
    }

    async fn publish_table_replacement_via_port(
        &self,
        replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        run_port_commit(
            self,
            CacheInvalidation::AllTables,
            true,
            |e| Err(CatalogError::CommitStateUnknown(e.into())),
            move |p| async move {
                let Some(mirror) = p.ports().metadata_mirror else {
                    return Err(CatalogError::UnsupportedCapability(
                        "atomic Iceberg table replacement".to_string(),
                    ));
                };
                MetadataMirrorCoordinator::publish_table_replacement(
                    mirror,
                    replacement,
                    publication,
                )
                .await
            },
        )
        .await
    }

    fn create_table_metadata_requirement_via_port(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        if let Some(resolver) = self.ports().lakehouse_resolver {
            resolver.create_table_metadata_requirement(options)
        } else {
            Ok(CreateTableMetadataRequirement::None)
        }
    }

    async fn get_lakehouse_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_read(self, "get_lakehouse_table", move |p| async move {
            if let Some(resolver) = p.ports().lakehouse_resolver
                && let Some(result) = resolver
                    .get_lakehouse_table(&db, &tbl, request.clone())
                    .await?
            {
                return Ok(result);
            }
            let status = p.get_table(&db, &tbl).await?;
            let resolved = if let Some(resolver) = p.ports().lakehouse_resolver
                && let Some(resolved) = resolver
                    .resolve_lakehouse_table(&db, &tbl, &status, request.clone())
                    .await?
            {
                resolved
            } else {
                resolve_lakehouse_table_status(
                    p.get_name(),
                    request.catalog_table,
                    &status,
                    request.operation,
                    &p.ports().capabilities(),
                )
            };
            Ok((status, resolved))
        })
        .await
    }

    async fn resolve_lakehouse_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let db = database.clone();
        let tbl = table.to_string();
        let status = status.clone();
        run_port_read(self, "resolve_lakehouse_table", move |p| async move {
            if let Some(resolver) = p.ports().lakehouse_resolver
                && let Some(resolved) = resolver
                    .resolve_lakehouse_table(&db, &tbl, &status, request.clone())
                    .await?
            {
                return Ok(resolved);
            }
            Ok(resolve_lakehouse_table_status(
                p.get_name(),
                request.catalog_table,
                &status,
                request.operation,
                &p.ports().capabilities(),
            ))
        })
        .await
    }

    async fn plan_lakehouse_create_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "plan_lakehouse_create",
            CacheInvalidation::None,
            move |p| async move {
                if let Some(resolver) = p.ports().lakehouse_resolver
                    && let Some(plan) = resolver
                        .plan_lakehouse_create(&db, &tbl, request.clone())
                        .await?
                {
                    return Ok(plan);
                }
                let requirement = p.create_table_metadata_requirement_via_port(&request.options)?;
                Ok(plan_lakehouse_create_from_requirement(
                    p.get_name(),
                    request.catalog_table,
                    &request.options,
                    requirement,
                    &p.ports().capabilities(),
                ))
            },
        )
        .await
    }

    async fn begin_table_access_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "begin_table_access",
            CacheInvalidation::None,
            move |p| async move {
                let Some(rest) = p.ports().iceberg_rest else {
                    return Err(CatalogError::UnsupportedCapability(
                        "table access sessions".to_string(),
                    ));
                };
                rest.begin_table_access(&db, &tbl, request).await
            },
        )
        .await
    }

    async fn get_table_storage_credentials_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_read(self, "get_table_storage_credentials", move |p| async move {
            let Some(vendor) = p.ports().credential_vendor else {
                return Ok(None);
            };
            vendor
                .get_table_storage_credentials(&db, &tbl, request)
                .await
        })
        .await
    }

    async fn plan_lakehouse_scan_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_read(self, "plan_lakehouse_scan", move |p| async move {
            let Some(rest) = p.ports().iceberg_rest else {
                return Err(CatalogError::UnsupportedCapability(
                    "lakehouse scan planning".to_string(),
                ));
            };
            rest.plan_lakehouse_scan(&db, &tbl, request).await
        })
        .await
    }

    async fn commit_lakehouse_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_commit(
            self,
            CacheInvalidation::Database(database.clone()),
            true,
            |e| Err(CatalogError::CommitStateUnknown(e.into())),
            move |p| async move {
                let Some(rest) = p.ports().iceberg_rest else {
                    return Err(CatalogError::UnsupportedCapability(
                        "lakehouse table commits".to_string(),
                    ));
                };
                rest.commit_lakehouse_table(&db, &tbl, request).await
            },
        )
        .await
    }

    async fn commit_multi_table_transaction_via_port(
        &self,
        request: MultiTableCommitRequest,
    ) -> CatalogResult<MultiTableCommitOutcome> {
        run_port_commit(
            self,
            CacheInvalidation::AllTables,
            true,
            |e| Ok(MultiTableCommitOutcome::StateUnknown { message: e }),
            move |p| async move {
                let Some(tx) = p.ports().multi_table_commit else {
                    return Err(CatalogError::UnsupportedCapability(
                        "multi-table catalog transactions".to_string(),
                    ));
                };
                tx.commit_transaction(request).await
            },
        )
        .await
    }

    async fn commit_delta_table_via_port(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_commit(
            self,
            CacheInvalidation::Database(database.clone()),
            true,
            |e| Ok(DeltaCommitOutcome::Unknown(e)),
            move |p| async move {
                let Some(delta) = p.ports().delta_ratified else {
                    return Err(CatalogError::UnsupportedCapability(
                        "Delta table commits".to_string(),
                    ));
                };
                delta.commit_delta_table(&db, &tbl, commit).await
            },
        )
        .await
    }

    async fn get_delta_ratified_commits_via_port(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_read(self, "get_delta_ratified_commits", move |p| async move {
            let Some(delta) = p.ports().delta_ratified else {
                return Err(CatalogError::UnsupportedCapability(
                    "Delta ratified commits".to_string(),
                ));
            };
            delta.get_delta_ratified_commits(&db, &tbl, request).await
        })
        .await
    }

    async fn list_file_partitions_via_port(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<CatalogFilePartition>>> {
        let db = database.clone();
        let tbl = table.to_string();
        let values = partition_values.to_vec();
        run_port_read(self, "list_file_partitions", move |p| async move {
            let Some(partitions) = p.ports().file_partitions else {
                return Ok(None);
            };
            partitions.list_file_partitions(&db, &tbl, &values).await
        })
        .await
    }

    async fn create_file_partitions_via_port(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<CreateFilePartitionOptions>,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "create_file_partitions",
            CacheInvalidation::None,
            move |p| async move {
                let Some(port) = p.ports().file_partitions else {
                    return Ok(());
                };
                port.create_file_partitions(&db, &tbl, partitions, if_not_exists)
                    .await
            },
        )
        .await
    }

    async fn drop_file_partitions_via_port(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "drop_file_partitions",
            CacheInvalidation::None,
            move |p| async move {
                let Some(port) = p.ports().file_partitions else {
                    return Ok(());
                };
                port.drop_file_partitions(&db, &tbl, partition_values, if_exists)
                    .await
            },
        )
        .await
    }

    fn validate_alter_table_via_port(&self, options: &AlterTableOptions) -> CatalogResult<()> {
        if let Some(mirror) = self.ports().metadata_mirror {
            mirror.validate_alter_table(options)
        } else {
            Ok(())
        }
    }

    async fn alter_table_with_schema_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "alter_table_with_schema",
            CacheInvalidation::Database(database.clone()),
            move |p| async move {
                if let Some(mirror) = p.ports().metadata_mirror {
                    mirror
                        .alter_table_with_schema(&db, &tbl, options, schema)
                        .await
                } else {
                    p.alter_table(&db, &tbl, options).await
                }
            },
        )
        .await
    }

    async fn alter_table_atomically_via_port(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let db = database.clone();
        let tbl = table.to_string();
        run_port_write(
            self,
            "alter_table_atomically",
            CacheInvalidation::Database(database.clone()),
            move |p| async move {
                let Some(mirror) = p.ports().metadata_mirror else {
                    return Err(CatalogError::NotSupported(
                        "Atomic table alterations are not supported by this catalog".to_string(),
                    ));
                };
                mirror.alter_table_atomically(&db, &tbl, options).await
            },
        )
        .await
    }
}
