// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::iceberg_catalog_metadata_location;
use sail_catalog::provider::{AlterTableOptions, CreateTableColumnOptions, TablePublication};
use sail_common_datafusion::catalog::iceberg::{ICEBERG_TABLE_TYPE_KEY, ICEBERG_TABLE_TYPE_VALUE};
use sail_common_datafusion::catalog::managed::{
    metadata_location_update, previous_metadata_location_update,
};
use sail_common_hms::hms::{
    CheckLockRequest, DataOperationType, EnvironmentContext, HeartbeatRequest, LockComponent,
    LockLevel, LockRequest, LockState, LockType, SerDeInfo, StorageDescriptor, Table,
    ThriftHiveMetastoreCheckLockException, ThriftHiveMetastoreClient,
    ThriftHiveMetastoreDropTableException,
    ThriftHiveMetastoreDropTableWithEnvironmentContextException,
    ThriftHiveMetastoreHeartbeatException, ThriftHiveMetastoreLockException,
    ThriftHiveMetastoreUnlockException, UnlockRequest,
};
use sail_thrift::MaybeException;

use crate::convert::{
    COMMENT_KEY, EXTERNAL_KEY, EXTERNAL_TABLE_TYPE, EXTERNAL_TRUE, SPARK_DATASOURCE_PATH_KEY,
    SPARK_DATASOURCE_PROVIDER_KEY, build_columns, inject_spark_metadata, is_delta_table_parameters,
    is_iceberg_table_parameters, is_view_table, table_location,
};
use crate::provider::{
    HmsCatalogProvider, apply_alter_table_options, normalize_location_for_comparison,
    unpack_replacement_columns,
};

const HMS_LOCK_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
const HMS_LOCK_CHECK_INTERVAL: Duration = Duration::from_millis(200);
const HMS_LOCK_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) fn is_metadata_location_update(options: &AlterTableOptions) -> bool {
    match options {
        AlterTableOptions::SetTableProperties { properties } => {
            metadata_location_update(properties).is_some()
        }
        _ => false,
    }
}

pub(crate) fn observed_metadata_location(table: &Table) -> Option<String> {
    iceberg_catalog_metadata_location(crate::convert::table_parameters(table))
        .map(ToString::to_string)
}

pub(crate) fn validate_metadata_location_precondition(
    hms_table: &Table,
    db_name: &str,
    table_name: &str,
    properties: &[(String, String)],
) -> CatalogResult<()> {
    let Some(expected) = previous_metadata_location_update(properties) else {
        return Ok(());
    };
    if metadata_location_update(properties).is_none() {
        return Ok(());
    }
    let current = observed_metadata_location(hms_table);
    if current.as_deref() != Some(expected) {
        return Err(CatalogError::Conflict(format!(
            "Cannot commit catalog-managed table '{db_name}.{table_name}' because base metadata location '{expected}' does not match current HMS metadata location '{}'",
            current.unwrap_or_else(|| "<none>".to_string())
        )));
    }
    Ok(())
}

pub(crate) async fn alter_table_with_lock(
    provider: &HmsCatalogProvider,
    db_name: &str,
    table_name: &str,
    options: Vec<AlterTableOptions>,
) -> CatalogResult<()> {
    let (_, client) = provider.current_client().await?;
    let lock_id = acquire_table_lock(&client, db_name, table_name).await?;
    // TODO: Distinguish HMS lock/heartbeat/alter failures that make commit
    // state unknown from ordinary conflicts or external errors.
    let result = async {
        let mut hms_table = HmsCatalogProvider::get_table_with_client(
            &client,
            db_name,
            table_name,
            "Failed to fetch HMS table for locked alter",
        )
        .await?;
        for options in options {
            apply_alter_table_options(&mut hms_table, db_name, table_name, options)?;
        }
        HmsCatalogProvider::alter_table_with_client(&client, db_name, table_name, hms_table).await
    }
    .await;
    let unlock_result = release_table_lock(&client, db_name, table_name, lock_id).await;
    match (result, unlock_result) {
        (Err(error), _) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

pub(crate) struct HmsTableReplacement<'a> {
    pub database: &'a sail_catalog::provider::Namespace,
    pub db_name: &'a str,
    pub table_name: &'a str,
    pub expected_metadata_location: &'a str,
    pub new_metadata_location: &'a str,
    pub columns: Vec<CreateTableColumnOptions>,
    pub location: &'a str,
    pub properties: Vec<(String, String)>,
}

pub(crate) async fn replace_table_with_lock(
    provider: &HmsCatalogProvider,
    replacement: HmsTableReplacement<'_>,
) -> CatalogResult<()> {
    let HmsTableReplacement {
        database,
        db_name,
        table_name,
        expected_metadata_location,
        new_metadata_location,
        columns,
        location,
        properties,
    } = replacement;
    let (_, client) = provider.current_client().await?;
    let lock_id = acquire_table_lock(&client, db_name, table_name).await?;
    let mut alter_attempted = false;
    let result = async {
        let mut hms_table = match HmsCatalogProvider::get_table_with_client(
            &client,
            db_name,
            table_name,
            "Failed to fetch HMS table for locked replacement",
        )
        .await
        {
            Ok(table) => table,
            Err(CatalogError::NotFound(_, _)) => {
                return Err(CatalogError::Conflict(format!(
                    "Cannot replace Iceberg table '{db_name}.{table_name}' because it was dropped"
                )));
            }
            Err(error) => return Err(error),
        };
        if is_view_table(&hms_table) || !is_iceberg_table_parameters(hms_table.parameters.as_ref())
        {
            return Err(CatalogError::Conflict(format!(
                "Cannot replace Iceberg table '{db_name}.{table_name}' because the catalog entry is no longer an Iceberg table"
            )));
        }
        let current = observed_metadata_location(&hms_table);
        if current.as_deref() != Some(expected_metadata_location) {
            return Err(CatalogError::Conflict(format!(
                "Cannot replace Iceberg table '{db_name}.{table_name}' because base metadata location '{expected_metadata_location}' does not match current HMS metadata location '{}'",
                current.unwrap_or_else(|| "<none>".to_string())
            )));
        }
        let (regular_columns, _) = build_columns(columns, &[])?;
        let sd = hms_table.sd.get_or_insert_with(StorageDescriptor::default);
        sd.cols = Some(regular_columns);
        sd.location = Some(location.to_string());
        let mut parameters: HashMap<String, String> = properties.into_iter().collect();
        parameters.insert(
            ICEBERG_TABLE_TYPE_KEY.to_string(),
            ICEBERG_TABLE_TYPE_VALUE.to_string(),
        );
        parameters.insert("EXTERNAL".to_string(), "TRUE".to_string());
        hms_table.parameters = Some(parameters);
        alter_attempted = true;
        HmsCatalogProvider::alter_table_with_client(&client, db_name, table_name, hms_table).await
    }
    .await;
    let _ = release_table_lock(&client, db_name, table_name, lock_id).await;
    match result {
        Ok(()) => Ok(()),
        Err(error) if !alter_attempted => Err(error),
        Err(error) => {
            // Reconcile the catalog pointer before declaring non-publication.
            match provider.fetch_hms_table(database, table_name).await {
                Ok(table) => {
                    let current = observed_metadata_location(&table);
                    if current.as_deref() == Some(new_metadata_location) {
                        Ok(())
                    } else if current.as_deref() == Some(expected_metadata_location) {
                        Err(error)
                    } else {
                        Err(CatalogError::CommitStateUnknown(
                            format!(
                                "Could not confirm HMS replacement for '{db_name}.{table_name}' after alter error ({error}); observed metadata location '{}'",
                                current.unwrap_or_else(|| "<none>".to_string())
                            )
                            .into(),
                        ))
                    }
                }
                Err(CatalogError::NotFound(_, _)) => Err(CatalogError::CommitStateUnknown(
                    format!(
                        "Could not confirm HMS replacement for '{db_name}.{table_name}': alter failed ({error}) and table was not found on readback"
                    )
                    .into(),
                )),
                Err(readback_error) => Err(CatalogError::CommitStateUnknown(
                    format!(
                        "Could not confirm HMS replacement for '{db_name}.{table_name}': alter failed ({error}) and readback failed ({readback_error})"
                    )
                    .into(),
                )),
            }
        }
    }
}

pub(crate) struct HmsDeltaTableReplacement {
    pub db_name: String,
    pub table_name: String,
    pub expected_table_id: Option<String>,
    pub columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub location: String,
    pub properties: Vec<(String, String)>,
}

/// Replaces an existing Delta table in HMS under an exclusive table lock:
/// 1. Acquires HMS exclusive lock, starts periodic heartbeating, and verifies the table
///    still exists, is Delta, and has the expected identity/location.
/// 2. Runs `publication` to commit the Delta transaction atomically to `_delta_log` while
///    renewing the lock lease. If storage publication fails, HMS is left untouched.
/// 3. Confirms lock ownership via heartbeat and revalidates identity/location before
///    updating the HMS table entry in-place via `alter_table` (never dropping it).
///    Runs in an owned task so caller cancellation after storage commits still completes
///    catalog synchronization and explicit lock release.
struct HmsTableLockGuard {
    client: ThriftHiveMetastoreClient,
    db_name: String,
    table_name: String,
    lock_id: i64,
    released: bool,
}

impl HmsTableLockGuard {
    fn new(
        client: ThriftHiveMetastoreClient,
        db_name: String,
        table_name: String,
        lock_id: i64,
    ) -> Self {
        Self {
            client,
            db_name,
            table_name,
            lock_id,
            released: false,
        }
    }

    fn lock_id(&self) -> i64 {
        self.lock_id
    }

    async fn release(mut self) {
        self.released = true;
        let _ =
            release_table_lock(&self.client, &self.db_name, &self.table_name, self.lock_id).await;
    }
}

impl Drop for HmsTableLockGuard {
    fn drop(&mut self) {
        if !self.released
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let client = self.client.clone();
            let db_name = self.db_name.clone();
            let table_name = self.table_name.clone();
            let lock_id = self.lock_id;
            handle.spawn(async move {
                let _ = release_table_lock(&client, &db_name, &table_name, lock_id).await;
            });
        }
    }
}

pub(crate) async fn replace_delta_table_with_lock(
    provider: &HmsCatalogProvider,
    replacement: HmsDeltaTableReplacement,
    publication: TablePublication,
) -> CatalogResult<()> {
    let (client, lock_guard) = provider
        .with_failover(|client| {
            let db_name = replacement.db_name.clone();
            let table_name = replacement.table_name.clone();
            async move {
                let cancelled = Arc::new(AtomicBool::new(false));
                let cancel_guard = CallerCancelFlag::new(Arc::clone(&cancelled));
                let client_for_lock = client.clone();
                let lock_result = tokio::spawn(async move {
                    let lock_id =
                        acquire_table_lock(&client_for_lock, &db_name, &table_name).await?;
                    let lock_guard =
                        HmsTableLockGuard::new(client_for_lock, db_name, table_name, lock_id);
                    if cancelled.load(Ordering::SeqCst) {
                        let message = format!(
                            "Cancelled HMS table lock acquisition for '{}.{}'",
                            lock_guard.db_name, lock_guard.table_name
                        );
                        lock_guard.release().await;
                        return Err(CatalogError::Conflict(message));
                    }
                    Ok(lock_guard)
                })
                .await
                .map_err(|err| {
                    CatalogError::External(format!("HMS table lock acquisition task failed: {err}"))
                });
                cancel_guard.disarm();
                let lock_guard = lock_result??;
                Ok((client, lock_guard))
            }
        })
        .await?;
    replace_delta_table_with_acquired_lock(
        client,
        lock_guard,
        replacement,
        publication,
        HMS_LOCK_HEARTBEAT_INTERVAL,
    )
    .await
}

#[cfg(test)]
async fn replace_delta_table_with_lock_client(
    client: ThriftHiveMetastoreClient,
    replacement: HmsDeltaTableReplacement,
    publication: TablePublication,
    heartbeat_interval: Duration,
) -> CatalogResult<()> {
    let lock_id =
        acquire_table_lock(&client, &replacement.db_name, &replacement.table_name).await?;
    let lock_guard = HmsTableLockGuard::new(
        client.clone(),
        replacement.db_name.clone(),
        replacement.table_name.clone(),
        lock_id,
    );
    replace_delta_table_with_acquired_lock(
        client,
        lock_guard,
        replacement,
        publication,
        heartbeat_interval,
    )
    .await
}

async fn replace_delta_table_with_acquired_lock(
    client: ThriftHiveMetastoreClient,
    lock_guard: HmsTableLockGuard,
    replacement: HmsDeltaTableReplacement,
    publication: TablePublication,
    heartbeat_interval: Duration,
) -> CatalogResult<()> {
    tokio::spawn(async move {
        let lock_id = lock_guard.lock_id();
        let HmsDeltaTableReplacement {
            db_name,
            table_name,
            expected_table_id,
            columns,
            comment,
            location,
            properties,
        } = replacement;
        let heartbeat = LockHeartbeatGuard::start(
            client.clone(),
            db_name.clone(),
            table_name.clone(),
            lock_id,
            heartbeat_interval,
        );
        let mut storage_committed = false;
        let result = async {
            let mut hms_table = match HmsCatalogProvider::get_table_with_client(
                &client,
                &db_name,
                &table_name,
                "Failed to fetch HMS table for locked Delta replacement",
            )
            .await
            {
                Ok(table) => table,
                Err(CatalogError::NotFound(_, _)) => {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot replace Delta table '{db_name}.{table_name}' because it was dropped"
                    )));
                }
                Err(error) => return Err(error),
            };
            validate_delta_hms_table_identity(
                &hms_table,
                &db_name,
                &table_name,
                expected_table_id.as_deref(),
                &location,
            )?;
            let locked_table_id =
                expected_table_id.or_else(|| hms_table.id.map(|id| id.to_string()));

            let apply_delta_table_metadata = |hms_table: &mut Table,
                                              columns: Vec<CreateTableColumnOptions>,
                                              comment: Option<String>,
                                              properties: Vec<(String, String)>|
             -> CatalogResult<()> {
                // Hive Metastore forbids changing `partition_keys` via `alter_table`.
                // Newly created Sail and Spark+Delta-Spark HMS Delta tables leave `partition_keys`
                // empty, so all columns go into `sd.cols`. If an existing legacy table already has
                // non-empty `partition_keys`, preserve them in HMS and exclude overlapping names from
                // `sd.cols` so HMS does not reject duplicate columns while `spark.sql.sources.schema`
                // and `_delta_log` carry the authoritative schema.
                let existing_part_names: Vec<String> = hms_table
                    .partition_keys
                    .as_ref()
                    .into_iter()
                    .flatten()
                    .filter_map(|field| field.name.as_ref().map(ToString::to_string))
                    .collect();
                let columns_for_sd: Vec<CreateTableColumnOptions> =
                    if existing_part_names.is_empty() {
                        columns.clone()
                    } else {
                        columns
                            .iter()
                            .filter(|col| {
                                !existing_part_names
                                    .iter()
                                    .any(|part| part.eq_ignore_ascii_case(&col.name))
                            })
                            .cloned()
                            .collect()
                    };
                let (regular_columns, _) = build_columns(columns_for_sd, &[])?;
                let sd = hms_table.sd.get_or_insert_with(StorageDescriptor::default);
                sd.cols = Some(regular_columns);
                sd.location = Some(location.clone());
                let serde = sd.serde_info.get_or_insert_with(SerDeInfo::default);
                serde
                    .parameters
                    .get_or_insert_with(HashMap::new)
                    .insert(SPARK_DATASOURCE_PATH_KEY.to_string(), location.clone());

                const PRESERVED_HMS_LIFECYCLE_KEYS: [&str; 2] =
                    ["TRANSLATED_TO_EXTERNAL", "external.table.purge"];
                let existing_external_param = hms_table.parameters.as_ref().and_then(|params| {
                    params
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(EXTERNAL_KEY))
                        .map(|(k, v)| (k.clone(), v.clone()))
                });
                let preserved_lifecycle_params: Vec<(String, String)> = hms_table
                    .parameters
                    .as_ref()
                    .into_iter()
                    .flatten()
                    .filter(|(k, _)| {
                        PRESERVED_HMS_LIFECYCLE_KEYS
                            .iter()
                            .any(|preserved| k.eq_ignore_ascii_case(preserved))
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let mut parameters: HashMap<String, String> = properties
                    .into_iter()
                    .filter(|(key, _)| !key.eq_ignore_ascii_case(COMMENT_KEY))
                    .collect();
                if let Some(comment) = comment {
                    parameters.insert(COMMENT_KEY.to_string(), comment);
                }
                parameters.insert(
                    SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                    "delta".to_string(),
                );
                if hms_table.table_type.as_deref() == Some(EXTERNAL_TABLE_TYPE) {
                    parameters.retain(|k, _| !k.eq_ignore_ascii_case(EXTERNAL_KEY));
                    parameters.insert(EXTERNAL_KEY.to_string(), EXTERNAL_TRUE.to_string());
                } else if let Some((key, value)) = existing_external_param
                    && !parameters
                        .keys()
                        .any(|existing| existing.eq_ignore_ascii_case(EXTERNAL_KEY))
                {
                    parameters.insert(key, value);
                }
                for (key, value) in preserved_lifecycle_params {
                    if !parameters
                        .keys()
                        .any(|existing| existing.eq_ignore_ascii_case(&key))
                    {
                        parameters.insert(key, value);
                    }
                }
                hms_table.parameters = Some(parameters);
                inject_spark_metadata(hms_table, &columns, &[], "delta")?;
                Ok(())
            };

            apply_delta_table_metadata(
                &mut hms_table,
                columns.clone(),
                comment.clone(),
                properties.clone(),
            )?;

            heartbeat.ensure_active(&db_name, &table_name, lock_id)?;

            // Commit to `_delta_log` atomically while holding and heartbeating the HMS table lock.
            let published = publication.await?;
            storage_committed = true;

            let (final_columns, final_comment, final_properties) = if let Some(metadata) = published
            {
                let published_columns = unpack_replacement_columns(metadata.columns);
                let published_comment = metadata.comment.or_else(|| {
                    metadata
                        .properties
                        .iter()
                        .rev()
                        .find(|(key, _)| key.eq_ignore_ascii_case("comment"))
                        .map(|(_, value)| value.clone())
                });
                let published_properties: Vec<(String, String)> = metadata
                    .properties
                    .into_iter()
                    .filter(|(key, _)| !key.eq_ignore_ascii_case("comment"))
                    .collect();
                (published_columns, published_comment, published_properties)
            } else {
                (columns, comment, properties)
            };

            // Verify lock ownership and revalidate current HMS table identity/location before
            // mutating HMS metadata so an expired lock or external drop/rename/recreate cannot
            // overwrite a newer catalog entry.
            heartbeat.ensure_active(&db_name, &table_name, lock_id)?;
            heartbeat_table_lock(&client, &db_name, &table_name, lock_id).await?;

            let mut current_hms_table = match HmsCatalogProvider::get_table_with_client(
                &client,
                &db_name,
                &table_name,
                "Failed to revalidate HMS table before locked Delta replacement",
            )
            .await
            {
                Ok(table) => table,
                Err(CatalogError::NotFound(_, _)) => {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot replace Delta table '{db_name}.{table_name}' because it was dropped"
                    )));
                }
                Err(error) => return Err(error),
            };
            validate_delta_hms_table_identity(
                &current_hms_table,
                &db_name,
                &table_name,
                locked_table_id.as_deref(),
                &location,
            )?;
            apply_delta_table_metadata(
                &mut current_hms_table,
                final_columns,
                final_comment,
                final_properties,
            )?;

            HmsCatalogProvider::alter_table_with_client(
                &client,
                &db_name,
                &table_name,
                current_hms_table,
            )
            .await
        }
        .await;
        heartbeat.stop();
        lock_guard.release().await;
        match result {
            Ok(()) => Ok(()),
            Err(error) if !storage_committed => Err(error),
            Err(error) => Err(CatalogError::CommitStateUnknown(
                format!(
                    "Delta log commit succeeded for '{db_name}.{table_name}', \
                     but updating HMS catalog metadata failed: {error}"
                )
                .into(),
            )),
        }
    })
    .await
    .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
}

struct CallerCancelFlag(Option<Arc<AtomicBool>>);

impl CallerCancelFlag {
    fn new(cancelled: Arc<AtomicBool>) -> Self {
        Self(Some(cancelled))
    }

    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CallerCancelFlag {
    fn drop(&mut self) {
        if let Some(cancelled) = &self.0 {
            cancelled.store(true, Ordering::SeqCst);
        }
    }
}

#[derive(Debug)]
pub(crate) struct HmsDropOutcome {
    pub drop_attempted: bool,
    pub result: CatalogResult<()>,
}

/// Drops an HMS table under an exclusive table lock inside an owned task so caller
/// cancellation never skips explicit lock release.
pub(crate) async fn drop_table_with_lock_client(
    client: ThriftHiveMetastoreClient,
    db_name: String,
    table_name: String,
    delete_data: bool,
    environment_context: Option<EnvironmentContext>,
    if_exists: bool,
) -> CatalogResult<HmsDropOutcome> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancel_guard = CallerCancelFlag::new(Arc::clone(&cancelled));
    let task = tokio::spawn(async move {
        let lock_id = match acquire_table_lock(&client, &db_name, &table_name).await {
            Ok(lock_id) => lock_id,
            Err(error) => {
                return Ok(HmsDropOutcome {
                    drop_attempted: false,
                    result: Err(error),
                });
            }
        };
        let mut drop_attempted = false;
        let result = if cancelled.load(Ordering::SeqCst) {
            Err(CatalogError::Conflict(format!(
                "Cancelled HMS drop for '{db_name}.{table_name}' before execution"
            )))
        } else {
            let env_result = match environment_context {
                Some(env) => {
                    drop_attempted = true;
                    match client
                        .drop_table_with_environment_context(
                            db_name.clone(),
                            table_name.clone(),
                            delete_data,
                            env,
                        )
                        .await
                    {
                        Ok(MaybeException::Ok(())) => Some(Ok(())),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreDropTableWithEnvironmentContextException::O1(_),
                        )) if if_exists => Some(Ok(())),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreDropTableWithEnvironmentContextException::O1(_),
                        )) => Some(Err(CatalogError::NotFound(
                            CatalogObject::Table,
                            format!("{db_name}.{table_name}"),
                        ))),
                        Ok(MaybeException::Exception(err)) => Some(Err(CatalogError::External(
                            format!("Failed to drop HMS table '{db_name}.{table_name}': {err:?}"),
                        ))),
                        Err(err) if err.is_unknown_method() => None,
                        Err(err) => Some(Err(HmsCatalogProvider::hms_client_error(
                            &format!("Failed to drop HMS table '{db_name}.{table_name}'"),
                            err,
                        ))),
                    }
                }
                None => None,
            };
            match env_result {
                Some(res) => res,
                None => {
                    drop_attempted = true;
                    match client
                        .drop_table(db_name.clone(), table_name.clone(), delete_data)
                        .await
                    {
                        Ok(MaybeException::Ok(())) => Ok(()),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreDropTableException::O1(_),
                        )) if if_exists => Ok(()),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreDropTableException::O1(_),
                        )) => Err(CatalogError::NotFound(
                            CatalogObject::Table,
                            format!("{db_name}.{table_name}"),
                        )),
                        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                            "Failed to drop HMS table '{db_name}.{table_name}': {err:?}"
                        ))),
                        Err(err) => Err(HmsCatalogProvider::hms_client_error(
                            &format!("Failed to drop HMS table '{db_name}.{table_name}'"),
                            err,
                        )),
                    }
                }
            }
        };
        let _ = release_table_lock(&client, &db_name, &table_name, lock_id).await;
        Ok(HmsDropOutcome {
            drop_attempted,
            result,
        })
    });
    let outcome = task
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()));
    cancel_guard.disarm();
    outcome?
}

#[derive(Debug)]
pub(crate) struct HmsRenameOutcome {
    pub table_id: Option<i64>,
    pub alter_attempted: bool,
    pub result: CatalogResult<()>,
}

/// Renames an HMS table under an exclusive table lock inside an owned task so caller
/// cancellation never skips explicit lock release.
pub(crate) async fn rename_table_with_lock_client(
    client: ThriftHiveMetastoreClient,
    db_name: String,
    table_name: String,
    target_db: String,
    destination_table: String,
) -> CatalogResult<HmsRenameOutcome> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancel_guard = CallerCancelFlag::new(Arc::clone(&cancelled));
    let task = tokio::spawn(async move {
        let lock_id = match acquire_table_lock(&client, &db_name, &table_name).await {
            Ok(lock_id) => lock_id,
            Err(error) => {
                return Ok(HmsRenameOutcome {
                    table_id: None,
                    alter_attempted: false,
                    result: Err(error),
                });
            }
        };
        let mut table_id = None;
        let mut alter_attempted = false;
        let result = if cancelled.load(Ordering::SeqCst) {
            Err(CatalogError::Conflict(format!(
                "Cancelled HMS rename for '{db_name}.{table_name}' before execution"
            )))
        } else {
            async {
                let mut metadata = HmsCatalogProvider::get_table_with_client(
                    &client,
                    &db_name,
                    &table_name,
                    "Failed to fetch HMS table for rename",
                )
                .await?;
                table_id = metadata.id;
                metadata.db_name = Some(target_db);
                metadata.table_name = Some(destination_table);
                alter_attempted = true;
                HmsCatalogProvider::alter_table_with_client(
                    &client,
                    &db_name,
                    &table_name,
                    metadata,
                )
                .await
            }
            .await
        };
        let _ = release_table_lock(&client, &db_name, &table_name, lock_id).await;
        Ok(HmsRenameOutcome {
            table_id,
            alter_attempted,
            result,
        })
    });
    let outcome = task
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()));
    cancel_guard.disarm();
    outcome?
}

struct LockHeartbeatGuard {
    failure: Arc<Mutex<Option<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl LockHeartbeatGuard {
    fn start(
        client: ThriftHiveMetastoreClient,
        db_name: String,
        table_name: String,
        lock_id: i64,
        interval: Duration,
    ) -> Self {
        let failure = Arc::new(Mutex::new(None));
        let failure_slot = Arc::clone(&failure);
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip the immediate first tick because lock acquisition just established the lease.
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if let Err(err) =
                    heartbeat_table_lock(&client, &db_name, &table_name, lock_id).await
                {
                    if let Ok(mut guard) = failure_slot.lock() {
                        *guard = Some(err.to_string());
                    }
                    break;
                }
            }
        });
        Self { failure, task }
    }

    fn ensure_active(&self, db_name: &str, table_name: &str, lock_id: i64) -> CatalogResult<()> {
        if let Ok(guard) = self.failure.lock()
            && let Some(message) = guard.as_ref()
        {
            return Err(CatalogError::Conflict(format!(
                "Lost HMS lock ownership for '{db_name}.{table_name}' (lock {lock_id}): {message}"
            )));
        }
        if self.task.is_finished() {
            return Err(CatalogError::Conflict(format!(
                "HMS lock heartbeat stopped for '{db_name}.{table_name}' (lock {lock_id})"
            )));
        }
        Ok(())
    }

    fn stop(self) {
        self.task.abort();
    }
}

impl Drop for LockHeartbeatGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn heartbeat_table_lock(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    lock_id: i64,
) -> CatalogResult<()> {
    match client
        .heartbeat(HeartbeatRequest {
            lockid: Some(lock_id),
            txnid: None,
        })
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(err)) => Err(hms_heartbeat_error(
            "Lost HMS lock ownership",
            db_name,
            table_name,
            lock_id,
            err,
        )),
        Err(err) => Err(HmsCatalogProvider::hms_client_error(
            &format!("Failed to heartbeat HMS lock for '{db_name}.{table_name}' (lock {lock_id})"),
            err,
        )),
    }
}

fn validate_delta_hms_table_identity(
    hms_table: &Table,
    db_name: &str,
    table_name: &str,
    expected_table_id: Option<&str>,
    location: &str,
) -> CatalogResult<()> {
    if is_view_table(hms_table) || !is_delta_table_parameters(hms_table.parameters.as_ref()) {
        return Err(CatalogError::Conflict(format!(
            "Cannot replace Delta table '{db_name}.{table_name}' because the catalog entry is no longer a Delta table"
        )));
    }
    if let Some(expected_id) = expected_table_id {
        let current_id = hms_table.id.map(|id| id.to_string());
        if current_id.as_deref() != Some(expected_id) {
            return Err(CatalogError::Conflict(format!(
                "Cannot replace Delta table '{db_name}.{table_name}' because the catalog table identity changed"
            )));
        }
    }
    let current_location = table_location(hms_table);
    if current_location
        .as_deref()
        .map(normalize_location_for_comparison)
        != Some(normalize_location_for_comparison(location))
    {
        return Err(CatalogError::Conflict(format!(
            "Cannot replace Delta table '{db_name}.{table_name}' because the table location changed"
        )));
    }
    Ok(())
}

pub(crate) async fn acquire_table_lock(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
) -> CatalogResult<i64> {
    let mut response = match client
        .lock(LockRequest {
            component: vec![LockComponent {
                r#type: LockType::EXCLUSIVE,
                level: LockLevel::TABLE,
                dbname: db_name.to_string(),
                tablename: Some(table_name.to_string()),
                partitionname: None,
                operation_type: Some(DataOperationType::NO_TXN),
                is_acid: Some(false),
                is_dynamic_partition_write: Some(false),
            }],
            txnid: None,
            user: std::env::var("USER")
                .ok()
                .filter(|user| !user.is_empty())
                .unwrap_or_else(|| "sail".to_string()),
            hostname: std::env::var("HOSTNAME")
                .ok()
                .filter(|host| !host.is_empty())
                .unwrap_or_else(|| "localhost".to_string()),
            agent_info: Some("sail".into()),
        })
        .await
    {
        Ok(MaybeException::Ok(response)) => response,
        Ok(MaybeException::Exception(err)) => {
            return Err(hms_lock_error(
                "Failed to acquire HMS lock",
                db_name,
                table_name,
                err,
            ));
        }
        Err(err) => {
            return Err(HmsCatalogProvider::hms_client_error(
                &format!("Failed to acquire HMS lock for '{db_name}.{table_name}'"),
                err,
            ));
        }
    };

    let start = Instant::now();
    loop {
        match response.state {
            state if state == LockState::ACQUIRED => return Ok(response.lockid),
            state if state == LockState::WAITING => {
                if start.elapsed() >= HMS_LOCK_ACQUIRE_TIMEOUT {
                    let _ = release_table_lock(client, db_name, table_name, response.lockid).await;
                    return Err(CatalogError::Conflict(format!(
                        "Timed out while waiting for HMS lock on '{db_name}.{table_name}'"
                    )));
                }
                tokio::time::sleep(HMS_LOCK_CHECK_INTERVAL).await;
                response = match client
                    .check_lock(CheckLockRequest {
                        lockid: response.lockid,
                        txnid: None,
                        elapsed_ms: Some(start.elapsed().as_millis() as i64),
                    })
                    .await
                {
                    Ok(MaybeException::Ok(response)) => response,
                    Ok(MaybeException::Exception(err)) => {
                        let _ =
                            release_table_lock(client, db_name, table_name, response.lockid).await;
                        return Err(hms_check_lock_error(
                            "Failed to check HMS lock",
                            db_name,
                            table_name,
                            err,
                        ));
                    }
                    Err(err) => {
                        let _ =
                            release_table_lock(client, db_name, table_name, response.lockid).await;
                        return Err(HmsCatalogProvider::hms_client_error(
                            &format!("Failed to check HMS lock for '{db_name}.{table_name}'"),
                            err,
                        ));
                    }
                };
            }
            state if state == LockState::ABORT || state == LockState::NOT_ACQUIRED => {
                let _ = release_table_lock(client, db_name, table_name, response.lockid).await;
                return Err(CatalogError::Conflict(format!(
                    "Failed to acquire HMS lock on '{db_name}.{table_name}': {}",
                    state
                )));
            }
            state => {
                let _ = release_table_lock(client, db_name, table_name, response.lockid).await;
                return Err(CatalogError::External(format!(
                    "Failed to acquire HMS lock on '{db_name}.{table_name}': unexpected state {}",
                    state
                )));
            }
        }
    }
}

pub(crate) async fn release_table_lock(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    lock_id: i64,
) -> CatalogResult<()> {
    match client.unlock(UnlockRequest { lockid: lock_id }).await {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(err)) => Err(hms_unlock_error(
            "Failed to release HMS lock",
            db_name,
            table_name,
            err,
        )),
        Err(err) => Err(HmsCatalogProvider::hms_client_error(
            &format!("Failed to release HMS lock for '{db_name}.{table_name}'"),
            err,
        )),
    }
}

fn hms_lock_error(
    context: &str,
    db_name: &str,
    table_name: &str,
    error: ThriftHiveMetastoreLockException,
) -> CatalogError {
    CatalogError::External(format!("{context} for '{db_name}.{table_name}': {error:?}"))
}

fn hms_check_lock_error(
    context: &str,
    db_name: &str,
    table_name: &str,
    error: ThriftHiveMetastoreCheckLockException,
) -> CatalogError {
    CatalogError::External(format!("{context} for '{db_name}.{table_name}': {error:?}"))
}

fn hms_unlock_error(
    context: &str,
    db_name: &str,
    table_name: &str,
    error: ThriftHiveMetastoreUnlockException,
) -> CatalogError {
    CatalogError::External(format!("{context} for '{db_name}.{table_name}': {error:?}"))
}

fn hms_heartbeat_error(
    context: &str,
    db_name: &str,
    table_name: &str,
    lock_id: i64,
    error: ThriftHiveMetastoreHeartbeatException,
) -> CatalogError {
    CatalogError::Conflict(format!(
        "{context} for '{db_name}.{table_name}' (lock {lock_id}): {error:?}"
    ))
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::io::Cursor;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow::datatypes::DataType;
    use sail_common_hms::hms::{
        FieldSchema, GetTableResult, LockResponse, NoSuchLockException, SkewedInfo,
    };
    use sail_thrift::transport::{read_message, write_message};
    use sail_thrift::{Client, Connector, ReadHalf, Transport, WriteHalf};
    use thrift::protocol::{
        TBinaryInputProtocol, TBinaryOutputProtocol, TFieldIdentifier, TInputProtocol,
        TMessageIdentifier, TMessageType, TOutputProtocol, TSerializable, TStructIdentifier, TType,
    };
    use tokio::io::{BufReader, DuplexStream};

    use super::*;

    struct MockHmsState {
        table_id: Mutex<i64>,
        heartbeats: AtomicUsize,
        alters: AtomicUsize,
        drops: AtomicUsize,
        unlocks: AtomicUsize,
        fail_heartbeat_after: Option<usize>,
        alter_entered: Option<Arc<tokio::sync::Barrier>>,
        alter_release: Option<Arc<tokio::sync::Barrier>>,
        drop_entered: Option<Arc<tokio::sync::Barrier>>,
        drop_release: Option<Arc<tokio::sync::Barrier>>,
        unlock_notify: Option<Arc<tokio::sync::Notify>>,
    }

    struct MockHmsConnector {
        state: Arc<MockHmsState>,
    }

    #[async_trait::async_trait]
    impl Connector for MockHmsConnector {
        async fn connect(&self) -> std::io::Result<(ReadHalf, WriteHalf)> {
            let (client, peer) = tokio::io::duplex(65536);
            let state = Arc::clone(&self.state);
            tokio::spawn(async move {
                serve_mock_hms_peer(peer, state).await;
            });
            let (reader, writer) = tokio::io::split(client);
            Ok((Box::new(reader), Box::new(writer)))
        }
    }

    fn encode_reply(
        name: &str,
        sequence: i32,
        body: impl FnOnce(&mut dyn TOutputProtocol) -> thrift::Result<()>,
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut p = TBinaryOutputProtocol::new(&mut bytes, true);
        p.write_message_begin(&TMessageIdentifier::new(
            name,
            TMessageType::Reply,
            sequence,
        ))
        .unwrap();
        p.write_struct_begin(&TStructIdentifier::new("result"))
            .unwrap();
        body(&mut p).unwrap();
        p.write_field_stop().unwrap();
        p.write_struct_end().unwrap();
        p.write_message_end().unwrap();
        bytes
    }

    fn mock_delta_table(table_id: i64) -> Table {
        Table {
            table_name: Some("t".into()),
            db_name: Some("db".into()),
            owner: Some("sail".into()),
            create_time: Some(0),
            last_access_time: Some(0),
            retention: Some(0),
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("id".into()),
                    r#type: Some("int".into()),
                    comment: None,
                }]),
                location: Some("s3://bucket/db/t".into()),
                input_format: Some("org.apache.hadoop.mapred.SequenceFileInputFormat".into()),
                output_format: Some(
                    "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat".into(),
                ),
                compressed: Some(false),
                num_buckets: Some(-1),
                serde_info: Some(SerDeInfo {
                    name: None,
                    serialization_lib: Some(
                        "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe".into(),
                    ),
                    parameters: Some(HashMap::from([("path".into(), "s3://bucket/db/t".into())])),
                }),
                bucket_cols: Some(vec![]),
                sort_cols: Some(vec![]),
                parameters: Some(HashMap::new()),
                skewed_info: Some(SkewedInfo::default()),
                stored_as_sub_directories: Some(false),
            }),
            partition_keys: Some(vec![]),
            parameters: Some(HashMap::from([(
                SPARK_DATASOURCE_PROVIDER_KEY.into(),
                "delta".into(),
            )])),
            view_original_text: None,
            view_expanded_text: None,
            table_type: Some(EXTERNAL_TABLE_TYPE.into()),
            id: Some(table_id),
            ..Table::default()
        }
    }

    async fn serve_mock_hms_peer(peer: DuplexStream, state: Arc<MockHmsState>) {
        let (read_half, mut write_half) = tokio::io::split(peer);
        let mut reader = BufReader::new(read_half);
        while let Ok(request) = read_message(&mut reader, Transport::Buffered).await {
            let mut input = TBinaryInputProtocol::new(Cursor::new(&request), true);
            let header = input.read_message_begin().unwrap();
            let reply = match header.name.as_str() {
                "lock" => encode_reply("lock", header.sequence_number, |p| {
                    p.write_field_begin(&TFieldIdentifier::new("success", TType::Struct, 0))?;
                    LockResponse {
                        lockid: 42,
                        state: LockState::ACQUIRED,
                    }
                    .write_to_out_protocol(p)?;
                    p.write_field_end()
                }),
                "get_table_req" => {
                    let table_id = *state.table_id.lock().unwrap();
                    encode_reply(&header.name, header.sequence_number, |p| {
                        p.write_field_begin(&TFieldIdentifier::new("success", TType::Struct, 0))?;
                        GetTableResult {
                            table: mock_delta_table(table_id),
                        }
                        .write_to_out_protocol(p)?;
                        p.write_field_end()
                    })
                }
                "get_table" => {
                    let table_id = *state.table_id.lock().unwrap();
                    encode_reply(&header.name, header.sequence_number, |p| {
                        p.write_field_begin(&TFieldIdentifier::new("success", TType::Struct, 0))?;
                        mock_delta_table(table_id).write_to_out_protocol(p)?;
                        p.write_field_end()
                    })
                }
                "heartbeat" => {
                    let count = state.heartbeats.fetch_add(1, Ordering::SeqCst);
                    if state
                        .fail_heartbeat_after
                        .is_some_and(|limit| count >= limit)
                    {
                        encode_reply("heartbeat", header.sequence_number, |p| {
                            p.write_field_begin(&TFieldIdentifier::new("o1", TType::Struct, 1))?;
                            NoSuchLockException {
                                message: Some("lock expired".into()),
                            }
                            .write_to_out_protocol(p)?;
                            p.write_field_end()
                        })
                    } else {
                        encode_reply("heartbeat", header.sequence_number, |_| Ok(()))
                    }
                }
                "alter_table" => {
                    if let Some(entered) = &state.alter_entered {
                        entered.wait().await;
                    }
                    if let Some(release) = &state.alter_release {
                        release.wait().await;
                    }
                    state.alters.fetch_add(1, Ordering::SeqCst);
                    encode_reply("alter_table", header.sequence_number, |_| Ok(()))
                }
                "drop_table" | "drop_table_with_environment_context" => {
                    if let Some(entered) = &state.drop_entered {
                        entered.wait().await;
                    }
                    if let Some(release) = &state.drop_release {
                        release.wait().await;
                    }
                    state.drops.fetch_add(1, Ordering::SeqCst);
                    encode_reply(&header.name, header.sequence_number, |_| Ok(()))
                }
                "unlock" => {
                    state.unlocks.fetch_add(1, Ordering::SeqCst);
                    if let Some(notify) = &state.unlock_notify {
                        notify.notify_waiters();
                    }
                    encode_reply("unlock", header.sequence_number, |_| Ok(()))
                }
                other => {
                    assert_eq!(other, "<expected mock HMS RPC>");
                    break;
                }
            };
            if write_message(&mut write_half, Transport::Buffered, &reply)
                .await
                .is_err()
            {
                break;
            }
        }
    }

    fn sample_replacement() -> HmsDeltaTableReplacement {
        HmsDeltaTableReplacement {
            db_name: "db".into(),
            table_name: "t".into(),
            expected_table_id: Some("7".into()),
            columns: vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".into(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            location: "s3://bucket/db/t".into(),
            properties: vec![],
        }
    }

    fn mock_state(fail_heartbeat_after: Option<usize>) -> Arc<MockHmsState> {
        Arc::new(MockHmsState {
            table_id: Mutex::new(7),
            heartbeats: AtomicUsize::new(0),
            alters: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            unlocks: AtomicUsize::new(0),
            fail_heartbeat_after,
            alter_entered: None,
            alter_release: None,
            drop_entered: None,
            drop_release: None,
            unlock_notify: None,
        })
    }

    #[tokio::test]
    async fn test_hms_delta_replace_heartbeats_lock_during_slow_publication() {
        let state = mock_state(None);
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let publication_state = Arc::clone(&state);
        replace_delta_table_with_lock_client(
            client,
            sample_replacement(),
            Box::pin(async move {
                // Wait until at least two periodic heartbeats have renewed the lock.
                tokio::time::timeout(Duration::from_secs(5), async {
                    while publication_state.heartbeats.load(Ordering::SeqCst) < 2 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                Ok(None)
            }),
            Duration::from_millis(15),
        )
        .await
        .unwrap();

        // At least 2 periodic renewals plus the final pre-alter_table check.
        assert!(state.heartbeats.load(Ordering::SeqCst) >= 3);
        assert_eq!(state.alters.load(Ordering::SeqCst), 1);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_delta_replace_aborts_alter_and_returns_unknown_on_lock_loss() {
        let state = mock_state(Some(0));
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let publication_ran = Arc::new(AtomicBool::new(false));
        let publication_ran_clone = Arc::clone(&publication_ran);
        let publication_state = Arc::clone(&state);
        let err = replace_delta_table_with_lock_client(
            client,
            sample_replacement(),
            Box::pin(async move {
                publication_ran_clone.store(true, Ordering::SeqCst);
                // Wait for the background heartbeat to observe NoSuchLockException.
                tokio::time::timeout(Duration::from_secs(5), async {
                    while publication_state.heartbeats.load(Ordering::SeqCst) < 1 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(None)
            }),
            Duration::from_millis(15),
        )
        .await
        .unwrap_err();

        assert!(publication_ran.load(Ordering::SeqCst));
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(ref msg) if msg.to_string().contains("Lost HMS lock ownership")),
            "expected CommitStateUnknown for lock ownership loss, got: {err:?}"
        );
        // Must NOT call alter_table after losing lock ownership.
        assert_eq!(state.alters.load(Ordering::SeqCst), 0);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_delta_replace_pre_alter_heartbeat_fences_fast_publication_lock_loss() {
        // Even if publication finishes before any periodic tick fires, the synchronous
        // pre-alter_table heartbeat detects lock expiry and stops alter_table.
        let state = mock_state(Some(0));
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let err = replace_delta_table_with_lock_client(
            client,
            sample_replacement(),
            Box::pin(async { Ok(None) }),
            Duration::from_secs(60),
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogError::CommitStateUnknown(ref msg) if msg.to_string().contains("Lost HMS lock ownership")),
            "expected CommitStateUnknown on pre-alter heartbeat failure, got: {err:?}"
        );
        assert_eq!(state.heartbeats.load(Ordering::SeqCst), 1);
        assert_eq!(state.alters.load(Ordering::SeqCst), 0);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_delta_replace_revalidates_identity_before_alter() {
        // Simulate an external drop + recreate changing the HMS table id while publication runs.
        let state = mock_state(None);
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let publication_state = Arc::clone(&state);
        let err = replace_delta_table_with_lock_client(
            client,
            sample_replacement(),
            Box::pin(async move {
                *publication_state.table_id.lock().unwrap() = 8;
                Ok(None)
            }),
            Duration::from_secs(60),
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogError::CommitStateUnknown(ref msg) if msg.to_string().contains("catalog table identity changed")),
            "expected CommitStateUnknown when table identity changed during publication, got: {err:?}"
        );
        assert_eq!(state.alters.load(Ordering::SeqCst), 0);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_delta_replace_finalization_and_unlock_outlive_caller_cancellation() {
        let unlock_notify = Arc::new(tokio::sync::Notify::new());
        let state = Arc::new(MockHmsState {
            table_id: Mutex::new(7),
            heartbeats: AtomicUsize::new(0),
            alters: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            unlocks: AtomicUsize::new(0),
            fail_heartbeat_after: None,
            alter_entered: None,
            alter_release: None,
            drop_entered: None,
            drop_release: None,
            unlock_notify: Some(Arc::clone(&unlock_notify)),
        });
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let entered = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Barrier::new(2));
        let caller = {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                replace_delta_table_with_lock_client(
                    client,
                    sample_replacement(),
                    Box::pin(async move {
                        entered.wait().await;
                        release.wait().await;
                        Ok(None)
                    }),
                    Duration::from_millis(15),
                )
                .await
            })
        };
        entered.wait().await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        let unlocked = unlock_notify.notified();
        release.wait().await;
        tokio::time::timeout(Duration::from_secs(5), unlocked)
            .await
            .unwrap();
        assert_eq!(state.alters.load(Ordering::SeqCst), 1);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_drop_table_unlocks_after_caller_cancellation() {
        let drop_entered = Arc::new(tokio::sync::Barrier::new(2));
        let drop_release = Arc::new(tokio::sync::Barrier::new(2));
        let unlock_notify = Arc::new(tokio::sync::Notify::new());
        let state = Arc::new(MockHmsState {
            table_id: Mutex::new(7),
            heartbeats: AtomicUsize::new(0),
            alters: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            unlocks: AtomicUsize::new(0),
            fail_heartbeat_after: None,
            alter_entered: None,
            alter_release: None,
            drop_entered: Some(Arc::clone(&drop_entered)),
            drop_release: Some(Arc::clone(&drop_release)),
            unlock_notify: Some(Arc::clone(&unlock_notify)),
        });
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let caller = tokio::spawn(async move {
            drop_table_with_lock_client(client, "db".into(), "t".into(), true, None, false).await
        });
        drop_entered.wait().await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        let unlocked = unlock_notify.notified();
        drop_release.wait().await;
        tokio::time::timeout(Duration::from_secs(5), unlocked)
            .await
            .unwrap();
        assert_eq!(state.drops.load(Ordering::SeqCst), 1);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_rename_table_unlocks_after_caller_cancellation() {
        let alter_entered = Arc::new(tokio::sync::Barrier::new(2));
        let alter_release = Arc::new(tokio::sync::Barrier::new(2));
        let unlock_notify = Arc::new(tokio::sync::Notify::new());
        let state = Arc::new(MockHmsState {
            table_id: Mutex::new(7),
            heartbeats: AtomicUsize::new(0),
            alters: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            unlocks: AtomicUsize::new(0),
            fail_heartbeat_after: None,
            alter_entered: Some(Arc::clone(&alter_entered)),
            alter_release: Some(Arc::clone(&alter_release)),
            drop_entered: None,
            drop_release: None,
            unlock_notify: Some(Arc::clone(&unlock_notify)),
        });
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let caller = tokio::spawn(async move {
            rename_table_with_lock_client(client, "db".into(), "t".into(), "db".into(), "t2".into())
                .await
        });
        alter_entered.wait().await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        let unlocked = unlock_notify.notified();
        alter_release.wait().await;
        tokio::time::timeout(Duration::from_secs(5), unlocked)
            .await
            .unwrap();
        assert_eq!(state.alters.load(Ordering::SeqCst), 1);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_hms_drop_and_rename_failover_on_unreachable_active_endpoint() {
        use sail_catalog::provider::{CatalogProvider, DropTableOptions, Namespace};
        use tokio::net::TcpListener;

        use crate::HmsCatalogConfig;

        // Endpoint 0: bind and immediately close a listener so TCP connect fails deterministically.
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);

        // Endpoint 1: live mock HMS Thrift peer over TCP.
        let live_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live_addr = live_listener.local_addr().unwrap();
        let state = mock_state(None);
        let server_state = Arc::clone(&state);
        let server_handle = tokio::spawn(async move {
            while let Ok((stream, _)) = live_listener.accept().await {
                let st = Arc::clone(&server_state);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = tokio::io::split(stream);
                    let mut reader = BufReader::new(read_half);
                    while let Ok(request) = read_message(&mut reader, Transport::Buffered).await {
                        let mut input = TBinaryInputProtocol::new(Cursor::new(&request), true);
                        let header = input.read_message_begin().unwrap();
                        let reply = match header.name.as_str() {
                            "lock" => encode_reply("lock", header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                LockResponse {
                                    lockid: 42,
                                    state: LockState::ACQUIRED,
                                }
                                .write_to_out_protocol(p)?;
                                p.write_field_end()
                            }),
                            "get_table_req" => {
                                let table_id = *st.table_id.lock().unwrap();
                                encode_reply(&header.name, header.sequence_number, |p| {
                                    p.write_field_begin(&TFieldIdentifier::new(
                                        "success",
                                        TType::Struct,
                                        0,
                                    ))?;
                                    GetTableResult {
                                        table: mock_delta_table(table_id),
                                    }
                                    .write_to_out_protocol(p)?;
                                    p.write_field_end()
                                })
                            }
                            "alter_table" => {
                                st.alters.fetch_add(1, Ordering::SeqCst);
                                encode_reply("alter_table", header.sequence_number, |_| Ok(()))
                            }
                            "drop_table" | "drop_table_with_environment_context" => {
                                st.drops.fetch_add(1, Ordering::SeqCst);
                                encode_reply(&header.name, header.sequence_number, |_| Ok(()))
                            }
                            "unlock" => {
                                st.unlocks.fetch_add(1, Ordering::SeqCst);
                                encode_reply("unlock", header.sequence_number, |_| Ok(()))
                            }
                            other => {
                                assert_eq!(other, "<expected mock HMS RPC>");
                                break;
                            }
                        };
                        if write_message(&mut write_half, Transport::Buffered, &reply)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });

        let config = HmsCatalogConfig {
            uris: vec![
                format!("thrift://{dead_addr}"),
                format!("thrift://{live_addr}"),
            ],
            ..Default::default()
        };
        let db = Namespace::try_from(vec!["db".to_string()]).unwrap();

        // 1. DROP TABLE fails over from unreachable cached endpoint 0 to healthy endpoint 1.
        let drop_provider = HmsCatalogProvider::try_new("hms".into(), config.clone()).unwrap();
        let _ = drop_provider.current_client().await.unwrap();
        drop_provider
            .drop_table(
                &db,
                "t",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(state.drops.load(Ordering::SeqCst), 1);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);

        // 2. RENAME TABLE fails over from unreachable cached endpoint 0 to healthy endpoint 1.
        let rename_provider = HmsCatalogProvider::try_new("hms".into(), config).unwrap();
        let _ = rename_provider.current_client().await.unwrap();
        rename_provider
            .rename_table(&db, "t", &db, "t2")
            .await
            .unwrap();
        assert_eq!(state.alters.load(Ordering::SeqCst), 1);
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 2);

        server_handle.abort();
    }

    #[tokio::test]
    async fn test_hms_drop_does_not_replay_after_drop_attempted_failure() {
        use sail_catalog::provider::{CatalogProvider, DropTableOptions, Namespace};
        use tokio::net::TcpListener;

        use crate::HmsCatalogConfig;

        // Endpoint 0 grants the lock then drops the TCP connection during drop_table itself.
        let flaky_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let flaky_addr = flaky_listener.local_addr().unwrap();
        let flaky_drops = Arc::new(AtomicUsize::new(0));
        let flaky_drops_cb = Arc::clone(&flaky_drops);
        let flaky_handle = tokio::spawn(async move {
            while let Ok((stream, _)) = flaky_listener.accept().await {
                let drops = Arc::clone(&flaky_drops_cb);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = tokio::io::split(stream);
                    let mut reader = BufReader::new(read_half);
                    while let Ok(request) = read_message(&mut reader, Transport::Buffered).await {
                        let mut input = TBinaryInputProtocol::new(Cursor::new(&request), true);
                        let header = input.read_message_begin().unwrap();
                        match header.name.as_str() {
                            "lock" => {
                                let reply = encode_reply("lock", header.sequence_number, |p| {
                                    p.write_field_begin(&TFieldIdentifier::new(
                                        "success",
                                        TType::Struct,
                                        0,
                                    ))?;
                                    LockResponse {
                                        lockid: 42,
                                        state: LockState::ACQUIRED,
                                    }
                                    .write_to_out_protocol(p)?;
                                    p.write_field_end()
                                });
                                let _ = write_message(&mut write_half, Transport::Buffered, &reply)
                                    .await;
                            }
                            "drop_table" | "drop_table_with_environment_context" => {
                                drops.fetch_add(1, Ordering::SeqCst);
                                // Drop connection without replying so drop outcome is uncertain.
                                break;
                            }
                            "unlock" => {
                                let reply =
                                    encode_reply("unlock", header.sequence_number, |_| Ok(()));
                                let _ = write_message(&mut write_half, Transport::Buffered, &reply)
                                    .await;
                            }
                            _ => break,
                        }
                    }
                });
            }
        });

        // Endpoint 1 must NEVER receive a replayed drop_table.
        let backup_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup_addr = backup_listener.local_addr().unwrap();
        let backup_connections = Arc::new(AtomicUsize::new(0));
        let backup_connections_cb = Arc::clone(&backup_connections);
        let backup_handle = tokio::spawn(async move {
            while let Ok((_stream, _)) = backup_listener.accept().await {
                backup_connections_cb.fetch_add(1, Ordering::SeqCst);
            }
        });

        let config = HmsCatalogConfig {
            uris: vec![
                format!("thrift://{flaky_addr}"),
                format!("thrift://{backup_addr}"),
            ],
            ..Default::default()
        };
        let db = Namespace::try_from(vec!["db".to_string()]).unwrap();
        let provider = HmsCatalogProvider::try_new("hms".into(), config).unwrap();
        let err = provider
            .drop_table(
                &db,
                "t",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::External(_)));
        assert_eq!(flaky_drops.load(Ordering::SeqCst), 1);
        assert_eq!(backup_connections.load(Ordering::SeqCst), 0);

        flaky_handle.abort();
        backup_handle.abort();
    }

    #[test]
    fn test_caller_cancel_flag_disarm_releases_arc_without_setting_flag() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CallerCancelFlag::new(Arc::clone(&cancelled));
        assert_eq!(Arc::strong_count(&cancelled), 2);
        guard.disarm();
        assert_eq!(Arc::strong_count(&cancelled), 1);
        assert!(!cancelled.load(Ordering::SeqCst));

        let cancelled_drop = Arc::new(AtomicBool::new(false));
        let guard_drop = CallerCancelFlag::new(Arc::clone(&cancelled_drop));
        assert_eq!(Arc::strong_count(&cancelled_drop), 2);
        drop(guard_drop);
        assert_eq!(Arc::strong_count(&cancelled_drop), 1);
        assert!(cancelled_drop.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_hms_table_lock_guard_releases_lock_when_completed_join_handle_dropped() {
        let unlock_notify = Arc::new(tokio::sync::Notify::new());
        let state = Arc::new(MockHmsState {
            table_id: Mutex::new(7),
            heartbeats: AtomicUsize::new(0),
            alters: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            unlocks: AtomicUsize::new(0),
            fail_heartbeat_after: None,
            alter_entered: None,
            alter_release: None,
            drop_entered: None,
            drop_release: None,
            unlock_notify: Some(Arc::clone(&unlock_notify)),
        });
        let client = ThriftHiveMetastoreClient(Client::new(
            MockHmsConnector {
                state: Arc::clone(&state),
            },
            Transport::Buffered,
        ));
        let acquired = Arc::new(tokio::sync::Notify::new());
        let acquired_cb = Arc::clone(&acquired);
        let handle = tokio::spawn(async move {
            let lock_id = acquire_table_lock(&client, "db", "t").await.unwrap();
            let guard = HmsTableLockGuard::new(client, "db".to_string(), "t".to_string(), lock_id);
            acquired_cb.notify_one();
            guard
        });

        // Wait until the acquisition task has already finished and placed HmsTableLockGuard
        // in the JoinHandle output slot, simulating caller cancellation before resuming `.await`.
        acquired.notified().await;
        while !handle.is_finished() {
            tokio::task::yield_now().await;
        }
        drop(handle);

        tokio::time::timeout(Duration::from_secs(5), unlock_notify.notified())
            .await
            .unwrap();
        assert_eq!(state.unlocks.load(Ordering::SeqCst), 1);
    }
}
