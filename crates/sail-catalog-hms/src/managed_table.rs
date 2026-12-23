// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::time::{Duration, Instant};

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::iceberg_catalog_metadata_location;
use sail_catalog::provider::{AlterTableOptions, CreateTableColumnOptions, TablePublication};
use sail_common_datafusion::catalog::iceberg::{ICEBERG_TABLE_TYPE_KEY, ICEBERG_TABLE_TYPE_VALUE};
use sail_common_datafusion::catalog::managed::{
    metadata_location_update, previous_metadata_location_update,
};
use sail_common_hms::hms::{
    CheckLockRequest, DataOperationType, LockComponent, LockLevel, LockRequest, LockState,
    LockType, SerDeInfo, StorageDescriptor, Table, ThriftHiveMetastoreCheckLockException,
    ThriftHiveMetastoreClient, ThriftHiveMetastoreLockException,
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

pub(crate) struct HmsDeltaTableReplacement<'a> {
    pub db_name: &'a str,
    pub table_name: &'a str,
    pub expected_table_id: Option<&'a str>,
    pub columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub location: &'a str,
    pub properties: Vec<(String, String)>,
}

/// Replaces an existing Delta table in HMS under an exclusive table lock:
/// 1. Acquires HMS exclusive lock and verifies the table still exists, is Delta,
///    has the expected identity/location.
/// 2. Runs `publication` to commit the Delta transaction atomically to `_delta_log`.
///    If storage publication fails, HMS is left untouched.
/// 3. Updates the HMS table entry in-place via `alter_table` (never dropping it).
///    If `alter_table` fails or times out after `_delta_log` committed, returns
///    `CommitStateUnknown` so callers do not assume rollback or delete committed files.
pub(crate) async fn replace_delta_table_with_lock(
    provider: &HmsCatalogProvider,
    replacement: HmsDeltaTableReplacement<'_>,
    publication: TablePublication,
) -> CatalogResult<()> {
    let HmsDeltaTableReplacement {
        db_name,
        table_name,
        expected_table_id,
        columns,
        comment,
        location,
        properties,
    } = replacement;
    let (_, client) = provider.current_client().await?;
    let lock_id = acquire_table_lock(&client, db_name, table_name).await?;
    let mut storage_committed = false;
    let result = async {
        let mut hms_table = match HmsCatalogProvider::get_table_with_client(
            &client,
            db_name,
            table_name,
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
        if is_view_table(&hms_table) || !is_delta_table_parameters(hms_table.parameters.as_ref()) {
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
        let current_location = table_location(&hms_table);
        if current_location.as_deref().map(normalize_location_for_comparison)
            != Some(normalize_location_for_comparison(location))
        {
            return Err(CatalogError::Conflict(format!(
                "Cannot replace Delta table '{db_name}.{table_name}' because the table location changed"
            )));
        }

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
            let columns_for_sd: Vec<CreateTableColumnOptions> = if existing_part_names.is_empty() {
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
            sd.location = Some(location.to_string());
            let serde = sd.serde_info.get_or_insert_with(SerDeInfo::default);
            serde
                .parameters
                .get_or_insert_with(HashMap::new)
                .insert(SPARK_DATASOURCE_PATH_KEY.to_string(), location.to_string());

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

        apply_delta_table_metadata(&mut hms_table, columns, comment, properties)?;

        // Commit to `_delta_log` atomically while holding the HMS table lock.
        let published = publication.await?;
        storage_committed = true;

        if let Some(metadata) = published {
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
            apply_delta_table_metadata(
                &mut hms_table,
                published_columns,
                published_comment,
                published_properties,
            )?;
        }

        HmsCatalogProvider::alter_table_with_client(&client, db_name, table_name, hms_table).await
    }
    .await;
    let _ = release_table_lock(&client, db_name, table_name, lock_id).await;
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
}

async fn acquire_table_lock(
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

async fn release_table_lock(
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
