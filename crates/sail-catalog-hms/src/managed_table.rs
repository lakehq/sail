// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::provider::AlterTableOptions;
use sail_common_datafusion::catalog::managed::{
    metadata_location_update, metadata_location_value, previous_metadata_location_update,
};
use sail_common_hms::hms::{
    CheckLockRequest, DataOperationType, LockComponent, LockLevel, LockRequest, LockState,
    LockType, Table, ThriftHiveMetastoreCheckLockException, ThriftHiveMetastoreClient,
    ThriftHiveMetastoreLockException, ThriftHiveMetastoreUnlockException, UnlockRequest,
};
use sail_thrift::MaybeException;

use crate::provider::{HmsCatalogProvider, apply_alter_table_options};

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
    let current = hms_table.parameters.as_ref().and_then(|parameters| {
        metadata_location_value(
            parameters
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .map(ToString::to_string)
    });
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
    let (db_name, table_name) = (db_name.to_owned(), table_name.to_owned());
    let (mut reply, receive) = tokio::sync::oneshot::channel();
    // Once a lock request is sent, the server can grant it even if the caller
    // disconnects. Keep ownership of the lock until it is released.
    provider.primary.spawn(async move {
        let result = async {
            if reply.is_closed() {
                return Ok(());
            }
            let Some(lock_id) =
                acquire_table_lock(&client, &db_name, &table_name, &mut reply).await?
            else {
                return Ok(());
            };
            let prepare = async {
                let mut table = HmsCatalogProvider::get_table_with_client(
                    &client,
                    &db_name,
                    &table_name,
                    "Failed to fetch HMS table for locked alter",
                )
                .await?;
                for option in options {
                    apply_alter_table_options(&mut table, &db_name, &table_name, option)?;
                }
                Ok::<_, CatalogError>(table)
            };
            let prepared = tokio::select! {
                biased;
                () = reply.closed() => Ok(None),
                table = prepare => table.map(Some),
            };
            let result = match prepared {
                Ok(Some(table)) if !reply.is_closed() => {
                    HmsCatalogProvider::alter_table_with_client(
                        &client,
                        &db_name,
                        &table_name,
                        table,
                    )
                    .await
                }
                Ok(_) => Ok(()),
                Err(error) => Err(error),
            };
            let unlock = release_table_lock(&client, &db_name, &table_name, lock_id).await;
            if let Err(ref error) = unlock
                && reply.is_closed()
            {
                log::warn!(
                    "Failed to release HMS lock {lock_id} for '{db_name}.{table_name}' after caller cancellation: {error}"
                );
            }
            result.and(unlock)
        }
        .await;
        let _ = reply.send(result);
    });
    receive
        .await
        .map_err(|error| CatalogError::Internal(error.to_string()))?
}

async fn acquire_table_lock(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    reply: &mut tokio::sync::oneshot::Sender<CatalogResult<()>>,
) -> CatalogResult<Option<i64>> {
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
            state if state == LockState::ACQUIRED => return Ok(Some(response.lockid)),
            state if state == LockState::WAITING => {
                if start.elapsed() >= HMS_LOCK_ACQUIRE_TIMEOUT {
                    let _ = release_table_lock(client, db_name, table_name, response.lockid).await;
                    return Err(CatalogError::Conflict(format!(
                        "Timed out while waiting for HMS lock on '{db_name}.{table_name}'"
                    )));
                }
                let check = async {
                    tokio::time::sleep(HMS_LOCK_CHECK_INTERVAL).await;
                    client
                        .check_lock(CheckLockRequest {
                            lockid: response.lockid,
                            txnid: None,
                            elapsed_ms: Some(start.elapsed().as_millis() as i64),
                        })
                        .await
                };
                let checked = tokio::select! {
                    biased;
                    () = reply.closed() => {
                        if let Err(error) =
                            release_table_lock(client, db_name, table_name, response.lockid).await
                        {
                            log::warn!(
                                "Failed to release HMS lock {} for '{db_name}.{table_name}' after caller cancellation: {error}",
                                response.lockid
                            );
                        }
                        return Ok(None);
                    }
                    checked = check => checked,
                };
                response = match checked {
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
