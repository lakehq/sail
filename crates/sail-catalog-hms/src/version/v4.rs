// SPDX-License-Identifier: Apache-2.0

//! Hive Metastore 4.x protocol routing.

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_common_hms::hms::{
    AlterTableRequest, CreateTableRequest, Database, DropDatabaseRequest, GetDatabaseRequest,
    Table, ThriftHiveMetastoreAlterTableReqException, ThriftHiveMetastoreClient,
    ThriftHiveMetastoreCreateTableReqException, ThriftHiveMetastoreDropDatabaseReqException,
    ThriftHiveMetastoreGetDatabaseReqException,
};
use sail_thrift::MaybeException;

use super::{get_table_req, get_tables_by_name_req, hms_client_error};

const DEFAULT_HMS_CATALOG: &str = "hive";

pub(super) async fn get_database(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
) -> CatalogResult<Database> {
    match client
        .get_database_req(GetDatabaseRequest {
            name: Some(db_name.to_string()),
            catalog_name: Some(DEFAULT_HMS_CATALOG.to_string()),
            ..Default::default()
        })
        .await
    {
        Ok(MaybeException::Ok(database)) => Ok(database),
        Ok(MaybeException::Exception(ThriftHiveMetastoreGetDatabaseReqException::O1(_))) => Err(
            CatalogError::NotFound(CatalogObject::Database, db_name.to_string()),
        ),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to fetch HMS database '{db_name}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("Failed to fetch HMS database '{db_name}'"),
            err,
        )),
    }
}

pub(super) async fn drop_database(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    delete_data: bool,
    cascade: bool,
    if_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    let ignore_unknown_db = if_exists || attempt > 0;
    match client
        .drop_database_req(DropDatabaseRequest {
            name: db_name.to_string(),
            catalog_name: Some(DEFAULT_HMS_CATALOG.to_string()),
            ignore_unknown_db,
            delete_data,
            cascade,
            soft_delete: Some(false),
            txn_id: Some(0),
            delete_managed_dir: Some(true),
        })
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreDropDatabaseReqException::O1(_)))
            if ignore_unknown_db =>
        {
            Ok(())
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreDropDatabaseReqException::O1(_))) => Err(
            CatalogError::NotFound(CatalogObject::Database, db_name.to_string()),
        ),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to drop HMS database '{db_name}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("Failed to drop HMS database '{db_name}'"),
            err,
        )),
    }
}

pub(super) async fn get_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    context: &str,
) -> CatalogResult<Table> {
    get_table_req(client, db_name, table_name, context).await
}

pub(super) async fn get_tables_by_name(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_names: Vec<String>,
) -> CatalogResult<Vec<Table>> {
    get_tables_by_name_req(client, db_name, table_names).await
}

pub(super) async fn create_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    object: CatalogObject,
    if_not_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    let label = match object {
        CatalogObject::View => "view",
        _ => "table",
    };
    match client
        .create_table_req(CreateTableRequest {
            table,
            env_context: None,
            primary_keys: None,
            foreign_keys: None,
            processor_capabilities: None,
            processor_identifier: None,
        })
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableReqException::O1(_)))
            if if_not_exists || attempt > 0 =>
        {
            Ok(())
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableReqException::O1(_))) => {
            Err(CatalogError::AlreadyExists(
                object,
                format!("{db_name}.{table_name}"),
            ))
        }
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to create HMS {label} '{db_name}.{table_name}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("Failed to create HMS {label} '{db_name}.{table_name}'"),
            err,
        )),
    }
}

pub(super) async fn create_table_once(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
) -> CatalogResult<()> {
    match client
        .create_table_req(CreateTableRequest {
            table,
            env_context: None,
            primary_keys: None,
            foreign_keys: None,
            processor_capabilities: None,
            processor_identifier: None,
        })
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableReqException::O1(_))) => {
            Err(CatalogError::Conflict(format!(
                "Table '{db_name}.{table_name}' was concurrently created"
            )))
        }
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to create HMS table '{db_name}.{table_name}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("Failed to create HMS table '{db_name}.{table_name}'"),
            err,
        )),
    }
}

pub(super) async fn alter_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
) -> CatalogResult<()> {
    match client
        .alter_table_req(AlterTableRequest {
            cat_name: Some(DEFAULT_HMS_CATALOG.to_string()),
            db_name: db_name.to_string(),
            table_name: table_name.to_string(),
            table,
            environment_context: None,
            write_id: Some(-1),
            valid_write_id_list: None,
            processor_capabilities: None,
            processor_identifier: None,
            expected_parameter_key: None,
            expected_parameter_value: None,
        })
        .await
    {
        Ok(MaybeException::Ok(_)) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreAlterTableReqException::O1(err))) => {
            Err(CatalogError::External(format!(
                "Failed to alter HMS table '{db_name}.{table_name}': invalid operation: {err:?}"
            )))
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreAlterTableReqException::O2(err))) => {
            Err(CatalogError::External(format!(
                "Failed to alter HMS table '{db_name}.{table_name}': metastore error: {err:?}"
            )))
        }
        Err(err) => Err(hms_client_error(
            &format!("Failed to alter HMS table '{db_name}.{table_name}'"),
            err,
        )),
    }
}
