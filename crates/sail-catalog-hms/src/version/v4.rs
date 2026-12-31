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

use super::{
    CreateTableOnceError, DEFAULT_HMS_CATALOG, get_table_req, get_tables_by_name_req,
    hms_client_error,
};

fn catalog_name(default_catalog: Option<&str>) -> String {
    default_catalog.unwrap_or(DEFAULT_HMS_CATALOG).to_string()
}

fn with_catalog(mut table: Table, default_catalog: Option<&str>) -> Table {
    if table.cat_name.is_none() {
        table.cat_name = Some(catalog_name(default_catalog));
    }
    table
}

pub(super) async fn get_database(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    default_catalog: Option<&str>,
) -> CatalogResult<Database> {
    match client
        .get_database_req(GetDatabaseRequest {
            name: Some(db_name.to_string()),
            catalog_name: Some(catalog_name(default_catalog)),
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
    default_catalog: Option<&str>,
    delete_data: bool,
    cascade: bool,
    if_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    let ignore_unknown_db = if_exists || attempt > 0;
    match client
        .drop_database_req(DropDatabaseRequest {
            name: db_name.to_string(),
            catalog_name: Some(catalog_name(default_catalog)),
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
    default_catalog: Option<&str>,
    context: &str,
) -> CatalogResult<Table> {
    let cat = catalog_name(default_catalog);
    get_table_req(client, db_name, table_name, Some(&cat), context).await
}

pub(super) async fn get_tables_by_name(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_names: Vec<String>,
    default_catalog: Option<&str>,
) -> CatalogResult<Vec<Table>> {
    let cat = catalog_name(default_catalog);
    get_tables_by_name_req(client, db_name, table_names, Some(&cat)).await
}

pub(super) async fn create_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    default_catalog: Option<&str>,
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
            table: with_catalog(table, default_catalog),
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
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableReqException::O1(_))) => Err(
            CatalogError::AlreadyExists(object, format!("{db_name}.{table_name}")),
        ),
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
    default_catalog: Option<&str>,
) -> Result<(), CreateTableOnceError> {
    match client
        .create_table_req(CreateTableRequest {
            table: with_catalog(table, default_catalog),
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
            Err(CreateTableOnceError::Conflict(CatalogError::Conflict(
                format!("Table '{db_name}.{table_name}' was concurrently created"),
            )))
        }
        Ok(MaybeException::Exception(err)) => {
            Err(CreateTableOnceError::Rejected(CatalogError::External(
                format!("Failed to create HMS table '{db_name}.{table_name}': {err:?}"),
            )))
        }
        Err(err) => Err(CreateTableOnceError::Uncertain(hms_client_error(
            &format!("Failed to create HMS table '{db_name}.{table_name}'"),
            err,
        ))),
    }
}

pub(super) async fn alter_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    default_catalog: Option<&str>,
) -> CatalogResult<()> {
    let cat = catalog_name(default_catalog);
    let table = with_catalog(table, default_catalog);
    match client
        .alter_table_req(AlterTableRequest {
            cat_name: Some(cat),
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
