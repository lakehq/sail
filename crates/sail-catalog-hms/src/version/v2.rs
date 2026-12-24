// SPDX-License-Identifier: Apache-2.0

//! Hive Metastore 2.x protocol routing.

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_common_hms::hms::{
    Database, Table, ThriftHiveMetastoreClient, ThriftHiveMetastoreGetTableException,
};
use sail_thrift::MaybeException;

use super::{
    CreateTableOnceError, alter_table_legacy, create_table_legacy, create_table_once_legacy,
    drop_database_legacy, get_database_legacy, hms_client_error,
};

fn sanitize_table(mut table: Table) -> Table {
    // Strip Hive 3.x+/4.x+-only optional fields before serializing to HMS 2.x.
    table.cat_name = None;
    table.owner_type = None;
    table.id = None;
    table
}

pub(super) async fn get_database(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
) -> CatalogResult<Database> {
    get_database_legacy(client, db_name).await
}

pub(super) async fn drop_database(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    delete_data: bool,
    cascade: bool,
    if_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    drop_database_legacy(client, db_name, delete_data, cascade, if_exists, attempt).await
}

pub(super) async fn get_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    context: &str,
) -> CatalogResult<Table> {
    match client
        .get_table(db_name.to_string(), table_name.to_string())
        .await
    {
        Ok(MaybeException::Ok(table)) => Ok(table),
        Ok(MaybeException::Exception(ThriftHiveMetastoreGetTableException::O2(_))) => Err(
            CatalogError::NotFound(CatalogObject::Table, format!("{db_name}.{table_name}")),
        ),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "{context} '{db_name}.{table_name}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("{context} '{db_name}.{table_name}'"),
            err,
        )),
    }
}

pub(super) async fn get_tables_by_name(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_names: Vec<String>,
) -> CatalogResult<Vec<Table>> {
    match client
        .get_table_objects_by_name(db_name.to_string(), table_names)
        .await
    {
        Ok(MaybeException::Ok(tables)) => Ok(tables),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to batch-fetch HMS tables: {err:?}"
        ))),
        Err(err) => Err(hms_client_error("Failed to batch-fetch HMS tables", err)),
    }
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
    create_table_legacy(
        client,
        db_name,
        table_name,
        sanitize_table(table),
        object,
        if_not_exists,
        attempt,
    )
    .await
}

pub(super) async fn create_table_once(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
) -> Result<(), CreateTableOnceError> {
    create_table_once_legacy(client, db_name, table_name, sanitize_table(table)).await
}

pub(super) async fn alter_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
) -> CatalogResult<()> {
    alter_table_legacy(client, db_name, table_name, sanitize_table(table)).await
}
