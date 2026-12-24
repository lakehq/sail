// SPDX-License-Identifier: Apache-2.0

//! Hive Metastore 3.x protocol routing.

use sail_catalog::error::{CatalogObject, CatalogResult};
use sail_common_hms::hms::{Database, Table, ThriftHiveMetastoreClient};

use super::{
    CreateTableOnceError, alter_table_legacy, create_table_legacy, create_table_once_legacy,
    drop_database_legacy, get_database_legacy, get_table_req, get_tables_by_name_req,
};

fn sanitize_table(mut table: Table) -> Table {
    // Strip Hive 4.x-only read-only table id before serializing to HMS 3.x.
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
    get_table_req(client, db_name, table_name, None, context).await
}

pub(super) async fn get_tables_by_name(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_names: Vec<String>,
) -> CatalogResult<Vec<Table>> {
    get_tables_by_name_req(client, db_name, table_names, None).await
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
