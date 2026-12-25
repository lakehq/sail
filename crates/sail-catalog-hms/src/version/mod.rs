// SPDX-License-Identifier: Apache-2.0

//! HMS protocol version routing and shared RPC helpers.
//!
//! RPCs whose Thrift wire signatures are identical across Hive Metastore 2.x, 3.x,
//! and 4.x live directly in this module. Version-divergent RPCs (`get_database`,
//! `drop_database`, `get_table`, `get_tables_by_name`, `create_table`, `alter_table`)
//! are routed to the `v2`, `v3`, or `v4` modules according to [`HmsProtocolVersion`].

mod v2;
mod v3;
mod v4;

#[cfg(test)]
mod tests;

use std::fmt;

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_common_hms::hms::{
    Database, EnvironmentContext, GetDatabaseRequest, Partition, Table, ThriftHiveMetastoreClient,
    ThriftHiveMetastoreCreateDatabaseException, ThriftHiveMetastoreDropTableException,
    ThriftHiveMetastoreDropTableWithEnvironmentContextException,
};
use sail_thrift::{ClientError, MaybeException};

/// Configured HMS protocol version selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HmsVersionConfig {
    /// Detect the server's HMS protocol version automatically on connect.
    #[default]
    Auto,
    /// Pin to a specific HMS major protocol version.
    Pinned(HmsProtocolVersion),
}

/// Concrete HMS Thrift protocol major version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HmsProtocolVersion {
    /// Hive Metastore 2.x (e.g. 2.1, 2.3).
    V2,
    /// Hive Metastore 3.x (e.g. 3.0, 3.1).
    V3,
    /// Hive Metastore 4.x (e.g. 4.0, 4.1, 4.2).
    V4,
}

impl fmt::Display for HmsProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V2 => f.write_str("2"),
            Self::V3 => f.write_str("3"),
            Self::V4 => f.write_str("4"),
        }
    }
}

impl HmsVersionConfig {
    /// Parses an optional HMS `version` configuration string.
    ///
    /// Accepted values (case-insensitive):
    /// - `None` or `"auto"` -> [`HmsVersionConfig::Auto`]
    /// - `"2"`, `"2.x"`, `"2.<minor>[.<patch>]"`, `"v2"`, `"hms2"`, `"hive2"` -> [`HmsProtocolVersion::V2`]
    /// - `"3"`, `"3.x"`, `"3.<minor>[.<patch>]"`, `"v3"`, `"hms3"`, `"hive3"` -> [`HmsProtocolVersion::V3`]
    /// - `"4"`, `"4.x"`, `"4.<minor>[.<patch>]"`, `"v4"`, `"hms4"`, `"hive4"` -> [`HmsProtocolVersion::V4`]
    pub fn from_config(raw: Option<&str>) -> CatalogResult<Self> {
        let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Auto);
        };
        let normalized = raw.to_ascii_lowercase();
        if normalized == "auto" {
            return Ok(Self::Auto);
        }
        let stripped = if let Some(rest) = normalized
            .strip_prefix("hive")
            .or_else(|| normalized.strip_prefix("hms"))
            .or_else(|| normalized.strip_prefix('v'))
        {
            rest.trim_start_matches(['-', '_'])
        } else {
            normalized.as_str()
        };

        let parts: Vec<&str> = stripped.split('.').collect();
        let major = parts.first().copied().unwrap_or_default();
        let rest = &parts[1..];
        let valid_rest = rest.iter().enumerate().all(|(idx, &part)| {
            if part == "x" {
                idx + 1 == rest.len()
            } else {
                !part.is_empty() && part.chars().all(|c| c.is_ascii_digit())
            }
        });
        if !valid_rest {
            return Err(invalid_version_error(raw));
        }

        match major {
            "2" => Ok(Self::Pinned(HmsProtocolVersion::V2)),
            "3" => Ok(Self::Pinned(HmsProtocolVersion::V3)),
            "4" => Ok(Self::Pinned(HmsProtocolVersion::V4)),
            _ => Err(invalid_version_error(raw)),
        }
    }
}

fn invalid_version_error(raw: &str) -> CatalogError {
    CatalogError::InvalidArgument(format!(
        "Unsupported HMS version '{raw}', expected 'auto', '2' (e.g. '2.3'), '3' (e.g. '3.1'), or '4' (e.g. '4.0', '4.1')"
    ))
}

/// Converts a Thrift [`ClientError`] into a [`CatalogError`], preserving
/// transport-level classification for failover retry logic.
pub(crate) fn hms_client_error(context: &str, error: ClientError) -> CatalogError {
    match &error {
        ClientError::Transport(_) => {
            CatalogError::External(format!("{context}: transport error: {error}"))
        }
        _ => CatalogError::External(format!("{context}: {error}")),
    }
}

/// Default catalog name used by Hive Metastore when none can be queried from the server.
pub(crate) const DEFAULT_HMS_CATALOG: &str = "hive";

/// Outcome classification for single-attempt `create_table_once` RPCs.
///
/// Distinguishes deterministic server rejections (which must not trigger readback
/// reconciliation or `CommitStateUnknown`) from transport/protocol failures where
/// the server outcome is uncertain.
pub(crate) enum CreateTableOnceError {
    /// Table already exists (`AlreadyExistsException`).
    Conflict(CatalogError),
    /// Deterministic HMS server exception other than `AlreadyExistsException`.
    Rejected(CatalogError),
    /// Thrift client/transport failure where commit state is uncertain.
    Uncertain(CatalogError),
}

/// Resolves the server's default HMS catalog name for V4 RPCs.
///
/// Hive 4.x `*_req` RPCs require a consistent catalog name across database and table
/// operations. First queries `metastore.catalog.default` via `get_config_value` so even
/// an empty HMS 4.x server with a custom default catalog resolves accurately, falling back
/// to legacy `get_database("default")` / `get_all_databases()` if config lookup is denied
/// or unavailable.
pub(crate) async fn resolve_default_catalog(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
) -> CatalogResult<Option<String>> {
    if version != HmsProtocolVersion::V4 {
        return Ok(None);
    }

    match client
        .get_config_value("metastore.catalog.default".to_string(), String::new())
        .await
    {
        Ok(MaybeException::Ok(catalog)) => {
            let trimmed = catalog.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_string()));
            }
        }
        Ok(MaybeException::Exception(_)) => {}
        Err(err) if err.is_unknown_method() => {}
        Err(err) => {
            return Err(hms_client_error(
                "Failed to resolve HMS default catalog via get_config_value",
                err,
            ));
        }
    }

    match client.get_database("default".to_string()).await {
        Ok(MaybeException::Ok(db)) => {
            return Ok(Some(
                db.catalog_name
                    .filter(|c| !c.is_empty())
                    .unwrap_or_else(|| DEFAULT_HMS_CATALOG.to_string()),
            ));
        }
        Ok(MaybeException::Exception(_)) => {}
        Err(err) if err.is_unknown_method() => {
            return Ok(Some(DEFAULT_HMS_CATALOG.to_string()));
        }
        Err(err) => {
            return Err(hms_client_error(
                "Failed to resolve HMS default catalog via get_database",
                err,
            ));
        }
    }

    let databases = match client.get_all_databases().await {
        Ok(MaybeException::Ok(databases)) => databases,
        Ok(MaybeException::Exception(_)) => return Ok(Some(DEFAULT_HMS_CATALOG.to_string())),
        Err(err) => {
            return Err(hms_client_error(
                "Failed to resolve HMS default catalog via get_all_databases",
                err,
            ));
        }
    };

    if let Some(first_db) = databases.into_iter().next() {
        match client.get_database(first_db).await {
            Ok(MaybeException::Ok(db)) => {
                if let Some(catalog) = db.catalog_name.filter(|c| !c.is_empty()) {
                    return Ok(Some(catalog));
                }
            }
            Ok(MaybeException::Exception(_)) => {}
            Err(err) => {
                return Err(hms_client_error(
                    "Failed to resolve HMS default catalog via fallback get_database",
                    err,
                ));
            }
        }
    }

    Ok(Some(DEFAULT_HMS_CATALOG.to_string()))
}

/// Probes the connected HMS server to determine its protocol version.
///
/// Detection uses lightweight, read-only RPC capability probes:
/// 1. `get_database_req` (introduced in Hive 4.0) -> [`HmsProtocolVersion::V4`]
/// 2. `get_catalogs` (introduced in Hive 3.0) -> [`HmsProtocolVersion::V3`]
/// 3. Otherwise -> [`HmsProtocolVersion::V2`]
pub(crate) async fn detect_version(
    client: &ThriftHiveMetastoreClient,
) -> CatalogResult<HmsProtocolVersion> {
    match client
        .get_database_req(GetDatabaseRequest {
            name: Some("default".to_string()),
            catalog_name: Some(DEFAULT_HMS_CATALOG.to_string()),
            ..Default::default()
        })
        .await
    {
        Ok(_) => return Ok(HmsProtocolVersion::V4),
        Err(err) if err.is_unknown_method() => {}
        Err(err) => {
            return Err(hms_client_error(
                "Failed to probe HMS server version via get_database_req",
                err,
            ));
        }
    }

    match client.get_catalogs().await {
        Ok(_) => Ok(HmsProtocolVersion::V3),
        Err(err) if err.is_unknown_method() => Ok(HmsProtocolVersion::V2),
        Err(err) => Err(hms_client_error(
            "Failed to probe HMS server version via get_catalogs",
            err,
        )),
    }
}

// ---------------------------------------------------------------------------
// Shared RPCs (identical wire protocol across HMS 2.x, 3.x, and 4.x)
// ---------------------------------------------------------------------------

pub(crate) async fn create_database(
    client: &ThriftHiveMetastoreClient,
    mut database: Database,
    db_name: &str,
    default_catalog: Option<&str>,
    if_not_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    if database.catalog_name.is_none()
        && let Some(catalog) = default_catalog
    {
        database.catalog_name = Some(catalog.to_string());
    }
    match client.create_database(database).await {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateDatabaseException::O1(_)))
            if if_not_exists || attempt > 0 =>
        {
            Ok(())
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateDatabaseException::O1(_))) => Err(
            CatalogError::AlreadyExists(CatalogObject::Database, db_name.to_string()),
        ),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to create HMS database: {err:?}"
        ))),
        Err(err) => Err(hms_client_error("Failed to create HMS database", err)),
    }
}

pub(crate) async fn list_database_names(
    client: &ThriftHiveMetastoreClient,
    pattern: Option<String>,
) -> CatalogResult<Vec<String>> {
    match pattern {
        Some(pat) => match client.get_databases(pat).await {
            Ok(MaybeException::Ok(databases)) => Ok(databases),
            Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                "Failed to list HMS databases: {err:?}"
            ))),
            Err(err) => Err(hms_client_error("Failed to list HMS databases", err)),
        },
        None => match client.get_all_databases().await {
            Ok(MaybeException::Ok(databases)) => Ok(databases),
            Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                "Failed to list HMS databases: {err:?}"
            ))),
            Err(err) => Err(hms_client_error("Failed to list HMS databases", err)),
        },
    }
}

pub(crate) async fn list_table_names(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
) -> CatalogResult<Vec<String>> {
    match client.get_all_tables(db_name.to_string()).await {
        Ok(MaybeException::Ok(names)) => Ok(names),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to list HMS tables for '{db_name}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("Failed to list HMS tables for '{db_name}'"),
            err,
        )),
    }
}

pub(crate) async fn drop_table(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table: &str,
    delete_data: bool,
    if_exists: bool,
) -> CatalogResult<()> {
    match client
        .drop_table(db_name.to_string(), table.to_string(), delete_data)
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreDropTableException::O1(_)))
            if if_exists =>
        {
            Ok(())
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreDropTableException::O1(_))) => Err(
            CatalogError::NotFound(CatalogObject::Table, format!("{db_name}.{table}")),
        ),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to drop HMS table '{db_name}.{table}': {err:?}"
        ))),
        Err(err) => Err(hms_client_error(
            &format!("Failed to drop HMS table '{db_name}.{table}'"),
            err,
        )),
    }
}

pub(crate) async fn drop_table_with_environment_context(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table: &str,
    delete_data: bool,
    environment_context: EnvironmentContext,
    if_exists: bool,
) -> CatalogResult<()> {
    match client
        .drop_table_with_environment_context(
            db_name.to_string(),
            table.to_string(),
            delete_data,
            environment_context,
        )
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(
            ThriftHiveMetastoreDropTableWithEnvironmentContextException::O1(_),
        )) if if_exists => Ok(()),
        Ok(MaybeException::Exception(
            ThriftHiveMetastoreDropTableWithEnvironmentContextException::O1(_),
        )) => Err(CatalogError::NotFound(
            CatalogObject::Table,
            format!("{db_name}.{table}"),
        )),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to drop HMS table '{db_name}.{table}': {err:?}"
        ))),
        Err(err) if err.is_unknown_method() => {
            drop_table(client, db_name, table, delete_data, if_exists).await
        }
        Err(err) => Err(hms_client_error(
            &format!("Failed to drop HMS table '{db_name}.{table}'"),
            err,
        )),
    }
}

fn partition_rpc_result<T, E: fmt::Debug>(
    context: &str,
    result: Result<MaybeException<T, E>, ClientError>,
) -> CatalogResult<T> {
    match result.map_err(|e| hms_client_error(context, e))? {
        MaybeException::Ok(value) => Ok(value),
        MaybeException::Exception(error) => {
            Err(CatalogError::External(format!("{context}: {error:?}")))
        }
    }
}

pub(crate) async fn get_partition_names(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    partition_values: &[Option<String>],
) -> CatalogResult<Vec<String>> {
    let context = "Failed to list HMS partition names";
    if partition_values.iter().all(Option::is_none) {
        partition_rpc_result(
            context,
            client
                .get_partition_names(db_name.to_string(), table_name.to_string(), -1)
                .await,
        )
    } else {
        // HMS uses empty strings as wildcards for unspecified columns.
        let values = partition_values
            .iter()
            .cloned()
            .map(Option::unwrap_or_default)
            .collect();
        partition_rpc_result(
            context,
            client
                .get_partition_names_ps(db_name.to_string(), table_name.to_string(), values, -1)
                .await,
        )
    }
}

pub(crate) async fn get_partitions_by_names(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    names: Vec<String>,
) -> CatalogResult<Vec<Partition>> {
    partition_rpc_result(
        "Failed to fetch HMS partitions by name",
        client
            .get_partitions_by_names(db_name.to_string(), table_name.to_string(), names)
            .await,
    )
}

// ---------------------------------------------------------------------------
// Version-routed RPCs (dispatched by HmsProtocolVersion)
// ---------------------------------------------------------------------------

pub(crate) async fn get_database(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    default_catalog: Option<&str>,
) -> CatalogResult<Database> {
    match version {
        HmsProtocolVersion::V2 => v2::get_database(client, db_name).await,
        HmsProtocolVersion::V3 => v3::get_database(client, db_name).await,
        HmsProtocolVersion::V4 => v4::get_database(client, db_name, default_catalog).await,
    }
}

pub(crate) async fn drop_database(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    default_catalog: Option<&str>,
    delete_data: bool,
    cascade: bool,
    if_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    match version {
        HmsProtocolVersion::V2 => {
            v2::drop_database(client, db_name, delete_data, cascade, if_exists, attempt).await
        }
        HmsProtocolVersion::V3 => {
            v3::drop_database(client, db_name, delete_data, cascade, if_exists, attempt).await
        }
        HmsProtocolVersion::V4 => {
            v4::drop_database(
                client,
                db_name,
                default_catalog,
                delete_data,
                cascade,
                if_exists,
                attempt,
            )
            .await
        }
    }
}

pub(crate) async fn get_table(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    default_catalog: Option<&str>,
    context: &str,
) -> CatalogResult<Table> {
    match version {
        HmsProtocolVersion::V2 => v2::get_table(client, db_name, table_name, context).await,
        HmsProtocolVersion::V3 => v3::get_table(client, db_name, table_name, context).await,
        HmsProtocolVersion::V4 => {
            v4::get_table(client, db_name, table_name, default_catalog, context).await
        }
    }
}

pub(crate) async fn get_tables_by_name(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_names: Vec<String>,
    default_catalog: Option<&str>,
) -> CatalogResult<Vec<Table>> {
    if table_names.is_empty() {
        return Ok(Vec::new());
    }
    match version {
        HmsProtocolVersion::V2 => v2::get_tables_by_name(client, db_name, table_names).await,
        HmsProtocolVersion::V3 => v3::get_tables_by_name(client, db_name, table_names).await,
        HmsProtocolVersion::V4 => {
            v4::get_tables_by_name(client, db_name, table_names, default_catalog).await
        }
    }
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn create_table(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    default_catalog: Option<&str>,
    object: CatalogObject,
    if_not_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    match version {
        HmsProtocolVersion::V2 => {
            v2::create_table(
                client,
                db_name,
                table_name,
                table,
                object,
                if_not_exists,
                attempt,
            )
            .await
        }
        HmsProtocolVersion::V3 => {
            v3::create_table(
                client,
                db_name,
                table_name,
                table,
                object,
                if_not_exists,
                attempt,
            )
            .await
        }
        HmsProtocolVersion::V4 => {
            v4::create_table(
                client,
                db_name,
                table_name,
                table,
                default_catalog,
                object,
                if_not_exists,
                attempt,
            )
            .await
        }
    }
}

pub(crate) async fn create_table_once(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    default_catalog: Option<&str>,
) -> Result<(), CreateTableOnceError> {
    match version {
        HmsProtocolVersion::V2 => v2::create_table_once(client, db_name, table_name, table).await,
        HmsProtocolVersion::V3 => v3::create_table_once(client, db_name, table_name, table).await,
        HmsProtocolVersion::V4 => {
            v4::create_table_once(client, db_name, table_name, table, default_catalog).await
        }
    }
}

pub(crate) async fn alter_table(
    version: HmsProtocolVersion,
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    default_catalog: Option<&str>,
) -> CatalogResult<()> {
    match version {
        HmsProtocolVersion::V2 => v2::alter_table(client, db_name, table_name, table).await,
        HmsProtocolVersion::V3 => v3::alter_table(client, db_name, table_name, table).await,
        HmsProtocolVersion::V4 => {
            v4::alter_table(client, db_name, table_name, table, default_catalog).await
        }
    }
}

// ---------------------------------------------------------------------------
// Internal helpers shared between subsets of versions (e.g. V2+V3 or V3+V4)
// ---------------------------------------------------------------------------

pub(super) async fn get_database_legacy(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
) -> CatalogResult<Database> {
    use sail_common_hms::hms::ThriftHiveMetastoreGetDatabaseException;

    match client.get_database(db_name.to_string()).await {
        Ok(MaybeException::Ok(database)) => Ok(database),
        Ok(MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O1(_))) => Err(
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

pub(super) async fn drop_database_legacy(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    delete_data: bool,
    cascade: bool,
    if_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    use sail_common_hms::hms::ThriftHiveMetastoreDropDatabaseException;

    match client
        .drop_database(db_name.to_string(), delete_data, cascade)
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreDropDatabaseException::O1(_)))
            if if_exists || attempt > 0 =>
        {
            Ok(())
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreDropDatabaseException::O1(_))) => Err(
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

pub(super) async fn get_table_req(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    cat_name: Option<&str>,
    context: &str,
) -> CatalogResult<Table> {
    use sail_common_hms::hms::{GetTableRequest, ThriftHiveMetastoreGetTableReqException};

    match client
        .get_table_req(GetTableRequest {
            db_name: db_name.to_string(),
            tbl_name: table_name.to_string(),
            capabilities: None,
            cat_name: cat_name.map(ToString::to_string),
        })
        .await
    {
        Ok(MaybeException::Ok(result)) => Ok(result.table),
        Ok(MaybeException::Exception(ThriftHiveMetastoreGetTableReqException::O2(_))) => Err(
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

pub(super) async fn get_tables_by_name_req(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_names: Vec<String>,
    cat_name: Option<&str>,
) -> CatalogResult<Vec<Table>> {
    use sail_common_hms::hms::GetTablesRequest;

    match client
        .get_table_objects_by_name_req(GetTablesRequest {
            db_name: db_name.to_string(),
            tbl_names: Some(table_names),
            capabilities: None,
            cat_name: cat_name.map(ToString::to_string),
        })
        .await
    {
        Ok(MaybeException::Ok(result)) => Ok(result.tables),
        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
            "Failed to batch-fetch HMS tables: {err:?}"
        ))),
        Err(err) => Err(hms_client_error("Failed to batch-fetch HMS tables", err)),
    }
}

pub(super) async fn create_table_legacy(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
    object: CatalogObject,
    if_not_exists: bool,
    attempt: usize,
) -> CatalogResult<()> {
    use sail_common_hms::hms::ThriftHiveMetastoreCreateTableException;

    let label = match object {
        CatalogObject::View => "view",
        _ => "table",
    };
    match client.create_table(table).await {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(_)))
            if if_not_exists || attempt > 0 =>
        {
            Ok(())
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(_))) => Err(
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

pub(super) async fn create_table_once_legacy(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
) -> Result<(), CreateTableOnceError> {
    use sail_common_hms::hms::ThriftHiveMetastoreCreateTableException;

    match client.create_table(table).await {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(_))) => {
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

pub(super) async fn alter_table_legacy(
    client: &ThriftHiveMetastoreClient,
    db_name: &str,
    table_name: &str,
    table: Table,
) -> CatalogResult<()> {
    use sail_common_hms::hms::ThriftHiveMetastoreAlterTableException;

    match client
        .alter_table(db_name.to_string(), table_name.to_string(), table)
        .await
    {
        Ok(MaybeException::Ok(())) => Ok(()),
        Ok(MaybeException::Exception(ThriftHiveMetastoreAlterTableException::O1(err))) => {
            Err(CatalogError::External(format!(
                "Failed to alter HMS table '{db_name}.{table_name}': invalid operation: {err:?}"
            )))
        }
        Ok(MaybeException::Exception(ThriftHiveMetastoreAlterTableException::O2(err))) => {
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
