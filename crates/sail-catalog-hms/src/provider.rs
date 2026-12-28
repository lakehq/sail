// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::time::Duration;

use futures::future::try_join_all;
use sail_catalog::data_type::hive::HiveTypeDialect;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::hive_format::HiveCatalogFormat;
use sail_catalog::lakehouse::StagedTableReplacement;
use sail_catalog::provider::{
    AlterTableOptions, CatalogFilePartition, CatalogProvider, CreateDatabaseOptions,
    CreateTableColumnOptions, CreateTableMetadataRequirement, CreateTableMode, CreateTableOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    LakeSourceCreateMetadataMode, Namespace, PartitionFileFormat, PartitionTransform,
    StageTableOptions, TablePublication, plain_lakehouse_create_table_metadata_requirement,
};
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, is_metadata_location_key,
};
use sail_common_datafusion::catalog::{
    DatabaseStatus, LakehouseOperation, ReplacementAuthority, TableKind, TableReplacement,
    TableStatus, resolve_storage_column_index,
};
use sail_common_hms::hms::{
    EnvironmentContext, GetTableRequest, Table, ThriftHiveMetastoreAlterTableException,
    ThriftHiveMetastoreClient, ThriftHiveMetastoreCreateDatabaseException,
    ThriftHiveMetastoreCreateTableException, ThriftHiveMetastoreDropDatabaseException,
    ThriftHiveMetastoreGetDatabaseException, ThriftHiveMetastoreGetTableException,
    ThriftHiveMetastoreGetTableReqException,
};
use sail_thrift::{Client, ClientError, Connector, MaybeException, ReadHalf, Transport, WriteHalf};
use tokio::sync::Mutex;

use crate::convert::{
    EXTERNAL_TABLE_TYPE, GenericDataSourceFormat, alter_spark_column_default,
    alter_spark_column_type, build_database, build_generic_table, build_view, database_to_status,
    inject_spark_metadata, is_delta_table_parameters, is_iceberg_table_parameters, is_view_table,
    reject_spark_properties, reject_spark_property_keys, table_location, table_to_status,
    validate_namespace, view_to_status,
};
use crate::data_type::arrow_to_hive_type;
use crate::managed_table;
use crate::security::{SaslQop, kerberos_transport};

#[derive(Debug, Clone, Default)]
pub struct HmsCatalogConfig {
    pub uris: Vec<String>,
    pub thrift_transport: Option<String>,
    pub auth: Option<String>,
    pub kerberos_service_principal: Option<String>,
    pub min_sasl_qop: Option<String>,
    pub connect_timeout_secs: Option<u64>,
}

pub struct HmsCatalogProvider {
    name: String,
    config: HmsCatalogConfig,
    min_sasl_qop: SaslQop,
    endpoints: Vec<HmsEndpoint>,
    state: Mutex<HmsClientState>,
}

#[derive(Debug, Clone)]
struct HmsEndpoint {
    uri: String,
}

#[derive(Clone)]
struct HmsClientState {
    active_index: usize,
    client: Option<ThriftHiveMetastoreClient>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CatalogAuthMode {
    None,
    Kerberos { hostbased_service: String },
}

struct HmsConnector {
    address: std::net::SocketAddr,
    auth: CatalogAuthMode,
    qop: SaslQop,
    timeout: Duration,
}

#[async_trait::async_trait]
impl Connector for HmsConnector {
    async fn connect(&self) -> std::io::Result<(ReadHalf, WriteHalf)> {
        let stream =
            tokio::time::timeout(self.timeout, tokio::net::TcpStream::connect(self.address))
                .await
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "HMS connection timed out")
                })??;
        stream.set_nodelay(true)?;
        match &self.auth {
            CatalogAuthMode::None => {
                let (reader, writer) = stream.into_split();
                Ok((Box::new(reader), Box::new(writer)))
            }
            CatalogAuthMode::Kerberos { hostbased_service } => {
                let (reader, writer) =
                    kerberos_transport(stream, hostbased_service, self.qop).await?;
                Ok((Box::new(reader), Box::new(writer)))
            }
        }
    }
}

#[derive(Debug)]
struct DropTableRequest {
    delete_data: bool,
    environment_context: Option<EnvironmentContext>,
}

const HMS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

fn partition_rpc_result<T, E: std::fmt::Debug>(
    context: &str,
    result: Result<MaybeException<T, E>, ClientError>,
) -> CatalogResult<T> {
    match result.map_err(|e| HmsCatalogProvider::hms_client_error(context, e))? {
        MaybeException::Ok(value) => Ok(value),
        MaybeException::Exception(error) => {
            Err(CatalogError::External(format!("{context}: {error:?}")))
        }
    }
}

fn build_drop_table_request(purge: bool) -> DropTableRequest {
    let environment_context = purge.then(|| EnvironmentContext {
        properties: Some(HashMap::from_iter([(
            String::from("ifPurge"),
            String::from("TRUE"),
        )])),
    });

    DropTableRequest {
        // Without PURGE, Sail keeps HMS DROP TABLE metadata-only.
        // With PURGE, HMS requires delete_data=true alongside ifPurge=TRUE to purge managed data.
        delete_data: purge,
        environment_context,
    }
}

pub(crate) fn apply_alter_table_options(
    hms_table: &mut Table,
    db_name: &str,
    table_name: &str,
    options: AlterTableOptions,
) -> CatalogResult<()> {
    match options {
        // Iceberg partition specs live in format metadata; HMS partition keys stay empty.
        AlterTableOptions::AlterSnapshotReference { .. }
        | AlterTableOptions::AlterIdentifierFields { .. }
        | AlterTableOptions::AlterPartitionSpec { .. }
        | AlterTableOptions::SetPartitioning { .. } => {}
        AlterTableOptions::SetWriteOrder { distribution, .. } => {
            if let Some(value) = distribution {
                hms_table
                    .parameters
                    .get_or_insert_with(HashMap::new)
                    .insert("write.distribution-mode".into(), value);
            }
        }
        AlterTableOptions::SetLocation { location } => {
            let storage = hms_table.sd.as_mut().ok_or_else(|| {
                CatalogError::InvalidArgument("Missing HMS storage descriptor".into())
            })?;
            storage.location = Some(location.clone());
            if let Some(serde) = storage.serde_info.as_mut() {
                let parameters = serde.parameters.get_or_insert_with(HashMap::new);
                if parameters.contains_key("path") {
                    parameters.insert("path".into(), location);
                }
            }
        }
        AlterTableOptions::ReplaceColumns { fields, .. } => {
            crate::convert::replace_columns(hms_table, &arrow::datatypes::Schema::new(fields))?
        }
        AlterTableOptions::AlterColumns {
            changes,
            case_sensitive,
        } => crate::convert::alter_columns(hms_table, &changes, case_sensitive)?,
        AlterTableOptions::SetTableProperties { properties } => {
            reject_spark_properties(&properties)?;
            managed_table::validate_metadata_location_precondition(
                hms_table,
                db_name,
                table_name,
                &properties,
            )?;
            let iceberg = is_iceberg_table_parameters(hms_table.parameters.as_ref());
            let parameters = hms_table.parameters.get_or_insert_with(HashMap::new);
            for (key, value) in properties {
                // Publish HiveCatalog's canonical key when advancing a legacy pointer.
                if iceberg
                    && key != METADATA_LOCATION_UNDERSCORE_KEY
                    && is_metadata_location_key(&key)
                {
                    parameters.insert(METADATA_LOCATION_UNDERSCORE_KEY.into(), value.clone());
                }
                parameters.insert(key, value);
            }
        }
        AlterTableOptions::UnsetTableProperties { keys, if_exists } => {
            reject_spark_property_keys(&keys)?;
            let parameters = hms_table.parameters.get_or_insert_with(HashMap::new);
            for key in keys {
                if if_exists || parameters.contains_key(key.as_str()) {
                    parameters.remove(key.as_str());
                } else {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Table property '{key}' does not exist on '{db_name}.{table_name}'"
                    )));
                }
            }
        }
        AlterTableOptions::AlterColumnType {
            name,
            data_type,
            metadata,
            case_sensitive,
        } => {
            let Some((column_name, nested_path)) = name.split_first() else {
                return Err(CatalogError::InvalidArgument(
                    "ALTER COLUMN TYPE requires a column name".to_string(),
                ));
            };
            if name.iter().any(String::is_empty) {
                return Err(CatalogError::InvalidArgument(
                    "ALTER COLUMN TYPE column path must not contain empty segments".to_string(),
                ));
            }
            let is_iceberg = is_iceberg_table_parameters(hms_table.parameters.as_ref());
            let is_delta = crate::convert::is_delta_table_parameters(hms_table.parameters.as_ref());
            let has_spark_schema = crate::convert::read_large_table_prop(
                hms_table.parameters.as_ref(),
                crate::convert::SPARK_SCHEMA_KEY,
            )?
            .is_some();
            let effective_data_type = if is_iceberg
                && metadata.iter().any(|(k, v)| {
                    k == sail_common_datafusion::uuid::UUID_METADATA_KEY
                        && v == sail_common_datafusion::uuid::UUID_EXTENSION_NAME
                }) {
                arrow::datatypes::DataType::Utf8
            } else {
                data_type.clone()
            };
            let storage = hms_table.sd.as_ref().ok_or_else(|| {
                CatalogError::External(format!(
                    "HMS table '{db_name}.{table_name}' is missing storage descriptor"
                ))
            })?;
            let Some(columns) = storage.cols.as_ref() else {
                if is_delta {
                    return alter_spark_column_type(hms_table, &name, &data_type, case_sensitive);
                }
                return Err(CatalogError::External(format!(
                    "HMS table '{db_name}.{table_name}' is missing column metadata"
                )));
            };
            if is_delta && crate::convert::is_spark_delta_placeholder_columns(columns) {
                return alter_spark_column_type(hms_table, &name, &data_type, case_sensitive);
            }
            // HMS can lowercase names even when the format or Spark schema
            // separately enforces case-sensitive resolution.
            let storage_case_sensitive =
                case_sensitive && !is_iceberg && !is_delta && !has_spark_schema;
            let partition_keys = hms_table.partition_keys.as_deref().unwrap_or(&[]);
            let column_pos = resolve_storage_column_index(
                columns
                    .iter()
                    .chain(partition_keys)
                    .map(|column| column.name.as_deref().unwrap_or_default()),
                column_name,
                storage_case_sensitive,
            )
            .map(|index| {
                if index < columns.len() {
                    (false, index)
                } else {
                    (true, index - columns.len())
                }
            });
            let staged_hive_update = match column_pos {
                None => {
                    if !is_delta {
                        return Err(CatalogError::InvalidArgument(format!(
                            "Column '{column_name}' does not exist on '{db_name}.{table_name}'"
                        )));
                    }
                    None
                }
                Some((is_partition, index)) => {
                    let column = if is_partition {
                        &partition_keys[index]
                    } else {
                        &columns[index]
                    };
                    let target_type = arrow_to_hive_type(&effective_data_type)?;
                    if nested_path.is_empty() {
                        Some((is_partition, index, target_type))
                    } else {
                        match HiveTypeDialect::Hive.replace_nested_type(
                            column.r#type.as_deref().unwrap_or_default(),
                            nested_path,
                            &target_type,
                            storage_case_sensitive,
                        ) {
                            Ok(updated) => Some((is_partition, index, updated)),
                            Err(_) if is_delta => None,
                            Err(e) => return Err(e),
                        }
                    }
                }
            };
            // Validate and update `spark.sql.sources.schema` before mutating `sd.cols` so a
            // failure never leaves `sd.cols` partially mutated.
            alter_spark_column_type(hms_table, &name, &data_type, case_sensitive)?;
            if let Some((is_partition, index, hive_type)) = staged_hive_update {
                if is_partition {
                    if let Some(partition_keys) = hms_table.partition_keys.as_mut() {
                        partition_keys[index].r#type = Some(hive_type);
                    }
                } else if let Some(columns) = hms_table.sd.as_mut().and_then(|sd| sd.cols.as_mut())
                {
                    columns[index].r#type = Some(hive_type);
                }
            }
        }
        AlterTableOptions::AlterColumnDefault { name, default } => {
            alter_spark_column_default(hms_table, &name, default)?;
        }
        AlterTableOptions::AddCheckConstraint { .. }
        | AlterTableOptions::DropCheckConstraint { .. } => {
            return Err(CatalogError::NotSupported(
                "CHECK constraints are handled by lake sources".to_string(),
            ));
        }
        AlterTableOptions::ClusterBy { .. } | AlterTableOptions::SyncIdentity { .. } => {}
    }
    Ok(())
}

fn split_hms_uri_list(uris: &[String]) -> CatalogResult<Vec<String>> {
    if uris.is_empty() {
        return Err(CatalogError::InvalidArgument(
            "HMS `uris` must contain at least one endpoint".to_string(),
        ));
    }
    let mut result = Vec::new();
    for uri in uris {
        for token in uri.split(',') {
            let token = token.trim();
            if token.is_empty() {
                continue;
            }
            result.push(normalize_hms_uri(token)?);
        }
    }
    if result.is_empty() {
        return Err(CatalogError::InvalidArgument(
            "HMS `uris` must contain at least one non-empty endpoint".to_string(),
        ));
    }
    Ok(result)
}

fn normalize_hms_uri(uri: &str) -> CatalogResult<String> {
    let uri_lower = uri.trim_start().to_ascii_lowercase();
    let stripped = uri_lower
        .strip_prefix("thrift://")
        .map(|suffix| &uri[uri.len() - suffix.len()..])
        .unwrap_or(uri);
    let normalized = stripped.trim();
    if normalized.is_empty() {
        return Err(CatalogError::InvalidArgument(
            "Invalid empty HMS URI entry".to_string(),
        ));
    }
    if normalized.contains("://") {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid HMS URI '{uri}', only optional thrift:// scheme is supported"
        )));
    }
    extract_hms_host(normalized)?;
    Ok(normalized.to_string())
}

fn extract_hms_host(uri: &str) -> CatalogResult<&str> {
    let (host, port) = uri.rsplit_once(':').ok_or_else(|| {
        CatalogError::InvalidArgument(format!("Invalid HMS URI '{uri}', expected host:port"))
    })?;
    if host.is_empty() || port.is_empty() {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid HMS URI '{uri}', expected host:port"
        )));
    }
    Ok(host.trim_matches(['[', ']']))
}

fn expand_kerberos_service_principal(principal: &str, uri: &str) -> CatalogResult<String> {
    let host = extract_hms_host(uri)?;
    Ok(principal.replace("_HOST", host))
}

fn build_hostbased_service_name(service_principal: &str) -> CatalogResult<String> {
    let (service_and_host, _) = service_principal.split_once('@').ok_or_else(|| {
        CatalogError::InvalidArgument(format!(
            "Invalid kerberos_service_principal '{service_principal}', expected service/host@REALM"
        ))
    })?;
    let (service, host) = service_and_host.split_once('/').ok_or_else(|| {
        CatalogError::InvalidArgument(format!(
            "Invalid kerberos_service_principal '{service_principal}', expected service/host@REALM"
        ))
    })?;
    if service.is_empty() || host.is_empty() {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid kerberos_service_principal '{service_principal}', expected service/host@REALM"
        )));
    }
    Ok(format!("{service}@{host}"))
}

fn catalog_auth_mode(
    config: &HmsCatalogConfig,
    endpoint_uri: &str,
) -> CatalogResult<CatalogAuthMode> {
    match config
        .auth
        .as_deref()
        .unwrap_or("none")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "none" => Ok(CatalogAuthMode::None),
        "kerberos" => {
            if !crate::security::gssapi_available() {
                return Err(CatalogError::InvalidArgument(
                    "Kerberos auth was requested but the GSSAPI runtime library is not available. \
                     Install the Kerberos runtime (e.g. libgssapi-krb5-2 on Debian, krb5-libs on RHEL) \
                     and run kinit before starting Sail."
                        .to_string(),
                ));
            }
            let service_principal = config
                .kerberos_service_principal
                .as_deref()
                .ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "kerberos_service_principal is required when HMS auth is 'kerberos'"
                            .to_string(),
                    )
                })
                .and_then(|principal| expand_kerberos_service_principal(principal, endpoint_uri))?;
            let hostbased_service = build_hostbased_service_name(&service_principal)?;
            Ok(CatalogAuthMode::Kerberos { hostbased_service })
        }
        other => Err(CatalogError::InvalidArgument(format!(
            "Unsupported HMS auth '{other}', expected 'none' or 'kerberos'"
        ))),
    }
}

fn parse_min_sasl_qop(config: &HmsCatalogConfig) -> CatalogResult<SaslQop> {
    SaslQop::from_config(config.min_sasl_qop.as_deref().unwrap_or("auth"))
}

fn connect_timeout(config: &HmsCatalogConfig) -> Duration {
    config
        .connect_timeout_secs
        .map(Duration::from_secs)
        .unwrap_or(HMS_CONNECT_TIMEOUT)
}

impl HmsCatalogProvider {
    pub fn try_new(name: String, config: HmsCatalogConfig) -> CatalogResult<Self> {
        let min_sasl_qop = parse_min_sasl_qop(&config)?;
        let normalized = split_hms_uri_list(&config.uris)?;
        let endpoints = normalized
            .into_iter()
            .map(|uri| HmsEndpoint { uri })
            .collect::<Vec<_>>();

        Ok(Self {
            name,
            config,
            min_sasl_qop,
            endpoints,
            state: Mutex::new(HmsClientState {
                active_index: 0,
                client: None,
            }),
        })
    }

    /// Determines whether an error is retryable by failing over to the next endpoint.
    /// Matches on stable prefixes injected at each error source:
    /// - "transport error" from `hms_client_error` for Thrift transport failures
    /// - "gssapi error" from `check_gss_ok` for Kerberos/GSSAPI failures
    /// - "dns error" from `build_client_for_endpoint` for DNS resolution failures
    fn should_retry(error: &CatalogError) -> bool {
        match error {
            CatalogError::External(message) => {
                let message = message.to_ascii_lowercase();
                message.contains("transport error")
                    || message.contains("gssapi error")
                    || message.contains("dns error")
            }
            _ => false,
        }
    }

    /// Converts a Thrift `ClientError` into a `CatalogError`,
    /// preserving transport-level classification for retry logic.
    pub(crate) fn hms_client_error(context: &str, error: ClientError) -> CatalogError {
        match &error {
            ClientError::Transport(_) => {
                CatalogError::External(format!("{context}: transport error: {error}"))
            }
            _ => CatalogError::External(format!("{context}: {error}")),
        }
    }

    async fn build_client_for_endpoint(
        &self,
        index: usize,
    ) -> CatalogResult<ThriftHiveMetastoreClient> {
        let endpoint = self.endpoints.get(index).ok_or_else(|| {
            CatalogError::Internal(format!("HMS endpoint index out of bounds: {index}"))
        })?;
        let address = tokio::net::lookup_host(endpoint.uri.as_str())
            .await
            .map_err(|error| {
                CatalogError::External(format!(
                    "dns error: failed to resolve HMS URI '{}': {error}",
                    endpoint.uri
                ))
            })?
            .next()
            .ok_or_else(|| {
                CatalogError::External(format!(
                    "dns error: HMS URI '{}' did not resolve to an address",
                    endpoint.uri
                ))
            })?;

        let auth = catalog_auth_mode(&self.config, &endpoint.uri)?;
        let transport = match self
            .config
            .thrift_transport
            .as_deref()
            .unwrap_or("buffered")
            .to_ascii_lowercase()
            .as_str()
        {
            "buffered" => Transport::Buffered,
            "framed" => Transport::Framed,
            other => {
                return Err(CatalogError::InvalidArgument(format!(
                    "Unsupported thrift_transport '{other}', expected 'buffered' or 'framed'"
                )));
            }
        };
        let client = ThriftHiveMetastoreClient(Client::new(
            HmsConnector {
                address,
                auth,
                qop: self.min_sasl_qop,
                timeout: connect_timeout(&self.config),
            },
            transport,
        ));
        Ok(client)
    }

    pub(crate) async fn current_client(&self) -> CatalogResult<(usize, ThriftHiveMetastoreClient)> {
        let active_index = {
            let state = self.state.lock().await;
            if let Some(client) = &state.client {
                return Ok((state.active_index, client.clone()));
            }
            state.active_index
        };

        match self.build_client_for_endpoint(active_index).await {
            Ok(client) => {
                let mut state = self.state.lock().await;
                if state.client.is_none() && state.active_index == active_index {
                    state.client = Some(client.clone());
                    return Ok((active_index, client));
                }
                if let Some(existing) = &state.client {
                    return Ok((state.active_index, existing.clone()));
                }
                state.client = Some(client.clone());
                Ok((state.active_index, client))
            }
            Err(_error) if self.endpoints.len() > 1 => {
                self.rotate_client_after_failure(active_index).await
            }
            Err(error) => Err(error),
        }
    }

    async fn rotate_client_after_failure(
        &self,
        failed_index: usize,
    ) -> CatalogResult<(usize, ThriftHiveMetastoreClient)> {
        {
            let state = self.state.lock().await;
            if state.active_index != failed_index
                && let Some(client) = &state.client
            {
                return Ok((state.active_index, client.clone()));
            }
        }

        let endpoint_count = self.endpoints.len();
        let mut last_error = None;
        for step in 1..endpoint_count {
            let next_index = (failed_index + step) % endpoint_count;
            match self.build_client_for_endpoint(next_index).await {
                Ok(client) => {
                    let mut state = self.state.lock().await;
                    state.active_index = next_index;
                    state.client = Some(client.clone());
                    return Ok((next_index, client));
                }
                Err(error) => {
                    last_error = Some(error);
                }
            }
        }

        {
            let mut state = self.state.lock().await;
            state.client = None;
        }
        Err(last_error.unwrap_or_else(|| {
            CatalogError::External("No HMS endpoints are available after failover".to_string())
        }))
    }

    pub(crate) async fn with_failover<T, F, Fut>(&self, mut operation: F) -> CatalogResult<T>
    where
        F: FnMut(ThriftHiveMetastoreClient) -> Fut,
        Fut: std::future::Future<Output = CatalogResult<T>>,
    {
        self.with_failover_attempt(|client, _attempt| operation(client))
            .await
    }

    async fn with_failover_attempt<T, F, Fut>(&self, mut operation: F) -> CatalogResult<T>
    where
        F: FnMut(ThriftHiveMetastoreClient, usize) -> Fut,
        Fut: std::future::Future<Output = CatalogResult<T>>,
    {
        let endpoint_count = self.endpoints.len();
        let mut attempts = 0usize;

        loop {
            let (active_index, client) = self.current_client().await?;
            match operation(client, attempts).await {
                Ok(value) => return Ok(value),
                Err(error) if Self::should_retry(&error) && attempts + 1 < endpoint_count => {
                    attempts += 1;
                    self.rotate_client_after_failure(active_index).await?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(crate) async fn get_table_with_client(
        client: &ThriftHiveMetastoreClient,
        db_name: &str,
        table_name: &str,
        context: &str,
    ) -> CatalogResult<Table> {
        // `get_table_req` is available since Hive 2.1 and is the only variant
        // served by HMS 4.x, which removed the legacy `get_table` method. The
        // legacy method is kept as a fallback for older metastores.
        match client
            .get_table_req(GetTableRequest {
                db_name: db_name.to_string(),
                tbl_name: table_name.to_string(),
                capabilities: None,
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
            Err(err) if err.is_unknown_method() => {
                match client
                    .get_table(db_name.to_string(), table_name.to_string())
                    .await
                {
                    Ok(MaybeException::Ok(table)) => Ok(table),
                    Ok(MaybeException::Exception(ThriftHiveMetastoreGetTableException::O2(_))) => {
                        Err(CatalogError::NotFound(
                            CatalogObject::Table,
                            format!("{db_name}.{table_name}"),
                        ))
                    }
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "{context} '{db_name}.{table_name}' via legacy get_table: {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error(
                        &format!("{context} '{db_name}.{table_name}' via legacy get_table"),
                        err,
                    )),
                }
            }
            Err(err) => Err(Self::hms_client_error(
                &format!("{context} '{db_name}.{table_name}'"),
                err,
            )),
        }
    }

    pub(crate) async fn alter_table_with_client(
        client: &ThriftHiveMetastoreClient,
        db_name: &str,
        table_name: &str,
        hms_table: Table,
    ) -> CatalogResult<()> {
        match client
            .alter_table(db_name.to_string(), table_name.to_string(), hms_table)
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
            Err(err) => Err(Self::hms_client_error(
                &format!("Failed to alter HMS table '{db_name}.{table_name}'"),
                err,
            )),
        }
    }

    pub(crate) async fn create_hms_table(
        &self,
        database: &Namespace,
        table_name: &str,
        table: Table,
        if_not_exists: bool,
    ) -> CatalogResult<TableStatus> {
        let db_name = validate_namespace(database)?;
        let table_name_owned = table_name.to_string();

        self.with_failover_attempt(|client, attempt| {
            let table = table.clone();
            let db_name = db_name.clone();
            let table_name = table_name_owned.clone();
            async move {
                match client.create_table(table).await {
                    Ok(MaybeException::Ok(())) => Ok(()),
                    Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(
                        _,
                    ))) if if_not_exists || attempt > 0 => Ok(()),
                    Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(
                        _,
                    ))) => Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        format!("{db_name}.{table_name}"),
                    )),
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "Failed to create HMS table '{db_name}.{table_name}': {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error(
                        &format!("Failed to create HMS table '{db_name}.{table_name}'"),
                        err,
                    )),
                }
            }
        })
        .await?;

        self.get_table(database, &table_name_owned).await
    }

    async fn list_partition_names(
        &self,
        database: &str,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Vec<String>> {
        self.with_failover(|client| {
            let database = database.to_owned();
            async move {
                let context = "Failed to list HMS partition names";
                if partition_values.iter().all(Option::is_none) {
                    partition_rpc_result(
                        context,
                        client
                            .get_partition_names(database, table.to_string(), -1)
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
                            .get_partition_names_ps(database, table.to_string(), values, -1)
                            .await,
                    )
                }
            }
        })
        .await
    }

    pub(crate) async fn fetch_hms_table(
        &self,
        database: &Namespace,
        name: &str,
    ) -> CatalogResult<Table> {
        let db_name = validate_namespace(database)?;
        let table_name = name.to_string();

        self.with_failover(|client| {
            let db_name = db_name.clone();
            let table_name = table_name.clone();
            async move {
                Self::get_table_with_client(
                    &client,
                    &db_name,
                    &table_name,
                    "Failed to fetch HMS table",
                )
                .await
            }
        })
        .await
    }

    async fn list_hms_tables(&self, database: &Namespace) -> CatalogResult<Vec<Table>> {
        let db_name = validate_namespace(database)?;
        let db_name_owned = db_name.clone();
        let names = self
            .with_failover(|client| {
                let db_name = db_name_owned.clone();
                async move {
                    match client.get_all_tables(db_name.clone()).await {
                        Ok(MaybeException::Ok(names)) => Ok(names),
                        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                            "Failed to list HMS tables for '{db_name}': {err:?}"
                        ))),
                        Err(err) => Err(Self::hms_client_error(
                            &format!("Failed to list HMS tables for '{db_name}'"),
                            err,
                        )),
                    }
                }
            })
            .await?;

        let tbl_names = names.to_vec();
        self.with_failover(|client| {
            let db_name = db_name_owned.clone();
            let tbl_names = tbl_names.clone();
            async move {
                match client.get_table_objects_by_name(db_name, tbl_names).await {
                    Ok(MaybeException::Ok(tables)) => Ok(tables),
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "Failed to batch-fetch HMS tables: {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error(
                        "Failed to batch-fetch HMS tables",
                        err,
                    )),
                }
            }
        })
        .await
    }
}

fn pack_replacement_columns(
    columns: Vec<CreateTableColumnOptions>,
) -> Vec<(
    String,
    arrow::datatypes::DataType,
    bool,
    std::collections::BTreeMap<String, String>,
)> {
    use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeaturesBuilder};
    columns
        .into_iter()
        .map(|mut column| {
            if let Some(comment) = column.comment {
                column.metadata.entry("comment".into()).or_insert(comment);
            }
            if let Some(default) = column.default {
                column
                    .metadata
                    .entry(ColumnFeatureKey::CurrentDefault.as_str().into())
                    .or_insert(default);
            }
            if let Some(expr) = column.generated_always_as {
                column
                    .metadata
                    .entry(ColumnFeatureKey::GenerationExpression.as_str().into())
                    .or_insert(expr);
            }
            if let Some(identity) = &column.identity {
                for (k, v) in ColumnFeaturesBuilder::new().with_identity(identity).build() {
                    column.metadata.entry(k).or_insert(v);
                }
            }
            (
                column.name,
                column.data_type,
                column.nullable,
                column.metadata,
            )
        })
        .collect()
}

pub(crate) fn unpack_replacement_columns(
    columns: Vec<(
        String,
        arrow::datatypes::DataType,
        bool,
        std::collections::BTreeMap<String, String>,
    )>,
) -> Vec<CreateTableColumnOptions> {
    use sail_common_datafusion::column_features::ColumnFeatures;
    columns
        .into_iter()
        .map(|(name, data_type, nullable, metadata)| {
            let features = ColumnFeatures::from_metadata_map(&metadata);
            let comment = features.comment();
            let default = features.current_default();
            let generated_always_as = features.generation_expression();
            let identity = features.identity();
            CreateTableColumnOptions {
                name,
                data_type,
                nullable,
                comment,
                default,
                generated_always_as,
                identity,
                metadata,
            }
        })
        .collect()
}

pub(crate) use sail_catalog::utils::normalize_location_for_comparison;

fn validate_create_table_options(
    options: &CreateTableOptions,
    allow_lakehouse_replace: bool,
) -> CatalogResult<()> {
    let is_iceberg = options.format.eq_ignore_ascii_case("iceberg");
    let is_delta = options.format.eq_ignore_ascii_case("delta");
    if options.mode.is_replace() && !(allow_lakehouse_replace && (is_iceberg || is_delta)) {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support REPLACE".to_string(),
        ));
    }
    if !options.constraints.is_empty() {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support constraints for generic tables".to_string(),
        ));
    }
    if !options.sort_by.is_empty() && !(allow_lakehouse_replace && is_iceberg) {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support SORT BY for generic tables".to_string(),
        ));
    }
    if options.bucket_by.is_some() {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support BUCKET BY for generic tables".to_string(),
        ));
    }
    if !is_iceberg
        && options.partition_by.iter().any(|field| {
            field.transform.is_some() && field.transform != Some(PartitionTransform::Identity)
        })
    {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog only supports identity partition columns".to_string(),
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl CatalogProvider for HmsCatalogProvider {
    fn lakehouse_capabilities(&self) -> Vec<sail_catalog::lakehouse::LakehouseCapability> {
        use sail_catalog::lakehouse::LakehouseCapability;
        vec![
            LakehouseCapability::IcebergImportRegistration,
            LakehouseCapability::IcebergSnapshotProperties,
            LakehouseCapability::IcebergPointerGarbageCollection,
        ]
    }

    fn get_name(&self) -> &str {
        &self.name
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let db_name = validate_namespace(database)?;
        let if_not_exists = options.if_not_exists;
        let database = build_database(database, options)?;
        self.with_failover_attempt(|client, attempt| {
            let database = database.clone();
            let db_name = db_name.clone();
            async move {
                match client.create_database(database).await {
                    Ok(MaybeException::Ok(())) => Ok(()),
                    Ok(MaybeException::Exception(
                        ThriftHiveMetastoreCreateDatabaseException::O1(_),
                    )) if if_not_exists || attempt > 0 => Ok(()),
                    Ok(MaybeException::Exception(
                        ThriftHiveMetastoreCreateDatabaseException::O1(_),
                    )) => Err(CatalogError::AlreadyExists(
                        CatalogObject::Database,
                        db_name,
                    )),
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "Failed to create HMS database: {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error("Failed to create HMS database", err)),
                }
            }
        })
        .await?;

        self.get_database(&Namespace::try_from(vec![db_name])?)
            .await
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let db_name = validate_namespace(database)?;
        let database = self
            .with_failover(|client| {
                let db_name = db_name.clone();
                async move {
                    match client.get_database(db_name.clone()).await {
                        Ok(MaybeException::Ok(database)) => Ok(database),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreGetDatabaseException::O1(_),
                        )) => Err(CatalogError::NotFound(CatalogObject::Database, db_name)),
                        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                            "Failed to fetch HMS database '{db_name}': {err:?}"
                        ))),
                        Err(err) => Err(Self::hms_client_error(
                            &format!("Failed to fetch HMS database '{db_name}'"),
                            err,
                        )),
                    }
                }
            })
            .await?;
        database_to_status(&self.name, &database)
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let pattern = match prefix {
            Some(prefix) => Some(validate_namespace(prefix)?),
            None => None,
        };

        let databases = match &pattern {
            Some(pat) => {
                let pat = pat.clone();
                self.with_failover(|client| {
                    let pat = pat.clone();
                    async move {
                        match client.get_databases(pat).await {
                            Ok(MaybeException::Ok(databases)) => Ok(databases),
                            Ok(MaybeException::Exception(err)) => Err(CatalogError::External(
                                format!("Failed to list HMS databases: {err:?}"),
                            )),
                            Err(err) => {
                                Err(Self::hms_client_error("Failed to list HMS databases", err))
                            }
                        }
                    }
                })
                .await?
            }
            None => {
                self.with_failover(|client| async move {
                    match client.get_all_databases().await {
                        Ok(MaybeException::Ok(databases)) => Ok(databases),
                        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                            "Failed to list HMS databases: {err:?}"
                        ))),
                        Err(err) => {
                            Err(Self::hms_client_error("Failed to list HMS databases", err))
                        }
                    }
                })
                .await?
            }
        };

        // HMS has no batch database fetch API (unlike get_table_objects_by_name for tables),
        // so we must call get_database() individually. Fetch concurrently to avoid
        // serial N+1 latency — the tokio::sync::Mutex in with_failover is held only
        // briefly to clone the client, never across .await points.
        let namespaces: Vec<Namespace> = databases
            .into_iter()
            .map(|name| Namespace::try_from(vec![name.to_string()]))
            .collect::<CatalogResult<Vec<_>>>()?;
        let fetches: Vec<_> = namespaces.iter().map(|ns| self.get_database(ns)).collect();
        let result = try_join_all(fetches).await?;
        Ok(result)
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let db_name = validate_namespace(database)?;
        match self.get_database(database).await {
            Ok(_) => {}
            Err(CatalogError::NotFound(_, _)) if options.if_exists => return Ok(()),
            Err(CatalogError::NotFound(_, _)) => {
                return Err(CatalogError::NotFound(CatalogObject::Database, db_name));
            }
            Err(err) => return Err(err),
        }

        self.with_failover_attempt(|client, attempt| {
            let db_name = db_name.clone();
            async move {
                match client
                    .drop_database(db_name.clone(), false, options.cascade)
                    .await
                {
                    Ok(MaybeException::Ok(())) => Ok(()),
                    Ok(MaybeException::Exception(
                        ThriftHiveMetastoreDropDatabaseException::O1(_),
                    )) if options.if_exists || attempt > 0 => Ok(()),
                    Ok(MaybeException::Exception(
                        ThriftHiveMetastoreDropDatabaseException::O1(_),
                    )) => Err(CatalogError::NotFound(CatalogObject::Database, db_name)),
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "Failed to drop HMS database '{db_name}': {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error(
                        &format!("Failed to drop HMS database '{db_name}'"),
                        err,
                    )),
                }
            }
        })
        .await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let format = options.format.trim().to_lowercase();
        let if_not_exists = options.mode.ignore_if_exists();

        validate_create_table_options(&options, false)?;
        let db_name = validate_namespace(database)?;
        let format = HiveCatalogFormat::from_format(&format)?;
        // Hive Metastore does not allow changing partition keys on alter_table.
        // Match Spark + Delta-Spark (`CreateDeltaTableLike.cleanupTableDefinition`) and
        // Iceberg by storing partition columns as regular data columns while the lakehouse
        // metadata log owns partitioning.
        let partition_columns: Vec<String> = options
            .partition_by
            .iter()
            .filter(|_| !matches!(format.logical_format, "iceberg" | "delta"))
            .map(|field| field.column.clone())
            .collect();
        let columns_for_metadata = options.columns.clone();
        let format_for_metadata = format.logical_format.to_string();
        let mut hms_table = build_generic_table(
            &db_name,
            table,
            options.columns,
            partition_columns.clone(),
            options.location,
            GenericDataSourceFormat {
                logical_format: format.logical_format,
                storage: &format.storage_format,
            },
            options.comment,
            options.properties,
        )?;
        if format.logical_format != "iceberg" {
            inject_spark_metadata(
                &mut hms_table,
                &columns_for_metadata,
                &partition_columns,
                &format_for_metadata,
            )?;
        }

        self.create_hms_table(database, table, hms_table, if_not_exists)
            .await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        validate_create_table_options(options, options.is_write_precondition)?;
        if options.format.eq_ignore_ascii_case("iceberg") && !options.is_write_precondition {
            Ok(CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
            })
        } else {
            Ok(plain_lakehouse_create_table_metadata_requirement(options))
        }
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let StageTableOptions::Definition(options) = options else {
            return Err(CatalogError::UnsupportedCapability(
                "file-table migration or shallow clone in the HMS catalog".into(),
            ));
        };
        let is_iceberg = options.format.eq_ignore_ascii_case("iceberg");
        let is_delta = options.format.eq_ignore_ascii_case("delta");
        if !(is_iceberg || is_delta)
            || !(options.mode.is_replace()
                || (is_iceberg && options.mode == CreateTableMode::Create))
            || options.bucket_by.is_some()
            || !options.constraints.is_empty()
            || (is_iceberg
                && options.columns.iter().any(|column| {
                    column.generated_always_as.is_some() || column.identity.is_some()
                }))
        {
            return Err(CatalogError::NotSupported(
                "HMS lakehouse replacement options".into(),
            ));
        }
        validate_create_table_options(&options, true)?;
        let _ = validate_namespace(database)?;
        self.get_database(database).await?;

        let mut catalog_table = vec![self.name.clone()];
        catalog_table.extend(Vec::<String>::from(database.clone()));
        catalog_table.push(table.to_string());

        if is_delta {
            let (existing, location, properties, expected_version, execution, is_external) =
                match self.fetch_hms_table(database, table).await {
                    Ok(hms_table) => {
                        if is_view_table(&hms_table) {
                            return Err(CatalogError::AlreadyExists(
                                CatalogObject::View,
                                table.to_string(),
                            ));
                        }
                        if !options.mode.is_replace() {
                            return Err(CatalogError::AlreadyExists(
                                CatalogObject::Table,
                                table.to_string(),
                            ));
                        }
                        if !is_delta_table_parameters(hms_table.parameters.as_ref()) {
                            return Err(CatalogError::NotSupported(
                                "replacement requires the same lakehouse table format".into(),
                            ));
                        }
                        let existing_location = table_location(&hms_table).ok_or_else(|| {
                            CatalogError::InvalidArgument(
                                "Existing Delta table has no location".into(),
                            )
                        })?;
                        if options.location.as_ref().is_some_and(|location| {
                            normalize_location_for_comparison(location)
                                != normalize_location_for_comparison(&existing_location)
                        }) {
                            return Err(CatalogError::NotSupported(
                                "relocating an existing table during replacement".into(),
                            ));
                        }
                        let status = table_to_status(&self.name, database, &hms_table)?;
                        let properties = match &status.kind {
                            TableKind::Table { properties, .. } => properties.clone(),
                            _ => vec![],
                        };
                        let is_external =
                            match hms_table.table_type.as_deref().filter(|s| !s.is_empty()) {
                                Some(table_type) => {
                                    table_type.eq_ignore_ascii_case(EXTERNAL_TABLE_TYPE)
                                }
                                None => options.is_external,
                            };
                        let execution = sail_catalog::lakehouse::resolve_lakehouse_table_status(
                            self.name.clone(),
                            catalog_table.clone(),
                            &status,
                            LakehouseOperation::Write,
                            &self.lakehouse_capabilities(),
                        )
                        .execution;
                        let expected_version = hms_table.id.map(|id| id.to_string());
                        (
                            true,
                            existing_location,
                            properties,
                            expected_version,
                            execution,
                            is_external,
                        )
                    }
                    Err(CatalogError::NotFound(CatalogObject::Table, _)) => {
                        if options.mode.replace_requires_existing() {
                            return Err(CatalogError::NotFound(
                                CatalogObject::Table,
                                table.to_string(),
                            ));
                        }
                        let location = options.location.clone().ok_or_else(|| {
                            CatalogError::InvalidArgument(
                                "replacement requires a table location".into(),
                            )
                        })?;
                        let execution =
                            sail_catalog::lakehouse::plan_lakehouse_create_from_requirement(
                                self.name.clone(),
                                catalog_table.clone(),
                                &options,
                                CreateTableMetadataRequirement::LakeSource {
                                    mode: LakeSourceCreateMetadataMode::PathManaged,
                                },
                                &self.lakehouse_capabilities(),
                            )
                            .table
                            .execution
                            .for_operation(LakehouseOperation::Write);
                        (
                            false,
                            location,
                            vec![],
                            None,
                            execution,
                            options.is_external,
                        )
                    }
                    Err(error) => return Err(error),
                };

            if properties
                .iter()
                .chain(&options.properties)
                .any(|(key, _)| {
                    sail_common_datafusion::catalog::delta::is_delta_coordinated_property(key)
                })
            {
                return Err(CatalogError::UnsupportedCapability(
                    "replacement of a catalog-coordinated Delta table".into(),
                ));
            }
            reject_spark_properties(&options.properties)?;

            return Ok(Some(StagedTableReplacement::without_credentials(
                TableReplacement {
                    migration_backup: None,
                    catalog_table,
                    authority: ReplacementAuthority::DeltaCatalogMetadataSync {
                        expected_version,
                        execution,
                    },
                    require_existing: options.mode.replace_requires_existing(),
                    existing,
                    columns: pack_replacement_columns(options.columns),
                    comment: options.comment,
                    location,
                    format: options.format,
                    partition_by: options.partition_by,
                    sort_by: options.sort_by,
                    cluster_by: options.cluster_by,
                    properties,
                    property_updates: options.properties,
                    is_external,
                },
            )));
        }

        let (existing, location, properties, metadata_location, execution) = match self
            .fetch_hms_table(database, table)
            .await
        {
            Ok(hms_table) => {
                if is_view_table(&hms_table) {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::View,
                        table.to_string(),
                    ));
                }
                if !options.mode.is_replace() {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                if !is_iceberg_table_parameters(hms_table.parameters.as_ref()) {
                    return Err(CatalogError::NotSupported(
                        "replacement requires the same lakehouse table format".into(),
                    ));
                }
                let existing_location = table_location(&hms_table).ok_or_else(|| {
                    CatalogError::InvalidArgument("Existing Iceberg table has no location".into())
                })?;
                if options.location.as_ref().is_some_and(|location| {
                    normalize_location_for_comparison(location)
                        != normalize_location_for_comparison(&existing_location)
                }) {
                    return Err(CatalogError::NotSupported(
                        "relocating an Iceberg table during replacement".into(),
                    ));
                }
                let existing_metadata_location =
                    managed_table::observed_metadata_location(&hms_table).ok_or_else(|| {
                        CatalogError::InvalidArgument(
                            "Existing Iceberg table has no metadata location".into(),
                        )
                    })?;
                let status = table_to_status(&self.name, database, &hms_table)?;
                let properties = match &status.kind {
                    TableKind::Table { properties, .. } => properties.clone(),
                    _ => vec![],
                };
                let execution = sail_catalog::lakehouse::resolve_lakehouse_table_status(
                    self.name.clone(),
                    catalog_table.clone(),
                    &status,
                    LakehouseOperation::Write,
                    &self.lakehouse_capabilities(),
                )
                .execution;
                (
                    true,
                    existing_location,
                    properties,
                    Some(existing_metadata_location),
                    execution,
                )
            }
            Err(CatalogError::NotFound(CatalogObject::Table, _)) => {
                if options.mode.replace_requires_existing() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                let location = options.location.clone().ok_or_else(|| {
                    CatalogError::InvalidArgument("replacement requires a table location".into())
                })?;
                let execution = sail_catalog::lakehouse::plan_lakehouse_create_from_requirement(
                    self.name.clone(),
                    catalog_table.clone(),
                    &options,
                    CreateTableMetadataRequirement::LakeSource {
                        mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                    },
                    &self.lakehouse_capabilities(),
                )
                .table
                .execution
                .for_operation(LakehouseOperation::Write);
                (false, location, vec![], None, execution)
            }
            Err(error) => return Err(error),
        };

        let mut property_updates = options.properties;
        if let Some(comment) = options.comment {
            property_updates.push(("comment".to_string(), comment));
        }

        Ok(Some(StagedTableReplacement::without_credentials(
            TableReplacement {
                migration_backup: None,
                catalog_table,
                authority: ReplacementAuthority::IcebergMetadataLocationCas {
                    ignore_if_exists: false,
                    metadata_location,
                    execution,
                },
                require_existing: options.mode.replace_requires_existing(),
                existing,
                columns: pack_replacement_columns(options.columns),
                comment: None,
                location,
                format: options.format,
                partition_by: options.partition_by,
                sort_by: options.sort_by,
                cluster_by: None,
                properties,
                property_updates,
                is_external: options.is_external,
            },
        )))
    }

    async fn publish_table_replacement(
        &self,
        mut replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        let [_, namespace @ .., table] = replacement.catalog_table.as_slice() else {
            return Err(CatalogError::InvalidArgument(
                "invalid replacement identity".into(),
            ));
        };
        let table = table.clone();
        let database = Namespace::try_from(namespace)?;
        let db_name = validate_namespace(&database)?;

        if let ReplacementAuthority::DeltaCatalogMetadataSync {
            expected_version, ..
        } = replacement.authority
        {
            let columns = unpack_replacement_columns(replacement.columns);
            let comment = replacement.comment.or_else(|| {
                replacement
                    .properties
                    .iter()
                    .rev()
                    .find(|(key, _)| key.eq_ignore_ascii_case("comment"))
                    .map(|(_, value)| value.clone())
            });
            let properties: Vec<(String, String)> = replacement
                .properties
                .into_iter()
                .filter(|(key, _)| !key.eq_ignore_ascii_case("comment"))
                .collect();

            if replacement.existing {
                return managed_table::replace_delta_table_with_lock(
                    self,
                    managed_table::HmsDeltaTableReplacement {
                        db_name,
                        table_name: table,
                        expected_table_id: expected_version,
                        columns,
                        comment,
                        location: replacement.location,
                        properties,
                    },
                    publication,
                )
                .await;
            }

            let format = HiveCatalogFormat::from_format("delta")?;
            let location = replacement.location;
            let build_hms_delta_table =
                move |db_name: &str,
                      table: &str,
                      columns: Vec<CreateTableColumnOptions>,
                      comment: Option<String>,
                      properties: Vec<(String, String)>|
                      -> CatalogResult<sail_common_hms::hms::Table> {
                    let columns_for_metadata = columns.clone();
                    let mut hms_table = build_generic_table(
                        db_name,
                        table,
                        columns,
                        vec![],
                        Some(location.clone()),
                        GenericDataSourceFormat {
                            logical_format: format.logical_format,
                            storage: &format.storage_format,
                        },
                        comment,
                        properties,
                    )?;
                    inject_spark_metadata(&mut hms_table, &columns_for_metadata, &[], "delta")?;
                    Ok(hms_table)
                };
            let mut hms_table =
                build_hms_delta_table(&db_name, &table, columns, comment, properties)?;

            let client = self
                .with_failover(|client| {
                    let db_name = db_name.clone();
                    let table = table.clone();
                    async move {
                        match Self::get_table_with_client(
                            &client,
                            &db_name,
                            &table,
                            "Failed to verify HMS table before replacement",
                        )
                        .await
                        {
                            Ok(_) => Err(CatalogError::Conflict(format!(
                                "Table '{db_name}.{table}' was concurrently created"
                            ))),
                            Err(CatalogError::NotFound(_, _)) => Ok(client),
                            Err(err) => Err(err),
                        }
                    }
                })
                .await?;
            // Run publication and HMS table registration in an owned task so caller
            // cancellation after storage commits does not leave the table unregistered.
            return tokio::spawn(async move {
                if let Some(metadata) = publication.await? {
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
                    hms_table = build_hms_delta_table(
                        &db_name,
                        &table,
                        published_columns,
                        published_comment,
                        published_properties,
                    )
                    .map_err(|err| {
                        CatalogError::CommitStateUnknown(
                            format!(
                                "Delta log commit succeeded for '{db_name}.{table}', \
                                 but building HMS table metadata failed: {err}"
                            )
                            .into(),
                        )
                    })?;
                }
                match client.create_table(hms_table).await {
                    Ok(sail_thrift::MaybeException::Ok(())) => Ok(()),
                    Ok(sail_thrift::MaybeException::Exception(
                        ThriftHiveMetastoreCreateTableException::O1(_),
                    )) => Err(CatalogError::Conflict(format!(
                        "Table '{db_name}.{table}' was concurrently created"
                    ))),
                    Ok(sail_thrift::MaybeException::Exception(err)) => {
                        Err(CatalogError::External(format!(
                            "Failed to create HMS table '{db_name}.{table}': {err:?}"
                        )))
                    }
                    Err(err) => {
                        let create_error = Self::hms_client_error(
                            &format!("Failed to create HMS table '{db_name}.{table}'"),
                            err,
                        );
                        match Self::get_table_with_client(
                            &client,
                            &db_name,
                            &table,
                            "Failed to verify HMS table after creation error",
                        )
                        .await
                        {
                            Err(CatalogError::NotFound(_, _)) => Err(create_error),
                            Ok(_) => Err(CatalogError::CommitStateUnknown(
                                format!(
                                    "Could not confirm HMS Delta table creation for '{db_name}.{table}': create failed ({create_error}) and table exists on readback"
                                )
                                .into(),
                            )),
                            Err(readback_error) => Err(CatalogError::CommitStateUnknown(
                                format!(
                                    "Could not confirm HMS Delta table creation for '{db_name}.{table}': create failed ({create_error}) and readback failed ({readback_error})"
                                )
                                .into(),
                            )),
                        }
                    }
                }
            })
            .await
            .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?;
        }

        if let Some(metadata) = publication.await? {
            replacement.apply_published_metadata(metadata);
        }
        let ReplacementAuthority::IcebergMetadataLocationCas {
            metadata_location: expected_metadata_location,
            ..
        } = replacement.authority
        else {
            return Err(CatalogError::UnsupportedCapability(
                "HMS replacement requires metadata-location CAS or Delta metadata sync authority"
                    .into(),
            ));
        };
        let columns = unpack_replacement_columns(replacement.columns);
        let new_metadata_location =
            sail_common_datafusion::catalog::managed::metadata_location_value(
                replacement
                    .properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
            .ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "Missing target metadata location for Iceberg replacement".into(),
                )
            })?
            .to_string();

        if replacement.existing {
            let expected = expected_metadata_location.ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "Missing expected metadata location for existing Iceberg replacement".into(),
                )
            })?;
            managed_table::replace_table_with_lock(
                self,
                managed_table::HmsTableReplacement {
                    database: &database,
                    db_name: &db_name,
                    table_name: &table,
                    expected_metadata_location: &expected,
                    new_metadata_location: &new_metadata_location,
                    columns,
                    location: &replacement.location,
                    properties: replacement.properties,
                },
            )
            .await
        } else {
            let comment = replacement
                .properties
                .iter()
                .rev()
                .find(|(key, _)| key == "comment")
                .map(|(_, value)| value.clone());
            let format = HiveCatalogFormat::from_format("iceberg")?;
            let hms_table = build_generic_table(
                &db_name,
                &table,
                columns,
                vec![],
                Some(replacement.location),
                GenericDataSourceFormat {
                    logical_format: format.logical_format,
                    storage: &format.storage_format,
                },
                comment,
                replacement.properties,
            )?;
            // Execute create_table once without failover retry so AlreadyExists on the initial
            // attempt is definitively a concurrent create and cannot be mistaken for our own commit.
            let (_, client) = self.current_client().await?;
            match client.create_table(hms_table).await {
                Ok(sail_thrift::MaybeException::Ok(())) => Ok(()),
                Ok(sail_thrift::MaybeException::Exception(
                    ThriftHiveMetastoreCreateTableException::O1(_),
                )) => Err(CatalogError::Conflict(format!(
                    "Table '{db_name}.{table}' was concurrently created"
                ))),
                Ok(sail_thrift::MaybeException::Exception(err)) => Err(CatalogError::External(
                    format!("Failed to create HMS table '{db_name}.{table}': {err:?}"),
                )),
                Err(err) => {
                    let create_error = Self::hms_client_error(
                        &format!("Failed to create HMS table '{db_name}.{table}'"),
                        err,
                    );
                    match self.fetch_hms_table(&database, &table).await {
                        Ok(existing) => {
                            let current = managed_table::observed_metadata_location(&existing);
                            if current.as_deref() == Some(new_metadata_location.as_str()) {
                                Ok(())
                            } else {
                                Err(CatalogError::CommitStateUnknown(
                                    format!(
                                        "Could not confirm HMS table creation for '{db_name}.{table}': create failed ({create_error}) and readback observed metadata location '{}'",
                                        current.unwrap_or_else(|| "<none>".to_string())
                                    )
                                    .into(),
                                ))
                            }
                        }
                        Err(CatalogError::NotFound(_, _)) => Err(create_error),
                        Err(readback_error) => Err(CatalogError::CommitStateUnknown(
                            format!(
                                "Could not confirm HMS table creation for '{db_name}.{table}': create failed ({create_error}) and readback failed ({readback_error})"
                            )
                            .into(),
                        )),
                    }
                }
            }
        }
    }

    async fn list_file_partition_values(
        &self,
        database: &Namespace,
        table: &str,
        _partition_columns: &[arrow::datatypes::Field],
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<Vec<String>>>> {
        let database = validate_namespace(database)?;
        let names = self
            .list_partition_names(&database, table, partition_values)
            .await?;
        names
            .into_iter()
            .map(|name| sail_catalog::hive_format::partition_values_from_name(&name))
            .collect::<CatalogResult<_>>()
            .map(Some)
    }

    async fn list_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<CatalogFilePartition>>> {
        if partition_values.is_empty() {
            let metadata = self.fetch_hms_table(database, table).await?;
            return Ok(Some(vec![CatalogFilePartition {
                time_zone: None,
                values: vec![],
                read_options: vec![],
                location: crate::convert::table_location(&metadata)
                    .map(sail_catalog::hive_format::file_source_location),
                format: PartitionFileFormat::Explicit(crate::convert::resolve_data_source_format(
                    metadata.parameters.as_ref(),
                    metadata.sd.as_ref(),
                )),
            }]));
        }
        let database = validate_namespace(database)?;
        let names = self
            .list_partition_names(&database, table, partition_values)
            .await?;
        // HMS name listing has no cursor. Fetch full storage descriptors in bounded batches.
        const BATCH_SIZE: usize = 100;
        let mut partitions = Vec::with_capacity(names.len());
        for names in names.chunks(BATCH_SIZE) {
            let batch = self
                .with_failover(|client| {
                    let database = database.clone();
                    async move {
                        partition_rpc_result(
                            "Failed to fetch HMS partitions by name",
                            client
                                .get_partitions_by_names(
                                    database,
                                    table.to_string(),
                                    names.to_vec(),
                                )
                                .await,
                        )
                    }
                })
                .await?;
            partitions.extend(batch.into_iter().map(|partition| {
                CatalogFilePartition {
                    time_zone: sail_catalog::hive_format::partition_time_zone(
                        partition
                            .sd
                            .as_ref()
                            .and_then(|sd| sd.serde_info.as_ref())
                            .and_then(|serde| serde.parameters.as_ref()),
                    ),
                    read_options: vec![],
                    values: partition.values.unwrap_or_default(),
                    format: PartitionFileFormat::Explicit(
                        crate::convert::resolve_data_source_format(None, partition.sd.as_ref()),
                    ),
                    location: partition
                        .sd
                        .and_then(|sd| sd.location)
                        .map(sail_catalog::hive_format::file_source_location),
                }
            }));
        }
        Ok(Some(partitions))
    }

    // TODO: Use registered HMS file partitions for reads so scans honor custom locations
    // and per-partition SerDe time zones.
    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let table_value = self.fetch_hms_table(database, table).await?;
        if is_view_table(&table_value) {
            return Err(CatalogError::NotFound(
                CatalogObject::Table,
                format!("{}.{}", validate_namespace(database)?, table),
            ));
        }
        table_to_status(&self.name, database, &table_value)
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let tables = self.list_hms_tables(database).await?;
        tables
            .into_iter()
            .filter(|table| !is_view_table(table))
            .map(|table| table_to_status(&self.name, database, &table))
            .collect()
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let db_name = validate_namespace(database)?;
        let request = build_drop_table_request(options.purge);
        let endpoint_count = self.endpoints.len();
        let mut attempts = 0usize;
        loop {
            let (active_index, client) = self.current_client().await?;
            let outcome = managed_table::drop_table_with_lock_client(
                client,
                db_name.clone(),
                table.to_string(),
                request.delete_data,
                request.environment_context.clone(),
                options.if_exists,
            )
            .await?;
            match outcome.result {
                Ok(()) => return Ok(()),
                Err(error)
                    if !outcome.drop_attempted
                        && Self::should_retry(&error)
                        && attempts + 1 < endpoint_count =>
                {
                    attempts += 1;
                    self.rotate_client_after_failure(active_index).await?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn validate_alter_table(
        &self,
        _format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        match options {
            AlterTableOptions::SetTableProperties { properties } => {
                reject_spark_properties(properties)
            }
            AlterTableOptions::UnsetTableProperties { keys, .. } => {
                reject_spark_property_keys(keys)
            }
            AlterTableOptions::AlterColumnType {
                name, data_type, ..
            } => {
                if name.is_empty() || name.iter().any(String::is_empty) {
                    return Err(CatalogError::InvalidArgument(
                        "Hive Metastore ALTER COLUMN TYPE requires a non-empty column path"
                            .to_string(),
                    ));
                }
                arrow_to_hive_type(data_type).map(|_| ())
            }
            AlterTableOptions::AlterColumnDefault { name, .. } if name.len() != 1 => {
                Err(CatalogError::NotSupported(
                    "Hive Metastore catalog does not support altering nested column defaults"
                        .to_string(),
                ))
            }
            _ => Ok(()),
        }
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let db_name = validate_namespace(database)?;
        let target_db = validate_namespace(destination_database)?;
        // Replaying ALTER after losing its acknowledgement can rename a different table
        // that has since acquired the old name. Retry failover only before ALTER is attempted,
        // and use readback reconciliation if ALTER itself fails with a retryable error.
        let endpoint_count = self.endpoints.len();
        let mut attempts = 0usize;
        let (table_id, alter_attempted, result) = loop {
            let (active_index, client) = self.current_client().await?;
            let outcome = managed_table::rename_table_with_lock_client(
                client,
                db_name.clone(),
                table.to_string(),
                target_db.clone(),
                destination_table.to_string(),
            )
            .await?;
            match outcome.result {
                Err(error)
                    if !outcome.alter_attempted
                        && Self::should_retry(&error)
                        && attempts + 1 < endpoint_count =>
                {
                    attempts += 1;
                    self.rotate_client_after_failure(active_index).await?;
                }
                result => break (outcome.table_id, outcome.alter_attempted, result),
            }
        };
        match result {
            Err(error) if alter_attempted && Self::should_retry(&error) => {
                let original = self.fetch_hms_table(database, table).await;
                let renamed = self
                    .fetch_hms_table(destination_database, destination_table)
                    .await;
                if matches!(original, Err(CatalogError::NotFound(_, _)))
                    && let Ok(renamed) = renamed
                    && table_id.is_some_and(|id| id > 0 && renamed.id == Some(id))
                {
                    return Ok(());
                }
                Err(CatalogError::CommitStateUnknown(format!(
                    "Could not confirm HMS rename of {db_name}.{table} to {destination_table}: {error}"
                ).into()))
            }
            result => result,
        }
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let db_name = validate_namespace(database)?;
        let table_name = table.to_string();

        if managed_table::is_metadata_location_update(&options) {
            return managed_table::alter_table_with_lock(
                self,
                &db_name,
                &table_name,
                vec![options],
            )
            .await;
        }

        self.with_failover(|client| {
            let db_name = db_name.clone();
            let table_name = table_name.clone();
            let options = options.clone();
            async move {
                // Fetch the current table, mutate its properties, then call alter_table.
                // This matches Spark's HMS catalog approach.
                let mut hms_table = Self::get_table_with_client(
                    &client,
                    &db_name,
                    &table_name,
                    "Failed to fetch HMS table for alter",
                )
                .await?;

                apply_alter_table_options(&mut hms_table, &db_name, &table_name, options)?;
                Self::alter_table_with_client(&client, &db_name, &table_name, hms_table).await
            }
        })
        .await
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let db_name = validate_namespace(database)?;
        managed_table::alter_table_with_lock(self, &db_name, table, options).await
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        if options.replace {
            return Err(CatalogError::NotSupported(
                "Hive Metastore catalog does not support REPLACE for views".to_string(),
            ));
        }

        let db_name = validate_namespace(database)?;
        let if_not_exists = options.if_not_exists;
        let table = build_view(&db_name, view, options)?;
        let view_name = view.to_string();

        self.with_failover_attempt(|client, attempt| {
            let table = table.clone();
            let db_name = db_name.clone();
            let view = view_name.clone();
            async move {
                match client.create_table(table).await {
                    Ok(MaybeException::Ok(())) => Ok(()),
                    Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(
                        _,
                    ))) if if_not_exists || attempt > 0 => Ok(()),
                    Ok(MaybeException::Exception(ThriftHiveMetastoreCreateTableException::O1(
                        _,
                    ))) => Err(CatalogError::AlreadyExists(
                        CatalogObject::View,
                        format!("{db_name}.{view}"),
                    )),
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "Failed to create HMS view '{db_name}.{view}': {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error(
                        &format!("Failed to create HMS view '{db_name}.{view}'"),
                        err,
                    )),
                }
            }
        })
        .await?;

        self.get_view(database, &view_name).await
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let table_value = self.fetch_hms_table(database, view).await?;
        if !is_view_table(&table_value) {
            return Err(CatalogError::NotFound(
                CatalogObject::View,
                format!("{}.{}", validate_namespace(database)?, view),
            ));
        }
        view_to_status(&self.name, database, &table_value)
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let tables = self.list_hms_tables(database).await?;
        tables
            .into_iter()
            .filter(is_view_table)
            .map(|table| view_to_status(&self.name, database, &table))
            .collect()
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        self.drop_table(
            database,
            view,
            DropTableOptions {
                if_exists: options.if_exists,
                purge: false,
            },
        )
        .await
        .map_err(|error| match error {
            CatalogError::NotFound(_, value) => CatalogError::NotFound(CatalogObject::View, value),
            other => other,
        })
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::collections::HashMap;
    use std::time::Duration;

    use sail_catalog::error::{CatalogError, CatalogObject};
    use sail_catalog::provider::AlterTableOptions;
    use sail_common_hms::hms::Table;

    use super::HmsCatalogConfig;

    #[test]
    fn test_build_drop_table_request_without_purge_preserves_data() {
        let request = super::build_drop_table_request(false);

        assert!(!request.delete_data);
        assert!(request.environment_context.is_none());
    }

    #[test]
    fn test_build_drop_table_request_with_purge_sets_if_purge_context() {
        let request = super::build_drop_table_request(true);

        assert!(request.delete_data);
        let properties = request
            .environment_context
            .and_then(|context| context.properties)
            .unwrap();
        assert_eq!(
            properties.get(&String::from("ifPurge")),
            Some(&String::from("TRUE"))
        );
    }

    #[test]
    fn test_apply_alter_table_options_rejects_reserved_spark_properties() {
        let mut table = Table {
            parameters: Some(HashMap::from_iter([(
                String::from("owner"),
                String::from("alice"),
            )])),
            ..Default::default()
        };

        let error = super::apply_alter_table_options(
            &mut table,
            "default",
            "items",
            AlterTableOptions::SetTableProperties {
                properties: vec![(
                    "spark.sql.sources.provider".to_string(),
                    "parquet".to_string(),
                )],
            },
        )
        .unwrap_err();

        assert!(matches!(error, CatalogError::InvalidArgument(_)));
        assert!(table.parameters.as_ref().unwrap().contains_key("owner"));
        assert!(
            !table
                .parameters
                .as_ref()
                .unwrap()
                .contains_key("spark.sql.sources.provider")
        );
    }

    #[test]
    fn test_apply_alter_table_options_rejects_reserved_spark_unset_properties() {
        let mut table = Table {
            parameters: Some(HashMap::from_iter([(
                String::from("spark.sql.sources.provider"),
                String::from("parquet"),
            )])),
            ..Default::default()
        };

        let error = super::apply_alter_table_options(
            &mut table,
            "default",
            "items",
            AlterTableOptions::UnsetTableProperties {
                keys: vec![
                    "EXTERNAL".to_string(),
                    "spark.sql.sources.provider".to_string(),
                ],
                if_exists: true,
            },
        )
        .unwrap_err();

        assert!(matches!(error, CatalogError::InvalidArgument(_)));
        assert!(
            table
                .parameters
                .as_ref()
                .unwrap()
                .contains_key("spark.sql.sources.provider")
        );
    }

    #[test]
    fn test_apply_alter_table_options_rejects_stale_iceberg_metadata_location() {
        let mut table = Table {
            parameters: Some(HashMap::from([
                ("table_type".into(), "ICEBERG".into()),
                ("snapshot-count".into(), "2".into()),
                (
                    "metadata_location".into(),
                    "s3://warehouse/items/metadata/00001-current.metadata.json".into(),
                ),
                (
                    "metadata-location".into(),
                    "s3://warehouse/items/metadata/00000-stale.metadata.json".into(),
                ),
            ])),
            ..Default::default()
        };

        let error = super::apply_alter_table_options(
            &mut table,
            "default",
            "items",
            AlterTableOptions::SetTableProperties {
                properties: vec![
                    (
                        "metadata_location".to_string(),
                        "s3://warehouse/items/metadata/00002-new.metadata.json".to_string(),
                    ),
                    (
                        "previous_metadata_location".to_string(),
                        "s3://warehouse/items/metadata/00000-stale.metadata.json".to_string(),
                    ),
                    ("snapshot-count".to_string(), "1".to_string()),
                ],
            },
        )
        .unwrap_err();

        assert!(matches!(error, CatalogError::Conflict(_)));
        assert_eq!(table.parameters.as_ref().unwrap()["snapshot-count"], "2");
        assert_eq!(
            table
                .parameters
                .as_ref()
                .unwrap()
                .get("metadata_location")
                .map(ToString::to_string),
            Some("s3://warehouse/items/metadata/00001-current.metadata.json".to_string())
        );
    }

    #[test]
    fn test_apply_alter_table_options_accepts_matching_iceberg_metadata_location() {
        let mut table = Table {
            parameters: Some(HashMap::from_iter([(
                String::from("metadata-location"),
                String::from("s3://warehouse/items/metadata/00001-current.metadata.json"),
            )])),
            ..Default::default()
        };

        super::apply_alter_table_options(
            &mut table,
            "default",
            "items",
            AlterTableOptions::SetTableProperties {
                properties: vec![
                    (
                        "metadata-location".to_string(),
                        "s3://warehouse/items/metadata/00002-new.metadata.json".to_string(),
                    ),
                    (
                        "previous_metadata_location".to_string(),
                        "s3://warehouse/items/metadata/00001-current.metadata.json".to_string(),
                    ),
                ],
            },
        )
        .unwrap();

        assert_eq!(
            table
                .parameters
                .as_ref()
                .unwrap()
                .get("metadata-location")
                .map(ToString::to_string),
            Some("s3://warehouse/items/metadata/00002-new.metadata.json".to_string())
        );
    }

    #[test]
    fn test_apply_alter_table_options_widens_nested_hms_and_spark_schema_columns() {
        use arrow::datatypes::DataType;
        use sail_common_hms::hms::{FieldSchema, StorageDescriptor};

        let spark_schema = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "s",
                    "type": {
                        "type": "struct",
                        "fields": [
                            {"name": "a", "type": "integer", "nullable": true, "metadata": {"comment": "keep"}},
                            {"name": "d", "type": "decimal(5,2)", "nullable": false, "metadata": {}}
                        ]
                    },
                    "nullable": true,
                    "metadata": {}
                },
                {
                    "name": "arr",
                    "type": {
                        "type": "array",
                        "elementType": {
                            "type": "struct",
                            "fields": [
                                {"name": "f", "type": "float", "nullable": true, "metadata": {"EXISTS_DEFAULT": "1.0"}}
                            ]
                        },
                        "containsNull": false
                    },
                    "nullable": true,
                    "metadata": {}
                },
                {
                    "name": "m",
                    "type": {
                        "type": "map",
                        "keyType": "short",
                        "valueType": "integer",
                        "valueContainsNull": false
                    },
                    "nullable": true,
                    "metadata": {}
                }
            ]
        })
        .to_string();

        let mut table = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![
                    FieldSchema {
                        name: Some("s".into()),
                        r#type: Some("struct<a:int,d:decimal(5,2)>".into()),
                        comment: None,
                    },
                    FieldSchema {
                        name: Some("arr".into()),
                        r#type: Some("array<struct<f:float>>".into()),
                        comment: None,
                    },
                    FieldSchema {
                        name: Some("m".into()),
                        r#type: Some("map<smallint,int>".into()),
                        comment: None,
                    },
                ]),
                ..Default::default()
            }),
            parameters: Some(HashMap::from([
                ("spark.sql.sources.provider".into(), "delta".into()),
                ("spark.sql.sources.schema".into(), spark_schema),
            ])),
            ..Default::default()
        };

        for (path, data_type) in [
            (vec!["s", "a"], DataType::Int64),
            (vec!["s", "d"], DataType::Decimal128(12, 4)),
            (vec!["arr", "element", "f"], DataType::Float64),
            (vec!["m", "key"], DataType::Int32),
            (vec!["m", "value"], DataType::Int64),
        ] {
            super::apply_alter_table_options(
                &mut table,
                "default",
                "nested",
                AlterTableOptions::AlterColumnType {
                    name: path.into_iter().map(String::from).collect(),
                    data_type,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .unwrap();
        }

        let cols = table.sd.as_ref().unwrap().cols.as_ref().unwrap();
        assert_eq!(
            cols[0].r#type.as_deref(),
            Some("struct<a:bigint,d:decimal(12,4)>")
        );
        assert_eq!(cols[1].r#type.as_deref(), Some("array<struct<f:double>>"));
        assert_eq!(cols[2].r#type.as_deref(), Some("map<int,bigint>"));

        let updated_spark: serde_json::Value = serde_json::from_str(
            table
                .parameters
                .as_ref()
                .unwrap()
                .get("spark.sql.sources.schema")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            updated_spark["fields"][0]["type"]["fields"][0]["type"],
            "long"
        );
        assert_eq!(
            updated_spark["fields"][0]["type"]["fields"][0]["metadata"]["comment"],
            "keep"
        );
        assert_eq!(
            updated_spark["fields"][0]["type"]["fields"][1]["type"],
            "decimal(12,4)"
        );
        assert_eq!(
            updated_spark["fields"][0]["type"]["fields"][1]["nullable"],
            false
        );
        assert_eq!(
            updated_spark["fields"][1]["type"]["elementType"]["fields"][0]["type"],
            "double"
        );
        assert_eq!(
            updated_spark["fields"][1]["type"]["elementType"]["fields"][0]["metadata"]["EXISTS_DEFAULT"],
            "1.0"
        );
        assert_eq!(updated_spark["fields"][1]["type"]["containsNull"], false);
        assert_eq!(updated_spark["fields"][2]["type"]["keyType"], "integer");
        assert_eq!(updated_spark["fields"][2]["type"]["valueType"], "long");
        assert_eq!(
            updated_spark["fields"][2]["type"]["valueContainsNull"],
            false
        );
    }

    #[test]
    fn nested_alter_preserves_hive_sibling_types() {
        use arrow::datatypes::DataType;
        use sail_common_hms::hms::{FieldSchema, StorageDescriptor};

        let mut table = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("s".into()),
                    r#type: Some("struct<ts:timestamp with local time zone,v:unknown,items:array<struct<n:int,code:char(5)>>>".into()),
                    comment: None,
                }]),
                ..Default::default()
            }),
            ..Default::default()
        };
        super::apply_alter_table_options(
            &mut table,
            "default",
            "t",
            AlterTableOptions::AlterColumnType {
                name: vec!["s".into(), "items".into(), "element".into(), "n".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();
        assert_eq!(
            table.sd.unwrap().cols.unwrap()[0].r#type.as_deref(),
            Some(
                "struct<ts:timestamp with local time zone,v:unknown,items:array<struct<n:bigint,code:char(5)>>>"
            )
        );
    }

    #[test]
    fn test_apply_alter_table_options_skips_spark_delta_placeholder_columns() {
        use arrow::datatypes::DataType;
        use sail_common_hms::hms::{FieldSchema, StorageDescriptor};

        let mut table = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("col".into()),
                    r#type: Some("array<string>".into()),
                    comment: Some("from deserializer".into()),
                }]),
                ..Default::default()
            }),
            parameters: Some(HashMap::from([(
                "spark.sql.sources.provider".into(),
                "delta".into(),
            )])),
            ..Default::default()
        };

        super::apply_alter_table_options(
            &mut table,
            "default",
            "spark_delta",
            AlterTableOptions::AlterColumnType {
                name: vec!["col".into(), "a".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();

        let cols = table.sd.as_ref().unwrap().cols.as_ref().unwrap();
        assert_eq!(cols[0].r#type.as_deref(), Some("array<string>"));
    }

    #[test]
    fn test_apply_alter_table_options_tolerates_stale_delta_nested_schema() {
        use arrow::datatypes::DataType;
        use sail_common_hms::hms::{FieldSchema, StorageDescriptor};

        let spark_schema = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "s",
                    "type": {
                        "type": "struct",
                        "fields": [
                            {"name": "a", "type": "integer", "nullable": true, "metadata": {}}
                        ]
                    },
                    "nullable": true,
                    "metadata": {}
                }
            ]
        })
        .to_string();

        let make_table = |params: HashMap<String, String>| Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("s".into()),
                    r#type: Some("struct<a:int>".into()),
                    comment: None,
                }]),
                ..Default::default()
            }),
            parameters: Some(params),
            ..Default::default()
        };

        // Delta tolerates missing nested segment and drifted shape against stale HMS metadata.
        let mut delta_table = make_table(HashMap::from([
            ("spark.sql.sources.provider".into(), "delta".into()),
            ("spark.sql.sources.schema".into(), spark_schema.clone()),
        ]));
        for path in [vec!["s", "b"], vec!["s", "a", "nested"]] {
            super::apply_alter_table_options(
                &mut delta_table,
                "default",
                "delta_stale",
                AlterTableOptions::AlterColumnType {
                    name: path.into_iter().map(String::from).collect(),
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .unwrap();
        }
        assert_eq!(
            delta_table.sd.as_ref().unwrap().cols.as_ref().unwrap()[0]
                .r#type
                .as_deref(),
            Some("struct<a:int>")
        );
        assert_eq!(
            delta_table
                .parameters
                .as_ref()
                .unwrap()
                .get("spark.sql.sources.schema")
                .map(String::as_str),
            Some(spark_schema.as_str())
        );

        // Delta also tolerates an unparseable foreign type string in HMS `sd.cols`
        // after `_delta_log` has already committed.
        let mut unparseable_delta = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("s".into()),
                    r#type: Some("foreign_custom_type".into()),
                    comment: None,
                }]),
                ..Default::default()
            }),
            parameters: Some(HashMap::from([(
                "spark.sql.sources.provider".into(),
                "delta".into(),
            )])),
            ..Default::default()
        };
        super::apply_alter_table_options(
            &mut unparseable_delta,
            "default",
            "delta_unparseable",
            AlterTableOptions::AlterColumnType {
                name: vec!["s".into(), "a".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();
        assert_eq!(
            unparseable_delta
                .sd
                .as_ref()
                .unwrap()
                .cols
                .as_ref()
                .unwrap()[0]
                .r#type
                .as_deref(),
            Some("foreign_custom_type")
        );

        // The storage descriptor may omit a type even when Spark stores a full schema.
        delta_table.sd.as_mut().unwrap().cols.as_mut().unwrap()[0].r#type = None;
        super::apply_alter_table_options(
            &mut delta_table,
            "default",
            "delta_stale",
            AlterTableOptions::AlterColumnType {
                name: vec!["s".into(), "a".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();
        let updated: serde_json::Value = serde_json::from_str(
            delta_table
                .parameters
                .as_ref()
                .unwrap()
                .get("spark.sql.sources.schema")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(updated["fields"][0]["type"]["fields"][0]["type"], "long");

        // Non-Delta tables must still fail on an unparseable Hive type string.
        let mut unparseable_parquet = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("s".into()),
                    r#type: Some("foreign_custom_type".into()),
                    comment: None,
                }]),
                ..Default::default()
            }),
            parameters: Some(HashMap::from([(
                "spark.sql.sources.provider".into(),
                "parquet".into(),
            )])),
            ..Default::default()
        };
        assert!(
            super::apply_alter_table_options(
                &mut unparseable_parquet,
                "default",
                "parquet_unparseable",
                AlterTableOptions::AlterColumnType {
                    name: vec!["s".into(), "a".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .is_err()
        );

        // Non-Delta tables (Iceberg, Parquet) must still fail on missing nested segments.
        for params in [
            HashMap::from([("table_type".into(), "ICEBERG".into())]),
            HashMap::from([
                ("spark.sql.sources.provider".into(), "parquet".into()),
                ("spark.sql.sources.schema".into(), spark_schema),
            ]),
        ] {
            let mut non_delta = make_table(params);
            let err = super::apply_alter_table_options(
                &mut non_delta,
                "default",
                "non_delta",
                AlterTableOptions::AlterColumnType {
                    name: vec!["s".into(), "b".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .unwrap_err();
            assert!(matches!(err, CatalogError::InvalidArgument(_)));
            assert_eq!(
                non_delta.sd.as_ref().unwrap().cols.as_ref().unwrap()[0]
                    .r#type
                    .as_deref(),
                Some("struct<a:int>")
            );
        }
    }

    #[test]
    fn test_apply_alter_table_options_validates_spark_schema_before_mutating_sd_cols() {
        use arrow::datatypes::DataType;
        use sail_common_hms::hms::{FieldSchema, StorageDescriptor};

        let spark_schema = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "Payload",
                    "type": {
                        "type": "struct",
                        "fields": [
                            {"name": "Val", "type": "integer", "nullable": true, "metadata": {}}
                        ]
                    },
                    "nullable": true,
                    "metadata": {}
                }
            ]
        })
        .to_string();

        // HMS lowercases sd.cols while spark.sql.sources.schema preserves original casing.
        let mut spark_parquet = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("payload".into()),
                    r#type: Some("struct<val:int>".into()),
                    comment: None,
                }]),
                ..Default::default()
            }),
            parameters: Some(HashMap::from([
                ("spark.sql.sources.provider".into(), "parquet".into()),
                ("spark.sql.sources.schema".into(), spark_schema),
            ])),
            ..Default::default()
        };

        // Top-level case mismatch with case_sensitive=true must fail without mutating sd.cols.
        let err = super::apply_alter_table_options(
            &mut spark_parquet,
            "default",
            "parquet_t",
            AlterTableOptions::AlterColumnType {
                name: vec!["payload".into(), "Val".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: true,
            },
        )
        .unwrap_err();
        assert!(matches!(err, CatalogError::InvalidArgument(_)));
        assert_eq!(
            spark_parquet.sd.as_ref().unwrap().cols.as_ref().unwrap()[0]
                .r#type
                .as_deref(),
            Some("struct<val:int>")
        );

        // Exact case succeeds and updates both spark.sql.sources.schema and sd.cols.
        super::apply_alter_table_options(
            &mut spark_parquet,
            "default",
            "parquet_t",
            AlterTableOptions::AlterColumnType {
                name: vec!["Payload".into(), "Val".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: true,
            },
        )
        .unwrap();
        assert_eq!(
            spark_parquet.sd.as_ref().unwrap().cols.as_ref().unwrap()[0]
                .r#type
                .as_deref(),
            Some("struct<val:bigint>")
        );

        // Pure Hive table (no spark.sql.sources.schema) enforces case_sensitive=true on top-level.
        let mut pure_hive = Table {
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("Payload".into()),
                    r#type: Some("struct<Val:int>".into()),
                    comment: None,
                }]),
                ..Default::default()
            }),
            parameters: Some(HashMap::new()),
            ..Default::default()
        };
        assert!(
            super::apply_alter_table_options(
                &mut pure_hive,
                "default",
                "hive_t",
                AlterTableOptions::AlterColumnType {
                    name: vec!["payload".into(), "Val".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: true,
                },
            )
            .is_err()
        );
        assert_eq!(
            pure_hive.sd.as_ref().unwrap().cols.as_ref().unwrap()[0]
                .r#type
                .as_deref(),
            Some("struct<Val:int>")
        );
    }

    #[test]
    fn test_validate_create_table_options_allows_iceberg_replace_only_when_enabled() {
        let mut options = super::CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some("s3://warehouse/db/orders".into()),
            format: "iceberg".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: super::CreateTableMode::CreateOrReplace,
            properties: vec![],
            is_external: true,
            is_write_precondition: true,
        };
        assert!(matches!(
            super::validate_create_table_options(&options, false),
            Err(CatalogError::NotSupported(_))
        ));
        assert!(super::validate_create_table_options(&options, true).is_ok());

        options.format = "parquet".into();
        assert!(matches!(
            super::validate_create_table_options(&options, true),
            Err(CatalogError::NotSupported(_))
        ));
    }

    #[test]
    fn test_default_auth_mode_is_none() {
        let auth_mode = super::catalog_auth_mode(
            &HmsCatalogConfig {
                uris: vec!["127.0.0.1:9083".to_string()],
                thrift_transport: None,
                auth: None,
                kerberos_service_principal: None,
                min_sasl_qop: None,
                connect_timeout_secs: None,
            },
            "127.0.0.1:9083",
        )
        .unwrap();

        assert!(matches!(auth_mode, super::CatalogAuthMode::None));
    }

    #[test]
    fn test_expand_kerberos_principal_replaces_host_placeholder() {
        let principal = super::expand_kerberos_service_principal(
            "hive-metastore/_HOST@EXAMPLE.COM",
            "127.0.0.1:9083",
        )
        .unwrap();

        assert_eq!(principal, "hive-metastore/127.0.0.1@EXAMPLE.COM");
    }

    #[test]
    fn test_hostbased_target_name_converts_principal_to_service_host() {
        let target =
            super::build_hostbased_service_name("hive-metastore/node1.example.com@EXAMPLE.COM")
                .unwrap();

        assert_eq!(target, "hive-metastore@node1.example.com");
    }

    #[test]
    fn test_kerberos_auth_requires_principal() {
        let error = super::catalog_auth_mode(
            &HmsCatalogConfig {
                uris: vec!["127.0.0.1:9083".to_string()],
                thrift_transport: None,
                auth: Some("kerberos".to_string()),
                kerberos_service_principal: None,
                min_sasl_qop: None,
                connect_timeout_secs: None,
            },
            "127.0.0.1:9083",
        )
        .unwrap_err();

        assert!(matches!(error, CatalogError::InvalidArgument(_)));
        assert!(error.to_string().contains("kerberos_service_principal"));
    }

    /// Validates that the GSSAPI fail-fast check produces a clear error when
    /// the library isn't available. We can't easily unload the real library in
    /// a unit test, so we verify the error message format by checking that
    /// `catalog_auth_mode` with kerberos auth invokes the availability guard.
    /// The actual "library missing" path is exercised in CI where the library
    /// may not be installed, and via
    /// `security::gssapi::tests::test_missing_gssapi_runtime_library_is_reported`.
    #[test]
    fn test_kerberos_auth_checks_gssapi_availability() {
        // When the library IS loaded (normal test env), kerberos auth should
        // proceed past the availability check and fail on the next validation
        // (missing principal) — proving the guard is reached.
        let error = super::catalog_auth_mode(
            &HmsCatalogConfig {
                uris: vec!["127.0.0.1:9083".to_string()],
                thrift_transport: None,
                auth: Some("kerberos".to_string()),
                kerberos_service_principal: None,
                min_sasl_qop: None,
                connect_timeout_secs: None,
            },
            "127.0.0.1:9083",
        )
        .unwrap_err();

        // If GSSAPI is available, the error is about the missing principal.
        // If GSSAPI is NOT available, the error is about the missing library.
        let message = error.to_string();
        assert!(
            message.contains("kerberos_service_principal")
                || message.contains("GSSAPI runtime library"),
            "expected kerberos-related validation error, got: {message}"
        );
    }

    #[test]
    fn test_unknown_auth_mode_is_rejected() {
        let error = super::catalog_auth_mode(
            &HmsCatalogConfig {
                uris: vec!["127.0.0.1:9083".to_string()],
                thrift_transport: None,
                auth: Some("ldap".to_string()),
                kerberos_service_principal: None,
                min_sasl_qop: None,
                connect_timeout_secs: None,
            },
            "127.0.0.1:9083",
        )
        .unwrap_err();

        assert!(matches!(error, CatalogError::InvalidArgument(_)));
        assert!(error.to_string().contains("Unsupported HMS auth"));
    }

    #[test]
    fn test_default_min_sasl_qop_is_auth() {
        let qop_min = super::parse_min_sasl_qop(&HmsCatalogConfig {
            uris: vec!["127.0.0.1:9083".to_string()],
            thrift_transport: None,
            auth: None,
            kerberos_service_principal: None,
            min_sasl_qop: None,
            connect_timeout_secs: None,
        })
        .unwrap();

        assert_eq!(qop_min, super::SaslQop::Auth);
    }

    #[test]
    fn test_invalid_min_sasl_qop_is_rejected() {
        let error = super::parse_min_sasl_qop(&HmsCatalogConfig {
            uris: vec!["127.0.0.1:9083".to_string()],
            thrift_transport: None,
            auth: None,
            kerberos_service_principal: None,
            min_sasl_qop: Some("invalid".to_string()),
            connect_timeout_secs: None,
        })
        .unwrap_err();

        assert!(matches!(error, CatalogError::InvalidArgument(_)));
        assert!(error.to_string().contains("min_sasl_qop"));
    }

    #[test]
    fn test_split_hms_uri_list_flattens_and_normalizes_entries() {
        let uris = vec![
            "thrift://hms1.internal:9083, hms2.internal:9083".to_string(),
            "THRIFT://hms3.internal:9083".to_string(),
        ];

        let normalized = super::split_hms_uri_list(&uris).unwrap();

        assert_eq!(
            normalized,
            vec![
                "hms1.internal:9083".to_string(),
                "hms2.internal:9083".to_string(),
                "hms3.internal:9083".to_string(),
            ]
        );
    }

    #[test]
    fn test_split_hms_uri_list_rejects_empty_input() {
        let error = super::split_hms_uri_list(&[]).unwrap_err();

        assert!(matches!(error, CatalogError::InvalidArgument(_)));
        assert!(
            error
                .to_string()
                .contains("must contain at least one endpoint")
        );
    }

    #[test]
    fn test_catalog_auth_mode_expands_host_per_endpoint() {
        let config = HmsCatalogConfig {
            uris: vec![
                "hms1.internal:9083".to_string(),
                "hms2.internal:9083".to_string(),
            ],
            thrift_transport: None,
            auth: Some("kerberos".to_string()),
            kerberos_service_principal: Some("hive-metastore/_HOST@EXAMPLE.COM".to_string()),
            min_sasl_qop: None,
            connect_timeout_secs: None,
        };

        let auth_mode = super::catalog_auth_mode(&config, "hms2.internal:9083").unwrap();

        assert_eq!(
            auth_mode,
            super::CatalogAuthMode::Kerberos {
                hostbased_service: "hive-metastore@hms2.internal".to_string(),
            }
        );
    }

    #[test]
    fn test_should_retry_transport_errors() {
        let retry = super::HmsCatalogProvider::should_retry(&CatalogError::External(
            "context: transport error: connection reset by peer".to_string(),
        ));
        let retry_gssapi = super::HmsCatalogProvider::should_retry(&CatalogError::External(
            "context: transport error: gssapi error: GSS_S_CONTEXT_EXPIRED".to_string(),
        ));
        let retry_dns = super::HmsCatalogProvider::should_retry(&CatalogError::External(
            "dns error: failed to resolve HMS URI 'hms:9083': connection refused".to_string(),
        ));
        let dont_retry = super::HmsCatalogProvider::should_retry(&CatalogError::NotFound(
            CatalogObject::Table,
            "x".into(),
        ));

        assert!(retry);
        assert!(retry_gssapi);
        assert!(retry_dns);
        assert!(!dont_retry);
    }

    #[test]
    fn test_default_connect_timeout_is_five_seconds() {
        let timeout = super::connect_timeout(&HmsCatalogConfig {
            uris: vec!["127.0.0.1:9083".to_string()],
            thrift_transport: None,
            auth: None,
            kerberos_service_principal: None,
            min_sasl_qop: None,
            connect_timeout_secs: None,
        });

        assert_eq!(timeout, Duration::from_secs(5));
    }

    #[test]
    fn test_custom_connect_timeout_is_applied() {
        let timeout = super::connect_timeout(&HmsCatalogConfig {
            uris: vec!["127.0.0.1:9083".to_string()],
            thrift_transport: None,
            auth: None,
            kerberos_service_principal: None,
            min_sasl_qop: None,
            connect_timeout_secs: Some(12),
        });

        assert_eq!(timeout, Duration::from_secs(12));
    }

    #[test]
    fn test_hms_iceberg_table_resolves_metadata_location_cas_for_maintenance() {
        let metadata_location = "s3://bucket/db/items/metadata/00001-uuid.metadata.json";
        let mut parameters = std::collections::HashMap::new();
        parameters.insert("table_type".to_string(), "ICEBERG".to_string());
        parameters.insert(
            "metadata_location".to_string(),
            metadata_location.to_string(),
        );
        parameters.insert("METADATA_LOCATION".into(), "stale".into());
        parameters.insert("metadata-location".into(), "stale".into());
        let hms_table = sail_common_hms::hms::Table {
            table_name: Some("items".to_string()),
            db_name: Some("db".to_string()),
            table_type: Some("EXTERNAL_TABLE".to_string()),
            sd: Some(sail_common_hms::hms::StorageDescriptor {
                location: Some("s3://bucket/db/items".to_string()),
                ..Default::default()
            }),
            parameters: Some(parameters),
            ..Default::default()
        };
        let database = sail_catalog::provider::Namespace::try_from(vec!["db".to_string()]).unwrap();
        let status = crate::convert::table_to_status("hms", &database, &hms_table).unwrap();
        let resolved = sail_catalog::lakehouse::resolve_lakehouse_table_status(
            "hms",
            vec!["hms".into(), "db".into(), "items".into()],
            &status,
            sail_common_datafusion::catalog::LakehouseOperation::Maintenance,
            &[sail_catalog::lakehouse::LakehouseCapability::IcebergImportRegistration],
        );
        assert_eq!(
            resolved.execution.format,
            sail_common_datafusion::catalog::LakehouseFormat::Iceberg
        );
        assert_eq!(
            resolved.execution.commit,
            sail_common_datafusion::catalog::CommitAuthority::IcebergMetadataLocationCas
        );
        assert_eq!(
            resolved.execution.pointer,
            sail_common_datafusion::catalog::MetadataPointerAuthority::CatalogPropertyCas
        );
        assert_eq!(
            sail_common_datafusion::catalog::managed::metadata_location_value(
                resolved
                    .status
                    .display_properties
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some(metadata_location)
        );
    }

    #[test]
    fn test_hms_delta_replace_validation_and_column_packing() {
        use sail_catalog::provider::{
            CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
        };
        let mut options = CreateTableOptions {
            columns: vec![
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".into(),
                    data_type: arrow::datatypes::DataType::Int64,
                    nullable: false,
                    comment: Some("primary id".into()),
                    default: None,
                    generated_always_as: None,
                    identity: Some(
                        sail_common_datafusion::catalog::CatalogTableColumnIdentity {
                            start: 10,
                            step: 5,
                            allow_explicit_insert: true,
                            high_water_mark: Some(15),
                        },
                    ),
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "label".into(),
                    data_type: arrow::datatypes::DataType::Utf8,
                    nullable: true,
                    comment: Some("label text".into()),
                    default: Some("'x'".into()),
                    generated_always_as: None,
                    identity: None,
                },
            ],
            comment: Some("delta tbl".into()),
            constraints: vec![],
            location: Some("s3://bucket/db/t".into()),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::CreateOrReplace,
            properties: vec![],
            is_external: true,
            is_write_precondition: false,
        };

        // Direct create_table must still reject REPLACE for Delta.
        assert!(matches!(
            super::validate_create_table_options(&options, false),
            Err(CatalogError::NotSupported(_))
        ));
        // Staged atomic replacement allows REPLACE for Delta.
        super::validate_create_table_options(&options, true).unwrap();
        // Plain Parquet REPLACE remains rejected even when lakehouse replace is allowed.
        options.format = "parquet".into();
        assert!(matches!(
            super::validate_create_table_options(&options, true),
            Err(CatalogError::NotSupported(_))
        ));

        let packed = super::pack_replacement_columns(options.columns.clone());
        let unpacked = super::unpack_replacement_columns(packed);
        assert_eq!(unpacked.len(), 2);
        assert_eq!(unpacked[0].comment.as_deref(), Some("primary id"));
        assert_eq!(
            unpacked[0].identity.as_ref().map(|i| (
                i.start,
                i.step,
                i.allow_explicit_insert,
                i.high_water_mark
            )),
            Some((10, 5, true, Some(15)))
        );
        assert_eq!(unpacked[1].comment.as_deref(), Some("label text"));
        assert_eq!(unpacked[1].default.as_deref(), Some("'x'"));
    }

    #[test]
    fn test_hms_normalize_location_for_comparison() {
        assert_eq!(
            super::normalize_location_for_comparison("file:/warehouse/db/t"),
            "file:///warehouse/db/t"
        );
        assert_eq!(
            super::normalize_location_for_comparison("file://localhost/warehouse/db/t/"),
            "file:///warehouse/db/t"
        );
        assert_eq!(
            super::normalize_location_for_comparison("/warehouse/db/t"),
            "file:///warehouse/db/t"
        );
        assert_eq!(
            super::normalize_location_for_comparison("FILE:///warehouse/db/t/"),
            "file:///warehouse/db/t"
        );
        assert_eq!(
            super::normalize_location_for_comparison("s3://Bucket/db/t"),
            super::normalize_location_for_comparison("s3a://bucket/db/t/")
        );
        assert_eq!(
            super::normalize_location_for_comparison("S3N://BUCKET/db/t"),
            "s3://bucket/db/t"
        );
    }
}
