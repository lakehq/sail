// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use futures::future::try_join_all;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::hive_format::HiveCatalogFormat;
use sail_catalog::lakehouse::TableStorageCredentialsUpdate;
use sail_catalog::mirror::{
    MetadataMirrorCapabilities, MetadataMirrorPort, MirrorColumnFeatures, MirrorReadbackPolicy,
    MirrorRevision, MirrorTableCreate, MirrorTableEntry, MirrorTableUpdate, MirrorWriteResult,
};
use sail_catalog::provider::{
    AlterTableOptions, CatalogFilePartition, CatalogPorts, CatalogProvider, CreateDatabaseOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, FilePartitionsPort, LakeSourceCreateMetadataMode,
    LakehouseResolverPort, Namespace, PartitionFileFormat, PartitionTransform,
    plain_lakehouse_create_table_metadata_requirement,
};
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, is_metadata_location_key,
};
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};
use sail_common_hms::hms::{
    EnvironmentContext, GetTableRequest, Table, ThriftHiveMetastoreAlterTableException,
    ThriftHiveMetastoreClient, ThriftHiveMetastoreCreateDatabaseException,
    ThriftHiveMetastoreCreateTableException, ThriftHiveMetastoreDropDatabaseException,
    ThriftHiveMetastoreDropTableException,
    ThriftHiveMetastoreDropTableWithEnvironmentContextException,
    ThriftHiveMetastoreGetDatabaseException, ThriftHiveMetastoreGetTableException,
    ThriftHiveMetastoreGetTableReqException,
};
use sail_thrift::{Client, ClientError, Connector, MaybeException, ReadHalf, Transport, WriteHalf};
use tokio::sync::Mutex;

use crate::convert::{
    GenericDataSourceFormat, alter_spark_column_default, alter_spark_column_type, build_database,
    build_generic_table, build_view, database_to_status, inject_spark_metadata,
    is_iceberg_table_parameters, is_view_table, reject_spark_properties,
    reject_spark_property_keys, table_to_status, validate_namespace, view_to_status,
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
            name, data_type, ..
        } => {
            let [column_name] = name.as_slice() else {
                return Err(CatalogError::NotSupported(
                    "Hive Metastore catalog does not support altering nested column types"
                        .to_string(),
                ));
            };
            let hive_type = arrow_to_hive_type(&data_type)?;
            let storage = hms_table.sd.as_mut().ok_or_else(|| {
                CatalogError::External(format!(
                    "HMS table '{db_name}.{table_name}' is missing storage descriptor"
                ))
            })?;
            let columns = storage.cols.as_mut().ok_or_else(|| {
                CatalogError::External(format!(
                    "HMS table '{db_name}.{table_name}' is missing column metadata"
                ))
            })?;
            let Some(column) = columns
                .iter_mut()
                .chain(hms_table.partition_keys.iter_mut().flatten())
                .find(|column| {
                    column
                        .name
                        .as_deref()
                        .is_some_and(|name| name.eq_ignore_ascii_case(column_name))
                })
            else {
                if crate::convert::extract_property(
                    hms_table.parameters.as_ref(),
                    crate::convert::SPARK_DATASOURCE_PROVIDER_KEY,
                )
                .is_some_and(|provider| provider.eq_ignore_ascii_case("delta"))
                {
                    return alter_spark_column_type(hms_table, &name, &data_type);
                }
                return Err(CatalogError::InvalidArgument(format!(
                    "Column '{column_name}' does not exist on '{db_name}.{table_name}'"
                )));
            };
            column.r#type = Some(hive_type);
            alter_spark_column_type(hms_table, &name, &data_type)?;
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

    async fn with_failover<T, F, Fut>(&self, mut operation: F) -> CatalogResult<T>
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

    async fn drop_hms_table(
        &self,
        db_name: &str,
        table: &str,
        delete_data: bool,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let db_name = db_name.to_string();
        let table = table.to_string();
        self.with_failover_attempt(|client, attempt| {
            let db_name = db_name.clone();
            let table = table.clone();
            async move {
                match client
                    .drop_table(db_name.clone(), table.clone(), delete_data)
                    .await
                {
                    Ok(MaybeException::Ok(())) => Ok(()),
                    Ok(MaybeException::Exception(ThriftHiveMetastoreDropTableException::O1(_)))
                        if if_exists || attempt > 0 =>
                    {
                        Ok(())
                    }
                    Ok(MaybeException::Exception(ThriftHiveMetastoreDropTableException::O1(_))) => {
                        Err(CatalogError::NotFound(
                            CatalogObject::Table,
                            format!("{db_name}.{table}"),
                        ))
                    }
                    Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                        "Failed to drop HMS table '{db_name}.{table}': {err:?}"
                    ))),
                    Err(err) => Err(Self::hms_client_error(
                        &format!("Failed to drop HMS table '{db_name}.{table}'"),
                        err,
                    )),
                }
            }
        })
        .await
    }

    async fn drop_hms_table_with_environment_context(
        &self,
        db_name: &str,
        table: &str,
        delete_data: bool,
        environment_context: EnvironmentContext,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let db_name = db_name.to_string();
        let table = table.to_string();
        let result = self
            .with_failover_attempt(|client, attempt| {
                let db_name = db_name.clone();
                let table = table.clone();
                let environment_context = environment_context.clone();
                async move {
                    match client
                        .drop_table_with_environment_context(
                            db_name.clone(),
                            table.clone(),
                            delete_data,
                            environment_context,
                        )
                        .await
                    {
                        Ok(MaybeException::Ok(())) => Ok(()),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreDropTableWithEnvironmentContextException::O1(_),
                        )) if if_exists || attempt > 0 => Ok(()),
                        Ok(MaybeException::Exception(
                            ThriftHiveMetastoreDropTableWithEnvironmentContextException::O1(_),
                        )) => Err(CatalogError::NotFound(
                            CatalogObject::Table,
                            format!("{db_name}.{table}"),
                        )),
                        Ok(MaybeException::Exception(err)) => Err(CatalogError::External(format!(
                            "Failed to drop HMS table '{db_name}.{table}': {err:?}"
                        ))),
                        Err(err) if err.is_unknown_method() => Err(CatalogError::NotSupported(
                            "drop_table_with_environment_context_unavailable".to_string(),
                        )),
                        Err(err) => Err(Self::hms_client_error(
                            &format!("Failed to drop HMS table '{db_name}.{table}'"),
                            err,
                        )),
                    }
                }
            })
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(CatalogError::NotSupported(msg))
                if msg == "drop_table_with_environment_context_unavailable" =>
            {
                self.drop_hms_table(&db_name, &table, delete_data, if_exists)
                    .await
            }
            Err(other) => Err(other),
        }
    }
}

pub(crate) fn hms_table_revision(table: &Table) -> MirrorRevision {
    fn encode_fields(
        fields: Option<&Vec<sail_common_hms::hms::FieldSchema>>,
    ) -> Option<Vec<serde_json::Value>> {
        fields.map(|items| {
            items
                .iter()
                .map(|f| {
                    serde_json::json!({
                        "name": f.name,
                        "type": f.r#type,
                        "comment": f.comment,
                    })
                })
                .collect()
        })
    }

    fn encode_params(params: Option<&HashMap<String, String>>) -> Option<BTreeMap<&str, &str>> {
        params.map(|map| map.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect())
    }

    let sd = table.sd.as_ref().map(|sd| {
        let serde_info = sd.serde_info.as_ref().map(|si| {
            serde_json::json!({
                "name": si.name,
                "serialization_lib": si.serialization_lib,
                "parameters": encode_params(si.parameters.as_ref()),
            })
        });
        let sort_cols = sd.sort_cols.as_ref().map(|orders| {
            orders
                .iter()
                .map(|o| serde_json::json!({"col": o.col, "order": o.order}))
                .collect::<Vec<_>>()
        });
        serde_json::json!({
            "cols": encode_fields(sd.cols.as_ref()),
            "location": sd.location,
            "input_format": sd.input_format,
            "output_format": sd.output_format,
            "compressed": sd.compressed,
            "num_buckets": sd.num_buckets,
            "serde_info": serde_info,
            "bucket_cols": sd.bucket_cols,
            "sort_cols": sort_cols,
            "parameters": encode_params(sd.parameters.as_ref()),
            "stored_as_sub_directories": sd.stored_as_sub_directories,
        })
    });

    let fingerprint = serde_json::json!({
        "id": table.id,
        "table_type": table.table_type,
        "owner": table.owner,
        "retention": table.retention,
        "view_original_text": table.view_original_text,
        "view_expanded_text": table.view_expanded_text,
        "partition_keys": encode_fields(table.partition_keys.as_ref()),
        "parameters": encode_params(table.parameters.as_ref()),
        "sd": sd,
    });
    MirrorRevision::new(fingerprint.to_string())
}

fn validate_create_table_options(
    options: &CreateTableOptions,
    allow_iceberg_replace: bool,
) -> CatalogResult<()> {
    let is_iceberg = options.format.eq_ignore_ascii_case("iceberg");
    if options.mode.is_replace() && !(allow_iceberg_replace && is_iceberg) {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support REPLACE".to_string(),
        ));
    }
    if !options.constraints.is_empty() {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support constraints for generic tables".to_string(),
        ));
    }
    if !options.sort_by.is_empty() && !(allow_iceberg_replace && is_iceberg) {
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
impl LakehouseResolverPort for HmsCatalogProvider {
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
}

#[async_trait::async_trait]
impl FilePartitionsPort for HmsCatalogProvider {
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
            .with_failover(|client| {
                let database = database.clone();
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
}

fn build_hms_table_from_options(
    db_name: &str,
    table: &str,
    options: CreateTableOptions,
) -> CatalogResult<Table> {
    let format = options.format.trim().to_lowercase();
    validate_create_table_options(&options, false)?;
    let format = HiveCatalogFormat::from_format(&format)?;
    let partition_columns: Vec<String> = options
        .partition_by
        .iter()
        .filter(|_| format.logical_format != "iceberg")
        .map(|field| field.column.clone())
        .collect();
    let columns_for_metadata = options.columns.clone();
    let format_for_metadata = format.logical_format.to_string();
    let mut hms_table = build_generic_table(
        db_name,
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
    Ok(hms_table)
}

#[async_trait::async_trait]
impl MetadataMirrorPort for HmsCatalogProvider {
    fn mirror_capabilities(&self) -> MetadataMirrorCapabilities {
        MetadataMirrorCapabilities {
            iceberg_table_display: false,
            iceberg_snapshot_properties: true,
            iceberg_import_registration: true,
            iceberg_pointer_gc: true,
            catalog_managed_create: false,
        }
    }

    fn readback_policy(&self) -> MirrorReadbackPolicy {
        MirrorReadbackPolicy::ConfirmTargetOrUnchanged
    }

    fn supports_iceberg_cas_publication(&self) -> bool {
        true
    }

    fn validate_alter_table(&self, options: &AlterTableOptions) -> CatalogResult<()> {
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
                if name.len() != 1 {
                    return Err(CatalogError::NotSupported(
                        "Hive Metastore catalog does not support altering nested column types"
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

    fn validate_create_options(
        &self,
        options: &CreateTableOptions,
        is_replacement: bool,
    ) -> CatalogResult<()> {
        validate_create_table_options(options, is_replacement)
    }

    async fn ensure_database_exists(&self, database: &Namespace) -> CatalogResult<()> {
        let _ = validate_namespace(database)?;
        self.get_database(database).await.map(|_| ())
    }

    fn mirror_column_features(&self, entry: &MirrorTableEntry) -> MirrorColumnFeatures {
        // Spark/Sail datasource tables in HMS persist full nullability and column defaults
        // in `spark.sql.sources.schema`, whereas native Iceberg HMS tables only maintain
        // Hive `FieldSchema` (`name`, `type`, `comment`) in `sd.cols`.
        MirrorColumnFeatures {
            nullability: !entry.is_iceberg,
            comment: true,
            doc_comment_fallback: false,
            default: !entry.is_iceberg,
            decode_json_default: true,
        }
    }

    fn is_catalog_private_property(&self, key: &str) -> bool {
        crate::convert::is_reserved_spark_property_key(key)
    }

    async fn load_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Option<MirrorTableEntry>> {
        let hms_table = match self.fetch_hms_table(database, table).await {
            Ok(table) => table,
            Err(CatalogError::NotFound(CatalogObject::Table, _)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let is_view = is_view_table(&hms_table);
        let is_iceberg = !is_view && is_iceberg_table_parameters(hms_table.parameters.as_ref());
        let location = crate::convert::table_location(&hms_table);
        let observed_metadata_location = managed_table::observed_metadata_location(&hms_table);
        let previous_metadata_location = hms_table
            .parameters
            .as_ref()
            .and_then(|params| params.get("previous_metadata_location"))
            .cloned();
        let revision = hms_table_revision(&hms_table);
        Ok(Some(MirrorTableEntry {
            status: None,
            revision,
            is_view,
            is_iceberg,
            location,
            observed_metadata_location,
            previous_metadata_location,
            initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
            provider_snapshot: Some(Arc::new(hms_table)),
        }))
    }

    async fn hydrate_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
        mut entry: MirrorTableEntry,
    ) -> CatalogResult<MirrorTableEntry> {
        if entry.status.is_some() {
            return Ok(entry);
        }
        let fetched;
        let hms_table = match entry
            .provider_snapshot
            .as_deref()
            .and_then(|snap| snap.downcast_ref::<Table>())
        {
            Some(t) => t,
            None => {
                fetched = self.fetch_hms_table(database, table).await?;
                &fetched
            }
        };
        let status = if entry.is_view {
            view_to_status(&self.name, database, hms_table)?
        } else {
            table_to_status(&self.name, database, hms_table)?
        };
        entry.status = Some(status);
        Ok(entry)
    }

    async fn cas_update_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
        expected_revision: &MirrorRevision,
        update: MirrorTableUpdate,
    ) -> CatalogResult<MirrorWriteResult> {
        let db_name = validate_namespace(database)?;
        match update {
            MirrorTableUpdate::IcebergReplacement {
                expected_metadata_location,
                new_metadata_location: _,
                columns,
                location,
                properties,
            } => {
                managed_table::replace_table_with_lock(
                    self,
                    managed_table::HmsTableReplacement {
                        db_name: &db_name,
                        table_name: table,
                        expected_revision,
                        expected_metadata_location: &expected_metadata_location,
                        columns,
                        location: &location,
                        properties,
                    },
                )
                .await
            }
            MirrorTableUpdate::Alter { options, schema } => {
                if schema.is_some() {
                    return Ok(MirrorWriteResult::Rejected(CatalogError::NotSupported(
                        "schema-reconciled mirror Alter is not supported by HMS; use \
                         ProjectedState or explicit column AlterTableOptions"
                            .to_string(),
                    )));
                }
                managed_table::alter_table_with_lock_cas(
                    self,
                    &db_name,
                    table,
                    expected_revision,
                    options,
                )
                .await
            }
            MirrorTableUpdate::ProjectedState {
                schema,
                location,
                comment,
                set_properties,
                unset_properties,
            } => {
                let mut options = Vec::new();
                if let Some(schema) = schema {
                    options.push(AlterTableOptions::ReplaceColumns {
                        fields: schema.fields().clone(),
                        case_sensitive: false,
                    });
                }
                if let Some(location) = location {
                    options.push(AlterTableOptions::SetLocation { location });
                }
                if !unset_properties.is_empty() {
                    options.push(AlterTableOptions::UnsetTableProperties {
                        keys: unset_properties,
                        if_exists: true,
                    });
                }
                if !set_properties.is_empty() {
                    options.push(AlterTableOptions::SetTableProperties {
                        properties: set_properties,
                    });
                }
                if let Some(comment) = comment {
                    match comment {
                        Some(value) => options.push(AlterTableOptions::SetTableProperties {
                            properties: vec![("comment".to_string(), value)],
                        }),
                        None => options.push(AlterTableOptions::UnsetTableProperties {
                            keys: vec!["comment".to_string()],
                            if_exists: true,
                        }),
                    }
                }
                managed_table::alter_table_with_lock_cas(
                    self,
                    &db_name,
                    table,
                    expected_revision,
                    options,
                )
                .await
            }
            MirrorTableUpdate::IcebergDisplay { .. } => Ok(MirrorWriteResult::Rejected(
                CatalogError::UnsupportedCapability("Iceberg table display publication".into()),
            )),
        }
    }

    async fn create_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
        entry: MirrorTableCreate,
    ) -> CatalogResult<MirrorWriteResult> {
        let db_name = validate_namespace(database)?;
        let hms_table = match entry {
            MirrorTableCreate::IcebergReplacement {
                columns,
                location,
                comment,
                properties,
                metadata_location: _,
            } => {
                let format = match HiveCatalogFormat::from_format("iceberg") {
                    Ok(format) => format,
                    Err(error) => return Ok(MirrorWriteResult::Rejected(error)),
                };
                match build_generic_table(
                    &db_name,
                    table,
                    columns,
                    vec![],
                    Some(location),
                    GenericDataSourceFormat {
                        logical_format: format.logical_format,
                        storage: &format.storage_format,
                    },
                    comment,
                    properties,
                ) {
                    Ok(hms_table) => hms_table,
                    Err(error) => return Ok(MirrorWriteResult::Rejected(error)),
                }
            }
            MirrorTableCreate::Definition(options) => {
                if options.mode.is_replace() {
                    return Ok(MirrorWriteResult::Rejected(CatalogError::InvalidArgument(
                        "create_mirror_entry does not accept replace mode".to_string(),
                    )));
                }
                match build_hms_table_from_options(&db_name, table, options) {
                    Ok(hms_table) => hms_table,
                    Err(error) => return Ok(MirrorWriteResult::Rejected(error)),
                }
            }
            MirrorTableCreate::IcebergDisplay { .. } => {
                return Ok(MirrorWriteResult::Rejected(
                    CatalogError::UnsupportedCapability("Iceberg table display publication".into()),
                ));
            }
        };
        // Execute create_table once without failover retry so AlreadyExists on the
        // initial attempt is definitively a concurrent create and transport failures
        // surface as Uncertain for coordinator readback reconciliation.
        let (_, client) = self.current_client().await?;
        match client.create_table(hms_table).await {
            Ok(sail_thrift::MaybeException::Ok(())) => Ok(MirrorWriteResult::Applied),
            Ok(sail_thrift::MaybeException::Exception(
                ThriftHiveMetastoreCreateTableException::O1(_),
            )) => Ok(MirrorWriteResult::Rejected(CatalogError::AlreadyExists(
                CatalogObject::Table,
                format!("{db_name}.{table}"),
            ))),
            Ok(sail_thrift::MaybeException::Exception(err)) => {
                Ok(MirrorWriteResult::Rejected(CatalogError::External(
                    format!("Failed to create HMS table '{db_name}.{table}': {err:?}"),
                )))
            }
            Err(err) => Ok(MirrorWriteResult::Uncertain(Self::hms_client_error(
                &format!("Failed to create HMS table '{db_name}.{table}'"),
                err,
            ))),
        }
    }

    async fn delete_mirror_entry_if_revision(
        &self,
        _database: &Namespace,
        _table: &str,
        _expected_revision: &MirrorRevision,
    ) -> CatalogResult<bool> {
        // HMS Thrift `drop_table` does not enforce a revision precondition and
        // external writers do not coordinate on advisory table locks.
        Err(CatalogError::UnsupportedCapability(
            "atomic revision-checked deletion is not supported by Hive Metastore".to_string(),
        ))
    }

    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        _schema: SchemaRef,
    ) -> CatalogResult<()> {
        self.alter_table(database, table, options).await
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
}

#[async_trait::async_trait]
impl CatalogProvider for HmsCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn ports(&self) -> CatalogPorts<'_> {
        CatalogPorts {
            metadata_mirror: Some(self),
            file_partitions: Some(self),
            lakehouse_resolver: Some(self),
            ..Default::default()
        }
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
        let if_not_exists = options.mode.ignore_if_exists();
        let db_name = validate_namespace(database)?;
        let hms_table = build_hms_table_from_options(&db_name, table, options)?;
        self.create_hms_table(database, table, hms_table, if_not_exists)
            .await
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
        match request.environment_context {
            Some(environment_context) => {
                self.drop_hms_table_with_environment_context(
                    &db_name,
                    table,
                    request.delete_data,
                    environment_context,
                    options.if_exists,
                )
                .await
            }
            None => {
                self.drop_hms_table(&db_name, table, request.delete_data, options.if_exists)
                    .await
            }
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
        let mut metadata = self.fetch_hms_table(database, table).await?;
        let table_id = metadata.id;
        metadata.db_name = Some(target_db);
        metadata.table_name = Some(destination_table.to_string());
        // Replaying ALTER after losing its acknowledgement can rename a different table
        // that has since acquired the old name. Retry only the readback.
        let (_, client) = self.current_client().await?;
        match Self::alter_table_with_client(&client, &db_name, table, metadata).await {
            Err(error) if Self::should_retry(&error) => {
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
            mode: sail_catalog::provider::CreateTableMode::CreateOrReplace,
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
    fn hms_mirror_port_treats_spark_internal_and_external_keys_as_private() {
        use sail_catalog::mirror::MetadataMirrorPort;

        let provider = super::HmsCatalogProvider::try_new(
            "hms".to_string(),
            HmsCatalogConfig {
                uris: vec!["thrift://localhost:9083".to_string()],
                ..HmsCatalogConfig::default()
            },
        )
        .unwrap();
        assert!(provider.is_catalog_private_property("spark.sql.sources.provider"));
        assert!(provider.is_catalog_private_property("spark.sql.create.version"));
        assert!(provider.is_catalog_private_property("EXTERNAL"));
        assert!(!provider.is_catalog_private_property("delta.minReaderVersion"));
        assert!(!provider.is_catalog_private_property("custom.key"));
    }

    #[tokio::test]
    async fn hms_create_mirror_entry_enforces_raw_create_contract() {
        use sail_catalog::mirror::{MetadataMirrorPort, MirrorTableCreate, MirrorWriteResult};
        use sail_catalog::provider::{CreateTableMode, CreateTableOptions, Namespace};

        let provider = super::HmsCatalogProvider::try_new(
            "hms".to_string(),
            HmsCatalogConfig {
                uris: vec!["thrift://localhost:9083".to_string()],
                ..HmsCatalogConfig::default()
            },
        )
        .unwrap();
        let db = Namespace::try_from(vec!["db".to_string()]).unwrap();
        let replace_opts = CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some("file:///tmp/t".to_string()),
            format: "delta".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::CreateOrReplace,
            properties: vec![],
            is_external: true,
            is_write_precondition: false,
        };
        assert!(matches!(
            provider
                .create_mirror_entry(&db, "t", MirrorTableCreate::Definition(replace_opts))
                .await
                .unwrap(),
            MirrorWriteResult::Rejected(CatalogError::InvalidArgument(_))
        ));

        // Local build failure on IcebergReplacement returns Rejected without contacting HMS.
        let bad_iceberg = MirrorTableCreate::IcebergReplacement {
            columns: vec![],
            location: "file:///tmp/t".to_string(),
            comment: None,
            properties: vec![("spark.sql.internal".to_string(), "1".to_string())],
            metadata_location: "file:///tmp/t/metadata/v1.json".to_string(),
        };
        assert!(matches!(
            provider
                .create_mirror_entry(&db, "t", bad_iceberg)
                .await
                .unwrap(),
            MirrorWriteResult::Rejected(CatalogError::InvalidArgument(_))
        ));
    }

    #[tokio::test]
    async fn hms_mirror_column_features_and_alter_schema_rejection() {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use sail_catalog::lakehouse::TableStorageCredentialsUpdate;
        use sail_catalog::mirror::{
            MetadataMirrorPort, MirrorRevision, MirrorTableEntry, MirrorTableUpdate,
            MirrorWriteResult,
        };
        use sail_catalog::provider::Namespace;

        let provider = super::HmsCatalogProvider::try_new(
            "hms".to_string(),
            HmsCatalogConfig {
                uris: vec!["thrift://localhost:9083".to_string()],
                ..HmsCatalogConfig::default()
            },
        )
        .unwrap();

        let make_entry = |is_iceberg: bool| MirrorTableEntry {
            status: None,
            revision: MirrorRevision::new("r1"),
            is_view: false,
            is_iceberg,
            location: None,
            observed_metadata_location: None,
            previous_metadata_location: None,
            initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
            provider_snapshot: None,
        };
        let ds_features = provider.mirror_column_features(&make_entry(false));
        assert!(ds_features.nullability);
        assert!(ds_features.default);
        assert!(ds_features.comment);

        let ice_features = provider.mirror_column_features(&make_entry(true));
        assert!(!ice_features.nullability);
        assert!(!ice_features.default);
        assert!(ice_features.comment);

        let db = Namespace::try_from(vec!["db".to_string()]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let result = provider
            .cas_update_mirror_entry(
                &db,
                "t",
                &MirrorRevision::new("r1"),
                MirrorTableUpdate::Alter {
                    options: vec![],
                    schema: Some(schema),
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            result,
            MirrorWriteResult::Rejected(CatalogError::NotSupported(_))
        ));
    }
}
